#include "volume_manager.h"
#include "read_image_registry.h"
#include <algorithm>
#include <iterator>

namespace volumemanager {

ProcessingMemoryStats VolumeManager::GetReadProcessingMemoryStats() const {
    std::lock_guard<std::mutex> lock(read_mutex_);
    return {read_processing_limit_, read_reserved_, read_peak_};
}

size_t VolumeManager::ReserveReadLocked(size_t slots) {
    const auto available = (read_processing_limit_ - read_reserved_) / read_slot_bytes_;
    slots = std::min<uint64_t>(slots, available);
    read_reserved_ += slots * read_slot_bytes_;
    read_peak_ = std::max(read_peak_, read_reserved_);
    return slots;
}

void VolumeManager::ReleaseReadLocked(size_t slots) {
    if (!slots) return;
    read_reserved_ -= slots * read_slot_bytes_;
    read_space_cv_.notify_all();
    read_cv_.notify_one();
}

void VolumeManager::SetReadReporter(IReadReporter* reporter) {
    std::lock_guard<std::mutex> lock(read_mutex_);
    read_reporter_ = reporter;
}

ErrorCode VolumeManager::SubmitRead(uint64_t task_id, uint64_t volume_id, uint64_t inode_id) try {
    if (!volume_id) return ErrorCode::INVALID_VOLUME_ID;
    if (!task_id || !inode_id) return ErrorCode::INVALID_PARAMETER;

    std::lock_guard<std::mutex> lock(read_mutex_);
    if (read_stop_ || !read_reporter_) return ErrorCode::MANAGER_NOT_READY;
    if (read_tasks_.count(task_id)) return ErrorCode::INVALID_PARAMETER;
    // 仅使用同步接口的实例不需要调度线程。
    if (!read_thread_.joinable()) {
        read_thread_ = std::thread(&VolumeManager::ReadLoop, this);
        read_thread_id_ = read_thread_.get_id();
    }

    // 固定输出目录并登记入口卷需求。受理失败时归还需求且不上报。
    auto task = read_dispatch_queue_.emplace(read_dispatch_queue_.end(), task_id, volume_id,
                                             inode_id, read_reporter_);
    try {
        const auto result = StartRead(task->progress, volume_id, inode_id);
        if (result != ErrorCode::SUCCESS) {
            read_dispatch_queue_.erase(task);
            return result;
        }
        read_tasks_.emplace(task_id, task);
        // 缺卷时只有首个任务需要发起申请，后续任务直接等卷，不占用读池名额。
        if (!IndexReadWaitersLocked(*task) &&
            (!pending_read_volumes_.count(volume_id) || volume_waiters_.at(volume_id).size() > 1)) {
            task->phase = AsyncRead::Phase::WaitingVolume;
            read_inflight_.splice(read_inflight_.end(), read_dispatch_queue_, task);
        }
    } catch (...) {
        RemoveReadWaitersLocked(*task);
        read_tasks_.erase(task_id);
        read_dispatch_queue_.erase(task);
        throw;
    }
    read_cv_.notify_one();
    return ErrorCode::SUCCESS;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
} catch (const std::system_error&) {
    return ErrorCode::MANAGER_NOT_READY;
}

// 正常读取进入队尾。失败和取消收尾不需要解码额度，避免被等额度的队首阻塞。
void VolumeManager::QueueReadLocked(ReadIterator task) {
    const auto pos = task->failure.load() == ErrorCode::SUCCESS
        ? read_dispatch_queue_.end() : read_dispatch_queue_.begin();
    auto& from = task->phase == AsyncRead::Phase::Runnable ? read_dispatch_queue_ : read_inflight_;
    read_dispatch_queue_.splice(pos, from, task);
    task->phase = AsyncRead::Phase::Runnable;
    read_cv_.notify_one();
}

void VolumeManager::FailReadLocked(ReadIterator task, ErrorCode error) {
    if (task->phase == AsyncRead::Phase::Delivering || task->failure.load() != ErrorCode::SUCCESS) return;
    task->failure = error;
    RemoveReadWaitersLocked(*task);
    if (task->phase != AsyncRead::Phase::Reading) QueueReadLocked(task);
}

void VolumeManager::ReadLoop() {
    std::unique_lock<std::mutex> lock(read_mutex_);
    for (;;) {
        read_cv_.wait(lock, [this] {
            if (read_stop_ && read_tasks_.empty()) return true;
            if (read_dispatch_queue_.empty() || read_jobs_ >= read_thread_pool_.Size()) return false;
            return read_dispatch_queue_.front().failure.load() != ErrorCode::SUCCESS ||
                   read_processing_limit_ - read_reserved_ >= read_slot_bytes_;
        });
        if (read_stop_ && read_tasks_.empty()) return;
        auto task = read_dispatch_queue_.begin();
        read_inflight_.splice(read_inflight_.end(), read_dispatch_queue_, task);
        task->phase = AsyncRead::Phase::Reading;
        if (task->failure.load() == ErrorCode::SUCCESS) task->slots = ReserveReadLocked(1);
        ++read_jobs_;

        // 每次只派发一个文件在一卷上的工作。解码、发布和上层回调均不在调度锁内等待。
        lock.unlock();
        DispatchRead(*task);
        lock.lock();
    }
}

void VolumeManager::YieldReadLocked(AsyncRead& task, bool waiting) {
    --read_jobs_;
    if (waiting && task.failure.load() == ErrorCode::SUCCESS) {
        task.phase = AsyncRead::Phase::WaitingVolume;
        read_cv_.notify_one();
    } else {
        QueueReadLocked(read_tasks_.at(task.report.task_id));
    }
}

void VolumeManager::AddReadWaiterLocked(AsyncRead& task, uint64_t id, bool missing) {
    if (task.waiting_on.count(id)) return;
    auto [it, first] = volume_waiters_.try_emplace(id);
    auto& waiters = it->second;
    try {
        if (first && missing) pending_read_volumes_.insert(id);
        waiters.push_back(task.report.task_id);
        task.waiting_on.emplace(id, std::prev(waiters.end()));
    } catch (...) {
        // 保证正反索引与待申请集合同时生效或同时回滚。
        if (!waiters.empty() && waiters.back() == task.report.task_id) waiters.pop_back();
        if (first) {
            pending_read_volumes_.erase(id);
            volume_waiters_.erase(it);
        }
        throw;
    }
}

// 一次申请当前接收方已知的所有新缺卷。相同卷只由一个任务发起回调，
// 其他任务共享加载结果，文件完成报告仍各自交给受理时的接收方。
std::vector<uint64_t> VolumeManager::ClaimReadVolumesLocked(const AsyncRead& task) {
    std::vector<uint64_t> ids;
    if (task.waiting_on.empty()) return ids;
    for (auto id : pending_read_volumes_) {
        const auto first = volume_waiters_.at(id).front();
        if (read_tasks_.at(first)->reporter == task.reporter) ids.push_back(id);
    }
    // 先分配整批加载标记，异常时其他任务仍可以申请自己的卷。
    try {
        for (auto id : ids) loading_volumes_.emplace(id, task.report.task_id);
    } catch (...) {
        for (auto id : ids) loading_volumes_.erase(id);
        throw;
    }
    for (auto id : ids) pending_read_volumes_.erase(id);
    return ids;
}

void VolumeManager::RequestReadVolumes(AsyncRead& task) {
    std::unique_lock<std::mutex> lock(read_mutex_);
    ReleaseReadLocked(task.slots);
    task.slots = 0;
    if (task.failure.load() != ErrorCode::SUCCESS) {
        YieldReadLocked(task, false);
        return;
    }
    const bool ready = IndexReadWaitersLocked(task);
    const auto ids = ClaimReadVolumesLocked(task);
    if (ids.empty()) {
        YieldReadLocked(task, !ready);
        return;
    }

    // 当前工作线程持有发起任务直到回调返回。上层可在回调中同步登记、报错或取消。
    const auto outstanding = task.waiting_on.size();
    lock.unlock();
    ErrorCode result;
    try {
        result = task.reporter->OnVolumesRequired(ids);
    } catch (const std::bad_alloc&) {
        result = ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        result = ErrorCode::READ_FAILED;
    }
    lock.lock();
    if (result != ErrorCode::SUCCESS) {
        // 已经登记、单独反馈失败或由其他任务重新申请的卷不受本次拒收影响。
        for (auto id : ids) {
            auto it = loading_volumes_.find(id);
            if (it != loading_volumes_.end() && it->second == task.report.task_id)
                ResolveReadVolumeLocked(id, result);
        }
    }
    // 等待集只会由当前执行者扩大。期间到达任一卷即可续读，无需全部到齐。
    YieldReadLocked(task, !ready && task.waiting_on.size() == outstanding);
}

void VolumeManager::RunRead(AsyncRead& task) {
    ErrorCode result;
    try {
        result = task.failure.load();
        if (result == ErrorCode::SUCCESS) result = ReadOneVolume(task);
        if ((result == ErrorCode::TASK_NOT_FINISH || result == ErrorCode::VOLUME_NOT_FOUND) &&
            task.failure.load() == ErrorCode::SUCCESS) {
            RequestReadVolumes(task);
            return;
        }
    } catch (const std::bad_alloc&) {
        result = ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        result = ErrorCode::READ_FAILED;
    }
    FinishRead(task, result);
}

// 仅移除该任务的等待关系，不能撤销其他任务共享的请求。
void VolumeManager::RemoveReadWaitersLocked(AsyncRead& task) {
    for (const auto& [id, link] : task.waiting_on) {
        auto it = volume_waiters_.find(id);
        auto& waiters = it->second;
        const bool first = link == waiters.begin();
        waiters.erase(link);
        if (waiters.empty()) {
            volume_waiters_.erase(it);
            pending_read_volumes_.erase(id);
            loading_volumes_.erase(id);
        } else if (first && pending_read_volumes_.count(id)) {
            // 首个等待者在申请发出前退出，由下一位接替，避免所有任务都在等卷。
            auto next = read_tasks_.at(waiters.front());
            if (next->phase == AsyncRead::Phase::WaitingVolume) QueueReadLocked(next);
        }
    }
    task.waiting_on.clear();
}

void VolumeManager::FinishRead(AsyncRead& task, ErrorCode result) {
    auto& report = task.report;
    {
        std::lock_guard<std::mutex> lock(read_mutex_);
        // 交接开始是取消的截止点。先发生的取消或加载失败优先。
        task.phase = AsyncRead::Phase::Delivering;
        ReleaseReadLocked(task.slots);
        task.slots = 0;
        RemoveReadWaitersLocked(task);
        const auto failure = task.failure.load();
        report.result = failure == ErrorCode::SUCCESS ? result : failure;
    }
    if (report.result != ErrorCode::SUCCESS) {
        task.progress.Reset(false);
        report.prepared_path.clear();
        report.file_size = 0;
    }

    bool accepted = false;
    try {
        accepted = task.reporter->OnReadFinished(report) == ErrorCode::SUCCESS;
    } catch (...) {
        // 最终结果只上报一次，接收方抛异常视为未接管。
    }
    if (report.result == ErrorCode::SUCCESS) task.progress.Reset(accepted);
    std::lock_guard<std::mutex> lock(read_mutex_);
    auto it = read_tasks_.find(report.task_id);
    read_inflight_.erase(it->second);
    read_tasks_.erase(it);
    --read_jobs_;
    read_cv_.notify_one();
}

ErrorCode VolumeManager::CancelRead(uint64_t task_id) {
    if (!task_id) return ErrorCode::INVALID_PARAMETER;
    std::lock_guard<std::mutex> lock(read_mutex_);
    auto it = read_tasks_.find(task_id);
    if (it == read_tasks_.end()) return ErrorCode::TASK_NOT_FOUND;
    auto task = it->second;
    if (task->phase == AsyncRead::Phase::Delivering || task->failure.load() != ErrorCode::SUCCESS)
        return ErrorCode::TASK_ALREADY_FINISH;
    FailReadLocked(task, ErrorCode::TASK_CANCELLED);
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::NotifyVolumeLoadFailed(uint64_t id, ErrorCode error) {
    if (!id) return ErrorCode::INVALID_VOLUME_ID;
    if (error == ErrorCode::SUCCESS || error == ErrorCode::READ_DELAY)
        return ErrorCode::INVALID_PARAMETER;
    std::lock_guard<std::mutex> lock(read_mutex_);
    {
        std::lock_guard<std::mutex> images_lock(read_images_->mutex);
        if (read_images_->disk_images.count(id)) return ErrorCode::VOLUME_ALREADY_EXISTS;
    }
    if (!loading_volumes_.count(id)) return ErrorCode::VOLUME_NOT_FOUND;
    return ResolveReadVolumeLocked(id, error);
}

ErrorCode VolumeManager::ResolveReadVolumeLocked(uint64_t id, ErrorCode result) {
    pending_read_volumes_.erase(id);
    loading_volumes_.erase(id);
    // 先摘掉本卷，失败清理其他卷的反向索引时不会修改正在遍历的集合。
    auto waiters = volume_waiters_.extract(id);
    if (!waiters) return ErrorCode::VOLUME_NOT_FOUND;
    for (auto task_id : waiters.mapped()) {
        auto task = read_tasks_.at(task_id);
        task->waiting_on.erase(id);
        // 同时到达多个卷也只入队一次。在读任务由当前执行者复核并归还名额。
        if (result != ErrorCode::SUCCESS) FailReadLocked(task, result);
        else if (task->phase == AsyncRead::Phase::WaitingVolume) QueueReadLocked(task);
    }
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::StopAsyncReads() {
    if (read_thread_pool_.IsCurrentWorker()) return ErrorCode::INVALID_PARAMETER;
    {
        std::lock_guard<std::mutex> lock(read_mutex_);
        if (std::this_thread::get_id() == read_thread_id_) return ErrorCode::INVALID_PARAMETER;
        read_stop_ = true;
        for (const auto& entry : read_tasks_) FailReadLocked(entry.second, ErrorCode::TASK_CANCELLED);
    }
    read_cv_.notify_one();
    std::call_once(read_join_once_, [this] {
        if (read_thread_.joinable()) read_thread_.join();
        std::lock_guard<std::mutex> lock(read_mutex_);
        read_thread_id_ = {};
    });
    return ErrorCode::SUCCESS;
}

} // namespace volumemanager
