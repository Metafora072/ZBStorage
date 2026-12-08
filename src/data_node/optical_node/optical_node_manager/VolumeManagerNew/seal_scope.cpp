#include "volume_manager.h"
#include <algorithm>

namespace volumemanager {

uint64_t VolumeManager::SealLimitLocked() const {
    return seal_cutoffs_.empty() ? UINT64_MAX : *seal_cutoffs_.begin();
}

bool VolumeManager::HasPoolThroughLocked(uint64_t cutoff) const {
    return std::any_of(pack_pool_.begin(), pack_pool_.end(),
                       [cutoff](const auto& kv) { return kv.second.admission <= cutoff; });
}

void VolumeManager::FailAdmissionLocked(uint64_t inode, uint64_t id, ErrorCode ret) {
    auto it = admissions_.find(inode);
    if (it == admissions_.end() || it->second->id != id) return;
    ++it->second->failures;
    it->second->last_error = ret;
    budget_cv_.notify_all();
}

void VolumeManager::FinishInputLocked(uint64_t inode, uint64_t id, ErrorCode ret, bool retryable) {
    auto it = admissions_.find(inode);
    if (it == admissions_.end() || it->second->id != id) return;
    if (ret == ErrorCode::SUCCESS) {
        it->second->input_done = true;
        if (it->second->final_acked) admissions_.erase(it);
    } else {
        FailAdmissionLocked(inode, id, ret);
        if (!retryable) admissions_.erase(it);
    }
    budget_cv_.notify_all();
}

class VolumeManager::SealScope {
public:
    explicit SealScope(VolumeManager& manager) : vm(manager) {
        std::lock_guard<std::mutex> lock(vm.state_mutex_);
        cutoff = vm.last_admission_;
        files.reserve(vm.admissions_.size());
        for (const auto& kv : vm.admissions_)
            files.emplace_back(kv.second, kv.second->failures);
        position = vm.seal_cutoffs_.insert(cutoff);
    }
    ~SealScope() {
        bool wake;
        {
            std::lock_guard<std::mutex> lock(vm.state_mutex_);
            vm.seal_cutoffs_.erase(position);
            wake = vm.pool_bytes_ > vm.LowWater() && std::any_of(vm.pack_pool_.begin(), vm.pack_pool_.end(),
                [&](const auto& kv) { return kv.second.admission > cutoff &&
                                            kv.second.admission <= vm.SealLimitLocked(); });
            vm.budget_cv_.notify_all();
        }
        if (wake) vm.NotifyPacker();
    }

    // 调用入口之后的一次失败必须返回给当时的等待者。下一次显式封卷
    // 捕获新的失败计数，从保留的批次、卷号或交接报告继续。
    std::optional<ErrorCode> ResultLocked() const {
        bool complete = true;
        for (const auto& [file, failures] : files) {
            if (file->failures != failures) return file->last_error;
            complete &= file->input_done && file->final_acked;
        }
        if (complete) return ErrorCode::SUCCESS;
        return std::nullopt;
    }

    uint64_t cutoff;
private:
    VolumeManager& vm;
    std::multiset<uint64_t>::iterator position;
    std::vector<std::pair<std::shared_ptr<Admission>, uint64_t>> files;
};

ErrorCode VolumeManager::ForceSealInternal(PackTrigger trigger) {
    SealScope scope(*this);
    RetryResidualCleanup(scope.cutoff);
    bool quota_blocked = false;
    for (;;) {
        std::unique_lock<std::mutex> lock(state_mutex_);
        const auto result = scope.ResultLocked();
        if (result) {
            if (*result != ErrorCode::SUCCESS) return *result;
            lock.unlock();
            RetryResidualCleanup(scope.cutoff);
            lock.lock();
            for (const auto& kv : residual_files_)
                if (kv.second.admission <= scope.cutoff) return ErrorCode::IO_ERROR;
            return ErrorCode::SUCCESS;
        }

        const uint64_t limit = SealLimitLocked();
        // 写队列只在持有封卷令牌期间修改。这里在同一把锁内检查和取得令牌。
        const bool bound = !pack_active_ && (delivery_ || !writes_.empty());
        if (!bound && !quota_blocked) {
            const bool raw = std::any_of(raw_pending_files_.begin(), raw_pending_files_.end(),
                [limit](const auto& kv) { return kv.second.admission <= limit && !kv.second.flushing; });
            if (raw) {
                lock.unlock();
                const auto ret = FlushCacheThrough(limit, false);
                if (ret != ErrorCode::SUCCESS && ret != ErrorCode::TEMP_QUOTA_EXCEEDED) return ret;
                quota_blocked = ret == ErrorCode::TEMP_QUOTA_EXCEEDED;
                continue;
            }
        }

        if (!pack_active_ && (bound || HasPoolThroughLocked(limit))) {
            PackTurn turn(*this, lock);
            const auto ret = PackOne(trigger);
            if (ret != ErrorCode::SUCCESS) return ret;
            quota_blocked = false;
            continue;
        }

        std::shared_ptr<SlicedFile> interrupted;
        for (const auto& kv : sliced_files_) {
            if (!kv.second->running && kv.second->admission <= limit) {
                interrupted = kv.second;
                interrupted->running = true;
                break;
            }
        }
        if (interrupted) {
            lock.unlock();
            const auto ret = ProcessSliced(interrupted);
            if (ret != ErrorCode::SUCCESS) return ret;
            quota_blocked = false;
            continue;
        }
        if (quota_blocked && !pack_active_) return ErrorCode::TEMP_QUOTA_EXCEEDED;
        budget_cv_.wait(lock);
        if (!pack_active_) quota_blocked = false;
    }
}

} // namespace volumemanager
