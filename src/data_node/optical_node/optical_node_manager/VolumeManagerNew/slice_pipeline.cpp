#include "volume_manager.h"
#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <zstd.h>

namespace volumemanager {

SliceBudgetStats VolumeManager::GetSliceBudgetStats() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return {volume_size_ ? static_cast<size_t>(candidate_bytes_ / volume_size_) : 0,
            slice_waiters_.size(), candidate_bytes_, flight_reserved_, flight_used_};
}

bool VolumeManager::CanAdmitSliceLocked() const {
    if (!volume_size_) return false;
    const uint64_t n = temp_budget_ / volume_size_;
    if (n < 2 || candidate_bytes_ / volume_size_ >= n - 1) return false;
    uint64_t free = temp_budget_;
    for (uint64_t cost : {TempBytes(), volume_size_,
                          slices_.flight_bytes - flight_reserved_}) {
        if (cost > free) return false;
        free -= cost;
    }
    return true;
}

bool VolumeManager::PressurePackLocked() const {
    if (slice_waiters_.empty() || !HasPoolThroughLocked(SealLimitLocked()) || delivery_ || pack_in_progress_ || !volume_size_)
        return false;
    const auto n = temp_budget_ / volume_size_;
    return n >= 2 && candidate_bytes_ / volume_size_ < n - 1 && !CanAdmitSliceLocked();
}

// 调度线程在派发前同时预留内存和落盘空间，worker 完成落盘即释放内存。
// 定卷器仍然严格按分片序号消费，等待前卷交接时无需占住其他任务的内存。
class VolumeManager::SliceSession {
public:
    SliceSession(VolumeManager& manager, const std::string& path, const FileMetadata& meta,
                 SlicedFile* file = nullptr)
        : vm(manager), source(path), metadata(meta), progress(file), planner(vm.volume_size_,
          meta.global_metadata.size(), file ? file->next_slice : 0,
          file ? static_cast<uint32_t>(file->front_ids.size()) : 0), bound(ZSTD_compressBound(vm.slices_.slice_bytes)) {}
    ~SliceSession();
    bool deferred = false;
    ErrorCode Run(const SliceFrontConsumer& seal, StagedSliceRange* tail);

private:
    struct Slot {
        uint32_t index;
        uint64_t raw_size;
        std::string path;
        std::future<ErrorCode> worker;
        StagingRef file;
        bool priority = false;
        bool created = false;
        uint64_t charge = 0;
    };

    VolumeManager& vm;
    const std::string& source;
    int source_fd = -1; // 本次会话共用，收齐全部 worker 后关闭
    const FileMetadata& metadata;
    SlicedFile* progress;
    SliceVolumePlanner planner;
    const uint64_t bound;
    std::deque<Slot> window;
    StagedSliceRange candidate;
    bool admitted = false;
    bool owns_candidate = false;
    bool registered = false;
    ErrorCode Acquire(std::unique_lock<std::mutex>& lock);
    ErrorCode FillWindow(uint64_t& next, uint64_t count);
    ErrorCode WriteFrame(Slot& slot, uint64_t offset);
    void ReturnFlightLocked(Slot& slot);
    ErrorCode Describe(const SliceVolumeRange& range);
    PackEntry MakeEntry() const;
    ErrorCode QueueFront();
    void DeleteCandidate();
    void DropCandidateLocked();
};

ErrorCode VolumeManager::SliceSession::Acquire(std::unique_lock<std::mutex>& lock) {
    if (admitted) vm.slice_waiters_.push_front(this); // 换卷帧仍占在飞份额
    else vm.slice_waiters_.push_back(this);
    const uint64_t epoch = vm.pack_failure_epoch_;
    for (;;) {
        if (epoch != vm.pack_failure_epoch_) return vm.last_pack_failure_;
        if (!vm.volume_size_ || vm.temp_budget_ / vm.volume_size_ < 2)
            return ErrorCode::TEMP_QUOTA_EXCEEDED;
        if (vm.slice_waiters_.front() == this) {
            // 正在交接前卷的文件仍持有换卷帧。先让它重新准入，
            // 避免新文件取走最后的名额后又等待它归还优先帧额度。
            if (!admitted && vm.slice_sessions_.size() > vm.candidate_bytes_ / vm.volume_size_) {
                vm.budget_cv_.wait(lock);
                continue;
            }
            if (vm.CanAdmitSliceLocked()) {
                if (!admitted) vm.slice_sessions_.push_back(this);
                admitted = owns_candidate = true;
                vm.flight_reserved_ = vm.slices_.flight_bytes;
                vm.candidate_bytes_ += vm.volume_size_;
                vm.slice_waiters_.pop_front();
                vm.budget_cv_.notify_all();
                return ErrorCode::SUCCESS;
            }
            if (vm.PressurePackLocked()) {
                if (!vm.pressure_requested_.exchange(true)) vm.NotifyPacker();
            } else if (!vm.pack_in_progress_) {
                if (vm.delivery_) return vm.last_pack_failure_;
                // 首次准入可等正在凑卷的文件结束。换卷时只有能独立推进的
                // 其他候选才可能释放额度，否则持有边界帧互等会耗尽在飞空间。
                if (!vm.pending_ordinary_stages_) {
                    if (!vm.candidate_bytes_) return ErrorCode::TEMP_QUOTA_EXCEEDED;
                    if (admitted && !vm.slice_sessions_.front()->owns_candidate &&
                        (vm.flight_reserved_ - vm.general_flight_used_) / 2 < bound)
                        return ErrorCode::TEMP_QUOTA_EXCEEDED;
                }
            }
        }
        vm.budget_cv_.wait(lock);
    }
}

ErrorCode VolumeManager::SliceSession::FillWindow(uint64_t& next, uint64_t count) {
    const auto y = vm.slices_.slice_bytes;
    std::unique_lock<std::mutex> lock(vm.state_mutex_);
    // 队首前移后，把已派发的下一帧转入优先份额，让普通份额仍能填满窗口。
    if (!window.empty() && this == vm.slice_sessions_.front() && !window.front().priority) {
        vm.general_flight_used_ -= window.front().charge;
        window.front().priority = true;
        vm.budget_cv_.notify_all();
    }
    while (next < count && window.size() < vm.slices_.window) {
        const uint64_t offset = next * y;
        const uint64_t length = std::min(y, metadata.file_size - offset);
        const uint64_t memory = ProcessingCost(length);
        const uint64_t disk = ZSTD_compressBound(length);
        if (memory > vm.processing_limit_ || memory > SIZE_MAX) return ErrorCode::OUT_OF_MEMORY;
        // 始终为最早会话的队首保留一个完整帧的落盘空间。已有任务时先消费，
        // 不能为了填满窗口等自己持有的在飞额度。
        if (vm.flight_reserved_ - vm.general_flight_used_ < bound) return ErrorCode::IO_ERROR;
        const bool priority = this == vm.slice_sessions_.front() && window.empty();
        if (memory > vm.processing_limit_ - vm.processing_reserved_ ||
            (!priority && disk > vm.flight_reserved_ - bound - vm.general_flight_used_)) {
            if (!window.empty()) break;
            vm.budget_cv_.wait(lock);
            continue;
        }
        auto& slot = window.emplace_back();
        slot.index = static_cast<uint32_t>(next);
        slot.raw_size = length;
        slot.path = vm.temp_dir_ + FileIdName(INVALID_VOLUME_ID, metadata.inode_id) +
                    "_s" + std::to_string(next) + ".zst";
        if (vm.residual_files_.count(slot.path)) return ErrorCode::IO_ERROR;
        slot.priority = priority;
        slot.charge = disk;
        vm.flight_used_ += disk;
        if (!priority) vm.general_flight_used_ += disk;
        vm.ReserveProcessingLocked(memory);
        try {
            slot.worker = vm.thread_pool_.Enqueue([this, &slot, offset, memory] {
                ErrorCode ret;
                try {
                    ret = WriteFrame(slot, offset);
                } catch (const std::bad_alloc&) {
                    ret = ErrorCode::OUT_OF_MEMORY;
                } catch (...) {
                    ret = ErrorCode::IO_ERROR;
                }
                std::lock_guard<std::mutex> guard(vm.state_mutex_);
                vm.ReleaseProcessingLocked(memory);
                return ret;
            });
        } catch (...) {
            vm.ReleaseProcessingLocked(memory);
            throw; // 析构时统一归还窗口的在飞额度
        }
        ++next;
    }
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::SliceSession::WriteFrame(Slot& slot, uint64_t offset) {
    // 输入与输出共用一次分配。pread 和 Zstd 各自覆盖有效区域，无需先将两块内存清零。
    std::unique_ptr<uint8_t[]> raw(new uint8_t[slot.raw_size + slot.charge]);
    auto* compressed = raw.get() + slot.raw_size;
    auto ret = ReadExactAt(source_fd, offset, raw.get(), slot.raw_size);
    if (ret != ErrorCode::SUCCESS) return ret;
    size_t written;
    ret = CompressionUtils::CompressFrameZstd(raw.get(), slot.raw_size, compressed, slot.charge, written);
    if (ret != ErrorCode::SUCCESS) return ret;
    if (!written || written > slot.charge) return ErrorCode::VOLUME_FULL;
    {
        std::lock_guard<std::mutex> lock(vm.state_mutex_);
        const uint64_t unused = slot.charge - written;
        vm.flight_used_ -= unused;
        if (!slot.priority) vm.general_flight_used_ -= unused;
        slot.charge = written;
        vm.budget_cv_.notify_all();
    }
    return vm.staging_sync_.Write(slot.path, compressed, written, slot.created, slot.file);
}

void VolumeManager::SliceSession::ReturnFlightLocked(Slot& slot) {
    vm.flight_used_ -= slot.charge;
    if (!slot.priority) vm.general_flight_used_ -= slot.charge;
    slot.charge = 0;
    vm.budget_cv_.notify_all();
}

ErrorCode VolumeManager::SliceSession::Describe(const SliceVolumeRange& range) {
    uint32_t bytes;
    const auto ret = SliceRecordMetadataSize(metadata.global_metadata.size(), range.table_entries, bytes);
    if (ret != ErrorCode::SUCCESS) return ret;
    candidate.range = range;
    candidate.cost = range.compressed_size + bytes;
    candidate.inode = metadata.inode_id;
    return ErrorCode::SUCCESS;
}

PackEntry VolumeManager::SliceSession::MakeEntry() const {
    PackEntry entry;
    entry.metadata = metadata;
    entry.admission = progress->admission;
    entry.metadata.slice_start = candidate.range.slice_start;
    entry.metadata.slice_end = candidate.range.slice_end;
    entry.metadata.compressed_size = candidate.range.compressed_size;
    entry.metadata.file_size = candidate.raw_bytes;
    entry.cost = candidate.cost;
    entry.frames = candidate.frames;
    return entry;
}

ErrorCode VolumeManager::SliceSession::QueueFront() {
    {
        std::lock_guard<std::mutex> lock(vm.state_mutex_);
        if (progress->admission > vm.SealLimitLocked()) {
            deferred = true;
            return ErrorCode::SUCCESS;
        }
    }
    PackTurn turn(vm);
    while (vm.delivery_ || !vm.writes_.empty()) {
        const auto ret = vm.PackOne(PackTrigger::AutoOverflow);
        if (ret != ErrorCode::SUCCESS) return ret;
    }
    BoundWrite write{INVALID_VOLUME_ID, PackTrigger::AutoOverflow, vm.pack_reporter_.load(), {}};
    write.entries.push_back(MakeEntry());
    {
        std::lock_guard<std::mutex> lock(vm.state_mutex_);
        progress->front_ids.reserve(progress->front_ids.size() + 1);
        vm.writes_.push_back(std::move(write));
        progress->queued_front = true;
        vm.staging_bytes_ += candidate.cost;
        candidate.frames.clear(); // 帧和清理责任已转入写队列
        DropCandidateLocked();
    }
    return vm.PackOne(PackTrigger::AutoOverflow);
}

// 删除期间仍由候选额度覆盖；删除失败的帧在释放 C 的同一临界区转入残留账。
void VolumeManager::SliceSession::DeleteCandidate() {
    for (auto& frame : candidate.frames)
        if (AsyncDeleteFile(frame.path) == ErrorCode::SUCCESS) frame.path.clear();
}

void VolumeManager::SliceSession::DropCandidateLocked() {
    for (const auto& frame : candidate.frames)
        if (!frame.path.empty()) vm.RecordResidualLocked(frame.path, frame.compressed_bytes, progress ? progress->admission : 0);
    candidate.frames.clear();
    candidate.raw_bytes = 0;
    vm.candidate_bytes_ -= vm.volume_size_;
    owns_candidate = false;
}

VolumeManager::SliceSession::~SliceSession() {
    for (auto& slot : window)
        if (slot.worker.valid()) slot.worker.wait();
    if (!window.empty() || !candidate.frames.empty()) vm.staging_sync_.Flush();
    for (const auto& frame : candidate.frames) frame.file->synced.wait();
    for (auto& slot : window) {
        if (slot.file) slot.file->synced.wait();
        const auto remaining = slot.created ? vm.RemoveOrMeasure(slot.path, slot.charge) : std::nullopt;
        std::lock_guard<std::mutex> lock(vm.state_mutex_);
        if (remaining) {
            vm.flight_reserved_ -= std::min(slot.charge, *remaining);
            vm.RecordResidualLocked(slot.path, remaining, progress ? progress->admission : 0);
        }
        ReturnFlightLocked(slot);
    }
    if (source_fd >= 0) ::close(source_fd);
    DeleteCandidate();
    std::lock_guard<std::mutex> lock(vm.state_mutex_);
    if (owns_candidate) DropCandidateLocked();
    vm.slice_waiters_.remove(this);
    vm.slice_sessions_.remove(this);
    if (vm.slice_sessions_.empty()) vm.flight_reserved_ = 0;
    if (registered) vm.collecting_inode_ids_.erase(metadata.inode_id);
    vm.budget_cv_.notify_all();
}

ErrorCode VolumeManager::SliceSession::Run(const SliceFrontConsumer& seal, StagedSliceRange* tail) {
    const auto y = vm.slices_.slice_bytes;
    if (!y || y > SIZE_MAX || bound < y || !metadata.inode_id || (!progress && (!seal || !tail || tail->owner_)))
        return ErrorCode::INVALID_PARAMETER;
    if (bound > vm.slices_.flight_bytes) return ErrorCode::TEMP_QUOTA_EXCEEDED;
    const uint64_t count = metadata.file_size / y + (metadata.file_size % y != 0);
    if (count > UINT32_MAX) return ErrorCode::VOLUME_FULL;
    vm.RetryResidualCleanup();
    {
        std::unique_lock<std::mutex> lock(vm.state_mutex_);
        if (vm.temp_dir_.empty()) return ErrorCode::INVALID_PATH;
        if (!progress) {
            if (vm.admissions_.count(metadata.inode_id) || vm.pending_inode_ids_.count(metadata.inode_id) ||
                !vm.collecting_inode_ids_.insert(metadata.inode_id).second) return ErrorCode::INVALID_PARAMETER;
            registered = true;
        }
        if (progress) {
            // 截止后的文件不能先占候选名额或优先帧，挡住范围内尚未产出尾部的文件。
            vm.budget_cv_.wait(lock, [&] {
                const auto limit = vm.SealLimitLocked();
                return progress->admission <= limit || std::none_of(
                    vm.sliced_files_.begin(), vm.sliced_files_.end(),
                    [limit](const auto& kv) { return kv.second->admission <= limit; });
            });
        }
        const auto ret = Acquire(lock);
        if (ret != ErrorCode::SUCCESS) return ret;
    }
    // 准入后再打开，避免等待队列长期占用句柄。校验和所有偏移读取指向同一文件。
    source_fd = ::open(source.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
    if (source_fd < 0)
        return errno == ENOENT ? ErrorCode::FILE_NOT_FOUND : ErrorCode::IO_ERROR;
    struct stat st;
    if (::fstat(source_fd, &st) != 0) return ErrorCode::IO_ERROR;
    if (!S_ISREG(st.st_mode) || static_cast<uint64_t>(st.st_size) != metadata.file_size ||
        (progress && !progress->MatchesSource(st.st_mtim)))
        return ErrorCode::INVALID_PARAMETER;
    // 独立分片入口把帧直接交给调用者，须在回调或归还尾部之前完成同步。
    auto syncCandidate = [&]() {
        vm.staging_sync_.Flush();
        for (const auto& frame : candidate.frames)
            if (frame.file->synced.get() != ErrorCode::SUCCESS) return ErrorCode::IO_ERROR;
        return ErrorCode::SUCCESS;
    };
    uint64_t next = progress ? progress->next_slice : 0;
    while (next < count || !window.empty()) {
        auto ret = FillWindow(next, count);
        if (ret != ErrorCode::SUCCESS) return ret;
        auto& head = window.front();
        ret = head.worker.get();
        if (ret != ErrorCode::SUCCESS) return ret;
        std::optional<SliceVolumeRange> front;
        ret = planner.AppendFrame(head.index, head.charge, front);
        if (ret != ErrorCode::SUCCESS) return ret;
        if (front) {
            ret = Describe(*front);
            if (ret == ErrorCode::SUCCESS && !progress) ret = syncCandidate();
            if (ret == ErrorCode::SUCCESS) ret = progress ? QueueFront() : seal(candidate);
            if (ret != ErrorCode::SUCCESS || deferred) return ret;
            DeleteCandidate();
            std::unique_lock<std::mutex> lock(vm.state_mutex_);
            if (owns_candidate) DropCandidateLocked();
            ret = Acquire(lock);
            if (ret != ErrorCode::SUCCESS) return ret;
        }
        candidate.frames.push_back({head.path, head.charge, head.file});
        candidate.raw_bytes += head.raw_size;
        {
            std::lock_guard<std::mutex> lock(vm.state_mutex_);
            head.created = false;
            ReturnFlightLocked(head);
        }
        window.pop_front();
    }
    SliceVolumeRange last;
    auto ret = planner.Finish(last);
    if (ret == ErrorCode::SUCCESS) ret = Describe(last);
    if (ret == ErrorCode::SUCCESS && !progress) ret = syncCandidate();
    if (ret != ErrorCode::SUCCESS) return ret;
    std::lock_guard<std::mutex> lock(vm.state_mutex_);
    if (progress) {
        PackEntry entry = MakeEntry();
        if (!progress->front_ids.empty()) {
            entry.metadata.volume_table = progress->front_ids;
            entry.metadata.volume_table.push_back(INVALID_VOLUME_ID); // 批次绑定时补齐
        }
        if (entry.cost != vm.CostOf(entry.metadata)) return ErrorCode::SERIALIZATION_ERROR;
        ret = vm.CommitStagedLocked(entry, false);
        if (ret != ErrorCode::SUCCESS) return ret;
        candidate.frames.clear();
        DropCandidateLocked();
        return ErrorCode::SUCCESS;
    }
    vm.pending_inode_ids_.insert(metadata.inode_id);
    tail->frames.swap(candidate.frames);
    tail->inode = candidate.inode;
    tail->range = last;
    tail->raw_bytes = candidate.raw_bytes;
    tail->cost = candidate.cost;
    tail->owner_ = &vm;
    DropCandidateLocked();
    vm.staging_bytes_ += tail->cost;
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::ProcessSliced(const std::shared_ptr<SlicedFile>& file) {
    ErrorCode ret = ErrorCode::SUCCESS;
    try {
        bool queued;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            queued = file->queued_front;
        }
        if (queued) {
            PackTurn turn(*this);
            while (delivery_ || !writes_.empty()) {
                ret = PackOne(PackTrigger::AutoOverflow);
                if (ret != ErrorCode::SUCCESS) break;
            }
        }
        while (ret == ErrorCode::SUCCESS) {
            {
                SliceSession session(*this, file->path, file->metadata, file.get());
                ret = session.Run({}, nullptr);
                if (!session.deferred) break;
            }
            // 先归还候选和在飞帧，再等待本文件取得封卷次序。
            std::unique_lock<std::mutex> lock(state_mutex_);
            budget_cv_.wait(lock, [&] { return file->admission <= SealLimitLocked(); });
        }
    } catch (const std::bad_alloc&) {
        ret = ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        ret = ErrorCode::IO_ERROR;
    }
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        file->running = false;
        const bool retryable = ret != ErrorCode::SUCCESS && (file->queued_front ||
            (!file->front_ids.empty() && ret != ErrorCode::VOLUME_FULL && ret != ErrorCode::INVALID_PARAMETER));
        if (!retryable) sliced_files_.erase(file->metadata.inode_id);
        FinishInputLocked(file->metadata.inode_id, file->admission, ret, retryable);
    }
    if (ret == ErrorCode::SUCCESS) NotifyPacker();
    return ret;
}

ErrorCode VolumeManager::StageSliceFile(const std::string& path, const FileMetadata& metadata,
                                       const SliceFrontConsumer& seal_front, StagedSliceRange& tail) try {
    SliceSession session(*this, path, metadata);
    return session.Run(seal_front, &tail);
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
} catch (...) {
    return ErrorCode::IO_ERROR;
}

StagedSliceRange::~StagedSliceRange() {
    if (owner_) owner_->ReleaseSliceRange(*this);
}

void VolumeManager::ReleaseSliceRange(StagedSliceRange& tail) {
    if (tail.owner_ != this) return;
    for (const auto& frame : tail.frames)
        DiscardStaging(frame.path, frame.compressed_bytes, frame.compressed_bytes);
    std::lock_guard<std::mutex> lock(state_mutex_);
    staging_bytes_ -= tail.cost - tail.range.compressed_size;
    pending_inode_ids_.erase(tail.inode);
    tail.owner_ = nullptr;
    tail.frames.clear();
    tail.inode = tail.cost = tail.raw_bytes = 0;
    tail.range = {};
    budget_cv_.notify_all();
}

} // namespace volumemanager
