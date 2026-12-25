#include "volume_manager.h"
#include "receive_ranges.h"
#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <zstd.h>

namespace volumemanager {

struct RawSliceHandle::State {
    State(VolumeManager& manager, uint32_t index, uint64_t offset, uint64_t size)
        : owner(manager), index(index), offset(offset), size(size) {}
    VolumeManager& owner;
    const uint32_t index;
    const uint64_t offset, size;
    std::mutex mutex;
    bool closed = false;
    ReceiveRanges received;
    std::vector<uint8_t> data;
};

uint32_t RawSliceHandle::Index() const {
    auto state = state_.lock();
    return state ? state->index : UINT32_MAX;
}

uint64_t RawSliceHandle::Offset() const {
    auto state = state_.lock();
    return state ? state->offset : 0;
}

uint64_t RawSliceHandle::Size() const {
    auto state = state_.lock();
    return state ? state->size : 0;
}

ErrorCode RawSliceHandle::Write(uint64_t offset, std::string_view bytes) {
    auto state = state_.lock();
    if (!state || offset < state->offset) return ErrorCode::INVALID_PARAMETER;
    std::lock_guard<std::mutex> lock(state->mutex);
    if (state->closed) return ErrorCode::INVALID_PARAMETER;
    return state->received.Write(state->data, state->size, offset - state->offset, bytes);
}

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
          file ? static_cast<uint32_t>(file->front_ids.size()) : 0),
          frame_bytes(file && file->network_version ? file->network_slice_bytes : vm.slices_.slice_bytes),
          bound(ZSTD_compressBound(frame_bytes)), next(file ? file->next_slice : 0) {}
    ~SliceSession();
    bool deferred = false;
    ErrorCode Run(const SliceFrontConsumer& seal, StagedSliceRange* tail);

private:
    friend class VolumeManager;
    friend class SliceCollectHandle;
    struct Slot {
        uint32_t index;
        uint64_t raw_size;
        std::string path;
        std::future<ErrorCode> worker;
        StagingRef file;
        bool priority = false;
        bool created = false;
        uint64_t charge = 0;
        std::shared_ptr<RawSliceHandle::State> input;
        bool retry = false;
        bool raw_reserved = false;
    };

    VolumeManager& vm;
    const std::string& source;
    int source_fd = -1; // 本次会话共用，收齐全部 worker 后关闭
    const FileMetadata& metadata;
    SlicedFile* progress;
    SliceVolumePlanner planner;
    const uint64_t frame_bytes, bound;
    uint64_t next, count = 0;
    std::deque<Slot> window;
    StagedSliceRange candidate;
    bool admitted = false;
    bool owns_candidate = false;
    bool registered = false;
    ErrorCode Acquire(std::unique_lock<std::mutex>& lock);
    ErrorCode Start();
    ErrorCode FillWindow();
    ErrorCode ReserveSlot(std::unique_lock<std::mutex>& lock, bool network);
    void Dispatch(Slot& slot, std::unique_lock<std::mutex>& lock);
    void ReleaseRaw(Slot& slot);
    ErrorCode AcquireInput(RawSliceHandle& slice);
    ErrorCode SubmitInput(const std::shared_ptr<RawSliceHandle::State>& input);
    ErrorCode ConsumeHead(const SliceFrontConsumer& seal);
    ErrorCode FinishTail(StagedSliceRange* tail);
    ErrorCode SyncCandidate();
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

// 两种来源共用窗口和暂存盘额度。网络下载期间只占原始缓存，提交后才占压缩额度。
ErrorCode VolumeManager::SliceSession::ReserveSlot(std::unique_lock<std::mutex>& lock, bool network) {
    const uint64_t offset = next * frame_bytes;
    const uint64_t length = std::min(frame_bytes, metadata.file_size - offset);
    const uint64_t memory = ProcessingCost(length);
    const uint64_t disk = ZSTD_compressBound(length);
    if (memory > vm.processing_limit_ || memory > SIZE_MAX) return ErrorCode::OUT_OF_MEMORY;
    for (;;) {
        if (!window.empty() && this == vm.slice_sessions_.front() && !window.front().priority) {
            vm.general_flight_used_ -= window.front().charge;
            window.front().priority = true;
            vm.budget_cv_.notify_all();
        }
        // 为最早会话的队首保留一个完整帧，其余帧只使用普通份额。
        const bool priority = this == vm.slice_sessions_.front() && window.empty();
        const auto reserved = std::min<uint64_t>(vm.flight_reserved_, ZSTD_compressBound(vm.slices_.slice_bytes));
        if (vm.flight_reserved_ < bound || vm.general_flight_used_ > vm.flight_reserved_ - reserved)
            return ErrorCode::TEMP_QUOTA_EXCEEDED;
        if (network && !vm.CanReserveRawLocked(length)) return ErrorCode::RAW_CACHE_FULL;
        if ((!network && memory > vm.processing_limit_ - vm.processing_reserved_) ||
            (!priority && disk > vm.flight_reserved_ - reserved - vm.general_flight_used_)) {
            if (!window.empty()) return ErrorCode::RAW_CACHE_FULL;
            vm.budget_cv_.wait(lock);
            continue;
        }
        Slot slot{};
        slot.index = static_cast<uint32_t>(next);
        slot.raw_size = length;
        slot.path = vm.temp_dir_ + FileIdName(INVALID_VOLUME_ID, metadata.inode_id) +
                    "_s" + std::to_string(next) + ".zst";
        if (vm.residual_files_.count(slot.path)) return ErrorCode::IO_ERROR;
        slot.priority = priority;
        slot.charge = disk;
        if (network) {
            slot.input = std::make_shared<RawSliceHandle::State>(vm, slot.index, offset, length);
            slot.raw_reserved = true;
        }
        window.push_back(std::move(slot));
        if (network) vm.raw_reading_bytes_ += length;
        vm.flight_used_ += disk;
        if (!priority) vm.general_flight_used_ += disk;
        ++next;
        return ErrorCode::SUCCESS;
    }
}

void VolumeManager::SliceSession::Dispatch(Slot& slot, std::unique_lock<std::mutex>& lock) {
    const uint64_t memory = ProcessingCost(slot.raw_size);
    vm.budget_cv_.wait(lock, [&] { return memory <= vm.processing_limit_ - vm.processing_reserved_; });
    vm.ReserveProcessingLocked(memory);
    try {
        slot.worker = vm.write_thread_pool_.Enqueue([this, &slot, memory] {
            ErrorCode ret;
            try {
                ret = WriteFrame(slot, slot.index * frame_bytes);
            } catch (const std::bad_alloc&) {
                ret = ErrorCode::OUT_OF_MEMORY;
            } catch (...) {
                ret = ErrorCode::IO_ERROR;
            }
            if (ret == ErrorCode::SUCCESS && slot.input) ReleaseRaw(slot);
            std::lock_guard<std::mutex> guard(vm.state_mutex_);
            vm.ReleaseProcessingLocked(memory);
            return ret;
        });
    } catch (...) {
        vm.ReleaseProcessingLocked(memory);
        throw;
    }
}

void VolumeManager::SliceSession::ReleaseRaw(Slot& slot) {
    if (!slot.raw_reserved) return;
    {
        std::lock_guard<std::mutex> guard(slot.input->mutex);
        slot.input->closed = true;
        std::vector<uint8_t>().swap(slot.input->data);
    }
    std::lock_guard<std::mutex> lock(vm.state_mutex_);
    slot.raw_reserved = false;
    vm.raw_reading_bytes_ -= slot.raw_size;
    vm.budget_cv_.notify_all();
}

ErrorCode VolumeManager::SliceSession::FillWindow() {
    std::unique_lock<std::mutex> lock(vm.state_mutex_);
    while (next < count && window.size() < vm.slices_.window) {
        const auto ret = ReserveSlot(lock, false);
        if (ret == ErrorCode::RAW_CACHE_FULL) break; // 先消费已有任务
        if (ret != ErrorCode::SUCCESS) return ret;
        Dispatch(window.back(), lock);
    }
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::SliceSession::WriteFrame(Slot& slot, uint64_t offset) {
    // 网络来源直接借用已收齐的缓冲区；本地来源把输入和压缩输出合并分配。
    const size_t local_bytes = slot.input ? 0 : slot.raw_size;
    std::unique_ptr<uint8_t[]> buffer(new uint8_t[local_bytes + slot.charge]);
    auto* compressed = buffer.get() + local_bytes;
    if (!slot.input) {
        auto ret = ReadExactAt(source_fd, offset, buffer.get(), slot.raw_size);
        if (ret != ErrorCode::SUCCESS) return ret;
    }
    const auto* raw = slot.input ? slot.input->data.data() : buffer.get();
    size_t written;
    auto ret = CompressionUtils::CompressFrameZstd(raw, slot.raw_size, compressed, slot.charge, written);
    if (ret != ErrorCode::SUCCESS) return ret;
    if (!written || written > slot.charge) return ErrorCode::VOLUME_FULL;
    ret = vm.staging_sync_.Write(slot.path, compressed, written, slot.created, slot.file);
    if (ret != ErrorCode::SUCCESS) return ret;
    std::lock_guard<std::mutex> lock(vm.state_mutex_);
    const uint64_t unused = slot.charge - written;
    vm.flight_used_ -= unused;
    if (!slot.priority) vm.general_flight_used_ -= unused;
    slot.charge = written;
    vm.budget_cv_.notify_all();
    return ErrorCode::SUCCESS;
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
        ReleaseRaw(slot);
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

ErrorCode VolumeManager::SliceSession::Start() {
    if (!frame_bytes || frame_bytes > SIZE_MAX || bound < frame_bytes || !metadata.inode_id)
        return ErrorCode::INVALID_PARAMETER;
    if (bound > vm.slices_.flight_bytes) return ErrorCode::TEMP_QUOTA_EXCEEDED;
    count = metadata.file_size / frame_bytes + (metadata.file_size % frame_bytes != 0);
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
        return Acquire(lock);
    }
}

ErrorCode VolumeManager::SliceSession::Run(const SliceFrontConsumer& seal, StagedSliceRange* tail) {
    if (!progress && (!seal || !tail || tail->owner_)) return ErrorCode::INVALID_PARAMETER;
    auto ret = Start();
    if (ret != ErrorCode::SUCCESS) return ret;
    // 准入后再打开，避免等待队列长期占用句柄。校验和所有偏移读取指向同一文件。
    source_fd = ::open(source.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
    if (source_fd < 0)
        return errno == ENOENT ? ErrorCode::FILE_NOT_FOUND : ErrorCode::IO_ERROR;
    struct stat st;
    if (::fstat(source_fd, &st) != 0) return ErrorCode::IO_ERROR;
    if (!S_ISREG(st.st_mode) || static_cast<uint64_t>(st.st_size) != metadata.file_size ||
        (progress && !progress->MatchesSource(st.st_mtim)))
        return ErrorCode::INVALID_PARAMETER;
    while (next < count || !window.empty()) {
        ret = FillWindow();
        if (ret != ErrorCode::SUCCESS) return ret;
        ret = ConsumeHead(seal);
        if (ret != ErrorCode::SUCCESS || deferred) return ret;
    }
    return FinishTail(tail);
}

ErrorCode VolumeManager::SliceSession::SyncCandidate() {
    vm.staging_sync_.Flush();
    for (const auto& frame : candidate.frames)
        if (frame.file->synced.get() != ErrorCode::SUCCESS) return ErrorCode::IO_ERROR;
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::SliceSession::ConsumeHead(const SliceFrontConsumer& seal) {
    auto& head = window.front();
    if (head.retry) {
        std::unique_lock<std::mutex> lock(vm.state_mutex_);
        Dispatch(head, lock);
        head.retry = false;
    }
    auto ret = head.worker.get();
    if (ret != ErrorCode::SUCCESS) {
        // 失败帧保留下载数据和压缩上界。只清理本次独占创建的临时文件。
        if (head.input && (!head.created || !vm.RemoveOrMeasure(head.path, head.charge))) {
            head.created = false;
            head.retry = true;
        }
        return ret;
    }
    std::optional<SliceVolumeRange> front;
    ret = planner.AppendFrame(head.index, head.charge, front);
    if (ret != ErrorCode::SUCCESS) return ret;
    if (front) {
        ret = Describe(*front);
        if (ret == ErrorCode::SUCCESS && !progress) ret = SyncCandidate();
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
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::SliceSession::FinishTail(StagedSliceRange* tail) {
    SliceVolumeRange last;
    auto ret = planner.Finish(last);
    if (ret == ErrorCode::SUCCESS) ret = Describe(last);
    if (ret == ErrorCode::SUCCESS && !progress) ret = SyncCandidate();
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

ErrorCode VolumeManager::DrainQueuedFront(const SlicedFile& file) {
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (!file.queued_front) return ErrorCode::SUCCESS;
    }
    PackTurn turn(*this);
    while (delivery_ || !writes_.empty()) {
        const auto ret = PackOne(PackTrigger::AutoOverflow);
        if (ret != ErrorCode::SUCCESS) return ret;
    }
    return ErrorCode::SUCCESS;
}

// 由下载线程推进窗口。压缩工作线程不等待网络，下载方也不会等待自己尚未提交的帧。
ErrorCode VolumeManager::SliceSession::AcquireInput(RawSliceHandle& slice) {
    for (;;) {
        if (window.size() < vm.slices_.window && (window.empty() || !window.front().retry)) {
            std::unique_lock<std::mutex> lock(vm.state_mutex_);
            const auto ret = ReserveSlot(lock, true);
            if (ret == ErrorCode::SUCCESS) {
                auto& slot = window.back();
                lock.unlock();
                slot.input->data.reserve(slot.raw_size);
                slice.state_ = slot.input;
                return ErrorCode::SUCCESS;
            }
            if (ret != ErrorCode::RAW_CACHE_FULL) return ret;
        }
        // 没有可回收的工作，保留空句柄表示背压。交接回调的错误须原样传给会话。
        if (window.empty() || (!window.front().worker.valid() && !window.front().retry))
            return ErrorCode::SUCCESS;
        const auto ret = ConsumeHead({});
        if (ret != ErrorCode::SUCCESS) return ret;
    }
}

ErrorCode VolumeManager::SliceSession::SubmitInput(const std::shared_ptr<RawSliceHandle::State>& input) {
    auto it = std::find_if(window.begin(), window.end(),
                           [&](const Slot& slot) { return slot.input == input; });
    if (it == window.end()) return ErrorCode::INVALID_PARAMETER;
    {
        std::lock_guard<std::mutex> guard(input->mutex);
        if (input->closed || input->received.prefix != input->size)
            return ErrorCode::INVALID_PARAMETER;
        input->closed = true;
    }
    std::unique_lock<std::mutex> lock(vm.state_mutex_);
    Dispatch(*it, lock);
    return ErrorCode::SUCCESS;
}

SliceCollectHandle::~SliceCollectHandle() {
    if (auto session = state_.lock()) session->vm.EndSliceCollect(session, ErrorCode::READ_FAILED);
}

SliceCollectHandle& SliceCollectHandle::operator=(SliceCollectHandle&& other) noexcept {
    if (this != &other) {
        if (auto session = state_.lock()) session->vm.EndSliceCollect(session, ErrorCode::READ_FAILED);
        state_ = std::move(other.state_);
    }
    return *this;
}

ErrorCode VolumeManager::BeginSliceCollect(uint64_t inode, uint64_t size,
                                           const std::string& global_metadata,
                                           SliceCollectHandle& handle, uint64_t version) try {
    if (!inode || !size || !handle.state_.expired()) return ErrorCode::INVALID_PARAMETER;
    auto file = std::make_shared<SlicedFile>();
    auto ret = PrepareCollectMetadata(file->metadata, inode, size, global_metadata, volume_size_);
    if (ret != ErrorCode::SUCCESS) return ret;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (temp_dir_.empty()) return ErrorCode::INVALID_PATH;
        auto existing = sliced_files_.find(inode);
        if (existing != sliced_files_.end()) {
            file = existing->second;
            if (file->running || file->network_version != version ||
                file->metadata.file_size != size || file->metadata.global_metadata != global_metadata)
                return ErrorCode::INVALID_PARAMETER;
        } else if (InodeBusyLocked(inode) || last_admission_ == UINT64_MAX) {
            return ErrorCode::INVALID_PARAMETER;
        }
        // 不让后受理的会话占住封卷范围内的窗口或候选卷。
        if (file->admission > SealLimitLocked() || (!file->admission && !seal_cutoffs_.empty()) ||
            std::any_of(sliced_files_.begin(), sliced_files_.end(), [](const auto& kv) {
                return kv.second->network_version && kv.second->running;
            })) return ErrorCode::TASK_NOT_FINISH;
        if (!file->admission) {
            file->network_version = version;
            file->network_slice_bytes = std::min(slices_.slice_bytes, max_raw_cache_size_);
            auto admission = std::make_shared<Admission>();
            admission->id = file->admission = ++last_admission_;
            admissions_.emplace(inode, admission);
            try {
                sliced_files_.emplace(inode, file);
            } catch (...) {
                admissions_.erase(inode);
                throw;
            }
        }
        file->running = true;
    }

    std::shared_ptr<SliceSession> session;
    try {
        // 恢复时先确认已绑定的前卷，再以实际交接的 next_slice 初始化定卷器。
        ret = DrainQueuedFront(*file);
        if (ret == ErrorCode::SUCCESS) {
            session = std::make_shared<SliceSession>(*this, file->path, file->metadata, file.get());
            ret = session->Start();
        }
    } catch (const std::bad_alloc&) {
        ret = ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        ret = ErrorCode::IO_ERROR;
    }
    if (ret != ErrorCode::SUCCESS) session.reset();
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (ret == ErrorCode::SUCCESS) {
        handle.state_ = session;
        network_session_ = std::move(session);
    } else {
        file->running = false;
        const bool retry = file->queued_front || !file->front_ids.empty();
        if (!retry) sliced_files_.erase(inode);
        FinishInputLocked(inode, file->admission, ret, retry);
    }
    return ret;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

void VolumeManager::EndSliceCollect(std::shared_ptr<SliceSession>& session, ErrorCode result) {
    const auto inode = session->metadata.inode_id;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        network_session_.reset();
    }
    // 在 running 置为 false 之前收齐 worker，归还未提交的原始缓冲和暂存额度。
    session.reset();
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        const auto file = sliced_files_.at(inode);
        file->running = false;
        const bool retry = result != ErrorCode::SUCCESS && (file->queued_front || !file->front_ids.empty());
        if (!retry) sliced_files_.erase(inode);
        FinishInputLocked(inode, file->admission, result, retry);
    }
    if (result == ErrorCode::SUCCESS) NotifyPacker();
}

ErrorCode VolumeManager::AcquireSlice(SliceCollectHandle& handle, RawSliceHandle& slice) {
    if (!slice.state_.expired()) return ErrorCode::INVALID_PARAMETER;
    return AdvanceSliceCollect(handle, &slice);
}

ErrorCode VolumeManager::SubmitSlice(RawSliceHandle& slice) {
    auto input = slice.state_.lock();
    if (!input || &input->owner != this) return ErrorCode::INVALID_PARAMETER;
    std::shared_ptr<SliceSession> session;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        session = network_session_;
    }
    if (!session) return ErrorCode::INVALID_PARAMETER;
    ErrorCode ret;
    try {
        ret = session->SubmitInput(input);
        if (ret == ErrorCode::SUCCESS) slice.state_.reset();
        return ret;
    } catch (const std::bad_alloc&) {
        ret = ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        ret = ErrorCode::IO_ERROR;
    }
    EndSliceCollect(session, ret);
    return ret;
}

ErrorCode VolumeManager::FinishSliceCollect(SliceCollectHandle& handle) {
    return AdvanceSliceCollect(handle, nullptr);
}

// 申请更多帧时只回收窗口所需的队首。结束输入时必须已提交全部帧，再按序排空。
ErrorCode VolumeManager::AdvanceSliceCollect(SliceCollectHandle& handle, RawSliceHandle* output) {
    auto session = handle.state_.lock();
    if (!session || &session->vm != this) return ErrorCode::INVALID_PARAMETER;
    if (!output) {
        if (session->next != session->count) return ErrorCode::INVALID_PARAMETER;
        for (const auto& slot : session->window)
            if (!slot.worker.valid() && !slot.retry) return ErrorCode::INVALID_PARAMETER;
    }
    ErrorCode ret = ErrorCode::SUCCESS;
    try {
        if (output) {
            if (session->next == session->count) return ErrorCode::TASK_ALREADY_FINISH;
            ret = session->AcquireInput(*output);
            if (ret == ErrorCode::SUCCESS)
                return output->state_.expired() ? ErrorCode::RAW_CACHE_FULL : ErrorCode::SUCCESS;
        } else {
            while (!session->window.empty() && ret == ErrorCode::SUCCESS)
                ret = session->ConsumeHead({});
            if (ret == ErrorCode::SUCCESS) ret = session->FinishTail(nullptr);
        }
    } catch (const std::bad_alloc&) {
        ret = ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        ret = ErrorCode::IO_ERROR;
    }
    if (!session->window.empty() && session->window.front().retry) {
        std::lock_guard<std::mutex> lock(state_mutex_);
        FailAdmissionLocked(session->metadata.inode_id, session->progress->admission, ret);
    } else {
        EndSliceCollect(session, ret);
    }
    return ret;
}

ErrorCode VolumeManager::AbortSliceCollect(SliceCollectHandle& handle) {
    auto session = handle.state_.lock();
    if (!session || &session->vm != this) return ErrorCode::INVALID_PARAMETER;
    EndSliceCollect(session, ErrorCode::READ_FAILED);
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::ProcessSliced(const std::shared_ptr<SlicedFile>& file) {
    ErrorCode ret = ErrorCode::SUCCESS;
    try {
        ret = DrainQueuedFront(*file);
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
