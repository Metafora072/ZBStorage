#include "volume_manager.h"
#include "receive_ranges.h"
#include "pack_selector.h"
#include "serializer.h"
#include "compression_utils.h"
#include <sys/stat.h>
#include <cerrno>
#include <cstdio>
#include <fcntl.h>
#include <unistd.h>
#include <filesystem>
#include <fstream>
#include <future>
#include <random>
#include <chrono>
#include <cstring>
#include <iostream>
#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>
#include <zstd.h>

namespace volumemanager {

// 工具函数声明
uint64_t GenerateUniqueId();
bool FileExists(const std::string& path);
uint64_t GetFreeBytes(const std::string& path);

namespace {
constexpr uint64_t small_file_threshold = 1ULL << 20; // 原始大小严格小于 1 MiB 才合批
constexpr uint64_t segment_limit = 4ULL << 20;       // 同批各帧的 Zstd 压缩上界之和
constexpr size_t max_entries = 256;
constexpr auto small_delay = std::chrono::milliseconds(5);

bool ValidDirectoryPath(const std::string& directory) {
    return !directory.empty() && directory.find('\0') == std::string::npos;
}

uint64_t AddBytes(uint64_t a, uint64_t b) {
    return b > UINT64_MAX - a ? UINT64_MAX : a + b;
}

uint64_t RecordBytes(const FileMetadata& metadata) {
    uint32_t size;
    if (SliceRecordMetadataSize(metadata.global_metadata.size(), metadata.volume_table.size(),
                                size) != ErrorCode::SUCCESS)
        return UINT64_MAX;
    return size;
}

bool FitsBudget(uint64_t budget, uint64_t used, uint64_t extra) {
    return used <= budget && extra <= budget - used;
}

uint64_t RawCacheLimit(uint64_t configured) {
    return configured ? configured : VolumeManagerOptions{}.max_raw_cache_bytes;
}

bool ValidSliceRecord(const FileRecord& m, const VolumeMetadata& volume) {
    if (!m.inode_id || m.volume_id != volume.volume_id || m.file_size > m.total_file_size ||
        m.compression_algorithm != CompressionAlgorithm::ZSTD ||
        m.offset_in_volume < volume.user_data_offset ||
        !FitsBudget(volume.user_data_size, m.offset_in_volume - volume.user_data_offset,
                    m.compressed_size)) return false;
    if (!m.total_file_size)
        return !m.compressed_size && !m.slice_start && !m.slice_end && m.volume_table.empty();
    if (!m.file_size || !m.compressed_size || m.slice_start >= m.slice_end) return false;
    if (m.file_size == m.total_file_size) return !m.slice_start && m.volume_table.empty();
    if (m.volume_table.empty()) return volume.file_count == 1; // 前卷独占
    if (!m.slice_start || m.volume_table.size() < 2 || m.volume_table.back() != m.volume_id)
        return false;
    std::unordered_set<uint64_t> ids;
    for (uint64_t id : m.volume_table)
        if (!id || !ids.insert(id).second) return false;
    return true;
}

size_t FileTaskWindow(const ThreadPool& pool) {
    return 2 * pool.Size();
}

template<typename Task>
ErrorCode RunFileTasks(ThreadPool& pool, size_t count, Task task) {
    // 单次调用至多排两轮任务。收齐当前轮再派下一轮，给并发读回留出队列位置。
    const size_t window = std::min(count, FileTaskWindow(pool));
    std::vector<std::future<ErrorCode>> futures;
    ErrorCode result = ErrorCode::SUCCESS;
    for (size_t first = 0; first < count;) {
        const size_t end = first + std::min(window, count - first);
        futures.clear();
        try {
            futures.reserve(window);
            for (; first < end; ++first) futures.push_back(pool.Enqueue(task, first));
        } catch (const std::bad_alloc&) {
            result = ErrorCode::OUT_OF_MEMORY;
        } catch (...) {
            result = ErrorCode::IO_ERROR;
        }
        // 即使派发中断或某个任务失败，也不能让后台线程继续引用调用方的数据。
        for (auto& future : futures) {
            ErrorCode ret;
            try {
                ret = future.get();
            } catch (const std::bad_alloc&) {
                ret = ErrorCode::OUT_OF_MEMORY;
            } catch (...) {
                ret = ErrorCode::IO_ERROR;
            }
            if (result == ErrorCode::SUCCESS) result = ret;
        }
        if (result != ErrorCode::SUCCESS) break;
    }
    return result;
}

ErrorCode NotifyReceiver(IPackReporter& receiver, const PackReport& report) {
    try {
        return receiver.OnPackFinished(report);
    } catch (...) {
        return ErrorCode::IO_ERROR;
    }
}
} // namespace


// nullopt 表示路径已经清理。无法查询残片大小时沿用其最大可能的文件长度。
std::optional<uint64_t> VolumeManager::RemoveOrMeasure(const std::string& path, uint64_t file_size) {
    if (AsyncDeleteFile(path) == ErrorCode::SUCCESS) return std::nullopt;
    struct stat st;
    if (lstat(path.c_str(), &st) == 0 && S_ISREG(st.st_mode)) {
        return static_cast<uint64_t>(st.st_size);
    }
    return file_size;
}

VolumeManager::VolumeManager(uint64_t volume_size, uint64_t pack_factor, SliceOptions slices,
                             uint64_t processing_bytes)
    : VolumeManager(VolumeManagerOptions{volume_size, pack_factor, slices, processing_bytes}) {}

VolumeManager::VolumeManager(const VolumeManagerOptions& options)
    : raw_cache_size_(0)
    , volume_size_(options.volume_size)
    , pack_factor_(options.pack_factor == 0 ? 3 : options.pack_factor)
    , slices_(options.slices)
    , processing_limit_(options.processing_bytes ? options.processing_bytes : ProcessingCost(256ULL << 20))
    , thread_pool_(options.worker_thread_count)
    , max_raw_cache_size_(RawCacheLimit(options.max_raw_cache_bytes)) {

    temp_budget_ = volume_size_ > UINT64_MAX / pack_factor_ ? UINT64_MAX : volume_size_ * pack_factor_;

    // 默认帧长按卷容量和处理内存额度自适应，给卷头、基础记录及卷表留空间。
    if (slices_.slice_bytes == SliceOptions{}.slice_bytes) {
        const uint64_t overhead = VOLUME_METADATA_SIZE + FILE_METADATA_BASE_SIZE +
            MAX_VOLUMES_PER_FILE * sizeof(uint64_t);
        const uint64_t payload = volume_size_ - std::min(overhead, volume_size_ / 2);
        while (slices_.slice_bytes > 1 &&
               (ZSTD_compressBound(slices_.slice_bytes) > payload ||
                ProcessingCost(slices_.slice_bytes) > processing_limit_))
            slices_.slice_bytes /= 2;
    }
    if (!slices_.window) slices_.window = thread_pool_.Size() / 2;
    slices_.window = std::clamp<size_t>(slices_.window, 1, 4);
    if (!slices_.flight_bytes && slices_.slice_bytes <= SIZE_MAX) {
        const uint64_t bound = ZSTD_compressBound(slices_.slice_bytes);
        slices_.flight_bytes = std::min(volume_size_, bound > UINT64_MAX / slices_.window
            ? UINT64_MAX : bound * slices_.window);
    }
    compression_thread_ = std::thread([this] { CompressionLoop(); });
}

VolumeManager::~VolumeManager() {
    // 在压缩线程池和暂存同步线程仍可用时收齐网络任务。
    if (auto session = network_session_) EndSliceCollect(session, ErrorCode::READ_FAILED);
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        compression_stop_ = true;
    }
    budget_cv_.notify_all();
    compression_thread_.join();
    {
        std::lock_guard<std::mutex> lock(packer_mutex_);
        packer_stop_ = true;
    }
    packer_cv_.notify_all();
    if (packer_thread_.joinable()) {
        packer_thread_.join();
    }

    // 后台打包已停止，成员析构时同步线程排空队列。已交付的目录由上层持有。
}

void VolumeManager::SetPackReporter(IPackReporter* reporter) {
    pack_reporter_.store(reporter);
}

uint64_t VolumeManager::CostOf(const FileMetadata& metadata) const {
    return AddBytes(RecordBytes(metadata), metadata.compressed_size);
}

uint64_t VolumeManager::TempBytes() const {
    return pool_bytes_ + inflight_bytes_ +
           staging_bytes_ + retired_segment_bytes_ + residual_bytes_ + candidate_bytes_ + flight_reserved_;
}

uint64_t VolumeManager::HighWater() const {
    const uint64_t other = TempBytes() - pool_bytes_;
    return other < temp_budget_ ? temp_budget_ - other : 0;
}

uint64_t VolumeManager::LowWater() const {
    const uint64_t high = HighWater();
    return (high / 5) * 4 + (high % 5) * 4 / 5;
}

bool VolumeManager::OverLowWater() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return pool_bytes_ > LowWater();
}

void VolumeManager::NotifyPacker() {
    budget_cv_.notify_all();
    // 首次使用时才启动后台线程。
    std::call_once(packer_start_once_, [this]() {
        packer_thread_ = std::thread([this]() { PackerLoop(); });
    });
    std::lock_guard<std::mutex> lock(packer_mutex_);
    packer_wake_ = true;
    packer_cv_.notify_one();
}

void VolumeManager::SetPoolFactor(uint64_t factor) {
    if (factor == 0) {
        return;
    }
    std::lock_guard<std::mutex> lock(state_mutex_);
    pack_factor_ = factor;
    temp_budget_ = volume_size_ > UINT64_MAX / pack_factor_ ? UINT64_MAX : volume_size_ * pack_factor_;
    budget_cv_.notify_all();
}

uint64_t VolumeManager::GetPoolBytes() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return pool_bytes_;
}

uint64_t VolumeManager::GetTempBytes() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return TempBytes();
}

size_t VolumeManager::GetMountedVolumeCount() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return mounted_volumes_.size();
}

std::vector<uint64_t> VolumeManager::GetMountedVolumeIds() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    std::vector<uint64_t> ids;
    ids.reserve(mounted_volumes_.size());
    for (const auto& kv : mounted_volumes_) {
        ids.push_back(kv.first);
    }
    return ids;
}

size_t VolumeManager::GetInflightCount() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return inflight_count_;
}

uint64_t VolumeManager::GetReservedImageBytes() const {
    return 0;
}

ErrorCode VolumeManager::FlushPendingFiles(std::string& output_path) {
    // 旧接口语义：手动封装；卷路径经回调上报
    output_path.clear();
    return ForceSealInternal(PackTrigger::Manual);
}

VolumeManager::PackTurn::PackTurn(VolumeManager& manager) : manager_(manager) {
    std::unique_lock<std::mutex> lock(manager_.state_mutex_);
    manager_.budget_cv_.wait(lock, [&] { return !manager_.pack_active_; });
    manager_.pack_active_ = true;
}

// ForceSeal 已在状态锁内确认有范围内的工作且令牌可用。
VolumeManager::PackTurn::PackTurn(VolumeManager& manager, std::unique_lock<std::mutex>& held)
    : manager_(manager) {
    manager_.pack_active_ = true;
    held.unlock();
}

VolumeManager::PackTurn::~PackTurn() {
    {
        std::lock_guard<std::mutex> lock(manager_.state_mutex_);
        manager_.pack_active_ = false;
    }
    manager_.budget_cv_.notify_all();
}

ErrorCode VolumeManager::BindVolumeId(IPackReporter* receiver, uint64_t& id) {
    if (receiver) {
        try {
            const ErrorCode ret = receiver->RequestVolumeId(id);
            if (ret != ErrorCode::SUCCESS) return ret;
        } catch (...) {
            return ErrorCode::IO_ERROR;
        }
    } else {
        id = GenerateVolumeId();
    }
    if (id == INVALID_VOLUME_ID || FileExists(temp_dir_ + std::to_string(id))) {
        return ErrorCode::INVALID_VOLUME_ID;
    }
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (mounted_volumes_.count(id) || !issued_ids_.insert(id).second) {
        return ErrorCode::INVALID_VOLUME_ID;
    }
    writing_ids_.insert(id);
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::SelectAndBind(PackTrigger trigger) {
    BoundWrite write{INVALID_VOLUME_ID, trigger, pack_reporter_.load(), {}};
    // 申请卷号前保留池节点用于失败回滚，帧路径和归档字节只转移一次。
    std::vector<decltype(pack_pool_)::node_type> nodes;
    for (;;) {
        // PackTurn 保证只有一个选批者。仅拷贝选批字段，避免在锁内复制路径、卷表和归档数据。
        struct Identity { uint64_t inode, admission; };
        std::vector<Identity> identities;
        std::vector<Candidate> candidates;
        std::unique_lock<std::mutex> lock(state_mutex_);
        const auto cutoff = SealLimitLocked();
        const auto capacity = volume_size_;
        identities.reserve(pack_pool_.size());
        candidates.reserve(pack_pool_.size());
        for (const auto& kv : pack_pool_) {
            const PackEntry& entry = kv.second;
            if (entry.admission > cutoff) continue;
            // 快照下标是本轮唯一的候选 ID，排序仍使用原轮次、成本和唯一入池序号。
            candidates.push_back({identities.size(), entry.cost, entry.cost - entry.metadata.compressed_size,
                                  entry.first_round, entry.seq});
            identities.push_back({kv.first, entry.admission});
        }
        lock.unlock();
        if (candidates.empty()) return ErrorCode::SUCCESS;
        const Batch selected = SelectUniqueBatch(candidates, capacity, VOLUME_METADATA_SIZE);
        write.entries.reserve(selected.ids.size());
        nodes.reserve(selected.ids.size());
        lock.lock();
        // 期间可以新增池条目或开始 ForceSeal。逐项复核，失效时整批重选，不动原池。
        const auto limit = SealLimitLocked();
        if (capacity != volume_size_ || std::any_of(selected.ids.begin(), selected.ids.end(), [&](size_t index) {
            const auto& id = identities[index];
            auto it = pack_pool_.find(id.inode);
            return id.admission > limit || it == pack_pool_.end() ||
                   it->second.admission != id.admission || it->second.seq != candidates[index].seq ||
                   it->second.cost != candidates[index].cost;
        })) continue;
        if (selected.ids.empty()) return ErrorCode::VOLUME_FULL;
        writes_.push_back(std::move(write));
        for (size_t index : selected.ids) {
            auto& node = nodes.emplace_back(pack_pool_.extract(identities[index].inode));
            pool_bytes_ -= node.mapped().cost;
            inflight_bytes_ += node.mapped().cost;
            writes_.back().entries.push_back(std::move(node.mapped()));
        }
        inflight_count_ += selected.ids.size();
        lock.unlock();
        break;
    }

    auto& batch = writes_.back();
    const ErrorCode ret = BindVolumeId(batch.receiver, batch.id);
    if (ret != ErrorCode::SUCCESS) {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (size_t i = 0; i < nodes.size(); ++i) {
            auto& entry = batch.entries[i];
            FailAdmissionLocked(entry.metadata.inode_id, entry.admission, ret);
            pool_bytes_ += entry.cost;
            inflight_bytes_ -= entry.cost;
            nodes[i].mapped() = std::move(entry);
            pack_pool_.insert(std::move(nodes[i]));
        }
        inflight_count_ -= nodes.size();
        writes_.pop_back();
        return ret;
    }
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::WriteBoundVolume() {
    BoundWrite& write = writes_.front();
    RetryResidualCleanup();
    // 独占前卷在定界后入写队列。取号失败保留同一候选，绑定后重试复用 ID。
    if (!write.id) {
        const auto ret = BindVolumeId(write.receiver, write.id);
        if (ret != ErrorCode::SUCCESS) {
            std::lock_guard<std::mutex> lock(state_mutex_);
            write.id = INVALID_VOLUME_ID;
            return ret;
        }
    }
    for (auto& entry : write.entries)
        if (!entry.metadata.volume_table.empty()) entry.metadata.volume_table.back() = write.id;

    Delivery pending{};
    pending.receiver = write.receiver;
    auto& report = pending.report;
    // 提前分配，避免目录已发布后因构造交接数据失败而重新写卷。
    if (write.receiver) {
        report.inode_ids.reserve(write.entries.size());
        pending.admission_ids.reserve(write.entries.size());
    }
    WriteResult result = WriteVolume(write.id, write.entries);
    report.trigger = write.trigger;
    report.result = result.code;
    report.volume_id = write.id;
    report.file_count = static_cast<uint32_t>(write.entries.size());

    if (result.code != ErrorCode::SUCCESS) {
        // 构建可能在检查硬链接时提前退出，仍须收齐本批次的写入描述符。
        staging_sync_.Flush();
        for (const auto& entry : write.entries) {
            if (entry.file) entry.file->synced.wait();
            for (const auto& frame : entry.frames) frame.file->synced.wait();
        }
        // 发布失败时原暂存路径、绑定卷号和批次仍可用于重试。
        if (write.receiver) (void)NotifyReceiver(*write.receiver, report);
        return result.code;
    }

    report.volume_path = std::move(result.directory);
    report.image_size = result.image_size;
    report.user_data_size = result.user_data_size;
    uint64_t extents = 0;
    for (const auto& entry : write.entries) {
        if (write.receiver) {
            const auto& file = entry.metadata;
            extents += file.slice_end - file.slice_start;
            pending.admission_ids.push_back(entry.admission);
            if (file.IsFrontFragment()) {
                pending.front_inode = file.inode_id;
                pending.next_slice = file.slice_end;
            } else {
                report.inode_ids.push_back(file.inode_id);
            }
        }
        if (entry.segment || !entry.staging_path.empty()) {
            ReleaseOrdinary(entry, true);
            continue;
        }
        auto discard = [&](const std::string& path, uint64_t size) {
            const auto remaining = RemoveOrMeasure(path, size);
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (write.trigger == PackTrigger::AutoOverflow) staging_bytes_ -= size;
            else inflight_bytes_ -= size;
            RecordResidualLocked(path, remaining, entry.admission);
        };
        for (const auto& frame : entry.frames) discard(frame.path, frame.compressed_bytes);
        std::lock_guard<std::mutex> lock(state_mutex_);
        const auto record_bytes = entry.cost - entry.metadata.compressed_size;
        if (write.trigger == PackTrigger::AutoOverflow) staging_bytes_ -= record_bytes;
        else {
            --inflight_count_;
            inflight_bytes_ -= record_bytes;
        }
    }
    if (write.receiver) report.handoff_crc = report.ComputeHandoffCrc(result.metadata_crc, extents);
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        // 发布后的目录由上层接管，不能进入读侧挂载表或重复计入暂存预算。
        if (write.receiver) {
            delivery_ = std::move(pending);
        } else {
            for (const auto& entry : write.entries) {
                const auto& file = entry.metadata;
                CompleteRecordLocked(file.inode_id, entry.admission, write.id,
                                     file.IsFrontFragment() ? file.slice_end : 0);
            }
            writing_ids_.erase(write.id);
        }
        ++round_;
    }
    writes_.pop_front();
    return DeliverVolume();
}

void VolumeManager::CompleteRecordLocked(uint64_t inode, uint64_t admission, uint64_t volume_id,
                                         uint32_t next_slice) {
    const auto task = admissions_.at(inode);
    if (task->id != admission) throw std::logic_error("volume admission mismatch");
    if (next_slice) {
        auto& progress = *sliced_files_.at(inode);
        progress.front_ids.push_back(volume_id);
        progress.next_slice = next_slice;
        progress.queued_front = false;
    } else {
        pending_inode_ids_.erase(inode);
        task->final_acked = true;
        if (task->input_done) admissions_.erase(inode);
    }
    budget_cv_.notify_all();
}

ErrorCode VolumeManager::DeliverVolume() {
    if (!delivery_) return ErrorCode::SUCCESS; // 本地模式由调用者接管目录
    const PackReport& report = delivery_->report;
    const ErrorCode ack = NotifyReceiver(*delivery_->receiver, report);
    if (ack != ErrorCode::SUCCESS) return ack;
    const uint64_t id = report.volume_id;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (size_t i = 0; i < delivery_->admission_ids.size(); ++i)
            CompleteRecordLocked(delivery_->InodeAt(i), delivery_->admission_ids[i], id, delivery_->next_slice);
        delivery_.reset();
        writing_ids_.erase(id);
    }
    NotifyPacker();
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::PackOne(PackTrigger trigger) {
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        pack_in_progress_ = true;
        pressure_requested_ = false;
    }
    ErrorCode ret;
    try {
        ret = AdvancePack(trigger);
    } catch (const std::bad_alloc&) {
        ret = ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        ret = ErrorCode::IO_ERROR;
    }
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        pack_in_progress_ = false;
        if (ret != ErrorCode::SUCCESS) {
            if (delivery_) {
                for (size_t i = 0; i < delivery_->admission_ids.size(); ++i)
                    FailAdmissionLocked(delivery_->InodeAt(i), delivery_->admission_ids[i], ret);
            } else if (!writes_.empty()) {
                for (const auto& e : writes_.front().entries)
                    FailAdmissionLocked(e.metadata.inode_id, e.admission, ret);
            }
            ++pack_failure_epoch_;
            last_pack_failure_ = ret;
        }
    }
    budget_cv_.notify_all();
    return ret;
}

ErrorCode VolumeManager::AdvancePack(PackTrigger trigger) {
    if (delivery_) return DeliverVolume();
    if (writes_.empty()) {
        const ErrorCode ret = SelectAndBind(trigger);
        if (ret != ErrorCode::SUCCESS || writes_.empty()) return ret;
    }
    return WriteBoundVolume();
}

void VolumeManager::PackerLoop() {
    std::unique_lock<std::mutex> wait_lock(packer_mutex_);
    while (true) {
        packer_cv_.wait(wait_lock, [this] { return packer_stop_ || packer_wake_ || pressure_requested_; });
        if (packer_stop_) return;
        packer_wake_ = false;
        wait_lock.unlock();
        while (true) {
            PackTurn turn(*this);
            {
                // 此前的通知已合并到本次检查；失败后等待新的状态变化。
                std::lock_guard<std::mutex> lock(packer_mutex_);
                if (packer_stop_) return;
                packer_wake_ = false;
            }
            PackTrigger trigger = PackTrigger::PoolHighWater;
            {
                std::lock_guard<std::mutex> lock(state_mutex_);
                const bool pressure = pressure_requested_.exchange(false);
                if (!HasPoolThroughLocked(SealLimitLocked())) break;
                if (quota_waiters_ || (pressure && PressurePackLocked())) {
                    trigger = PackTrigger::BudgetPressure;
                } else if (pool_bytes_ <= LowWater()) {
                    break;
                }
            }
            if (PackOne(trigger) != ErrorCode::SUCCESS) break;
        }
        wait_lock.lock();
    }
}

ErrorCode VolumeManager::ForceSeal() {
    return ForceSealInternal(PackTrigger::ForceSeal);
}

ErrorCode VolumeManager::ReleaseVolumeImage(uint64_t volume_id) {
    {
        std::lock_guard<std::mutex> mount(mount_mutex_);
        std::string image_path;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (delivery_ && delivery_->report.volume_id == volume_id) return ErrorCode::INVALID_PARAMETER;
            auto path = mounted_volume_paths_.find(volume_id);
            if (path == mounted_volume_paths_.end()) return ErrorCode::VOLUME_NOT_FOUND;
            image_path = path->second;
        }
        const ErrorCode removed = AsyncDeleteFile(image_path);
        if (removed != ErrorCode::SUCCESS) return removed;
        std::lock_guard<std::mutex> lock(state_mutex_);
        UnmountVolumeLocked(volume_id);
    }
    NotifyPacker();
    return ErrorCode::SUCCESS;
}

VolumeManager::WriteResult VolumeManager::WriteVolume(uint64_t volume_id,
                                                      std::vector<PackEntry>& batch) {
    WriteResult result;

    // 批次在写卷期间独占。发布失败时保留原记录供重试，成功时在回调前释放。
    uint64_t metadata_size = 0;
    for (auto& entry : batch) {
        auto& file_meta = entry.metadata;
        file_meta.volume_id = volume_id;
        const uint64_t frame_count = !entry.segment && entry.staging_path.empty()
            ? entry.frames.size() : static_cast<uint64_t>(file_meta.file_size != 0);
        if (frame_count > UINT32_MAX - file_meta.slice_start ||
            file_meta.slice_start + frame_count != file_meta.slice_end) {
            result.code = ErrorCode::VOLUME_FULL;
            return result;
        }
        const uint64_t bytes = RecordBytes(file_meta);
        if (!FitsBudget(UINT32_MAX - VOLUME_METADATA_SIZE, metadata_size, bytes)) {
            result.code = ErrorCode::VOLUME_FULL;
            return result;
        }
        metadata_size += bytes;
    }

    const uint64_t metadata_offset = VOLUME_METADATA_SIZE;
    const uint64_t user_data_offset = metadata_offset + metadata_size;
    uint64_t user_data_size = 0;
    for (auto& entry : batch) {
        auto& file_meta = entry.metadata;
        if (user_data_offset > volume_size_ ||
            !FitsBudget(volume_size_ - user_data_offset, user_data_size, file_meta.compressed_size)) {
            result.code = ErrorCode::VOLUME_FULL;
            return result;
        }
        file_meta.offset_in_volume = user_data_offset + user_data_size;
        user_data_size += file_meta.compressed_size;
    }

    VolumeMetadata volume_meta;
    volume_meta.volume_id = volume_id;
    volume_meta.volume_size = volume_size_;
    volume_meta.file_count = static_cast<uint32_t>(batch.size());
    volume_meta.metadata_offset = static_cast<uint32_t>(metadata_offset);
    volume_meta.metadata_size = static_cast<uint32_t>(metadata_size);
    volume_meta.directory_offset = static_cast<uint32_t>(user_data_offset);
    volume_meta.directory_size = 0;
    volume_meta.user_data_offset = user_data_offset;
    volume_meta.user_data_size = user_data_size;

    // 交接报告不再携带文件记录。在发布前核实分片边界和卷表，保证前卷独占。
    for (const auto& entry : batch) {
        if (!entry.admission || !ValidSliceRecord(entry.metadata, volume_meta)) {
            result.code = ErrorCode::INVALID_VOLUME_FORMAT;
            return result;
        }
    }

    result.directory = temp_dir_ + std::to_string(volume_id);
    result.image_size = user_data_offset + user_data_size;
    result.user_data_size = user_data_size;
    staging_sync_.Flush();
    result.code = PublishBundle(result.directory, volume_meta, batch, result.metadata_crc);
    return result;
}

ErrorCode VolumeManager::SetInputFileDir(std::string directory) {
    if (!ValidDirectoryPath(directory)) return ErrorCode::INVALID_PATH;
    if (directory.back() != '/') directory += '/';
    std::lock_guard<std::mutex> lock(state_mutex_);
    input_file_dir_ = std::move(directory);
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::SetTempDir(std::string directory) {
    if (!ValidDirectoryPath(directory)) return ErrorCode::INVALID_PATH;
    if (directory.back() != '/') directory += '/';
    std::lock_guard<std::mutex> lock(state_mutex_);
    // 压缩和写卷会在锁外使用临时目录，同一批任务不能中途切换路径。
    if (!admissions_.empty() || !collecting_inode_ids_.empty() || pack_active_)
        return directory == temp_dir_ ? ErrorCode::SUCCESS : ErrorCode::INVALID_PARAMETER;
    std::error_code ec;
    std::filesystem::create_directories(directory, ec);
    if (ec) return ErrorCode::IO_ERROR;
    temp_dir_ = std::move(directory);
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::SetReadDir(const std::string& directory) {
    if (!ValidDirectoryPath(directory)) return ErrorCode::INVALID_PATH;
    std::lock_guard<std::mutex> lock(state_mutex_);
    read_dir_ = directory;
    return ErrorCode::SUCCESS;
}

uint64_t VolumeManager::GenerateVolumeId() {
    std::lock_guard<std::mutex> lock(state_mutex_);
    uint64_t id;
    do {
        id = GenerateUniqueId();
    } while (id == INVALID_VOLUME_ID || mounted_volumes_.count(id) || issued_ids_.count(id));
    return id;
}

// ========================================================================
// 写入侧缓存 API 实现
// ========================================================================

void VolumeManager::SetMaxCacheSize(uint64_t max_size) {
    max_size = RawCacheLimit(max_size);
    {
        std::unique_lock<std::mutex> lock(state_mutex_);
        // 缩容前让按旧上限预留的读取和下载完成交接。
        budget_cv_.wait(lock, [&] {
            return max_size >= max_raw_cache_size_ || !raw_reading_bytes_;
        });
        max_raw_cache_size_ = max_size;
        if (!small_ready_.empty() && raw_cache_size_ >= max_size) expedite_small_ = true;
    }
    budget_cv_.notify_all();
}

uint64_t VolumeManager::GetCacheSize() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return raw_cache_size_;
}

uint64_t VolumeManager::GetCacheReservedBytes() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return raw_reading_bytes_;
}

ErrorCode VolumeManager::WaitForCacheSpace(uint64_t bytes, std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(state_mutex_);
    ErrorCode error = ErrorCode::SUCCESS;
    const bool ready = budget_cv_.wait_for(lock, timeout, [&] {
        if (bytes > max_raw_cache_size_) {
            error = ErrorCode::SLICE_REQUIRED;
            return true;
        }
        if (CanReserveRawLocked(bytes)) return true;
        error = CacheWaitErrorLocked();
        return error != ErrorCode::SUCCESS;
    });
    return ready ? error : ErrorCode::RAW_CACHE_FULL;
}

size_t VolumeManager::GetCacheFileCount() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return raw_pending_files_.size();
}

void VolumeManager::RecordResidualLocked(const std::string& path, std::optional<uint64_t> bytes,
                                         uint64_t admission) {
    if (bytes) {
        auto& previous = residual_files_[path];
        residual_bytes_ -= previous.bytes;
        previous = {*bytes, admission};
        residual_bytes_ += previous.bytes;
    }
}

void VolumeManager::RetryResidualCleanup(uint64_t cutoff) {
    std::lock_guard<std::mutex> retry(cleanup_mutex_);
    std::vector<std::string> paths;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (const auto& file : residual_files_)
            if (file.second.admission <= cutoff) paths.push_back(file.first);
    }
    for (const auto& path : paths) {
        if (AsyncDeleteFile(path) != ErrorCode::SUCCESS) continue;
        std::lock_guard<std::mutex> lock(state_mutex_);
        auto file = residual_files_.find(path);
        residual_bytes_ -= file->second.bytes;
        residual_files_.erase(file);
    }
}

void VolumeManager::DiscardStaging(const std::string& path, uint64_t charge, uint64_t file_size,
                                   uint64_t admission, size_t entries) {
    auto remaining = RemoveOrMeasure(path, file_size);
    std::lock_guard<std::mutex> lock(state_mutex_);
    staging_bytes_ -= charge;
    if (admission) pending_ordinary_stages_ -= entries;
    RecordResidualLocked(path, remaining, admission);
    budget_cv_.notify_all();
}

// 已同步写卷或整组提交回滚后，逐条释放。段内有其他条目时只转账，不修改文件。
void VolumeManager::ReleaseOrdinary(const PackEntry& entry, bool inflight) {
    if (!inflight && entry.file) {
        staging_sync_.Flush();
        entry.file->synced.wait();
    }
    const auto& seg = entry.segment;
    std::unique_lock<std::mutex> lock(state_mutex_);
    if (seg && --seg->live) {
        seg->retired += entry.metadata.compressed_size;
        retired_segment_bytes_ += entry.metadata.compressed_size;
    } else {
        const auto& path = seg ? seg->path : entry.staging_path;
        lock.unlock();
        const auto remaining = RemoveOrMeasure(path, seg ? seg->size : entry.metadata.compressed_size);
        lock.lock();
        if (seg) retired_segment_bytes_ -= seg->retired;
        RecordResidualLocked(path, remaining, entry.admission);
    }
    if (inflight) {
        inflight_bytes_ -= entry.cost;
        --inflight_count_;
    } else {
        staging_bytes_ -= entry.cost;
        --pending_ordinary_stages_;
    }
    budget_cv_.notify_all();
}

ErrorCode VolumeManager::WriteStaging(const std::string& path, const std::vector<uint8_t>& data,
                                      uint64_t charge, uint64_t admission, size_t entries,
                                      StagingRef& file) {
    RetryResidualCleanup();
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (residual_files_.count(path)) return ErrorCode::IO_ERROR;
        if (!FitsBudget(temp_budget_, TempBytes(), charge)) {
            return ErrorCode::TEMP_QUOTA_EXCEEDED;
        }
        staging_bytes_ += charge;
        pending_ordinary_stages_ += entries;
    }

    bool created = false;
    ErrorCode ret = ErrorCode::IO_ERROR;
    if (GetFreeBytes(temp_dir_) >= data.size()) {
        ret = staging_sync_.Write(path, data.data(), data.size(), created, file);
    }
    if (ret != ErrorCode::SUCCESS) {
        if (created) {
            DiscardStaging(path, charge, data.size(), admission, entries);
        } else {
            std::lock_guard<std::mutex> lock(state_mutex_);
            staging_bytes_ -= charge;
            pending_ordinary_stages_ -= entries;
            budget_cv_.notify_all();
        }
    }
    return ret;
}

// raw_pending_files_ 持有数据，入队后只有领到该条目的 worker 可以发布或归还它。
struct VolumeManager::CompressionGroup {
    std::array<RawEntry*, max_entries> items{};
    size_t count = 0;
    uint64_t memory = 0, bound = 0;
};

ErrorCode VolumeManager::CompressGroup(const CompressionGroup& group, std::vector<PackEntry>& entries) try {
    entries.resize(group.count);
    std::vector<uint8_t> compressed(group.bound);
    std::shared_ptr<StagingSegment> segment;
    if (group.count > 1) {
        segment = std::make_shared<StagingSegment>();
        segment->path = temp_dir_ + "v0_seg_" + std::to_string(GenerateUniqueId()) + ".zst";
        segment->live = group.count;
    }
    uint64_t charge = 0, admission = UINT64_MAX;
    size_t used = 0;
    for (size_t j = 0; j < group.count; ++j) {
        const auto& src = *group.items[j];
        auto& entry = entries[j];
        entry.metadata = src.metadata;
        entry.admission = src.admission;
        admission = std::min(admission, src.admission);
        entry.segment = segment;
        entry.segment_offset = used;
        const auto& data = src.data;
        size_t written = 0;
        if (!data.empty()) {
            auto ret = CompressionUtils::CompressFrameZstd(data.data(), data.size(),
                compressed.data() + used, compressed.size() - used, written);
            if (ret != ErrorCode::SUCCESS) return ret;
        }
        used += written;
        entry.metadata.compressed_size = written;
        entry.cost = CostOf(entry.metadata);
        if (!FitsBudget(volume_size_, VOLUME_METADATA_SIZE, entry.cost) ||
            !FitsBudget(UINT32_MAX, VOLUME_METADATA_SIZE, RecordBytes(entry.metadata)))
            return ErrorCode::VOLUME_FULL;
        charge += entry.cost;
    }
    compressed.resize(used);
    if (segment) segment->size = used;
    else entries.front().staging_path = temp_dir_ +
        FileIdName(INVALID_VOLUME_ID, entries.front().metadata.inode_id) + ".zst";
    const auto& path = segment ? segment->path : entries.front().staging_path;
    StagingRef file;
    auto ret = WriteStaging(path, compressed, charge, admission, group.count, file);
    if (ret != ErrorCode::SUCCESS) return ret;
    for (auto& entry : entries) entry.file = file;
    return ErrorCode::SUCCESS;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
} catch (...) {
    return ErrorCode::IO_ERROR;
}

ErrorCode VolumeManager::CommitStagedLocked(PackEntry& entry, bool ordinary) {
    const uint64_t inode = entry.metadata.inode_id;
    bool new_inode = false;
    try {
        new_inode = pending_inode_ids_.insert(inode).second;
        auto& target = pack_pool_[inode];
        entry.first_round = round_;
        entry.seq = next_seq_++;
        target = std::move(entry);
        if (ordinary) {
            staging_bytes_ -= target.cost;
            --pending_ordinary_stages_;
        }
        budget_cv_.notify_all();
        pool_bytes_ += target.cost;
        return ErrorCode::SUCCESS;
    } catch (const std::bad_alloc&) {
        if (new_inode) pending_inode_ids_.erase(inode);
        return ErrorCode::OUT_OF_MEMORY;
    }
}

uint64_t VolumeManager::ProcessingCost(uint64_t raw_bytes) {
    if (!raw_bytes) return 0;
    if (raw_bytes > SIZE_MAX) return UINT64_MAX;
    const uint64_t bound = ZSTD_compressBound(raw_bytes);
    return bound < raw_bytes ? UINT64_MAX : AddBytes(raw_bytes, bound);
}

ProcessingMemoryStats VolumeManager::GetProcessingMemoryStats() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return {processing_limit_, processing_reserved_, processing_peak_};
}

void VolumeManager::ReserveProcessingLocked(uint64_t bytes) {
    processing_reserved_ += bytes;
    processing_peak_ = std::max(processing_peak_, processing_reserved_);
}

void VolumeManager::ReleaseProcessingLocked(uint64_t bytes) {
    processing_reserved_ -= bytes;
    budget_cv_.notify_all();
}

// 按字节分组，组内所有已派发任务结束后才归还额度。读取仅预留输入，
// 压缩同时预留输入与压缩上界。与分片共用同一份可用额度。
template<class Cost, class Task>
ErrorCode VolumeManager::RunProcessingTasks(size_t count, Cost cost, Task task) {
    ErrorCode result = ErrorCode::SUCCESS;
    for (size_t begin = 0; begin < count;) {
        uint64_t bytes = cost(begin);
        if (bytes > processing_limit_) return ErrorCode::OUT_OF_MEMORY;
        size_t end = begin + 1;
        std::unique_lock<std::mutex> lock(state_mutex_);
        budget_cv_.wait(lock, [&] { return bytes <= processing_limit_ - processing_reserved_; });
        // 下一轮尚未投递的任务不提前占用分片和其他采集调用的内存额度。
        const auto stop = begin + std::min(count - begin, FileTaskWindow(thread_pool_));
        while (end < stop) {
            const auto next = cost(end);
            if (next > processing_limit_ - processing_reserved_ - bytes) break;
            bytes += next;
            ++end;
        }
        ReserveProcessingLocked(bytes);
        lock.unlock();
        const auto ret = RunFileTasks(thread_pool_, end - begin, [&](size_t i) {
            return task(begin + i);
        });
        lock.lock();
        ReleaseProcessingLocked(bytes);
        if (result == ErrorCode::SUCCESS) result = ret;
        begin = end;
    }
    return result;
}

void VolumeManager::QueueRawLocked(RawEntry& raw) {
    const auto size = raw.data.size();
    if (size < small_file_threshold) {
        small_ready_.push_back(&raw);
        small_bound_ += ProcessingCost(size) - size;
    } else {
        ordinary_ready_.push_back(&raw);
    }
    raw.queued_at = std::chrono::steady_clock::now();
    raw.error = ErrorCode::SUCCESS;
    raw.quota_needed = 0;
    budget_cv_.notify_all();
}

// 临时盘释放后重试受限的组。其他错误保留原始数据，仅在下一次显式封卷时重试。
void VolumeManager::RetryCompressionLocked(uint64_t cutoff, bool include_errors) {
    for (auto& kv : raw_pending_files_) {
        auto& raw = kv.second;
        if (raw.admission > cutoff || raw.error == ErrorCode::SUCCESS) continue;
        const bool quota = raw.error == ErrorCode::TEMP_QUOTA_EXCEEDED;
        if (quota ? !FitsBudget(temp_budget_, TempBytes(), raw.quota_needed) : !include_errors) continue;
        try {
            QueueRawLocked(raw);
        } catch (const std::bad_alloc&) {
            raw.error = ErrorCode::OUT_OF_MEMORY;
            FailAdmissionLocked(kv.first, raw.admission, raw.error);
        }
        if (quota) --quota_waiters_;
    }
}

void VolumeManager::CompressionLoop() {
    std::unique_lock<std::mutex> lock(state_mutex_);
    for (;;) {
        if (quota_waiters_ && !compression_stop_) RetryCompressionLocked(SealLimitLocked(), false);
        if (ordinary_ready_.empty() && small_ready_.empty()) {
            if (compression_stop_ && !compression_jobs_) return;
            budget_cv_.wait(lock);
            continue;
        }
        if (compression_jobs_ >= FileTaskWindow(thread_pool_)) {
            budget_cv_.wait(lock);
            continue;
        }

        // 小文件从首个入队时间计时。独立压缩的文件无需等待凑批。
        bool small = !small_ready_.empty();
        if (small) {
            const auto deadline = small_ready_.front()->queued_at + small_delay;
            if (!ordinary_ready_.empty() && ordinary_ready_.front()->queued_at < small_ready_.front()->queued_at) {
                small = false;
            } else if (!expedite_small_ && !compression_stop_ && seal_cutoffs_.empty() &&
                small_ready_.size() < max_entries && small_bound_ < segment_limit &&
                std::chrono::steady_clock::now() < deadline) {
                if (ordinary_ready_.empty()) {
                    budget_cv_.wait_until(lock, deadline);
                    continue;
                }
                small = false;
            }
        }
        auto& queue = small ? small_ready_ : ordinary_ready_;
        CompressionGroup group;
        uint64_t cost = VOLUME_METADATA_SIZE;
        const auto limit = SealLimitLocked();
        const auto* first = queue.front();
        for (auto* raw : queue) {
            // 整批回滚的本地输入和不同封卷范围的文件不能共用同一暂存段。
            if (raw->batch != first->batch || (raw->admission <= limit) != (first->admission <= limit)) break;
            const auto size = raw->data.size();
            const auto memory = ProcessingCost(size);
            const auto bound = memory - size;
            const auto bytes = AddBytes(bound, RecordBytes(raw->metadata));
            if (group.count && (!FitsBudget(processing_limit_, group.memory, memory) ||
                !FitsBudget(segment_limit, group.bound, bound) || !FitsBudget(volume_size_, cost, bytes))) break;
            group.items[group.count++] = raw;
            group.memory += memory;
            group.bound += bound;
            cost += bytes;
            if (!small || group.count == max_entries) break;
        }
        if (group.memory > processing_limit_ - processing_reserved_) {
            budget_cv_.wait(lock);
            continue;
        }
        for (size_t i = 0; i < group.count; ++i) queue.pop_front();
        if (small) {
            small_bound_ -= group.bound;
            if (queue.empty()) expedite_small_ = false;
        }
        ++compression_jobs_;
        ReserveProcessingLocked(group.memory);
        lock.unlock();
        try {
            thread_pool_.Enqueue([this, group] {
                std::vector<PackEntry> entries;
                const auto result = CompressGroup(group, entries);
                CompleteCompression(group, entries, result);
            });
        } catch (...) {
            std::vector<PackEntry> empty;
            CompleteCompression(group, empty, ErrorCode::OUT_OF_MEMORY);
        }
        lock.lock();
    }
}

void VolumeManager::CompleteCompression(const CompressionGroup& group, std::vector<PackEntry>& entries,
                                        ErrorCode result) {
    std::unique_lock<std::mutex> lock(state_mutex_);
    uint64_t charge = 0;
    if (result == ErrorCode::TEMP_QUOTA_EXCEEDED)
        for (const auto& entry : entries) charge += entry.cost;
    bool wake_packer = false;
    for (size_t i = 0; i < group.count; ++i) {
        auto& raw = *group.items[i];
        const uint64_t inode = raw.metadata.inode_id;
        auto ret = result;
        if (raw.batch) {
            if (ret == ErrorCode::SUCCESS) *raw.staged = std::move(entries[i]);
            else if (raw.batch->result == ErrorCode::SUCCESS) raw.batch->result = ret;
            --raw.batch->remaining;
        } else {
            if (ret == ErrorCode::SUCCESS) {
                ret = CommitStagedLocked(entries[i]);
                if (ret != ErrorCode::SUCCESS) {
                    lock.unlock();
                    ReleaseOrdinary(entries[i], false);
                    lock.lock();
                } else {
                    wake_packer = true;
                }
            }
            if (ret != ErrorCode::SUCCESS) {
                raw.error = ret;
                if (ret == ErrorCode::TEMP_QUOTA_EXCEEDED) {
                    ++quota_waiters_;
                    raw.quota_needed = charge;
                    wake_packer = true;
                } else {
                    FailAdmissionLocked(inode, raw.admission, ret);
                }
                continue;
            }
        }
        raw_cache_size_ -= raw.data.size();
        raw_pending_files_.erase(inode);
    }
    ReleaseProcessingLocked(group.memory);
    --compression_jobs_;
    budget_cv_.notify_all();
    if (wake_packer) NotifyPacker();
}

ErrorCode VolumeManager::AddFileToCollect(const std::string& path, uint64_t inode,
                                           const std::string& global_metadata) try {
    std::vector<CollectFileInfo> files;
    files.push_back({path, inode, global_metadata});
    return AddFilesToCollect(std::move(files));
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode VolumeManager::AddFilesToCollect(const std::vector<std::string>& paths,
                                            const std::vector<uint64_t>& inodes) try {
    if (paths.size() != inodes.size()) return ErrorCode::INVALID_PARAMETER;
    std::vector<CollectFileInfo> files;
    files.reserve(paths.size());
    for (size_t i = 0; i < paths.size(); ++i) files.push_back({paths[i], inodes[i]});
    return AddFilesToCollect(std::move(files));
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode VolumeManager::PrepareCollectMetadata(FileMetadata& m, uint64_t inode, uint64_t size,
                                                std::string global_metadata, uint64_t volume_size) {
    m.inode_id = inode;
    m.file_size = m.total_file_size = size;
    m.slice_end = size ? 1 : 0;
    m.global_metadata = std::move(global_metadata);
    m.is_compressed = true;
    if (!FitsBudget(std::min<uint64_t>(volume_size, UINT32_MAX), VOLUME_METADATA_SIZE, RecordBytes(m)))
        return ErrorCode::VOLUME_FULL;
    return ErrorCode::SUCCESS;
}

bool VolumeManager::NeedsSlicesLocked(const FileMetadata& metadata) const {
    const uint64_t threshold = std::min(slices_.threshold_bytes, max_raw_cache_size_);
    if (metadata.file_size > threshold || metadata.file_size > SIZE_MAX) return true;
    const uint64_t bound = metadata.file_size ? ZSTD_compressBound(metadata.file_size) : 0;
    return (metadata.file_size && bound < metadata.file_size) ||
           !FitsBudget(processing_limit_, metadata.file_size, bound) ||
           !FitsBudget(volume_size_, AddBytes(VOLUME_METADATA_SIZE, RecordBytes(metadata)), bound);
}

bool VolumeManager::InodeBusyLocked(uint64_t inode) const {
    return admissions_.count(inode) || collecting_inode_ids_.count(inode) || pending_inode_ids_.count(inode);
}

bool VolumeManager::CanReserveRawLocked(uint64_t bytes) {
    if (FitsBudget(max_raw_cache_size_, raw_cache_size_, raw_reading_bytes_) &&
        bytes <= max_raw_cache_size_ - raw_cache_size_ - raw_reading_bytes_) return true;
    if (!small_ready_.empty() && !expedite_small_) {
        expedite_small_ = true;
        budget_cv_.notify_all();
    }
    return false;
}

// 硬错误需要由 ForceSeal 重试。暂存盘压力能通过组卷或已有空间解决时继续等待。
ErrorCode VolumeManager::CacheWaitErrorLocked() const {
    for (const auto& kv : raw_pending_files_) {
        const auto& raw = kv.second;
        if (raw.error == ErrorCode::SUCCESS) continue;
        if (raw.error != ErrorCode::TEMP_QUOTA_EXCEEDED) return raw.error;
        if (pack_active_ || FitsBudget(temp_budget_, TempBytes(), raw.quota_needed)) continue;
        if (last_pack_failure_ != ErrorCode::SUCCESS) return last_pack_failure_;
        if (!HasPoolThroughLocked(SealLimitLocked())) return raw.error;
    }
    return ErrorCode::SUCCESS;
}

void VolumeManager::CacheRawLocked(FileMetadata& metadata, std::vector<uint8_t>& data,
                                   uint64_t admission, StagingBatch* batch, PackEntry* staged) {
    const auto inode = metadata.inode_id;
    auto& raw = raw_pending_files_[inode];
    raw.metadata = std::move(metadata);
    raw.data = std::move(data);
    raw.admission = admission;
    raw.batch = batch;
    raw.staged = staged;
    try {
        if (!batch) pending_inode_ids_.insert(inode);
        QueueRawLocked(raw);
    } catch (...) {
        if (!batch) pending_inode_ids_.erase(inode);
        metadata = std::move(raw.metadata);
        data = std::move(raw.data);
        raw_pending_files_.erase(inode);
        throw;
    }
    if (batch) ++batch->remaining;
    raw_cache_size_ += raw.data.size();
    if (!small_ready_.empty() && raw_cache_size_ + raw_reading_bytes_ >= max_raw_cache_size_)
        expedite_small_ = true;
}

struct CollectHandle::State {
    explicit State(VolumeManager& manager) : owner(manager) {}
    VolumeManager& owner;
    RawEntry raw;
    ReceiveRanges received;
};

CollectHandle::~CollectHandle() {
    if (auto state = state_.lock()) state->owner.AbortCollect(*this);
}

CollectHandle& CollectHandle::operator=(CollectHandle&& other) noexcept {
    if (this != &other) {
        if (auto state = state_.lock()) state->owner.AbortCollect(*this);
        state_ = std::move(other.state_);
    }
    return *this;
}

ErrorCode CollectHandle::Write(uint64_t offset, std::string_view bytes) {
    auto state = state_.lock();
    if (!state) return ErrorCode::INVALID_PARAMETER;
    const uint64_t size = state->raw.metadata.file_size;
    return state->received.Write(state->raw.data, size, offset, bytes);
}

ErrorCode VolumeManager::BeginCollect(uint64_t inode, uint64_t size,
                                      const std::string& global_metadata, CollectHandle& handle) try {
    if (!inode || !handle.state_.expired()) return ErrorCode::INVALID_PARAMETER;
    auto state = std::make_shared<CollectHandle::State>(*this);
    auto& raw = state->raw;
    const auto ret = PrepareCollectMetadata(raw.metadata, inode, size, global_metadata, volume_size_);
    if (ret != ErrorCode::SUCCESS) return ret;
    auto admission = std::make_shared<Admission>();
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (temp_dir_.empty()) return ErrorCode::INVALID_PATH;
        if (InodeBusyLocked(inode) || last_admission_ == UINT64_MAX) return ErrorCode::INVALID_PARAMETER;
        if (size > raw.data.max_size() || NeedsSlicesLocked(raw.metadata))
            return ErrorCode::SLICE_REQUIRED;
        if (!CanReserveRawLocked(size))
            return ErrorCode::RAW_CACHE_FULL;

        admissions_.emplace(inode, admission);
        raw.admission = admission->id = ++last_admission_;
        admission->receiving = state;
        raw_reading_bytes_ += size;
    }
    // 先占额度再分配，分配和网络拷贝均不持有管理器的状态锁。
    try {
        raw.data.reserve(size);
    } catch (const std::bad_alloc&) {
        std::lock_guard<std::mutex> lock(state_mutex_);
        raw_reading_bytes_ -= size;
        FinishInputLocked(inode, raw.admission, ErrorCode::OUT_OF_MEMORY, false);
        return ErrorCode::OUT_OF_MEMORY;
    }
    handle.state_ = state;
    return ErrorCode::SUCCESS;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode VolumeManager::FinishCollect(CollectHandle& handle) try {
    auto state = handle.state_.lock();
    if (!state || &state->owner != this || state->received.prefix != state->raw.metadata.file_size)
        return ErrorCode::INVALID_PARAMETER;
    auto& raw = state->raw;
    const auto inode = raw.metadata.inode_id, size = raw.metadata.file_size;
    std::lock_guard<std::mutex> lock(state_mutex_);
    raw_reading_bytes_ -= size;
    try {
        CacheRawLocked(raw.metadata, raw.data, raw.admission);
    } catch (...) {
        raw_reading_bytes_ += size;
        throw;
    }
    admissions_.at(inode)->receiving.reset();
    FinishInputLocked(inode, raw.admission, ErrorCode::SUCCESS, false);
    handle.state_.reset();
    return ErrorCode::SUCCESS;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode VolumeManager::AbortCollect(CollectHandle& handle) {
    auto state = handle.state_.lock();
    if (!state || &state->owner != this) return ErrorCode::INVALID_PARAMETER;
    std::vector<uint8_t>().swap(state->raw.data);
    const auto& raw = state->raw;
    const auto inode = raw.metadata.inode_id;
    std::lock_guard<std::mutex> lock(state_mutex_);
    raw_reading_bytes_ -= raw.metadata.file_size;
    admissions_.at(inode)->receiving.reset();
    FinishInputLocked(inode, raw.admission, ErrorCode::READ_FAILED, false);
    handle.state_.reset();
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::AddFilesToCollect(std::vector<CollectFileInfo> files) try {
    std::string input_dir;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (input_file_dir_.empty() || temp_dir_.empty()) return ErrorCode::INVALID_PATH;
        input_dir = input_file_dir_;
    }
    std::unordered_set<uint64_t> unique;
    std::vector<CollectJob> jobs(files.size());
    for (size_t i = 0; i < files.size(); ++i) {
        auto& input = files[i];
        if (!input.inode_id || !unique.insert(input.inode_id).second) return ErrorCode::INVALID_PARAMETER;
        if (input.file_path.empty() || input.file_path.find('\0') != std::string::npos)
            return ErrorCode::INVALID_PATH;
        auto& job = jobs[i];
        job.path = input_dir + input.file_path;
        struct stat st{};
        if (stat(job.path.c_str(), &st) != 0)
            return errno == ENOENT ? ErrorCode::FILE_NOT_FOUND : ErrorCode::IO_ERROR;
        if (!S_ISREG(st.st_mode) || st.st_size < 0) return ErrorCode::INVALID_PATH;
        auto& m = job.metadata;
        const auto ret = PrepareCollectMetadata(m, input.inode_id, static_cast<uint64_t>(st.st_size),
                                                std::move(input.global_metadata), volume_size_);
        if (ret != ErrorCode::SUCCESS) return ret;
        job.admission = std::make_shared<Admission>();
        bool sliced;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            sliced = NeedsSlicesLocked(m);
        }
        if (sliced) {
            job.sliced = std::make_shared<SlicedFile>();
            job.sliced->path = job.path;
            job.sliced->metadata = m;
            job.sliced->source_mtime = st.st_mtim;
        }
    }
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (auto& job : jobs) {
            const auto inode = job.metadata.inode_id;
            auto existing = sliced_files_.find(inode);
            if (existing != sliced_files_.end() && job.sliced && !existing->second->running &&
                !existing->second->network_version &&
                existing->second->path == job.path && existing->second->metadata.file_size == job.metadata.file_size &&
                existing->second->MatchesSource(job.sliced->source_mtime) &&
                existing->second->metadata.global_metadata == job.metadata.global_metadata) {
                job.sliced = existing->second;
                job.admission = admissions_.at(inode);
            } else if (InodeBusyLocked(inode))
                return ErrorCode::INVALID_PARAMETER;
        }
        if (jobs.size() > UINT64_MAX - last_admission_) return ErrorCode::INVALID_PARAMETER;
        const auto before = last_admission_;
        try {
            for (auto& job : jobs) {
                if (job.admission->id) continue; // 已受理的中断切片沿用原序号
                job.admission->id = ++last_admission_;
                admissions_.emplace(job.metadata.inode_id, job.admission);
                if (job.sliced) {
                    job.sliced->admission = job.admission->id;
                    sliced_files_.emplace(job.metadata.inode_id, job.sliced);
                }
            }
        } catch (...) {
            for (const auto& job : jobs) if (job.admission->id > before) {
                admissions_.erase(job.metadata.inode_id);
                sliced_files_.erase(job.metadata.inode_id);
            }
            throw;
        }
        for (auto& job : jobs) if (job.sliced) job.sliced->running = true;
    }
    // 同批次内先恢复旧序号，避免后受理文件等待封卷时挡住它需要的旧任务。
    std::sort(jobs.begin(), jobs.end(), [](const auto& a, const auto& b) {
        return a.admission->id < b.admission->id;
    });
    size_t begin = 0;
    ErrorCode ret = ErrorCode::SUCCESS;
    while (begin < jobs.size() && ret == ErrorCode::SUCCESS) {
        if (jobs[begin].sliced) {
            ret = ProcessSliced(jobs[begin++].sliced);
            continue;
        }
        size_t end = begin + 1;
        while (end < jobs.size() && !jobs[end].sliced) ++end;
        try {
            ret = CollectOrdinary(jobs, begin, end);
        } catch (const std::bad_alloc&) {
            ret = ErrorCode::OUT_OF_MEMORY;
        } catch (...) {
            ret = ErrorCode::IO_ERROR;
        }
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (; begin < end; ++begin) {
            const auto& job = jobs[begin];
            const bool published = pending_inode_ids_.count(job.metadata.inode_id) || job.admission->final_acked;
            FinishInputLocked(job.metadata.inode_id, job.admission->id, published ? ErrorCode::SUCCESS : ret, false);
        }
    }
    if (ret != ErrorCode::SUCCESS) {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (; begin < jobs.size(); ++begin) {
            const auto& job = jobs[begin];
            bool retryable = job.sliced && (job.sliced->queued_front || !job.sliced->front_ids.empty());
            if (job.sliced) {
                job.sliced->running = false;
                if (!retryable) sliced_files_.erase(job.metadata.inode_id);
            }
            FinishInputLocked(job.metadata.inode_id, job.admission->id, ret, retryable);
        }
    }
    return ret;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode VolumeManager::ReadOrdinary(std::vector<CollectJob>& jobs, size_t begin, size_t end,
                                     bool& stage_groups) {
    for (size_t pos = begin; pos < end;) {
        std::unique_lock<std::mutex> lock(state_mutex_);
        const auto limit = max_raw_cache_size_;
        uint64_t bytes = 0;
        size_t stop = pos;
        while (stop < end && FitsBudget(limit, bytes, jobs[stop].metadata.file_size)) {
            bytes += jobs[stop++].metadata.file_size;
        }
        // 整段放不下时逐组压缩，最后一组也随之前的暂存条目一起提交。
        stage_groups = pos != begin || stop != end;
        // 受理后缩容时，超过新上限的单个文件独占读取额度并即时压缩。
        if (stop == pos) {
            bytes = limit;
            ++stop;
        }

        // 先腾出空间，再派发读取。并发调用共享额度，工作线程不持有额度等待其他任务。
        if (!CanReserveRawLocked(bytes)) {
            const auto error = CacheWaitErrorLocked();
            if (error != ErrorCode::SUCCESS) return error;
            budget_cv_.wait(lock);
            continue;
        }
        raw_reading_bytes_ += bytes;
        lock.unlock();
        auto ret = RunProcessingTasks(stop - pos, [&](size_t i) {
            return jobs[pos + i].metadata.file_size;
        }, [&](size_t i) {
            auto& job = jobs[pos + i];
            return AsyncReadAll(job.path, job.raw, job.metadata.file_size);
        });
        if (ret != ErrorCode::SUCCESS) {
            for (size_t i = pos; i < stop; ++i) std::vector<uint8_t>().swap(jobs[i].raw);
        }
        lock.lock();
        raw_reading_bytes_ -= bytes;
        budget_cv_.notify_all();
        if (ret != ErrorCode::SUCCESS) return ret;
        StagingBatch batch;
        try {
            for (size_t i = pos; i < stop; ++i) {
                auto& job = jobs[i];
                CacheRawLocked(job.metadata, job.raw, job.admission->id,
                               stage_groups ? &batch : nullptr, stage_groups ? &job.staged : nullptr);
            }
        } catch (...) {
            budget_cv_.wait(lock, [&] { return !batch.remaining; });
            throw;
        }
        if (stage_groups) {
            // 本批暂存目标由 jobs 持有，必须收齐本组任务才可复用额度或回滚。
            if (!small_ready_.empty()) expedite_small_ = true;
            budget_cv_.wait(lock, [&] { return !batch.remaining; });
            if (batch.result != ErrorCode::SUCCESS) return batch.result;
        }
        pos = stop;
    }
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::CollectOrdinary(std::vector<CollectJob>& jobs, size_t begin, size_t end) {
    // 超限时各组只保留 staging，整段读完前不让后台打包线程看到其中任何一组。
    bool stage_groups = false;
    ErrorCode ret;
    try {
        ret = ReadOrdinary(jobs, begin, end, stage_groups);
    } catch (const std::bad_alloc&) {
        ret = ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        ret = ErrorCode::IO_ERROR;
    }
    if (ret == ErrorCode::SUCCESS && stage_groups) {
        std::lock_guard<std::mutex> lock(state_mutex_);
        size_t i = begin;
        for (; i < end; ++i) {
            ret = CommitStagedLocked(jobs[i].staged);
            if (ret != ErrorCode::SUCCESS) break;
        }
        if (ret != ErrorCode::SUCCESS) {
            while (i > begin) {
                auto& job = jobs[--i];
                job.staged = std::move(pack_pool_.extract(job.metadata.inode_id).mapped());
                pending_inode_ids_.erase(job.metadata.inode_id);
                pool_bytes_ -= job.staged.cost;
                staging_bytes_ += job.staged.cost;
                ++pending_ordinary_stages_;
            }
        }
    }
    if (ret != ErrorCode::SUCCESS) {
        for (size_t i = begin; i < end; ++i) {
            auto& e = jobs[i].staged;
            if (e.cost) ReleaseOrdinary(e, false);
        }
        return ret;
    }
    NotifyPacker();
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::PackVolume(std::string& output_path) {
    // 旧接口语义：手动封装；卷路径经回调上报
    output_path.clear();
    return ForceSealInternal(PackTrigger::Manual);
}

ErrorCode VolumeManager::MountVolume(const std::string& volume_path) {
    // 检查文件是否存在
    if (!FileExists(volume_path)) {
        return ErrorCode::FILE_NOT_FOUND;
    }

    // 打开文件
    std::ifstream file(volume_path, std::ios::binary);
    if (!file.is_open()) {
        return ErrorCode::IO_ERROR;
    }

    // 读取卷镜像头
    std::vector<uint8_t> header_data(VOLUME_METADATA_SIZE);
    file.read(reinterpret_cast<char*>(header_data.data()), VOLUME_METADATA_SIZE);

    if (!file.good()) {
        file.close();
        return ErrorCode::INVALID_VOLUME_FORMAT;
    }

    // 反序列化卷镜像元数据
    VolumeMetadata volume_meta;
    ErrorCode ret = Serializer::DeserializeVolumeMetadata(header_data, volume_meta);
    if (ret != ErrorCode::SUCCESS) {
        file.close();
        return ErrorCode::INVALID_VOLUME_FORMAT;
    }

    // 验证卷镜像格式
    if (!Serializer::ValidateVolumeMetadata(volume_meta)) {
        file.close();
        return ErrorCode::INVALID_VOLUME_FORMAT;
    }
    file.seekg(0, std::ios::end);
    const uint64_t actual_size = static_cast<uint64_t>(file.tellg());
    if (volume_meta.user_data_offset > actual_size ||
        volume_meta.user_data_size > actual_size - volume_meta.user_data_offset) {
        return ErrorCode::INVALID_VOLUME_FORMAT;
    }

    // 读取文件元数据区
    file.seekg(volume_meta.metadata_offset);
    uint64_t cursor = volume_meta.metadata_offset;
    const uint64_t end = cursor + volume_meta.metadata_size;
    std::vector<FileIndex> parsed_files;
    std::unordered_set<uint64_t> inodes;
    for (uint32_t i = 0; i < volume_meta.file_count; ++i) {
        FileIndex index;
        if (Serializer::ReadFileIndex(file, cursor, end, index) != ErrorCode::SUCCESS ||
            !ValidSliceRecord(index, volume_meta) || !inodes.insert(index.inode_id).second)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        parsed_files.push_back(std::move(index));
    }
    if (cursor != end) return ErrorCode::INVALID_VOLUME_FORMAT;

    file.close();

    // 添加到已挂载卷镜像列表
    {
        std::lock_guard<std::mutex> mount(mount_mutex_);
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (mounted_volumes_.count(volume_meta.volume_id) || writing_ids_.count(volume_meta.volume_id)) {
            return ErrorCode::INVALID_VOLUME_ID;
        }
        for (auto& file_meta : parsed_files) {
            file_metadata_cache_[{file_meta.volume_id, file_meta.inode_id}] = std::move(file_meta);
        }
        mounted_volumes_[volume_meta.volume_id] = volume_meta;
        mounted_volume_paths_[volume_meta.volume_id] = volume_path;
    }

    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::UnmountVolume(uint64_t volume_id) {
    std::lock_guard<std::mutex> mount(mount_mutex_);
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (delivery_ && delivery_->report.volume_id == volume_id) return ErrorCode::INVALID_PARAMETER;
    return UnmountVolumeLocked(volume_id);
}

ErrorCode VolumeManager::UnmountVolumeLocked(uint64_t volume_id) {
    // 查找卷镜像
    auto it = mounted_volumes_.find(volume_id);
    if (it == mounted_volumes_.end()) {
        return ErrorCode::VOLUME_NOT_FOUND;
    }

    // 移除属于该卷的文件元数据索引
    for (auto cache_it = file_metadata_cache_.begin();
         cache_it != file_metadata_cache_.end(); ) {
        if (cache_it->second.volume_id == volume_id) {
            cache_it = file_metadata_cache_.erase(cache_it);
        } else {
            ++cache_it;
        }
    }

    // 从已挂载列表中移除
    mounted_volumes_.erase(it);
    mounted_volume_paths_.erase(volume_id);

    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::GetFileMetadata(uint64_t volume_id, uint64_t inode_id,
                                         FileMetadata& metadata) const try {
    FileIndex index;
    std::string path;
    std::unique_lock<std::mutex> mount(mount_mutex_);
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        auto it = file_metadata_cache_.find({volume_id, inode_id});
        if (it == file_metadata_cache_.end()) return ErrorCode::INODE_NOT_FOUND;
        index = it->second;
        if (index.global_size) path = mounted_volume_paths_.at(volume_id);
    }
    FileMetadata result;
    static_cast<FileRecord&>(result) = std::move(index);
    if (index.global_size) {
        std::ifstream file(path, std::ios::binary);
        mount.unlock(); // 已打开的镜像可在卸载后继续读取，不占用状态锁。
        if (!file.seekg(index.global_offset)) return ErrorCode::IO_ERROR;
        result.global_metadata.resize(index.global_size);
        if (!file.read(result.global_metadata.data(), index.global_size)) return ErrorCode::IO_ERROR;
    }
    metadata = std::move(result);
    return ErrorCode::SUCCESS;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode VolumeManager::ReadAllInodesAndDirectories(uint64_t volume_id,
                                                        std::string& output_path) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (temp_dir_.empty()) return ErrorCode::INVALID_PATH;
    // 查找卷镜像
    auto volume_it = mounted_volumes_.find(volume_id);
    if (volume_it == mounted_volumes_.end()) {
        return ErrorCode::VOLUME_NOT_FOUND;
    }

    const VolumeMetadata& volume_meta = volume_it->second;

    // 生成输出文件路径
    output_path = temp_dir_ + "inodes_" + std::to_string(volume_id) + ".txt";

    // 打开输出文件
    // 写入卷镜像信息
    std::ofstream file(output_path);
    if (!file.is_open()) {
        return ErrorCode::IO_ERROR;
    }

    file << "卷镜像ID: " << volume_meta.volume_id << "\n";
    file << "文件数量: " << volume_meta.file_count << "\n";
    file << "卷镜像大小: " << volume_meta.volume_size << " 字节\n\n";

    // 写入所有文件元数据
    file << "文件列表:\n";
    file << "========================================\n";

    for (const auto& pair : file_metadata_cache_) {
        const FileIndex& file_meta = pair.second;

        // 只输出属于该卷镜像的文件
        if (file_meta.volume_id == volume_id) {
            file << "Inode ID: " << file_meta.inode_id << "\n";
            file << "全局元数据大小: " << file_meta.global_size << " 字节\n";
            file << "原始文件大小: " << file_meta.file_size << " 字节\n";
            file << "完整文件大小: " << file_meta.total_file_size << " 字节\n";
            file << "slice 范围: [" << file_meta.slice_start << ", " << file_meta.slice_end << ")\n";
            file << "卷表:";
            for (uint64_t id : file_meta.volume_table) file << " " << id;
            file << "\n";
            if (file_meta.is_compressed) {
                file << "压缩文件大小: " << file_meta.compressed_size << " 字节\n";
                double ratio = file_meta.file_size == 0 ? 0.0 :
                    100.0 * file_meta.compressed_size / file_meta.file_size;
                file << "压缩比: " << ratio << "%\n";
            }
            file << "是否为目录: " << (file_meta.is_directory ? "是" : "否") << "\n";
            file << "卷镜像内偏移: " << file_meta.offset_in_volume << "\n";
            file << "----------------------------------------\n";
        }
    }

    file.close();

    return ErrorCode::SUCCESS;
}

} // namespace volumemanager
