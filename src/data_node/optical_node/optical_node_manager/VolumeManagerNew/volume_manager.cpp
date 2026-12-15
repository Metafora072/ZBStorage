#include "volume_manager.h"
#include "pack_selector.h"
#include "serializer.h"
#include "compression_utils.h"
#include <sys/stat.h>
#include <unistd.h>
#include <fstream>
#include <future>
#include <random>
#include <chrono>
#include <cstring>
#include <iostream>
#include <algorithm>
#include <limits>
#include <stdexcept>
#include <zstd.h>

namespace volumemanager {

// 工具函数声明
uint64_t GenerateUniqueId();
bool FileExists(const std::string& path);
uint64_t GetFileSize(const std::string& path);
uint64_t GetFreeBytes(const std::string& path);
bool IsDirectory(const std::string& path);
std::string GetFileName(const std::string& path);
uint32_t GetFileMode(const std::string& path);
time_t GetFileLastModified(const std::string& path);
ErrorCode CreateDirectories(const std::string& path);

namespace {
uint64_t AddBytes(uint64_t a, uint64_t b) {
    return b > UINT64_MAX - a ? UINT64_MAX : a + b;
}

uint64_t RecordBytes(const FileMetadata& metadata) {
    uint32_t size;
    if (metadata.volume_table.size() > MAX_VOLUMES_PER_FILE ||
        SliceRecordMetadataSize(metadata.file_name.size(), metadata.compressed_file_name.size(),
                                metadata.volume_table.size(), size) != ErrorCode::SUCCESS)
        return UINT64_MAX;
    return size;
}

bool FitsBudget(uint64_t budget, uint64_t used, uint64_t extra) {
    return used <= budget && extra <= budget - used;
}

bool ValidSliceRecord(const FileMetadata& m, const VolumeMetadata& volume) {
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

template<typename Task>
ErrorCode RunFileTasks(ThreadPool& pool, size_t count, Task task) {
    std::vector<std::future<ErrorCode>> futures;
    ErrorCode result = ErrorCode::SUCCESS;
    try {
        futures.reserve(count);
        for (size_t i = 0; i < count; ++i) futures.push_back(pool.Enqueue(task, i));
    } catch (const std::bad_alloc&) {
        result = ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        result = ErrorCode::IO_ERROR;
    }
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

VolumeManager::VolumeManager(uint64_t volume_size, uint64_t pack_factor, SliceOptions slices)
    : base_path_("./")
    , temp_dir_("/tmp/volume_manager/")
    , raw_cache_size_(0)
    , volume_size_(volume_size)
    , pack_factor_(pack_factor == 0 ? 3 : pack_factor)
    , slices_(slices)
    , max_raw_cache_size_(256 * 1024 * 1024)
    , cache_enabled_(true) {

    temp_budget_ = volume_size_ > UINT64_MAX / pack_factor_ ? UINT64_MAX : volume_size_ * pack_factor_;

    // 默认帧长在小容量卷上按二分缩小，给卷头、文件名及卷表留空间。
    if (slices_.slice_bytes == (64ULL << 20)) {
        const uint64_t overhead = VOLUME_METADATA_SIZE + FILE_METADATA_FIXED_SIZE +
            3 * sizeof(uint32_t) + MAX_VOLUMES_PER_FILE * sizeof(uint64_t);
        const uint64_t payload = volume_size_ - std::min(overhead, volume_size_ / 2);
        while (slices_.slice_bytes > 1 && ZSTD_compressBound(slices_.slice_bytes) > payload)
            slices_.slice_bytes /= 2;
    }
    if (!slices_.window) slices_.window = thread_pool_.Size() / 2;
    slices_.window = std::clamp<size_t>(slices_.window, 1, 4);
    if (!slices_.flight_bytes && slices_.slice_bytes <= SIZE_MAX) {
        const uint64_t bound = ZSTD_compressBound(slices_.slice_bytes);
        slices_.flight_bytes = std::min(volume_size_, bound > UINT64_MAX / slices_.window
            ? UINT64_MAX : bound * slices_.window);
    }

    // 初始化临时目录
    InitializeTempDir();
}

VolumeManager::~VolumeManager() {
    {
        std::lock_guard<std::mutex> lock(packer_mutex_);
        packer_stop_ = true;
    }
    packer_cv_.notify_all();
    if (packer_thread_.joinable()) {
        packer_thread_.join();
    }

    // 卸载所有卷镜像
    for (auto& volume_pair : mounted_volumes_) {
        // 清理相关的中间文件
        (void)volume_pair;
    }
    mounted_volumes_.clear();
    file_metadata_cache_.clear();
    mounted_volume_paths_.clear();
    read_cache_.Clear();
}

void VolumeManager::SetPackReporter(IPackReporter* reporter) {
    pack_reporter_.store(reporter);
}

uint64_t VolumeManager::CostOf(const FileMetadata& metadata) const {
    return AddBytes(RecordBytes(metadata), metadata.compressed_size);
}

uint64_t VolumeManager::TempBytes() const {
    uint64_t managed = pool_bytes_ + inflight_bytes_ + image_bytes_ + reserved_image_ +
                       staging_bytes_ + residual_bytes_ + candidate_bytes_ + flight_reserved_;
    return AddBytes(managed, read_cache_.GetStats().volume_bytes);
}

uint64_t VolumeManager::HighWater() const {
    const uint64_t other = TempBytes() - pool_bytes_;
    const uint64_t headroom = reserved_image_ ? 0 : volume_size_;
    return FitsBudget(temp_budget_, other, headroom) ? temp_budget_ - other - headroom : 0;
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
    // 首次使用时才启动后台线程，保证 base_path_ / temp_dir_ 已完成配置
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
    return inflight_.size();
}

uint64_t VolumeManager::GetReservedImageBytes() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return reserved_image_;
}

void VolumeManager::SetReadCacheCapacity(uint64_t raw_bytes,
                                         uint64_t compressed_bytes,
                                         uint64_t volume_bytes) {
    std::lock_guard<std::mutex> mount(mount_mutex_);
    read_cache_.SetCapacity(raw_bytes, compressed_bytes, volume_bytes);
}

void VolumeManager::ClearReadCache() {
    std::lock_guard<std::mutex> mount(mount_mutex_);
    ++read_generation_;
    read_cache_.Clear();
}

ReadCacheStats VolumeManager::GetReadCacheStats() const {
    return read_cache_.GetStats();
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
    if (id == INVALID_VOLUME_ID || FileExists(temp_dir_ + "volume_" + std::to_string(id) + ".vimg")) {
        return ErrorCode::INVALID_VOLUME_ID;
    }
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (mounted_volumes_.count(id) || !issued_ids_.insert(id).second) {
        return ErrorCode::INVALID_VOLUME_ID;
    }
    writing_ids_.insert(id);
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::ReserveImageLocked() {
    const uint64_t used = TempBytes();
    if (!FitsBudget(temp_budget_, used, volume_size_)) {
        return ErrorCode::TEMP_QUOTA_EXCEEDED;
    }
    reserved_image_ = volume_size_;
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::SelectAndBind(PackTrigger trigger) {
    BoundWrite write{INVALID_VOLUME_ID, trigger, pack_reporter_.load(), {}};
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (pack_pool_.empty()) return ErrorCode::SUCCESS;
        std::vector<Candidate> candidates;
        candidates.reserve(pack_pool_.size());
        for (const auto& kv : pack_pool_) {
            const PackEntry& entry = kv.second;
            if (entry.admission > SealLimitLocked()) continue;
            candidates.push_back({kv.first, entry.cost, entry.cost - entry.metadata.compressed_size,
                                  entry.first_round, entry.seq});
        }
        if (candidates.empty()) return ErrorCode::SUCCESS;
        const Batch selected = SelectBatch(candidates, volume_size_, VOLUME_METADATA_SIZE, 2);
        if (selected.ids.empty()) return ErrorCode::VOLUME_FULL;
        // 尾部可能含多个帧路径，在改变池及额度前完成批次副本的分配。
        write.entries.reserve(selected.ids.size());
        for (uint64_t inode : selected.ids) write.entries.push_back(pack_pool_.at(inode));
        inflight_.reserve(inflight_.size() + selected.ids.size());
        writes_.push_back(std::move(write));
        const ErrorCode ret = ReserveImageLocked();
        if (ret != ErrorCode::SUCCESS) {
            for (const auto& e : writes_.back().entries) FailAdmissionLocked(e.metadata.inode_id, e.admission, ret);
            writes_.pop_back();
            return ret;
        }
        for (uint64_t inode : selected.ids) {
            auto node = pack_pool_.extract(inode);
            pool_bytes_ -= node.mapped().cost;
            inflight_bytes_ += node.mapped().cost;
            inflight_.insert(std::move(node));
        }
    }

    auto& batch = writes_.back();
    const ErrorCode ret = BindVolumeId(batch.receiver, batch.id);
    if (ret != ErrorCode::SUCCESS) {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (const auto& entry : batch.entries) {
            FailAdmissionLocked(entry.metadata.inode_id, entry.admission, ret);
            pack_pool_.insert(inflight_.extract(entry.metadata.inode_id));
            pool_bytes_ += entry.cost;
            inflight_bytes_ -= entry.cost;
        }
        writes_.pop_back();
        reserved_image_ = 0;
        return ret;
    }
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::WriteBoundVolume() {
    BoundWrite& write = writes_.front();
    RetryResidualCleanup();
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (residual_files_.count(temp_dir_ + "volume_" + std::to_string(write.id) + ".vimg")) {
            return ErrorCode::IO_ERROR;
        }
        if (!reserved_image_) {
            const ErrorCode ret = ReserveImageLocked();
            if (ret != ErrorCode::SUCCESS) return ret;
        }
    }

    // 独占前卷在定界后入写队列。取号失败保留同一候选，绑定后重试复用 ID。
    if (!write.id) {
        const auto ret = BindVolumeId(write.receiver, write.id);
        if (ret != ErrorCode::SUCCESS) {
            std::lock_guard<std::mutex> lock(state_mutex_);
            write.id = INVALID_VOLUME_ID;
            reserved_image_ = 0;
            return ret;
        }
    }
    for (auto& entry : write.entries)
        if (!entry.metadata.volume_table.empty()) entry.metadata.volume_table.back() = write.id;

    WriteResult result = WriteVolume(write.id, write.entries);
    PackReport report{};
    report.trigger = write.trigger;
    report.result = result.code;
    report.volume_id = write.id;
    report.file_count = static_cast<uint32_t>(write.entries.size());
    for (const auto& entry : write.entries) {
        report.inode_ids.push_back(entry.metadata.inode_id);
        report.admission_ids.push_back(entry.admission);
    }

    if (result.code != ErrorCode::SUCCESS) {
        const auto remaining = result.image_created
            ? RemoveOrMeasure(result.image_path, result.image_size) : std::nullopt;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            RecordResidualLocked(result.image_path, remaining, *std::min_element(
                report.admission_ids.begin(), report.admission_ids.end()));
            reserved_image_ = 0; // 原批、绑定 ID 和 staging 留作重试
        }
        if (write.receiver) {
            for (const auto& entry : write.entries) {
                report.fragments.push_back(entry.metadata);
                report.fragments.back().volume_id = write.id;
            }
            // 写卷失败通知不会转换为交接确认。
            (void)NotifyReceiver(*write.receiver, report);
        }
        return result.code;
    }

    report.volume_path = result.image_path;
    report.user_data_size = result.user_data_size;
    report.fragments = std::move(result.files);
    for (const auto& entry : write.entries) {
        auto discard = [&](const std::string& path, uint64_t size) {
            const auto remaining = RemoveOrMeasure(path, size);
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (write.trigger == PackTrigger::AutoOverflow) staging_bytes_ -= size;
            else inflight_bytes_ -= size;
            RecordResidualLocked(path, remaining, entry.admission);
        };
        if (!entry.staging_path.empty()) discard(entry.staging_path, entry.metadata.compressed_size);
        for (const auto& frame : entry.frames) discard(frame.path, frame.compressed_bytes);
        std::lock_guard<std::mutex> lock(state_mutex_);
        const auto record_bytes = entry.cost - entry.metadata.compressed_size;
        if (write.trigger == PackTrigger::AutoOverflow) staging_bytes_ -= record_bytes;
        else {
            inflight_.erase(entry.metadata.inode_id);
            inflight_bytes_ -= record_bytes;
        }
    }
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (size_t i = 0; i < report.fragments.size(); ++i) {
            const auto& meta = report.fragments[i];
            file_metadata_cache_[{write.id, meta.inode_id}] = meta;
            if (!write.receiver) CompleteRecordLocked(meta, report.admission_ids[i]);
        }
        reserved_image_ = 0;
        image_bytes_ += result.image_size;
        accounted_volume_ids_.insert(write.id);
        mounted_volumes_[write.id] = result.volume;
        mounted_volume_paths_[write.id] = result.image_path;
        writing_ids_.erase(write.id);
        if (write.receiver) delivery_ = Delivery{std::move(report), write.receiver};
        ++round_;
    }
    writes_.pop_front();
    return DeliverVolume();
}

void VolumeManager::CompleteRecordLocked(const FileMetadata& meta, uint64_t admission) {
    const auto task = admissions_.at(meta.inode_id);
    if (task->id != admission) throw std::logic_error("volume admission mismatch");
    if (meta.volume_table.empty() && meta.file_size < meta.total_file_size) {
        auto& progress = *sliced_files_.at(meta.inode_id);
        progress.front_ids.push_back(meta.volume_id);
        progress.next_slice = meta.slice_end;
        progress.queued_front = false;
    } else {
        pending_inode_ids_.erase(meta.inode_id);
        task->final_acked = true;
        if (task->input_done) admissions_.erase(meta.inode_id);
    }
    budget_cv_.notify_all();
}

ErrorCode VolumeManager::DeliverVolume() {
    if (!delivery_) return ErrorCode::SUCCESS; // 本地模式由调用者显式释放镜像
    const PackReport& report = delivery_->report;
    const ErrorCode ack = NotifyReceiver(*delivery_->receiver, report);
    if (ack != ErrorCode::SUCCESS) return ack;
    const uint64_t id = report.volume_id;
    {
        std::lock_guard<std::mutex> mount(mount_mutex_);
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            for (size_t i = 0; i < report.fragments.size(); ++i)
                CompleteRecordLocked(report.fragments[i], report.admission_ids[i]);
            delivery_.reset();
            UnmountVolumeLocked(id); // 路径已归接收方所有
        }
        read_cache_.RemoveVolume(id);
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
                const auto& r = delivery_->report;
                for (size_t i = 0; i < r.inode_ids.size(); ++i)
                    FailAdmissionLocked(r.inode_ids[i], r.admission_ids[i], ret);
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
                if (pressure && PressurePackLocked()) {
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
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            UnmountVolumeLocked(volume_id);
        }
        read_cache_.RemoveVolume(volume_id);
    }
    NotifyPacker();
    return ErrorCode::SUCCESS;
}

VolumeManager::WriteResult VolumeManager::WriteVolume(uint64_t volume_id,
                                                      const std::vector<PackEntry>& batch) {
    WriteResult result;
    result.volume_id = volume_id;

    // 元数据副本：填好 volume_id，并累计元数据区大小
    std::vector<FileMetadata> files;
    files.reserve(batch.size());
    uint64_t metadata_size = 0;
    for (const auto& entry : batch) {
        FileMetadata file_meta = entry.metadata;
        file_meta.volume_id = volume_id;
        const uint64_t frame_count = entry.staging_path.empty()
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
        files.push_back(std::move(file_meta));
    }

    const uint64_t metadata_offset = VOLUME_METADATA_SIZE;
    const uint64_t user_data_offset = metadata_offset + metadata_size;
    uint64_t user_data_size = 0;
    for (auto& file_meta : files) {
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
    volume_meta.file_count = static_cast<uint32_t>(files.size());
    volume_meta.metadata_offset = static_cast<uint32_t>(metadata_offset);
    volume_meta.metadata_size = static_cast<uint32_t>(metadata_size);
    volume_meta.directory_offset = static_cast<uint32_t>(user_data_offset);
    volume_meta.directory_size = 0;
    volume_meta.user_data_offset = user_data_offset;
    volume_meta.user_data_size = user_data_size;

    result.image_path = temp_dir_ + "volume_" + std::to_string(volume_id) + ".vimg";
    result.image_size = user_data_offset + user_data_size;
    result.user_data_size = user_data_size;

    // 卷头 + 元数据区一次性序列化、单次写入
    std::vector<uint8_t> header;
    ErrorCode ret = Serializer::SerializeVolumeMetadata(volume_meta, header);
    if (ret != ErrorCode::SUCCESS) {
        result.code = ret;
        return result;
    }

    std::vector<uint8_t> header_and_meta;
    header_and_meta.reserve(VOLUME_METADATA_SIZE + metadata_size);
    header_and_meta.insert(header_and_meta.end(), header.begin(), header.end());
    for (const auto& file_meta : files) {
        std::vector<uint8_t> serialized;
        ret = Serializer::SerializeFileMetadata(file_meta, serialized);
        if (ret != ErrorCode::SUCCESS) {
            result.code = ret;
            return result;
        }
        header_and_meta.insert(header_and_meta.end(),
                               serialized.begin(), serialized.end());
    }
    // 预算的元数据大小必须与实际序列化长度一致，否则卷内偏移会错位
    if (header_and_meta.size() != VOLUME_METADATA_SIZE + metadata_size) {
        result.code = ErrorCode::SERIALIZATION_ERROR;
        return result;
    }

    ret = WriteNewFile(result.image_path, header_and_meta, result.image_created, ErrorCode::INVALID_VOLUME_ID);
    if (ret != ErrorCode::SUCCESS) {
        result.code = ret;
        return result;
    }

    // 逐文件流式拷贝：分批提交，避免压缩任务排在整卷拷贝之后
    const size_t workers = std::max<size_t>(1, thread_pool_.Size());
    for (size_t begin = 0; begin < files.size(); begin += workers) {
        const size_t end = std::min(files.size(), begin + workers);
        const ErrorCode batch_error = RunFileTasks(thread_pool_, end - begin, [&](size_t local) {
            const size_t i = begin + local;
            const auto& file = files[i];
            const auto& entry = batch[i];
            if (!entry.staging_path.empty())
                return CopyFileAt(entry.staging_path, result.image_path, file.offset_in_volume,
                                  file.compressed_size);
            uint64_t offset = file.offset_in_volume;
            for (const auto& frame : entry.frames) {
                const auto ret = CopyFileAt(frame.path, result.image_path, offset, frame.compressed_bytes);
                if (ret != ErrorCode::SUCCESS) return ret;
                offset += frame.compressed_bytes;
            }
            return offset - file.offset_in_volume == file.compressed_size
                ? ErrorCode::SUCCESS : ErrorCode::INVALID_PARAMETER;
        });
        if (batch_error != ErrorCode::SUCCESS) {
            result.code = batch_error;
            return result;
        }
    }

    ret = SyncFile(result.image_path);
    if (ret != ErrorCode::SUCCESS) {
        result.code = ret;
        return result;
    }

    result.volume = volume_meta;
    result.files = std::move(files);
    result.code = ErrorCode::SUCCESS;
    return result;
}

ErrorCode VolumeManager::InitializeTempDir() {
    return CreateDirectories(temp_dir_);
}

ErrorCode VolumeManager::SetBasePath(const std::string& base_path) {
    if (base_path.empty()) {
        return ErrorCode::INVALID_PATH;
    }
    base_path_ = base_path;

    // 确保基础路径以/结尾
    if (base_path_.back() != '/' && base_path_.back() != '\\') {
        base_path_ += '/';
    }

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
// 缓存层 API 实现
// ========================================================================

void VolumeManager::SetMaxCacheSize(uint64_t max_size) {
    bool need_flush = false;
    {
        std::unique_lock<std::mutex> lock(state_mutex_);
        // 缩容前让已按旧上限派发的读取完成交接。
        budget_cv_.wait(lock, [&] { return max_size >= max_raw_cache_size_ || !raw_reading_bytes_; });
        max_raw_cache_size_ = max_size;
        cache_enabled_ = (max_size > 0);
        need_flush = raw_cache_size_ > max_size || (!cache_enabled_ && !raw_pending_files_.empty());
    }
    if (need_flush) {
        FlushCache();
    }
}

uint64_t VolumeManager::GetCacheSize() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return raw_cache_size_;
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
                                   uint64_t admission) {
    auto remaining = RemoveOrMeasure(path, file_size);
    std::lock_guard<std::mutex> lock(state_mutex_);
    staging_bytes_ -= charge;
    if (admission) --pending_ordinary_stages_;
    RecordResidualLocked(path, remaining, admission);
    budget_cv_.notify_all();
}

ErrorCode VolumeManager::WriteStaging(const std::string& path, const std::vector<uint8_t>& data,
                                      uint64_t charge, uint64_t admission) {
    RetryResidualCleanup();
    uint64_t headroom;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (residual_files_.count(path)) return ErrorCode::IO_ERROR;
        headroom = reserved_image_ ? 0 : volume_size_;
        if (headroom > temp_budget_ || !FitsBudget(temp_budget_ - headroom, TempBytes(), charge)) {
            return ErrorCode::TEMP_QUOTA_EXCEEDED;
        }
        staging_bytes_ += charge;
        if (admission) ++pending_ordinary_stages_;
    }

    bool created = false;
    ErrorCode ret = ErrorCode::IO_ERROR;
    if (FitsBudget(GetFreeBytes(temp_dir_), headroom, data.size())) {
        ret = WriteNewFile(path, data, created);
    }
    if (ret != ErrorCode::SUCCESS) {
        if (created) {
            DiscardStaging(path, charge, data.size(), admission);
        } else {
            std::lock_guard<std::mutex> lock(state_mutex_);
            staging_bytes_ -= charge;
            if (admission) --pending_ordinary_stages_;
            budget_cv_.notify_all();
        }
    }
    return ret;
}

ErrorCode VolumeManager::PrepareOrdinary(FileMetadata metadata, const std::vector<uint8_t>& raw,
                                         PackEntry& staged, uint64_t admission) {
    std::vector<uint8_t> compressed;
    ErrorCode ret = CompressionUtils::CompressDataZstd(raw, compressed);
    if (ret != ErrorCode::SUCCESS) return ret;
    metadata.compressed_size = compressed.size();
    const uint64_t cost = CostOf(metadata);
    if (!FitsBudget(volume_size_, VOLUME_METADATA_SIZE, cost) ||
        !FitsBudget(UINT32_MAX, VOLUME_METADATA_SIZE, RecordBytes(metadata))) {
        return ErrorCode::VOLUME_FULL;
    }
    PackEntry entry;
    entry.metadata = std::move(metadata);
    entry.cost = cost;
    entry.admission = admission;
    entry.staging_path = temp_dir_ + "temp_" + std::to_string(entry.metadata.inode_id) + ".zst";
    ret = WriteStaging(entry.staging_path, compressed, cost, admission);
    if (ret == ErrorCode::SUCCESS) staged = std::move(entry);
    return ret;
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

ErrorCode VolumeManager::FlushCache() {
    return FlushCacheThrough(UINT64_MAX, true);
}

ErrorCode VolumeManager::FlushCacheThrough(uint64_t cutoff, bool wait_for_flush) {
    struct Claim {
        const RawEntry* raw;
        uint64_t inode, admission;
        std::optional<ErrorCode> result;
    };
    std::vector<Claim> claimed;
    {
        std::unique_lock<std::mutex> lock(state_mutex_);
        if (wait_for_flush) budget_cv_.wait(lock, [&] {
            return std::none_of(raw_pending_files_.begin(), raw_pending_files_.end(),
                [&](const auto& kv) { return kv.second.admission <= cutoff && kv.second.flushing; });
        });
        claimed.reserve(raw_pending_files_.size());
        for (auto& kv : raw_pending_files_) {
            auto& raw = kv.second;
            if (raw.admission > cutoff || raw.flushing) continue;
            claimed.push_back({&raw, kv.first, raw.admission, std::nullopt});
            raw.flushing = true;
        }
    }
    if (claimed.empty()) return ErrorCode::SUCCESS;
    auto flush = [&](const Claim& claim) {
        const RawEntry& raw = *claim.raw;
        const auto inode = claim.inode, admission = claim.admission;
        PackEntry entry;
        auto ret = PrepareOrdinary(raw.metadata, raw.data, entry, admission);
        if (ret != ErrorCode::SUCCESS && ret != ErrorCode::VOLUME_FULL) return ret;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (ret == ErrorCode::VOLUME_FULL) {
                pending_inode_ids_.erase(inode);
                FinishInputLocked(inode, admission, ret, false);
            } else ret = CommitStagedLocked(entry);
            if (ret != ErrorCode::OUT_OF_MEMORY) {
                raw_cache_size_ -= raw.data.size();
                raw_pending_files_.erase(inode);
            }
        }
        if (ret == ErrorCode::OUT_OF_MEMORY)
            DiscardStaging(entry.staging_path, entry.cost, entry.metadata.compressed_size, admission);
        return ret;
    };
    const auto result = RunFileTasks(thread_pool_, claimed.size(), [&](size_t i) {
        return claimed[i].result.emplace(flush(claimed[i]));
    });
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (const auto& claim : claimed) {
            const auto inode = claim.inode, admission = claim.admission;
            const auto failure = claim.result.value_or(result);
            auto it = raw_pending_files_.find(inode);
            if (it == raw_pending_files_.end() || it->second.admission != admission) continue;
            it->second.flushing = false;
            if (failure != ErrorCode::SUCCESS && failure != ErrorCode::TEMP_QUOTA_EXCEEDED)
                FailAdmissionLocked(inode, admission, failure);
        }
    }
    NotifyPacker();
    return result;
}

ErrorCode VolumeManager::AddFileToCollect(const std::string& path, uint64_t inode) {
    return AddFilesToCollect({path}, {inode});
}

bool VolumeManager::NeedsSlices(const FileMetadata& metadata) const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    // 禁用 raw 缓存时，小文件仍走即时压缩路径。
    const uint64_t threshold = cache_enabled_
        ? std::min(slices_.threshold_bytes, max_raw_cache_size_) : slices_.threshold_bytes;
    if (metadata.file_size > threshold || metadata.file_size > SIZE_MAX) return true;
    const uint64_t bound = metadata.file_size ? ZSTD_compressBound(metadata.file_size) : 0;
    return (metadata.file_size && bound < metadata.file_size) ||
           !FitsBudget(volume_size_, AddBytes(VOLUME_METADATA_SIZE, RecordBytes(metadata)), bound);
}

ErrorCode VolumeManager::AddFilesToCollect(const std::vector<std::string>& paths,
                                          const std::vector<uint64_t>& inodes) try {
    if (paths.size() != inodes.size()) return ErrorCode::INVALID_PARAMETER;
    std::unordered_set<uint64_t> unique;
    std::vector<CollectJob> jobs(paths.size());
    for (size_t i = 0; i < paths.size(); ++i) {
        if (!inodes[i] || !unique.insert(inodes[i]).second) return ErrorCode::INVALID_PARAMETER;
        if (paths[i].empty()) return ErrorCode::INVALID_PATH;
        auto& job = jobs[i];
        job.path = base_path_ + paths[i];
        if (!FileExists(job.path)) return ErrorCode::FILE_NOT_FOUND;
        if (IsDirectory(job.path)) return ErrorCode::INVALID_PATH;
        auto& m = job.metadata;
        m.inode_id = inodes[i];
        m.file_size = m.total_file_size = GetFileSize(job.path);
        m.slice_end = m.file_size ? 1 : 0;
        m.file_name = GetFileName(paths[i]);
        m.compressed_file_name = CompressionUtils::GetCompressedFileName(m.file_name);
        m.file_mode = GetFileMode(job.path);
        m.last_modified = GetFileLastModified(job.path);
        m.is_compressed = true;
        job.admission = std::make_shared<Admission>();
        if (NeedsSlices(m)) {
            job.sliced = std::make_shared<SlicedFile>();
            job.sliced->path = job.path;
            job.sliced->metadata = m;
        }
    }
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (auto& job : jobs) {
            const auto inode = job.metadata.inode_id;
            auto existing = sliced_files_.find(inode);
            if (existing != sliced_files_.end() && job.sliced && !existing->second->running &&
                existing->second->path == job.path && existing->second->metadata.file_size == job.metadata.file_size &&
                existing->second->metadata.last_modified == job.metadata.last_modified) {
                job.sliced = existing->second;
                job.admission = admissions_.at(inode);
            } else if (admissions_.count(inode) || collecting_inode_ids_.count(inode) || pending_inode_ids_.count(inode))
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
                                     bool& cached) {
    for (size_t pos = begin; pos < end;) {
        std::unique_lock<std::mutex> lock(state_mutex_);
        const auto limit = max_raw_cache_size_;
        uint64_t bytes = 0;
        size_t stop = pos;
        while (stop < end && FitsBudget(limit, bytes, jobs[stop].metadata.file_size)) {
            bytes += jobs[stop++].metadata.file_size;
        }
        // 仅在整段能一次装入时保留原始数据，避免最后一组与之前的暂存条目分开提交。
        cached = limit && pos == begin && stop == end;
        // 关闭缓存时沿用即时压缩路径。若受理后缩容，原本符合阈值的单个
        // 文件可能已大于新上限，该文件独占读取额度并即时压缩。
        if (!limit) {
            stop = end;
        } else if (stop == pos) {
            bytes = limit;
            ++stop;
        }

        // 先腾出空间，再派发读取。并发调用共享额度，工作线程不持有额度等待其他任务。
        if (limit && !FitsBudget(limit, raw_cache_size_, bytes)) {
            lock.unlock();
            const auto ret = FlushCache();
            if (ret != ErrorCode::SUCCESS) return ret;
            continue;
        }
        if (limit && !FitsBudget(limit - raw_cache_size_, raw_reading_bytes_, bytes)) {
            budget_cv_.wait(lock);
            continue;
        }
        raw_reading_bytes_ += bytes;
        lock.unlock();
        const auto ret = RunFileTasks(thread_pool_, stop - pos, [&](size_t i) {
            auto& job = jobs[pos + i];
            if (cached) return AsyncReadAll(job.path, job.raw, job.metadata.file_size);
            std::vector<uint8_t> raw;
            auto read = AsyncReadAll(job.path, raw, job.metadata.file_size);
            if (read != ErrorCode::SUCCESS) return read;
            return PrepareOrdinary(job.metadata, raw, job.staged, job.admission->id);
        });
        if (cached && ret != ErrorCode::SUCCESS) {
            for (size_t i = pos; i < stop; ++i) std::vector<uint8_t>().swap(jobs[i].raw);
        }
        lock.lock();
        raw_reading_bytes_ -= bytes;
        budget_cv_.notify_all();
        if (ret != ErrorCode::SUCCESS) return ret;
        if (cached) {
            for (size_t i = begin; i < end; ++i) {
                auto& job = jobs[i];
                const auto inode = job.metadata.inode_id;
                auto& raw = raw_pending_files_[inode];
                try { pending_inode_ids_.insert(inode); }
                catch (...) { raw_pending_files_.erase(inode); throw; }
                raw = {std::move(job.metadata), std::move(job.raw), job.admission->id};
                raw_cache_size_ += raw.data.size();
            }
        }
        pos = stop;
    }
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::CollectOrdinary(std::vector<CollectJob>& jobs, size_t begin, size_t end) {
    // 超限时各组只保留 staging，整段读完前不让后台打包线程看到其中任何一组。
    bool cached = false;
    ErrorCode ret;
    try {
        ret = ReadOrdinary(jobs, begin, end, cached);
    } catch (const std::bad_alloc&) {
        ret = ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        ret = ErrorCode::IO_ERROR;
    }
    if (ret == ErrorCode::SUCCESS && !cached) {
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
            if (e.cost) DiscardStaging(e.staging_path, e.cost, e.metadata.compressed_size, e.admission);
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
    uint64_t remaining = volume_meta.metadata_size;
    std::vector<FileMetadata> parsed_files;
    std::unordered_set<uint64_t> inodes;
    for (uint32_t i = 0; i < volume_meta.file_count; ++i) {
        if (remaining < FILE_METADATA_FIXED_SIZE + 3 * sizeof(uint32_t))
            return ErrorCode::INVALID_VOLUME_FORMAT;
        std::vector<uint8_t> record(FILE_METADATA_FIXED_SIZE);
        if (!file.read(reinterpret_cast<char*>(record.data()), record.size()))
            return ErrorCode::INVALID_VOLUME_FORMAT;
        remaining -= record.size();
        // 文件名、压缩文件名、卷表均带字节长度，先验证再分配。
        for (unsigned field = 0; field < 3; ++field) {
            uint32_t length;
            if (remaining < sizeof(length) ||
                !file.read(reinterpret_cast<char*>(&length), sizeof(length)))
                return ErrorCode::INVALID_VOLUME_FORMAT;
            remaining -= sizeof(length);
            if (length > remaining || (field == 2 &&
                (length % sizeof(uint64_t) || length / sizeof(uint64_t) > MAX_VOLUMES_PER_FILE)))
                return ErrorCode::INVALID_VOLUME_FORMAT;
            const size_t start = record.size();
            record.resize(start + sizeof(length) + length);
            std::memcpy(record.data() + start, &length, sizeof(length));
            if (!file.read(reinterpret_cast<char*>(record.data() + start + sizeof(length)), length))
                return ErrorCode::INVALID_VOLUME_FORMAT;
            remaining -= length;
        }
        FileMetadata meta;
        if (Serializer::DeserializeFileMetadata(record, meta) != ErrorCode::SUCCESS ||
            !ValidSliceRecord(meta, volume_meta) || !inodes.insert(meta.inode_id).second)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        parsed_files.push_back(std::move(meta));
    }
    if (remaining) return ErrorCode::INVALID_VOLUME_FORMAT;

    file.close();

    // 添加到已挂载卷镜像列表
    {
        std::lock_guard<std::mutex> mount(mount_mutex_);
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (mounted_volumes_.count(volume_meta.volume_id) || writing_ids_.count(volume_meta.volume_id)) {
            return ErrorCode::INVALID_VOLUME_ID;
        }
        for (const auto& file_meta : parsed_files) {
            file_metadata_cache_[{file_meta.volume_id, file_meta.inode_id}] = file_meta;
        }
        mounted_volumes_[volume_meta.volume_id] = volume_meta;
        mounted_volume_paths_[volume_meta.volume_id] = volume_path;
    }

    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::UnmountVolume(uint64_t volume_id) {
    std::lock_guard<std::mutex> mount(mount_mutex_);
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (delivery_ && delivery_->report.volume_id == volume_id) return ErrorCode::INVALID_PARAMETER;
        const ErrorCode ret = UnmountVolumeLocked(volume_id);
        if (ret != ErrorCode::SUCCESS) return ret;
    }
    read_cache_.RemoveVolume(volume_id);
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::UnmountVolumeLocked(uint64_t volume_id) {
    // 查找卷镜像
    auto it = mounted_volumes_.find(volume_id);
    if (it == mounted_volumes_.end()) {
        return ErrorCode::VOLUME_NOT_FOUND;
    }

    // 从缓存中移除属于该卷镜像的文件元数据
    for (auto cache_it = file_metadata_cache_.begin();
         cache_it != file_metadata_cache_.end(); ) {
        if (cache_it->second.volume_id == volume_id) {
            cache_it = file_metadata_cache_.erase(cache_it);
        } else {
            ++cache_it;
        }
    }

    // 只归还由本模块写入的镜像额度；外部 MountVolume 的镜像不计账
    if (accounted_volume_ids_.erase(volume_id) > 0) {
        const uint64_t image_size = it->second.user_data_offset + it->second.user_data_size;
        image_bytes_ = image_bytes_ >= image_size ? image_bytes_ - image_size : 0;
    }

    // 从已挂载列表中移除
    ++read_generation_;
    mounted_volumes_.erase(it);
    mounted_volume_paths_.erase(volume_id);

    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::GetFileMetadata(uint64_t volume_id, uint64_t inode_id,
                                         FileMetadata& metadata) const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    auto it = file_metadata_cache_.find({volume_id, inode_id});
    if (it == file_metadata_cache_.end()) return ErrorCode::INODE_NOT_FOUND;
    metadata = it->second;
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::ReadAllInodesAndDirectories(uint64_t volume_id,
                                                        std::string& output_path) {
    std::lock_guard<std::mutex> lock(state_mutex_);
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
        const FileMetadata& file_meta = pair.second;

        // 只输出属于该卷镜像的文件
        if (file_meta.volume_id == volume_id) {
            file << "Inode ID: " << file_meta.inode_id << "\n";
            file << "原始文件名: " << file_meta.file_name << "\n";
            file << "原始文件大小: " << file_meta.file_size << " 字节\n";
            file << "完整文件大小: " << file_meta.total_file_size << " 字节\n";
            file << "slice 范围: [" << file_meta.slice_start << ", " << file_meta.slice_end << ")\n";
            file << "卷表:";
            for (uint64_t id : file_meta.volume_table) file << " " << id;
            file << "\n";
            if (file_meta.is_compressed) {
                file << "压缩文件名: " << file_meta.compressed_file_name << "\n";
                file << "压缩文件大小: " << file_meta.compressed_size << " 字节\n";
                double ratio = file_meta.file_size == 0 ? 0.0 :
                    100.0 * file_meta.compressed_size / file_meta.file_size;
                file << "压缩比: " << ratio << "%\n";
            }
            file << "文件权限: " << file_meta.file_mode << "\n";
            file << "最后修改时间: " << file_meta.last_modified << "\n";
            file << "是否为目录: " << (file_meta.is_directory ? "是" : "否") << "\n";
            file << "卷镜像内偏移: " << file_meta.offset_in_volume << "\n";
            file << "----------------------------------------\n";
        }
    }

    file.close();

    return ErrorCode::SUCCESS;
}

} // namespace volumemanager
