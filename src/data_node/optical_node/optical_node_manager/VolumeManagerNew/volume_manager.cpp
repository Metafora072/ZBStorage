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
class InodeReservation {
public:
    InodeReservation(std::mutex& mutex, std::unordered_set<uint64_t>& reserved,
                     const std::vector<uint64_t>& ids)
        : mutex_(mutex), reserved_(reserved), ids_(ids) {}

    ~InodeReservation() {
        std::lock_guard<std::mutex> lock(mutex_);
        for (uint64_t id : ids_) reserved_.erase(id);
    }

private:
    std::mutex& mutex_;
    std::unordered_set<uint64_t>& reserved_;
    std::vector<uint64_t> ids_;
};
} // namespace


VolumeManager::VolumeManager(uint64_t volume_size, uint64_t pack_factor)
    : base_path_("./")
    , temp_dir_("/tmp/volume_manager/")
    , raw_cache_size_(0)
    , volume_size_(volume_size)
    , pack_factor_(pack_factor == 0 ? 3 : pack_factor)
    , max_raw_cache_size_(256 * 1024 * 1024)
    , cache_enabled_(true) {

    temp_budget_ = volume_size_ * pack_factor_;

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
    // 固定段 + 两个 uint32 长度前缀 + 两个文件名字符串
    return metadata.compressed_size + FILE_METADATA_FIXED_SIZE + 2 * sizeof(uint32_t) +
           metadata.file_name.size() + metadata.compressed_file_name.size();
}

uint64_t VolumeManager::TempBytes() const {
    return pool_bytes_ + inflight_bytes_ + image_bytes_ + reserved_image_ +
           staging_bytes_ + read_cache_.GetStats().volume_bytes;
}

void VolumeManager::ReleaseStaging(uint64_t bytes) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    staging_bytes_ = staging_bytes_ >= bytes ? staging_bytes_ - bytes : 0;
}

uint64_t VolumeManager::HighWater() const {
    // 池的实际上限：预算扣除已封镜像、read_cache 与下一卷目标镜像的瞬时头寸
    const uint64_t used = image_bytes_ + read_cache_.GetStats().volume_bytes + volume_size_;
    return temp_budget_ > used ? temp_budget_ - used : 0;
}

uint64_t VolumeManager::LowWater() const {
    return HighWater() * 8 / 10;
}

bool VolumeManager::OverLowWater() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    return pool_bytes_ > LowWater();
}

void VolumeManager::NotifyPacker() {
    // 首次使用时才启动后台线程，保证 base_path_ / temp_dir_ 已完成配置
    std::call_once(packer_start_once_, [this]() {
        packer_thread_ = std::thread([this]() { PackerLoop(); });
    });
    std::lock_guard<std::mutex> lock(packer_mutex_);
    packer_cv_.notify_one();
}

void VolumeManager::SetPoolFactor(uint64_t factor) {
    if (factor == 0) {
        return;
    }
    std::lock_guard<std::mutex> lock(state_mutex_);
    pack_factor_ = factor;
    temp_budget_ = volume_size_ * pack_factor_;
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
    read_cache_.SetCapacity(raw_bytes, compressed_bytes, volume_bytes);
}

void VolumeManager::ClearReadCache() {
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

ErrorCode VolumeManager::PackOne(PackTrigger trigger, PackReport& report) {
    report = PackReport{};
    report.trigger = trigger;

    // ① 锁内：选批、预留整卷、摘除并标记 in-flight
    std::vector<PackEntry> batch;
    uint64_t volume_id = INVALID_VOLUME_ID;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);

        if (pack_pool_.empty()) {
            return ErrorCode::INVALID_PARAMETER;
        }
        if (TempBytes() + volume_size_ > temp_budget_) {
            report.result = ErrorCode::TEMP_QUOTA_EXCEEDED;
            return ErrorCode::TEMP_QUOTA_EXCEEDED;
        }

        std::vector<Candidate> candidates;
        candidates.reserve(pack_pool_.size());
        for (const auto& kv : pack_pool_) {
            const PackEntry& entry = kv.second;
            candidates.push_back(Candidate{entry.metadata.inode_id,
                                           entry.cost,
                                           entry.cost - entry.metadata.compressed_size,
                                           entry.first_round,
                                           entry.seq});
        }

        const Batch selected = SelectBatch(candidates, volume_size_,
                                           VOLUME_METADATA_SIZE, 2);
        if (selected.ids.empty()) {
            report.result = ErrorCode::VOLUME_FULL;
            return ErrorCode::VOLUME_FULL;
        }

        volume_id = GenerateVolumeId();
        reserved_image_ += volume_size_;

        batch.reserve(selected.ids.size());
        for (uint64_t inode_id : selected.ids) {
            auto it = pack_pool_.find(inode_id);
            if (it == pack_pool_.end()) {
                continue;   // 同一临界区内不应发生，防御性跳过
            }
            batch.push_back(it->second);
            pool_bytes_ -= it->second.cost;
            inflight_bytes_ += it->second.cost;
            inflight_[inode_id] = it->second;
            pack_pool_.erase(it);
        }

        if (batch.empty()) {
            reserved_image_ -= volume_size_;
            report.result = ErrorCode::VOLUME_FULL;
            return ErrorCode::VOLUME_FULL;
        }
    }

    // ② 锁外：写卷（含 fsync），不动池、不动映射
    WriteResult result = WriteVolume(volume_id, batch);

    // ③ 锁内：提交或原样返还
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        reserved_image_ -= volume_size_;

        if (result.code == ErrorCode::SUCCESS) {
            for (const auto& entry : batch) {
                // 保留态内删除，避免 inode 复用后误删新 temp
                AsyncDeleteFile(entry.staging_path);
                inflight_bytes_ -= entry.cost;
                inflight_.erase(entry.metadata.inode_id);
                pending_inode_ids_.erase(entry.metadata.inode_id);
            }
            for (const auto& file_meta : result.files) {
                file_metadata_cache_[{volume_id, file_meta.inode_id}] = file_meta;
            }
            mounted_volumes_[volume_id] = result.volume;
            mounted_volume_paths_[volume_id] = result.image_path;
            image_bytes_ += result.image_size;   // 变长镜像按实际长度计量
            accounted_volume_ids_.insert(volume_id);
            ++round_;
        } else {
            AsyncDeleteFile(result.image_path);  // 半成品镜像必须删除
            for (const auto& entry : batch) {
                // 原样返还：first_round / seq 不变，避免饥饿
                pack_pool_[entry.metadata.inode_id] = entry;
                pool_bytes_ += entry.cost;
                inflight_bytes_ -= entry.cost;
                inflight_.erase(entry.metadata.inode_id);
            }
        }
    }

    // ④ 填充上报内容，回调由调用方在全部锁释放后执行
    report.result = result.code;
    report.volume_id = (result.code == ErrorCode::SUCCESS) ? volume_id
                                                          : INVALID_VOLUME_ID;
    report.file_count = static_cast<uint32_t>(
        result.code == ErrorCode::SUCCESS ? result.files.size() : batch.size());
    report.user_data_size = (result.code == ErrorCode::SUCCESS) ? result.user_data_size : 0;
    if (result.code == ErrorCode::SUCCESS) {
        report.volume_path = result.image_path;
        report.inode_ids.reserve(result.files.size());
        for (const auto& file_meta : result.files) {
            report.inode_ids.push_back(file_meta.inode_id);
            report.fragments.push_back(file_meta);
        }
    } else {
        report.inode_ids.reserve(batch.size());
        for (const auto& entry : batch) {
            report.inode_ids.push_back(entry.metadata.inode_id);
            report.fragments.push_back(entry.metadata);
        }
    }

    return result.code;
}

void VolumeManager::PackerLoop() {
    std::unique_lock<std::mutex> wait_lock(packer_mutex_);
    while (!packer_stop_) {
        packer_cv_.wait(wait_lock, [this]() {
            return packer_stop_ || OverLowWater();
        });
        if (packer_stop_) {
            break;
        }
        wait_lock.unlock();

        while (OverLowWater()) {
            // 抢不到 pack_mutex_ 说明已有打包在跑，交给它继续判断
            std::unique_lock<std::mutex> pack_lock(pack_mutex_, std::try_to_lock);
            if (!pack_lock.owns_lock()) {
                break;
            }
            PackReport report;
            ErrorCode ret = PackOne(PackTrigger::PoolHighWater, report);
            pack_lock.unlock();
            if (ret != ErrorCode::INVALID_PARAMETER) {
                IPackReporter* reporter = pack_reporter_.load();
                if (reporter) {
                    reporter->OnPackFinished(report);
                }
            }
            if (ret != ErrorCode::SUCCESS) {
                break;
            }
        }

        wait_lock.lock();
    }
}

ErrorCode VolumeManager::ForceSeal() {
    return ForceSealInternal(PackTrigger::ForceSeal);
}

ErrorCode VolumeManager::ForceSealInternal(PackTrigger trigger) {
    std::vector<PackReport> reports;
    ErrorCode result = ErrorCode::SUCCESS;
    {
        std::lock_guard<std::mutex> pack_guard(pack_mutex_);

        ErrorCode flush_ret = FlushCache();
        if (flush_ret != ErrorCode::SUCCESS &&
            flush_ret != ErrorCode::TEMP_QUOTA_EXCEEDED) {
            return flush_ret;
        }

        while (true) {
            bool pool_empty = false;
            bool raw_empty = false;
            {
                std::lock_guard<std::mutex> lock(state_mutex_);
                pool_empty = pack_pool_.empty();
                raw_empty = raw_pending_files_.empty();
            }

            if (pool_empty) {
                if (raw_empty) {
                    result = ErrorCode::SUCCESS;
                    break;
                }
                // 仍有 raw：再试一次 Flush，预算不足会直接返回
                ErrorCode retry = FlushCache();
                if (retry != ErrorCode::SUCCESS) {
                    result = retry;
                    break;
                }
                continue;
            }

            PackReport report;
            ErrorCode ret = PackOne(trigger, report);
            if (ret != ErrorCode::INVALID_PARAMETER) {
                reports.push_back(std::move(report));
            }
            if (ret != ErrorCode::SUCCESS) {
                result = ret;
                break;
            }
        }
    }

    IPackReporter* reporter = pack_reporter_.load();
    if (reporter) {
        for (const auto& report : reports) {
            reporter->OnPackFinished(report);
        }
    }
    return result;
}

ErrorCode VolumeManager::ReleaseVolumeImage(uint64_t volume_id) {
    std::string image_path;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        auto it = mounted_volumes_.find(volume_id);
        if (it == mounted_volumes_.end()) {
            return ErrorCode::VOLUME_NOT_FOUND;
        }
        auto path_it = mounted_volume_paths_.find(volume_id);
        if (path_it != mounted_volume_paths_.end()) {
            image_path = path_it->second;
        }
    }

    // UnmountVolume 负责归还 image_bytes_ 额度
    ErrorCode ret = UnmountVolume(volume_id);
    if (!image_path.empty()) {
        AsyncDeleteFile(image_path);
    }

    NotifyPacker();
    return ret;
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
        metadata_size += FILE_METADATA_FIXED_SIZE + 2 * sizeof(uint32_t) +
                         file_meta.file_name.size() +
                         file_meta.compressed_file_name.size();
        files.push_back(std::move(file_meta));
    }

    const uint64_t metadata_offset = VOLUME_METADATA_SIZE;
    const uint64_t user_data_offset = metadata_offset + metadata_size;
    uint64_t user_data_size = 0;
    for (auto& file_meta : files) {
        file_meta.offset_in_volume = user_data_offset + user_data_size;
        user_data_size += file_meta.compressed_size;
    }

    // 元数据区仍是 32 位字段；用户数据区用 64 位偏移，减法避免加法溢出
    if (metadata_size > UINT32_MAX ||
        user_data_offset > UINT32_MAX ||
        user_data_offset > volume_size_ ||
        user_data_size > volume_size_ - user_data_offset) {
        result.code = ErrorCode::VOLUME_FULL;
        return result;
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

    ret = AsyncWriteAll(result.image_path, header_and_meta);
    if (ret != ErrorCode::SUCCESS) {
        AsyncDeleteFile(result.image_path);
        result.code = ret;
        return result;
    }

    // 逐文件流式拷贝：分批提交，避免压缩任务排在整卷拷贝之后
    const size_t workers = std::max<size_t>(1, thread_pool_.Size());
    for (size_t begin = 0; begin < files.size(); begin += workers) {
        const size_t end = std::min(files.size(), begin + workers);
        std::vector<std::future<ErrorCode>> tasks;
        tasks.reserve(end - begin);
        for (size_t i = begin; i < end; ++i) {
            std::string staging_path = batch[i].staging_path;
            if (staging_path.empty()) {
                staging_path = temp_dir_ + "temp_" +
                               std::to_string(files[i].inode_id) + ".zst";
            }
            const uint64_t dst_offset = files[i].offset_in_volume;
            const uint64_t copy_size = files[i].compressed_size;
            const std::string image_path = result.image_path;
            tasks.push_back(thread_pool_.Enqueue(
                [staging_path, image_path, dst_offset, copy_size]() {
                    return CopyFileAt(staging_path, image_path, dst_offset, copy_size);
                }));
        }
        ErrorCode batch_error = ErrorCode::SUCCESS;
        for (auto& task : tasks) {
            const ErrorCode code = task.get();
            if (code != ErrorCode::SUCCESS && batch_error == ErrorCode::SUCCESS) {
                batch_error = code;
            }
        }
        if (batch_error != ErrorCode::SUCCESS) {
            AsyncDeleteFile(result.image_path);
            result.code = batch_error;
            return result;
        }
    }

    ret = SyncFile(result.image_path);
    if (ret != ErrorCode::SUCCESS) {
        AsyncDeleteFile(result.image_path);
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
    uint64_t id;
    do {
        id = GenerateUniqueId();
    } while (id == INVALID_VOLUME_ID || mounted_volumes_.find(id) != mounted_volumes_.end());
    return id;
}

// ========================================================================
// 缓存层 API 实现
// ========================================================================

void VolumeManager::SetMaxCacheSize(uint64_t max_size) {
    bool need_flush = false;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        max_raw_cache_size_ = max_size;
        cache_enabled_ = (max_size > 0);
        need_flush = (!cache_enabled_ && !raw_pending_files_.empty());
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

ErrorCode VolumeManager::FlushCache() {
    // 串行化：同一时刻只允许一路 Flush 压缩/写临时文件，
    // 避免并发写同一 temp_<inode>.zst，以及互相 erase 导致对方的 raw_data 指针失效。
    std::lock_guard<std::mutex> flush_guard(flush_mutex_);

    // Step 1: 快照全部未压缩条目（持锁）。
    // unordered_map 节点稳定，锁外可安全持有 data 指针。
    std::vector<std::pair<uint64_t, const RawEntry*>> snapshot;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (raw_pending_files_.empty()) {
            return ErrorCode::SUCCESS;
        }
        snapshot.reserve(raw_pending_files_.size());
        for (const auto& kv : raw_pending_files_) {
            snapshot.emplace_back(kv.first, &kv.second);
        }
    }
    // state_mutex_ 释放，压缩和 I/O 在锁外执行

    // 剩余空间兜底：本批压缩产物估算（用原始大小上界）+ 一个卷容量
    uint64_t batch_raw_bytes = 0;
    for (const auto& entry : snapshot) {
        batch_raw_bytes += entry.second->data.size();
    }
    if (GetFreeBytes(temp_dir_) < batch_raw_bytes + volume_size_) {
        return ErrorCode::IO_ERROR;
    }

    // Step 2: 线程池并行压缩 + 写临时文件
    struct FlushTaskResult {
        ErrorCode code = ErrorCode::SUCCESS;
        uint64_t inode_id = 0;
        uint64_t compressed_size = 0;
    };

    std::vector<std::future<FlushTaskResult>> futures;
    futures.reserve(snapshot.size());
    for (const auto& entry : snapshot) {
        const uint64_t inode_id = entry.first;
        const std::vector<uint8_t>* raw_data = &entry.second->data;
        const std::string temp_path = temp_dir_ + "temp_" + std::to_string(inode_id) + ".zst";

        futures.push_back(thread_pool_.Enqueue(
            [inode_id, temp_path, raw_data]() -> FlushTaskResult {
                FlushTaskResult result;
                result.inode_id = inode_id;

                // zstd 压缩
                std::vector<uint8_t> compressed_data;
                ErrorCode ret = CompressionUtils::CompressDataZstd(*raw_data, compressed_data);
                if (ret != ErrorCode::SUCCESS) {
                    result.code = ret;
                    return result;
                }
                result.compressed_size = compressed_data.size();

                // 写入临时压缩文件（打包的唯一数据源）
                ret = AsyncWriteAll(temp_path, compressed_data);
                if (ret != ErrorCode::SUCCESS) {
                    result.code = ret;
                    return result;
                }

                return result;
            }));
    }

    // Step 3: 锁外收齐全部结果，避免压缩等待期间占用 state_mutex_
    struct FlushDone {
        uint64_t inode_id;
        uint64_t compressed_size;
    };
    std::vector<FlushDone> done;
    done.reserve(futures.size());
    for (auto& f : futures) {
        FlushTaskResult result = f.get();
        if (result.code != ErrorCode::SUCCESS) {
            return result.code;
        }
        done.push_back({result.inode_id, result.compressed_size});
    }

    // Step 4: 短暂持锁提交：raw 条目出表，转入 pack_pool_
    // 按条推进，绝不中途返回：单条失败只影响该条，其余照常提交
    ErrorCode commit_result = ErrorCode::SUCCESS;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);

        for (const auto& result : done) {
            // 并发 Flush 时条目可能已被另一路移除，跳过即可
            auto raw_it = raw_pending_files_.find(result.inode_id);
            if (raw_it == raw_pending_files_.end()) {
                continue;
            }

            FileMetadata metadata = raw_it->second.metadata;
            metadata.compressed_size = result.compressed_size;
            const uint64_t cost = CostOf(metadata);
            const std::string temp_path = temp_dir_ + "temp_" +
                                          std::to_string(result.inode_id) + ".zst";

            // 单条目超单卷：丢弃该条并释放保留
            if (cost + VOLUME_METADATA_SIZE > volume_size_) {
                AsyncDeleteFile(temp_path);
                raw_cache_size_ -= raw_it->second.data.size();
                raw_pending_files_.erase(raw_it);
                pending_inode_ids_.erase(result.inode_id);
                if (commit_result == ErrorCode::SUCCESS) {
                    commit_result = ErrorCode::VOLUME_FULL;
                }
                continue;
            }

            // 预算不足：保留 raw 条目等待重试，删除 temp 避免无主文件。
            // 未在打包时保留一个卷容量的头寸，保证选批预留后不越预算。
            const uint64_t headroom = (reserved_image_ > 0) ? 0 : volume_size_;
            if (TempBytes() + cost + headroom > temp_budget_) {
                AsyncDeleteFile(temp_path);
                if (commit_result == ErrorCode::SUCCESS) {
                    commit_result = ErrorCode::TEMP_QUOTA_EXCEEDED;
                }
                continue;
            }

            PackEntry entry;
            entry.metadata = metadata;
            entry.staging_path = temp_path;
            entry.cost = cost;
            entry.first_round = round_;
            entry.seq = next_seq_++;

            raw_cache_size_ -= raw_it->second.data.size();
            raw_pending_files_.erase(raw_it);

            pack_pool_[metadata.inode_id] = std::move(entry);
            pool_bytes_ += cost;
        }
    }

    NotifyPacker();
    return commit_result;
}

ErrorCode VolumeManager::AddFileToCollect(const std::string& file_path, uint64_t inode_id) {
    // 检查路径是否有效
    if (file_path.empty()) {
        return ErrorCode::INVALID_PATH;
    }
    if (inode_id == INVALID_INODE_ID) {
        return ErrorCode::INVALID_PARAMETER;
    }

    // 构建完整路径
    std::string full_path = base_path_ + file_path;

    // 检查文件是否存在
    if (!FileExists(full_path)) {
        return ErrorCode::FILE_NOT_FOUND;
    }

    // 检查是否为目录
    if (IsDirectory(full_path)) {
        return ErrorCode::INVALID_PATH;
    }

    // 获取文件信息
    FileMetadata metadata;
    metadata.file_size = GetFileSize(full_path);
    metadata.total_file_size = metadata.file_size;
    metadata.volume_id = INVALID_VOLUME_ID;
    metadata.offset_in_volume = 0;
    metadata.file_name = GetFileName(file_path);
    metadata.compressed_file_name = CompressionUtils::GetCompressedFileName(
        metadata.file_name);
    metadata.file_mode = GetFileMode(full_path);
    metadata.last_modified = GetFileLastModified(full_path);
    metadata.is_directory = false;
    metadata.is_compressed = true;
    metadata.compression_algorithm = CompressionAlgorithm::ZSTD;

    metadata.inode_id = inode_id;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (collecting_inode_ids_.count(inode_id) ||
            pending_inode_ids_.count(inode_id)) {
            return ErrorCode::INVALID_PARAMETER;
        }
        collecting_inode_ids_.insert(inode_id);
    }
    InodeReservation reservation(state_mutex_, collecting_inode_ids_, {inode_id});

    // 文件过大时保持原始数据按块读取；每个块是独立可解压的 zstd 帧。
    std::vector<uint8_t> size_probe;
    Serializer::SerializeFileMetadata(metadata, size_probe);
    if (metadata.file_size > 64ULL * 1024 * 1024 ||
        ZSTD_compressBound(metadata.file_size) + VOLUME_METADATA_SIZE + size_probe.size() >
            volume_size_) {
        return AddLargeFile(full_path, metadata);
    }

    // 读取原始文件内容
    std::vector<uint8_t> original_content;
    ErrorCode ret = AsyncReadAll(full_path, original_content);
    if (ret != ErrorCode::SUCCESS) {
        return ret;
    }

    // 判断是否使用缓存
    bool use_cache;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        use_cache = cache_enabled_;
    }

    if (use_cache) {
        // ====== 缓存路径：原始数据暂存 raw_pending_files_，Flush 后转 pool ======
        const uint64_t raw_size = original_content.size();

        // 单文件容量检查（在插入前做，此时 original_content 仍有效）
        if (raw_size > volume_size_) {
            // raw_size 是保守估计，内联压缩确认实际大小
            std::vector<uint8_t> test_compressed;
            ErrorCode comp_ret = CompressionUtils::CompressDataZstd(
                original_content, test_compressed);
            if (comp_ret != ErrorCode::SUCCESS) {
                return comp_ret;
            }
            metadata.compressed_size = test_compressed.size();
            if (CostOf(metadata) + VOLUME_METADATA_SIZE > volume_size_) {
                return ErrorCode::VOLUME_FULL;
            }
        } else {
            metadata.compressed_size = 0;  // 占位，FlushCache 后更新
        }

        bool need_flush = false;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            need_flush = (raw_cache_size_ + raw_size > max_raw_cache_size_);
        }
        if (need_flush) {
            ret = FlushCache();
            if (ret != ErrorCode::SUCCESS) {
                return ret;
            }
        }

        // 加入未压缩集合，由后台打包线程按水位决定何时封卷
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            RawEntry entry;
            entry.metadata = metadata;
            entry.data = std::move(original_content);
            raw_cache_size_ += raw_size;
            pending_inode_ids_.insert(metadata.inode_id);
            raw_pending_files_[metadata.inode_id] = std::move(entry);
        }
        NotifyPacker();
    } else {
        // ====== 无缓存路径：立即压缩 + 写临时文件，直接入池 ======
        std::vector<uint8_t> compressed_content;
        ret = CompressionUtils::CompressDataZstd(original_content, compressed_content);
        if (ret != ErrorCode::SUCCESS) {
            return ret;
        }

        metadata.compressed_size = compressed_content.size();

        // 保存压缩后的数据到临时文件
        std::string temp_compressed_path = temp_dir_ + "temp_" + std::to_string(metadata.inode_id) + ".zst";
        ret = AsyncWriteAll(temp_compressed_path, compressed_content);
        if (ret != ErrorCode::SUCCESS) {
            return ret;
        }

        // 检查单个文件是否超过卷镜像大小限制（含元数据）
        if (CostOf(metadata) + VOLUME_METADATA_SIZE > volume_size_) {
            AsyncDeleteFile(temp_compressed_path);
            return ErrorCode::VOLUME_FULL;
        }

        // 直接入池，由后台打包线程按水位决定何时封卷
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            PackEntry entry;
            entry.metadata = metadata;
            entry.staging_path = temp_compressed_path;
            entry.cost = CostOf(metadata);
            entry.first_round = round_;
            entry.seq = next_seq_++;
            const uint64_t cost = entry.cost;

            pending_inode_ids_.insert(metadata.inode_id);
            pack_pool_[metadata.inode_id] = std::move(entry);
            pool_bytes_ += cost;
        }
        NotifyPacker();
    }

    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::AddLargeFile(const std::string& full_path, FileMetadata metadata) {
    std::vector<FileMetadata> chunks;
    std::vector<std::string> staged_paths;
    auto cleanup = [&staged_paths]() {
        for (const auto& path : staged_paths) {
            AsyncDeleteFile(path);
        }
    };

    std::vector<uint8_t> encoded_meta;
    Serializer::SerializeFileMetadata(metadata, encoded_meta);
    const uint64_t effective_capacity = volume_size_;
    if (effective_capacity <= VOLUME_METADATA_SIZE + encoded_meta.size()) {
        return ErrorCode::VOLUME_FULL;
    }
    const uint64_t payload_capacity =
        effective_capacity - VOLUME_METADATA_SIZE - encoded_meta.size();
    uint64_t raw_chunk_size = std::min<uint64_t>(64ULL * 1024 * 1024, payload_capacity);
    while (raw_chunk_size > 1 && ZSTD_compressBound(raw_chunk_size) > payload_capacity) {
        raw_chunk_size /= 2;
    }
    if (ZSTD_compressBound(raw_chunk_size) > payload_capacity) {
        return ErrorCode::VOLUME_FULL;
    }

    for (uint64_t offset = 0; offset < metadata.file_size;) {
        const uint64_t length = std::min(raw_chunk_size, metadata.file_size - offset);
        std::vector<uint8_t> raw, compressed;
        ErrorCode ret = AsyncReadAt(full_path, offset, length, raw);
        if (ret != ErrorCode::SUCCESS) {
            cleanup();
            return ret;
        }
        ret = CompressionUtils::CompressDataZstd(raw, compressed);
        if (ret != ErrorCode::SUCCESS) {
            cleanup();
            return ret;
        }
        FileMetadata chunk = metadata;
        chunk.file_size = length;
        chunk.compressed_size = compressed.size();
        chunk.chunk_index = static_cast<uint32_t>(chunks.size());
        std::string stage = temp_dir_ + "temp_" + std::to_string(metadata.inode_id) +
            "_chunk_" + std::to_string(chunk.chunk_index) + ".zst";
        ret = AsyncWriteAll(stage, compressed);
        if (ret != ErrorCode::SUCCESS) {
            cleanup();
            return ret;
        }
        chunks.push_back(chunk);
        staged_paths.push_back(stage);
        offset += length;
    }
    if (chunks.empty() || chunks.size() > UINT32_MAX) {
        cleanup();
        return ErrorCode::VOLUME_FULL;
    }

    // 分片卷直接写入 temp_dir_，必须先占用预算；staging 与目标镜像会同时存在
    uint64_t total_image_bytes = 0;
    uint64_t staged_bytes = 0;
    for (const auto& chunk : chunks) {
        staged_bytes += chunk.compressed_size;
        total_image_bytes += VOLUME_METADATA_SIZE + FILE_METADATA_FIXED_SIZE +
                             2 * sizeof(uint32_t) + chunk.file_name.size() +
                             chunk.compressed_file_name.size() + chunk.compressed_size;
    }
    // staging 与目标镜像会同时存在：先把 staging 计入 TempBytes，供并发 Flush 准入看到
    bool quota_exceeded = false;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        staging_bytes_ += staged_bytes;
        quota_exceeded = (TempBytes() + total_image_bytes > temp_budget_);
    }
    if (quota_exceeded) {
        ReleaseStaging(staged_bytes);
        cleanup();
        return ErrorCode::TEMP_QUOTA_EXCEEDED;
    }

    // 保持现有待打包顺序；大文件的每片单独占一个卷。
    {
        bool has_pending;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            has_pending = !pack_pool_.empty() || !raw_pending_files_.empty();
        }
        if (has_pending) {
            ErrorCode ret = ForceSeal();
            if (ret != ErrorCode::SUCCESS) {
                ReleaseStaging(staged_bytes);
                cleanup();
                return ret;
            }
        }
    }

    std::unique_lock<std::mutex> pack_guard(pack_mutex_);
    std::vector<uint64_t> volume_ids(chunks.size());
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (size_t i = 0; i < volume_ids.size(); ++i) {
            do {
                volume_ids[i] = GenerateVolumeId();
            } while (std::find(volume_ids.begin(), volume_ids.begin() + i, volume_ids[i])
                     != volume_ids.begin() + i);
        }
    }

    std::vector<std::string> written_volumes;
    std::vector<VolumeMetadata> written_metadata;
    uint64_t written_image_bytes = 0;
    for (size_t i = 0; i < chunks.size(); ++i) {
        FileMetadata& chunk = chunks[i];
        chunk.volume_id = volume_ids[i];
        chunk.chunk_count = static_cast<uint32_t>(chunks.size());
        if (i + 1 < chunks.size()) {
            chunk.next_volume_id = volume_ids[i + 1];
            chunk.next_inode_id = chunk.inode_id;
        }
        std::vector<uint8_t> file_data, header;
        Serializer::SerializeFileMetadata(chunk, file_data);
        chunk.offset_in_volume =
            static_cast<uint64_t>(VOLUME_METADATA_SIZE) + file_data.size();
        Serializer::SerializeFileMetadata(chunk, file_data);
        VolumeMetadata volume;
        volume.volume_id = chunk.volume_id;
        volume.volume_size = volume_size_;
        volume.file_count = 1;
        volume.metadata_offset = VOLUME_METADATA_SIZE;
        volume.metadata_size = static_cast<uint32_t>(file_data.size());
        // directory_offset 仍是 32 位字段；单条记录偏移很小，显式转换即可
        volume.directory_offset = static_cast<uint32_t>(chunk.offset_in_volume);
        volume.user_data_offset = chunk.offset_in_volume;
        volume.user_data_size = chunk.compressed_size;
        const std::string volume_path = temp_dir_ + "volume_" + std::to_string(chunk.volume_id) + ".vimg";
        ErrorCode ret = Serializer::SerializeVolumeMetadata(volume, header);
        if (ret == ErrorCode::SUCCESS) ret = AsyncWriteAll(volume_path, header);
        if (ret == ErrorCode::SUCCESS)
            ret = AsyncWriteAt(volume_path, VOLUME_METADATA_SIZE, file_data);
        if (ret == ErrorCode::SUCCESS)
            ret = CopyFileAt(staged_paths[i], volume_path,
                             chunk.offset_in_volume, chunk.compressed_size);
        if (ret == ErrorCode::SUCCESS) ret = SyncFile(volume_path);
        if (ret != ErrorCode::SUCCESS) {
            AsyncDeleteFile(volume_path);
            for (const auto& path : written_volumes) AsyncDeleteFile(path);
            // 回滚已记账的镜像额度
            {
                std::lock_guard<std::mutex> lock(state_mutex_);
                image_bytes_ = image_bytes_ >= written_image_bytes
                                   ? image_bytes_ - written_image_bytes
                                   : 0;
                for (const auto& written : written_metadata) {
                    accounted_volume_ids_.erase(written.volume_id);
                }
            }
            ReleaseStaging(staged_bytes);
            cleanup();
            return ret;
        }

        const uint64_t this_image_size = volume.user_data_offset + volume.user_data_size;
        written_volumes.push_back(volume_path);
        written_metadata.push_back(volume);
        written_image_bytes += this_image_size;
        {
            // 每写完一卷立即计入预算，避免并发 Flush 超额准入
            std::lock_guard<std::mutex> lock(state_mutex_);
            image_bytes_ += this_image_size;
            accounted_volume_ids_.insert(volume.volume_id);
        }
    }

    // 登记映射，全部完成后释放 pack_mutex_ 再回调
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (size_t i = 0; i < chunks.size(); ++i) {
            const FileMetadata& chunk = chunks[i];
            const VolumeMetadata& volume = written_metadata[i];
            mounted_volumes_[volume.volume_id] = volume;
            mounted_volume_paths_[volume.volume_id] = written_volumes[i];
            file_metadata_cache_[{chunk.volume_id, chunk.inode_id}] = chunk;
        }
    }
    pack_guard.unlock();

    IPackReporter* reporter = pack_reporter_.load();
    if (reporter) {
        for (size_t i = 0; i < chunks.size(); ++i) {
            const FileMetadata& chunk = chunks[i];
            const VolumeMetadata& volume = written_metadata[i];
            PackReport report;
            report.trigger = PackTrigger::AutoOverflow;
            report.result = ErrorCode::SUCCESS;
            report.volume_id = volume.volume_id;
            report.volume_path = written_volumes[i];
            report.file_count = 1;
            report.user_data_size = volume.user_data_size;
            report.inode_ids.push_back(chunk.inode_id);
            report.fragments.push_back(chunk);
            reporter->OnPackFinished(report);
        }
    }
    ReleaseStaging(staged_bytes);
    cleanup();
    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::AddFilesToCollect(const std::vector<std::string>& file_paths,
                                            const std::vector<uint64_t>& inode_ids) {
    if (file_paths.size() != inode_ids.size()) return ErrorCode::INVALID_PARAMETER;
    std::unordered_set<uint64_t> unique_ids;
    for (uint64_t id : inode_ids) {
        if (id == INVALID_INODE_ID || !unique_ids.insert(id).second) {
            return ErrorCode::INVALID_PARAMETER;
        }
    }
    if (file_paths.empty()) {
        return ErrorCode::SUCCESS;
    }

    // 大文件使用与单文件入口相同的分块路径，避免批量任务整文件读入内存。
    for (const auto& path : file_paths) {
        if (path.empty()) return ErrorCode::INVALID_PATH;
        const std::string full_path = base_path_ + path;
        if (!FileExists(full_path)) return ErrorCode::FILE_NOT_FOUND;
        if (IsDirectory(full_path)) return ErrorCode::INVALID_PATH;
        FileMetadata probe;
        probe.file_name = GetFileName(path);
        probe.compressed_file_name = CompressionUtils::GetCompressedFileName(probe.file_name);
        std::vector<uint8_t> encoded;
        Serializer::SerializeFileMetadata(probe, encoded);
        const uint64_t size = GetFileSize(full_path);
        if (size > 64ULL * 1024 * 1024 ||
            ZSTD_compressBound(size) + VOLUME_METADATA_SIZE + encoded.size() > volume_size_) {
            for (size_t i = 0; i < file_paths.size(); ++i) {
                ErrorCode ret = AddFileToCollect(file_paths[i], inode_ids[i]);
                if (ret != ErrorCode::SUCCESS) return ret;
            }
            return ErrorCode::SUCCESS;
        }
    }

    // ========================================================================
    // Step 1: 预校验路径并保留上层提供的 inode（持锁）
    // ========================================================================
    struct FileTask {
        std::string full_path;
        FileMetadata metadata;
    };
    std::vector<FileTask> tasks;
    tasks.reserve(file_paths.size());

    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (size_t i = 0; i < file_paths.size(); ++i) {
            const auto& file_path = file_paths[i];
            if (file_path.empty()) {
                return ErrorCode::INVALID_PATH;
            }

            std::string full_path = base_path_ + file_path;

            if (!FileExists(full_path)) {
                return ErrorCode::FILE_NOT_FOUND;
            }
            if (IsDirectory(full_path)) {
                return ErrorCode::INVALID_PATH;
            }

            FileTask task;
            task.full_path = full_path;
            task.metadata.file_size = GetFileSize(full_path);
            task.metadata.total_file_size = task.metadata.file_size;
            task.metadata.volume_id = INVALID_VOLUME_ID;
            task.metadata.offset_in_volume = 0;
            task.metadata.file_name = GetFileName(file_path);
            task.metadata.compressed_file_name =
                CompressionUtils::GetCompressedFileName(task.metadata.file_name);
            task.metadata.file_mode = GetFileMode(full_path);
            task.metadata.last_modified = GetFileLastModified(full_path);
            task.metadata.is_directory = false;
            task.metadata.is_compressed = true;
            task.metadata.compression_algorithm = CompressionAlgorithm::ZSTD;
            task.metadata.inode_id = inode_ids[i];
            tasks.push_back(std::move(task));
        }
        for (uint64_t id : inode_ids) {
            if (collecting_inode_ids_.count(id) ||
                pending_inode_ids_.count(id)) {
                return ErrorCode::INVALID_PARAMETER;
            }
        }
        collecting_inode_ids_.insert(inode_ids.begin(), inode_ids.end());
    }
    InodeReservation reservation(state_mutex_, collecting_inode_ids_, inode_ids);

    // ========================================================================
    // Step 2: 根据缓存状态选择处理路径
    // ========================================================================
    bool use_cache;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        use_cache = cache_enabled_;
    }

    // 扩展 FileTask 以携带原始数据（缓存模式需要）
    struct FileTaskEx {
        std::string full_path;
        FileMetadata metadata;
        std::vector<uint8_t> raw_data;       // 缓存模式使用
    };
    std::vector<FileTaskEx> tasks_ex;
    tasks_ex.reserve(tasks.size());
    for (auto& t : tasks) {
        FileTaskEx ex;
        ex.full_path = std::move(t.full_path);
        ex.metadata = std::move(t.metadata);
        tasks_ex.push_back(std::move(ex));
    }
    tasks.clear();

    struct CompressResult {
        ErrorCode code = ErrorCode::SUCCESS;
        size_t task_index = 0;
        uint64_t compressed_size = 0;
        std::vector<uint8_t> raw_data;
    };

    std::vector<std::future<CompressResult>> futures;
    futures.reserve(tasks_ex.size());

    if (use_cache) {
        // ====== 缓存路径：只读取文件，不压缩不写临时文件 ======
        for (size_t i = 0; i < tasks_ex.size(); ++i) {
            futures.push_back(thread_pool_.Enqueue(
                [](FileTaskEx task, size_t index) -> CompressResult {
                    CompressResult result;
                    result.task_index = index;
                    result.code = AsyncReadAll(task.full_path, result.raw_data);
                    return result;
                },
                tasks_ex[i], i));
        }
    } else {
        // ====== 旧路径：读→压缩→写临时文件 ======
        for (size_t i = 0; i < tasks_ex.size(); ++i) {
            futures.push_back(thread_pool_.Enqueue(
                [this](FileTaskEx task, size_t index) -> CompressResult {
                    CompressResult result;
                    result.task_index = index;

                    std::vector<uint8_t> original_data;
                    result.code = AsyncReadAll(task.full_path, original_data);
                    if (result.code != ErrorCode::SUCCESS) {
                        return result;
                    }

                    std::vector<uint8_t> compressed_data;
                    result.code = CompressionUtils::CompressDataZstd(
                        original_data, compressed_data);
                    if (result.code != ErrorCode::SUCCESS) {
                        return result;
                    }

                    result.compressed_size = compressed_data.size();

                    std::string temp_path = this->temp_dir_ + "temp_" +
                        std::to_string(task.metadata.inode_id) + ".zst";
                    result.code = AsyncWriteAll(temp_path, compressed_data);
                    return result;
                },
                tasks_ex[i], i));
        }
    }

    // ========================================================================
    // Step 3: 收集结果
    // ========================================================================
    uint64_t total_raw_size = 0;
    for (auto& f : futures) {
        CompressResult r = f.get();
        if (r.code != ErrorCode::SUCCESS) {
            return r.code;
        }
        if (use_cache) {
            tasks_ex[r.task_index].raw_data = std::move(r.raw_data);
            tasks_ex[r.task_index].metadata.compressed_size = 0;  // 占位
            total_raw_size += tasks_ex[r.task_index].raw_data.size();
        } else {
            tasks_ex[r.task_index].metadata.compressed_size = r.compressed_size;
        }
    }

    // ========================================================================
    // Step 3b: 按缓存状态写入 raw 段或直接入池
    // ========================================================================
    if (use_cache) {
        bool need_flush = false;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            need_flush = (raw_cache_size_ + total_raw_size > max_raw_cache_size_);
        }
        if (need_flush) {
            ErrorCode flush_ret = FlushCache();
            if (flush_ret != ErrorCode::SUCCESS) {
                return flush_ret;
            }
        }

        std::lock_guard<std::mutex> lock(state_mutex_);
        for (auto& task : tasks_ex) {
            RawEntry entry;
            entry.metadata = task.metadata;
            entry.data = std::move(task.raw_data);
            raw_cache_size_ += entry.data.size();
            pending_inode_ids_.insert(task.metadata.inode_id);
            raw_pending_files_[task.metadata.inode_id] = std::move(entry);
        }
    } else {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (const auto& task : tasks_ex) {
            if (CostOf(task.metadata) + VOLUME_METADATA_SIZE > volume_size_) {
                return ErrorCode::VOLUME_FULL;
            }
        }
        for (auto& task : tasks_ex) {
            PackEntry entry;
            entry.metadata = task.metadata;
            entry.staging_path = temp_dir_ + "temp_" +
                                 std::to_string(task.metadata.inode_id) + ".zst";
            entry.cost = CostOf(task.metadata);
            entry.first_round = round_;
            entry.seq = next_seq_++;
            const uint64_t cost = entry.cost;

            pending_inode_ids_.insert(task.metadata.inode_id);
            pack_pool_[task.metadata.inode_id] = std::move(entry);
            pool_bytes_ += cost;
        }
    }

    // ========================================================================
    // Step 4: 交给后台打包线程按水位决定何时封卷
    // ========================================================================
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

    // 检查卷镜像是否已挂载
    if (mounted_volumes_.find(volume_meta.volume_id) != mounted_volumes_.end()) {
        file.close();
        return ErrorCode::INVALID_VOLUME_ID;
    }

    // 读取文件元数据区
    file.seekg(volume_meta.metadata_offset);
    constexpr uint32_t file_meta_fixed_size = FILE_METADATA_FIXED_SIZE;
    const uint64_t metadata_end = static_cast<uint64_t>(volume_meta.metadata_offset) + volume_meta.metadata_size;
    std::vector<FileMetadata> parsed_files;
    for (uint32_t i = 0; i < volume_meta.file_count; ++i) {
        // 读取文件元数据固定部分
        std::vector<uint8_t> temp_data(file_meta_fixed_size);
        if (static_cast<uint64_t>(file.tellg()) + file_meta_fixed_size + 8 > metadata_end) {
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }
        file.read(reinterpret_cast<char*>(temp_data.data()), file_meta_fixed_size);

        if (!file.good()) {
            file.close();
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }

        // 读取第一个字符串（file_name）长度（4字节）
        uint32_t str_len1;
        file.read(reinterpret_cast<char*>(&str_len1), sizeof(uint32_t));
        if (static_cast<uint64_t>(file.tellg()) + str_len1 + 4 > metadata_end) {
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }

        if (!file.good()) {
            file.close();
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }

        // 读取第一个字符串内容
        std::string file_name(str_len1, '\0');
        if (str_len1 > 0) {
            file.read(&file_name[0], str_len1);
        }

        if (!file.good()) {
            file.close();
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }

        // 读取第二个字符串（compressed_file_name）长度（4字节）
        uint32_t str_len2;
        file.read(reinterpret_cast<char*>(&str_len2), sizeof(uint32_t));
        if (static_cast<uint64_t>(file.tellg()) + str_len2 > metadata_end) {
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }

        if (!file.good()) {
            file.close();
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }

        // 读取第二个字符串内容
        std::string compressed_file_name(str_len2, '\0');
        if (str_len2 > 0) {
            file.read(&compressed_file_name[0], str_len2);
        }

        if (!file.good()) {
            file.close();
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }

        // 组合完整数据
        temp_data.insert(temp_data.end(), reinterpret_cast<const uint8_t*>(&str_len1),
                         reinterpret_cast<const uint8_t*>(&str_len1) + sizeof(uint32_t));
        temp_data.insert(temp_data.end(), file_name.begin(), file_name.end());
        temp_data.insert(temp_data.end(), reinterpret_cast<const uint8_t*>(&str_len2),
                         reinterpret_cast<const uint8_t*>(&str_len2) + sizeof(uint32_t));
        temp_data.insert(temp_data.end(), compressed_file_name.begin(), compressed_file_name.end());

        // 反序列化文件元数据
        FileMetadata file_meta;
        ret = Serializer::DeserializeFileMetadata(temp_data, file_meta);
        if (ret != ErrorCode::SUCCESS) {
            file.close();
            return ret;
        }
        if (file_meta.volume_id != volume_meta.volume_id ||
            file_meta.inode_id == INVALID_INODE_ID ||
            file_meta.chunk_count == 0 || file_meta.chunk_index >= file_meta.chunk_count ||
            (file_meta.next_volume_id == INVALID_VOLUME_ID) !=
                (file_meta.next_inode_id == INVALID_INODE_ID) ||
            (file_meta.chunk_index + 1 == file_meta.chunk_count) !=
                (file_meta.next_volume_id == INVALID_VOLUME_ID) ||
            file_meta.total_file_size < file_meta.file_size ||
            file_meta.compression_algorithm != CompressionAlgorithm::ZSTD ||
            file_meta.offset_in_volume < volume_meta.user_data_offset ||
            file_meta.offset_in_volume - volume_meta.user_data_offset >
                volume_meta.user_data_size ||
            file_meta.compressed_size >
                volume_meta.user_data_size -
                    (file_meta.offset_in_volume - volume_meta.user_data_offset)) {
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }
        for (const auto& existing : parsed_files) {
            if (existing.inode_id == file_meta.inode_id) return ErrorCode::INVALID_VOLUME_FORMAT;
        }
        parsed_files.push_back(file_meta);
    }

    file.close();

    // 添加到已挂载卷镜像列表
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (const auto& file_meta : parsed_files) {
            file_metadata_cache_[{file_meta.volume_id, file_meta.inode_id}] = file_meta;
        }
        mounted_volumes_[volume_meta.volume_id] = volume_meta;
        mounted_volume_paths_[volume_meta.volume_id] = volume_path;
    }

    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::UnmountVolume(uint64_t volume_id) {
    std::lock_guard<std::mutex> lock(state_mutex_);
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
    mounted_volumes_.erase(it);
    mounted_volume_paths_.erase(volume_id);
    read_cache_.RemoveVolume(volume_id);

    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::ReadFile(uint64_t volume_id, uint64_t inode_id, std::string& output_path) {
    // 仅服务已打包并挂载的卷。未打包（pending）文件不提供读取：
    // MDS 保证文件刻入光盘前不会把访问请求路由到光盘节点。
    if (volume_id == INVALID_VOLUME_ID) {
        return ErrorCode::INVALID_VOLUME_ID;
    }

    // 锁内拷贝 I/O 所需字段，实际 I/O 在锁外执行
    uint64_t offset_in_volume;
    uint64_t compressed_size;
    std::string file_name;
    std::string volume_path;
    uint64_t expected_size;

    {
        std::lock_guard<std::mutex> lock(state_mutex_);

        auto it = file_metadata_cache_.find({volume_id, inode_id});
        if (it == file_metadata_cache_.end()) {
            return ErrorCode::INODE_NOT_FOUND;
        }

        const FileMetadata& file_meta = it->second;
        expected_size = file_meta.file_size;

        auto volume_it = mounted_volumes_.find(file_meta.volume_id);
        if (volume_it == mounted_volumes_.end()) {
            return ErrorCode::VOLUME_NOT_FOUND;
        }

        // 拷贝 I/O 所需的字段
        volume_path = mounted_volume_paths_.at(volume_id);
        offset_in_volume = file_meta.offset_in_volume;
        compressed_size = file_meta.compressed_size;
        file_name = file_meta.file_name;
    }
    // 锁在此处释放，后续 I/O 不再持锁

    // 生成输出文件路径
    output_path = temp_dir_ + "file_" + std::to_string(volume_id) + "_" +
        std::to_string(inode_id) + "_" + file_name;

    const VolumeInodeKey cache_key{volume_id, inode_id};

    std::vector<uint8_t> decompressed_content;
    if (read_cache_.GetRaw(cache_key, decompressed_content)) {
        if (decompressed_content.size() != expected_size) {
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }
        return AsyncWriteAll(output_path, decompressed_content);
    }

    std::vector<uint8_t> compressed_content;
    if (read_cache_.GetCompressed(cache_key, compressed_content)) {
        ErrorCode ret = CompressionUtils::DecompressDataZstd(compressed_content,
                                                             decompressed_content);
        if (ret != ErrorCode::SUCCESS) {
            return ret;
        }
        if (decompressed_content.size() != expected_size) {
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }
        read_cache_.PutRaw(cache_key, decompressed_content);
        return AsyncWriteAll(output_path, decompressed_content);
    }

    std::string cached_volume_path;
    if (read_cache_.GetVolumePath(volume_id, cached_volume_path)) {
        volume_path = cached_volume_path;
    } else {
        const std::string volume_cache_dir = temp_dir_ + "read_volume_cache";
        ErrorCode cache_ret = read_cache_.CacheVolumeImage(volume_id,
                                                           volume_path,
                                                           volume_cache_dir,
                                                           cached_volume_path);
        if (cache_ret != ErrorCode::SUCCESS) {
            return cache_ret;
        }
        if (!cached_volume_path.empty()) {
            volume_path = cached_volume_path;
        }
    }

    // 读取压缩文件内容
    ErrorCode ret = AsyncReadAt(volume_path,
                                offset_in_volume,
                                compressed_size,
                                compressed_content);
    if (ret != ErrorCode::SUCCESS) {
        return ret;
    }
    read_cache_.PutCompressed(cache_key, compressed_content);

    // zstd 解压数据
    ret = CompressionUtils::DecompressDataZstd(compressed_content,
                                                decompressed_content);
    if (ret != ErrorCode::SUCCESS) {
        return ret;
    }
    if (decompressed_content.size() != expected_size) {
        return ErrorCode::INVALID_VOLUME_FORMAT;
    }
    read_cache_.PutRaw(cache_key, decompressed_content);

    // 写入到输出文件
    return AsyncWriteAll(output_path, decompressed_content);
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
            file << "分片序号: " << file_meta.chunk_index << "/" << file_meta.chunk_count << "\n";
            file << "下一分片: (" << file_meta.next_volume_id << ", "
                 << file_meta.next_inode_id << ")\n";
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
