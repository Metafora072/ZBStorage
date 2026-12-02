#include "volume_manager.h"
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


VolumeManager::VolumeManager(uint64_t volume_size, double size_threshold)
    : base_path_("./")
    , temp_dir_("/tmp/volume_manager/")
    , pending_size_(0)
    , volume_size_(volume_size)
    , size_threshold_(size_threshold)
    , raw_cache_size_(0)
    , max_raw_cache_size_(256 * 1024 * 1024)
    , cache_enabled_(true) {

    // 限制阈值在合理范围内
    if (size_threshold_ <= 0.0 || size_threshold_ > 1.0) {
        size_threshold_ = 0.9;
    }

    // 初始化临时目录
    InitializeTempDir();
}

VolumeManager::~VolumeManager() {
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
    pack_reporter_ = reporter;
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
    return PackVolumeInternal(PackTrigger::Manual, output_path);
}

ErrorCode VolumeManager::PackVolumeInternal(PackTrigger trigger, std::string& output_path)
{
    std::lock_guard<std::mutex> pack_guard(pack_mutex_);

    // 自动刷新缓存：确保所有 compressed_size 已知、临时文件已就位
    {
        ErrorCode flush_ret = FlushCache();
        if (flush_ret != ErrorCode::SUCCESS) {
            return flush_ret;
        }
    }

    std::lock_guard<std::mutex> state_guard(state_mutex_);

    if (pending_files_.empty()) {
        return ErrorCode::INVALID_PARAMETER;
    }

    // 准备卷镜像元数据
    VolumeMetadata volume_meta;
    volume_meta.volume_id = GenerateVolumeId();
    volume_meta.volume_size = volume_size_;
    volume_meta.file_count = static_cast<uint32_t>(pending_files_.size());

    // 计算各数据区大小
    uint32_t metadata_offset = 56; // 卷镜像头固定大小56字节
    uint64_t metadata_size = 0;

    // 计算元数据区大小
    for (auto& file_meta : pending_files_) {
        std::vector<uint8_t> serialized;
        file_meta.volume_id = volume_meta.volume_id;
        ErrorCode ret = Serializer::SerializeFileMetadata(file_meta, serialized);
        if (ret != ErrorCode::SUCCESS) {
            return ret;
        }
        metadata_size += serialized.size();
    }

    if (metadata_size > UINT32_MAX || metadata_offset + metadata_size > volume_size_ ||
        metadata_offset + metadata_size > UINT32_MAX) {
        return ErrorCode::VOLUME_FULL;
    }

    uint32_t directory_offset = metadata_offset + metadata_size;
    uint32_t directory_size = 0; // 暂不处理目录数据
    uint32_t user_data_offset = directory_offset + directory_size;
    uint64_t user_data_size = 0;

    // 计算用户数据区大小并设置偏移（使用压缩后大小）
    for (auto& file_meta : pending_files_) {
        file_meta.offset_in_volume = user_data_offset + user_data_size;
        user_data_size += file_meta.compressed_size;
    }

    if (user_data_offset + user_data_size > volume_size_ ||
        user_data_offset + user_data_size > UINT32_MAX) {
        return ErrorCode::VOLUME_FULL;
    }

    // 设置卷镜像元数据
    volume_meta.metadata_offset = metadata_offset;
    volume_meta.metadata_size = metadata_size;
    volume_meta.directory_offset = directory_offset;
    volume_meta.directory_size = directory_size;
    volume_meta.user_data_offset = user_data_offset;
    volume_meta.user_data_size = user_data_size;

    // 生成卷镜像文件路径
    output_path = temp_dir_ + "volume_" + std::to_string(volume_meta.volume_id) + ".vimg";

    // 序列化并写入卷镜像头
    std::vector<uint8_t> volume_data;
    ErrorCode ret = Serializer::SerializeVolumeMetadata(volume_meta, volume_data);
    if (ret != ErrorCode::SUCCESS) {
        return ret;
    }
    ret = AsyncWriteAll(output_path, volume_data);
    if (ret != ErrorCode::SUCCESS) {
        return ret;
    }

    // 先把文件元数据区写入到卷镜像中
    uint64_t metadata_write_offset = metadata_offset;
    for (const auto& file_meta : pending_files_) {
        std::vector<uint8_t> file_data;
        ret = Serializer::SerializeFileMetadata(file_meta, file_data);
        if (ret != ErrorCode::SUCCESS) {
            return ret;
        }

        ret = AsyncWriteAt(output_path, metadata_write_offset, file_data);
        if (ret != ErrorCode::SUCCESS) {
            return ret;
        }

        metadata_write_offset += file_data.size();

        // 更新缓存中的文件元数据（volume_id和offset）
        auto cache_it = file_metadata_cache_.find({INVALID_VOLUME_ID, file_meta.inode_id});
        if (cache_it != file_metadata_cache_.end()) {
            file_metadata_cache_.erase(cache_it);
        }
        file_metadata_cache_[{volume_meta.volume_id, file_meta.inode_id}] = file_meta;
    }

    // 读取临时压缩文件，使用线程池并行读取
    struct TempReadResult {
        ErrorCode code = ErrorCode::SUCCESS;
        std::vector<uint8_t> data;
        std::string temp_path;
        uint64_t offset = 0;
        uint64_t inode_id = 0;
    };

    // 读取临时压缩文件
    std::vector<std::future<TempReadResult>> read_tasks;
    read_tasks.reserve(pending_files_.size());
    for (const auto& file_meta : pending_files_) {
        std::string temp_compressed_path =
            temp_dir_ + "temp_" + std::to_string(file_meta.inode_id) + ".zst";
        read_tasks.push_back(thread_pool_.Enqueue(
            [temp_compressed_path, file_meta]() {
                TempReadResult result;
                result.temp_path = temp_compressed_path;
                result.offset = file_meta.offset_in_volume;
                result.inode_id = file_meta.inode_id;
                result.code = AsyncReadAll(temp_compressed_path, result.data);
                return result;
            }));
    }

    std::vector<TempReadResult> read_results;
    read_results.reserve(read_tasks.size());
    for (auto& task : read_tasks) {
        TempReadResult result = task.get();
        if (result.code != ErrorCode::SUCCESS) {
            return result.code;
        }
        read_results.push_back(std::move(result));
    }

    // 写入用户数据区，使用线程池并行写入
    std::vector<std::future<ErrorCode>> write_tasks;
    write_tasks.reserve(read_results.size());
    for (const auto& result : read_results) {
        write_tasks.push_back(thread_pool_.Enqueue(
            [output_path, result]() {
                return AsyncWriteAt(output_path, result.offset, result.data);
            }));
    }

    for (auto& task : write_tasks) {
        ret = task.get();
        if (ret != ErrorCode::SUCCESS) {
            return ret;
        }
    }

    // 删除临时压缩文件
    for (const auto& result : read_results) {
        AsyncDeleteFile(result.temp_path);
    }

    // 挂载新创建的卷镜像
    mounted_volumes_[volume_meta.volume_id] = volume_meta;
    mounted_volume_paths_[volume_meta.volume_id] = output_path;

    // 清理缓存中已完成打包的条目
    for (const auto& file_meta : pending_files_) {
        auto cache_it = raw_file_cache_.find(file_meta.inode_id);
        if (cache_it != raw_file_cache_.end()) {
            raw_cache_size_ -= cache_it->second.MemoryFootprint();
            raw_file_cache_.erase(cache_it);
        }
    }

    // 上报打包结果（需在清空待封装文件集之前收集本次打包的 inode 列表）
    if (pack_reporter_) {
        PackReport report;
        report.trigger = trigger;
        report.result = ErrorCode::SUCCESS;
        report.volume_id = volume_meta.volume_id;
        report.volume_path = output_path;
        report.file_count = volume_meta.file_count;
        report.user_data_size = volume_meta.user_data_size;
        report.inode_ids.reserve(pending_files_.size());
        for (const auto& file_meta : pending_files_) {
            report.inode_ids.push_back(file_meta.inode_id);
            report.fragments.push_back(file_meta);
        }
        pack_reporter_->OnPackFinished(report);
    }

    // 清空待封装文件集
    pending_files_.clear();
    pending_size_ = 0;

    return ErrorCode::SUCCESS;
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

bool VolumeManager::ShouldPackVolume() const {
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (pending_files_.empty()) {
        return false;
    }

    double threshold = static_cast<double>(pending_size_) / static_cast<double>(volume_size_);
    return threshold >= size_threshold_;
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
        need_flush = (!cache_enabled_ && !raw_file_cache_.empty());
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
    return raw_file_cache_.size();
}

ErrorCode VolumeManager::FlushCache() {
    // Step 1: 快照缓存中所有未压缩条目（持锁）
    std::vector<std::pair<uint64_t, RawFileCacheEntry*>> snapshot;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (raw_file_cache_.empty()) {
            return ErrorCode::SUCCESS;
        }
        snapshot.reserve(raw_file_cache_.size());
        for (auto& kv : raw_file_cache_) {
            if (!kv.second.is_compressed) {
                snapshot.emplace_back(kv.first, &kv.second);
            }
        }
        if (snapshot.empty()) {
            return ErrorCode::SUCCESS;
        }
    }
    // state_mutex_ 释放，压缩和 I/O 在锁外执行

    // Step 2: 线程池并行压缩 + 写临时文件
    struct FlushTaskResult {
        ErrorCode code = ErrorCode::SUCCESS;
        uint64_t inode_id = 0;
        std::vector<uint8_t> compressed_data;
        uint64_t compressed_size = 0;
        std::string temp_path;
    };

    std::vector<std::future<FlushTaskResult>> futures;
    futures.reserve(snapshot.size());
    for (const auto& entry : snapshot) {
        uint64_t inode_id = entry.first;
        const RawFileCacheEntry* cache_entry = entry.second;
        std::string temp_path = temp_dir_ + "temp_" + std::to_string(inode_id) + ".zst";

        futures.push_back(thread_pool_.Enqueue(
            [inode_id, temp_path, cache_entry]() -> FlushTaskResult {
                FlushTaskResult result;
                result.inode_id = inode_id;
                result.temp_path = temp_path;

                // zstd 压缩
                ErrorCode ret = CompressionUtils::CompressDataZstd(
                    cache_entry->raw_data, result.compressed_data);
                if (ret != ErrorCode::SUCCESS) {
                    result.code = ret;
                    return result;
                }
                result.compressed_size = result.compressed_data.size();

                // 写入临时压缩文件
                ret = AsyncWriteAll(temp_path, result.compressed_data);
                if (ret != ErrorCode::SUCCESS) {
                    result.code = ret;
                    return result;
                }

                return result;
            }));
    }

    // Step 3: 收集结果，更新缓存和 pending 元数据（持锁）
    {
        std::lock_guard<std::mutex> lock(state_mutex_);

        uint64_t old_cache_bytes = 0;
        uint64_t new_cache_bytes = 0;

        for (auto& f : futures) {
            FlushTaskResult result = f.get();
            if (result.code != ErrorCode::SUCCESS) {
                return result.code;
            }

            // 更新缓存条目：保留 compressed_data，释放 raw_data
            auto cache_it = raw_file_cache_.find(result.inode_id);
            if (cache_it != raw_file_cache_.end()) {
                old_cache_bytes += cache_it->second.raw_data.size();
                cache_it->second.compressed_data = std::move(result.compressed_data);
                cache_it->second.is_compressed = true;
                cache_it->second.raw_data.clear();
                cache_it->second.raw_data.shrink_to_fit();
                new_cache_bytes += cache_it->second.compressed_data.size();
            }

            // 更新 pending_files_ 中的 compressed_size
            for (auto& pending : pending_files_) {
                if (pending.inode_id == result.inode_id) {
                    pending.compressed_size = result.compressed_size;
                    break;
                }
            }

            // 更新 file_metadata_cache_ 中的 compressed_size
            auto meta_it = file_metadata_cache_.find({INVALID_VOLUME_ID, result.inode_id});
            if (meta_it != file_metadata_cache_.end()) {
                meta_it->second.compressed_size = result.compressed_size;
            }
        }

        // 重算 pending_size_（使用实际的压缩后大小）
        pending_size_ = 0;
        for (const auto& pending : pending_files_) {
            pending_size_ += pending.compressed_size;
        }

        // 更新缓存大小追踪
        raw_cache_size_ = raw_cache_size_ - old_cache_bytes + new_cache_bytes;
    }

    return ErrorCode::SUCCESS;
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
            file_metadata_cache_.count({INVALID_VOLUME_ID, inode_id})) {
            return ErrorCode::INVALID_PARAMETER;
        }
        collecting_inode_ids_.insert(inode_id);
    }
    InodeReservation reservation(state_mutex_, collecting_inode_ids_, {inode_id});

    // 文件过大时保持原始数据按块读取；每个块是独立可解压的 zstd 帧。
    std::vector<uint8_t> size_probe;
    Serializer::SerializeFileMetadata(metadata, size_probe);
    if (metadata.file_size > 64ULL * 1024 * 1024 ||
        ZSTD_compressBound(metadata.file_size) + 56 + size_probe.size() > volume_size_) {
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
        // ====== 缓存路径：暂存原始数据，延迟压缩 ======
        uint64_t raw_size = original_content.size();
        uint64_t pending_estimate = raw_size;  // 默认保守估计

        // 单文件容量检查（在插入缓存前做，此时 original_content 仍有效）
        if (raw_size > volume_size_) {
            // raw_size 是保守估计，内联压缩确认实际大小
            std::vector<uint8_t> test_compressed;
            ErrorCode comp_ret = CompressionUtils::CompressDataZstd(
                original_content, test_compressed);
            if (comp_ret != ErrorCode::SUCCESS || test_compressed.size() > volume_size_) {
                return ErrorCode::VOLUME_FULL;
            }
            // 压缩后能放下，使用实际 compressed_size
            metadata.compressed_size = test_compressed.size();
            pending_estimate = test_compressed.size();
        } else {
            metadata.compressed_size = 0;  // 占位，FlushCache 后更新
        }

        RawFileCacheEntry cache_entry;
        cache_entry.metadata = metadata;
        cache_entry.raw_data = std::move(original_content);
        cache_entry.is_compressed = false;

        bool need_flush = false;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (raw_cache_size_ + raw_size > max_raw_cache_size_) {
                need_flush = true;
            }
            if (!need_flush) {
                raw_cache_size_ += raw_size;
                raw_file_cache_[metadata.inode_id] = std::move(cache_entry);
            }
        }

        if (need_flush) {
            ret = FlushCache();
            if (ret != ErrorCode::SUCCESS) {
                return ret;
            }
            {
                std::lock_guard<std::mutex> lock(state_mutex_);
                raw_cache_size_ += raw_size;
                raw_file_cache_[metadata.inode_id] = std::move(cache_entry);
            }
        }

        bool need_pack_overflow = false;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (pending_size_ + pending_estimate > volume_size_) {
                need_pack_overflow = true;
            }
        }

        if (need_pack_overflow) {
            ret = FlushCache();
            if (ret != ErrorCode::SUCCESS) {
                return ret;
            }
            std::string volume_path;
            ret = PackVolumeInternal(PackTrigger::AutoOverflow, volume_path);
            if (ret != ErrorCode::SUCCESS) {
                return ret;
            }
        }

        // 加入待封装集合
        bool need_pack_threshold = false;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            pending_files_.push_back(metadata);
            pending_size_ += pending_estimate;
            file_metadata_cache_[{INVALID_VOLUME_ID, metadata.inode_id}] = metadata;

            double threshold = static_cast<double>(pending_size_) / static_cast<double>(volume_size_);
            need_pack_threshold = (threshold >= size_threshold_);
        }

        if (need_pack_threshold) {
            ret = FlushCache();
            if (ret != ErrorCode::SUCCESS) {
                return ret;
            }
            std::string volume_path;
            return PackVolumeInternal(PackTrigger::AutoThreshold, volume_path);
        }
    } else {
        // ====== 旧路径：立即压缩 + 写临时文件 ======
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

        // 检查单个文件是否超过卷镜像大小限制（使用压缩后大小）
        if (metadata.compressed_size > volume_size_) {
            return ErrorCode::VOLUME_FULL;
        }

        // 检查添加后是否会超过卷镜像大小限制（使用压缩后大小）
        bool need_pack_overflow = false;
        bool need_pack_threshold = false;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (pending_size_ + metadata.compressed_size > volume_size_) {
                need_pack_overflow = true;
            }
        }

        if (need_pack_overflow) {
            // 先封装当前待封装文件集
            std::string volume_path;
            ret = PackVolumeInternal(PackTrigger::AutoOverflow, volume_path);
            if (ret != ErrorCode::SUCCESS) {
                return ret;
            }
        }

        // 添加到待封装文件集
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            pending_files_.push_back(metadata);
            pending_size_ += metadata.compressed_size;

            // 缓存文件元数据（用于后续读取）
            file_metadata_cache_[{INVALID_VOLUME_ID, metadata.inode_id}] = metadata;

            double threshold = static_cast<double>(pending_size_) / static_cast<double>(volume_size_);
            need_pack_threshold = (threshold >= size_threshold_);
        }

        // 检查是否需要封装卷镜像
        if (need_pack_threshold) {
            std::string volume_path;
            return PackVolumeInternal(PackTrigger::AutoThreshold, volume_path);
        }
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
    const uint64_t effective_capacity = std::min<uint64_t>(volume_size_, UINT32_MAX);
    if (effective_capacity <= 56 + encoded_meta.size()) {
        return ErrorCode::VOLUME_FULL;
    }
    const uint64_t payload_capacity = effective_capacity - 56 - encoded_meta.size();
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

    // 保持现有待打包顺序；大文件的每片单独占一个卷。
    {
        bool has_pending;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            has_pending = !pending_files_.empty();
        }
        if (has_pending) {
            std::string ignored;
            ErrorCode ret = PackVolumeInternal(PackTrigger::AutoOverflow, ignored);
            if (ret != ErrorCode::SUCCESS) {
                cleanup();
                return ret;
            }
        }
    }

    std::lock_guard<std::mutex> pack_guard(pack_mutex_);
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
    for (size_t i = 0; i < chunks.size(); ++i) {
        FileMetadata& chunk = chunks[i];
        chunk.volume_id = volume_ids[i];
        chunk.chunk_count = static_cast<uint32_t>(chunks.size());
        if (i + 1 < chunks.size()) {
            chunk.next_volume_id = volume_ids[i + 1];
            chunk.next_inode_id = chunk.inode_id;
        }
        std::vector<uint8_t> file_data, compressed, header;
        Serializer::SerializeFileMetadata(chunk, file_data);
        chunk.offset_in_volume = static_cast<uint32_t>(56 + file_data.size());
        Serializer::SerializeFileMetadata(chunk, file_data);
        VolumeMetadata volume;
        volume.volume_id = chunk.volume_id;
        volume.volume_size = volume_size_;
        volume.file_count = 1;
        volume.metadata_offset = 56;
        volume.metadata_size = static_cast<uint32_t>(file_data.size());
        volume.directory_offset = chunk.offset_in_volume;
        volume.user_data_offset = chunk.offset_in_volume;
        volume.user_data_size = static_cast<uint32_t>(chunk.compressed_size);
        const std::string volume_path = temp_dir_ + "volume_" + std::to_string(chunk.volume_id) + ".vimg";
        ErrorCode ret = AsyncReadAll(staged_paths[i], compressed);
        if (ret == ErrorCode::SUCCESS) ret = Serializer::SerializeVolumeMetadata(volume, header);
        if (ret == ErrorCode::SUCCESS) ret = AsyncWriteAll(volume_path, header);
        if (ret == ErrorCode::SUCCESS) ret = AsyncWriteAt(volume_path, 56, file_data);
        if (ret == ErrorCode::SUCCESS) ret = AsyncWriteAt(volume_path, chunk.offset_in_volume, compressed);
        if (ret != ErrorCode::SUCCESS) {
            AsyncDeleteFile(volume_path);
            for (const auto& path : written_volumes) AsyncDeleteFile(path);
            cleanup();
            return ret;
        }
        written_volumes.push_back(volume_path);
        written_metadata.push_back(volume);
    }
    for (size_t i = 0; i < chunks.size(); ++i) {
        const FileMetadata& chunk = chunks[i];
        const VolumeMetadata& volume = written_metadata[i];
        const std::string& volume_path = written_volumes[i];
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            mounted_volumes_[volume.volume_id] = volume;
            mounted_volume_paths_[volume.volume_id] = volume_path;
            file_metadata_cache_[{chunk.volume_id, chunk.inode_id}] = chunk;
        }
        if (pack_reporter_) {
            PackReport report;
            report.trigger = PackTrigger::AutoOverflow;
            report.result = ErrorCode::SUCCESS;
            report.volume_id = volume.volume_id;
            report.volume_path = volume_path;
            report.file_count = 1;
            report.user_data_size = volume.user_data_size;
            report.inode_ids.push_back(chunk.inode_id);
            report.fragments.push_back(chunk);
            pack_reporter_->OnPackFinished(report);
        }
    }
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
            ZSTD_compressBound(size) + 56 + encoded.size() > volume_size_) {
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
                file_metadata_cache_.count({INVALID_VOLUME_ID, id})) {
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
        bool cache_inserted = false;          // 是否已插入缓存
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
    // Step 3b（缓存模式）: 插入缓存，必要时先刷新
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

        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            for (auto& task : tasks_ex) {
                RawFileCacheEntry entry;
                entry.metadata = task.metadata;
                entry.raw_data = std::move(task.raw_data);
                entry.is_compressed = false;
                raw_cache_size_ += entry.raw_data.size();
                raw_file_cache_[task.metadata.inode_id] = std::move(entry);
                task.cache_inserted = true;
            }
        }
    }

    // ========================================================================
    // Step 4: 加入待封装集合并检查是否需要触发打包
    // ========================================================================
    bool need_pack_overflow = false;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (auto& task : tasks_ex) {
            uint64_t size_for_check = use_cache
                ? task.metadata.file_size    // 缓存模式：用原始大小保守估计
                : task.metadata.compressed_size;
            if (pending_size_ + size_for_check > volume_size_) {
                need_pack_overflow = true;
                break;
            }
        }
    }

    if (need_pack_overflow) {
        if (use_cache) {
            ErrorCode flush_ret = FlushCache();
            if (flush_ret != ErrorCode::SUCCESS) {
                return flush_ret;
            }
        }
        std::string volume_path;
        ErrorCode ret = PackVolumeInternal(PackTrigger::AutoOverflow, volume_path);
        if (ret != ErrorCode::SUCCESS) {
            return ret;
        }
    }

    bool need_pack_threshold = false;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        for (auto& task : tasks_ex) {
            uint64_t single_size = use_cache
                ? task.metadata.file_size
                : task.metadata.compressed_size;
            if (single_size > volume_size_) {
                return ErrorCode::VOLUME_FULL;
            }

            pending_files_.push_back(task.metadata);
            pending_size_ += single_size;
            file_metadata_cache_[{INVALID_VOLUME_ID, task.metadata.inode_id}] = task.metadata;
        }

        double threshold = static_cast<double>(pending_size_) /
                          static_cast<double>(volume_size_);
        need_pack_threshold = (threshold >= size_threshold_);
    }

    if (need_pack_threshold) {
        if (use_cache) {
            ErrorCode flush_ret = FlushCache();
            if (flush_ret != ErrorCode::SUCCESS) {
                return flush_ret;
            }
        }
        std::string volume_path;
        return PackVolumeInternal(PackTrigger::AutoThreshold, volume_path);
    }

    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::PackVolume(std::string& output_path) {
    return PackVolumeInternal(PackTrigger::Manual, output_path);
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
    std::vector<uint8_t> header_data(56);
    file.read(reinterpret_cast<char*>(header_data.data()), 56);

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
    if (actual_size < static_cast<uint64_t>(volume_meta.user_data_offset) +
                          volume_meta.user_data_size) {
        return ErrorCode::INVALID_VOLUME_FORMAT;
    }

    // 检查卷镜像是否已挂载
    if (mounted_volumes_.find(volume_meta.volume_id) != mounted_volumes_.end()) {
        file.close();
        return ErrorCode::INVALID_VOLUME_ID;
    }

    // 读取文件元数据区
    file.seekg(volume_meta.metadata_offset);
    constexpr uint32_t file_meta_fixed_size = 83;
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
            static_cast<uint64_t>(file_meta.offset_in_volume) + file_meta.compressed_size >
                static_cast<uint64_t>(volume_meta.user_data_offset) + volume_meta.user_data_size) {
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

    // 从已挂载列表中移除
    mounted_volumes_.erase(it);
    mounted_volume_paths_.erase(volume_id);
    read_cache_.RemoveVolume(volume_id);

    return ErrorCode::SUCCESS;
}

ErrorCode VolumeManager::ReadFile(uint64_t volume_id, uint64_t inode_id, std::string& output_path) {
    // 已打包文件：锁内拷贝字段后在锁外执行 I/O；
    // 未打包（pending）文件：全程持锁执行（防止与打包流程删临时文件/擦缓存竞争）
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

        // 未打包文件：数据在 raw 缓存（原始/压缩副本）或临时压缩文件中
        if (volume_id == INVALID_VOLUME_ID) {
            output_path = temp_dir_ + "file_" + std::to_string(inode_id) + "_" + file_meta.file_name;

            auto cache_it = raw_file_cache_.find(inode_id);
            if (cache_it != raw_file_cache_.end()) {
                const RawFileCacheEntry& entry = cache_it->second;

                // 未 FlushCache：原始数据在内存
                if (!entry.is_compressed) {
                    if (entry.raw_data.empty() && file_meta.file_size > 0) {
                        return ErrorCode::IO_ERROR; // 防御：内存副本丢失（理论不可达）
                    }
                    return AsyncWriteAll(output_path, entry.raw_data);
                }

                // 已 FlushCache：压缩数据在内存（空文件 compressed_data 为空但 file_size==0）
                if (!entry.compressed_data.empty() || file_meta.file_size == 0) {
                    std::vector<uint8_t> decompressed;
                    ErrorCode ret = CompressionUtils::DecompressDataZstd(entry.compressed_data, decompressed);
                    if (ret != ErrorCode::SUCCESS) {
                        return ret;
                    }
                    return AsyncWriteAll(output_path, decompressed);
                }
                // 防御：内存压缩副本缺失且 file_size>0，降级到临时文件
            }

            // 缓存禁用模式或内存副本缺失：读临时压缩文件
            std::string temp_path = temp_dir_ + "temp_" + std::to_string(inode_id) + ".zst";
            std::vector<uint8_t> compressed;
            ErrorCode ret = AsyncReadAll(temp_path, compressed);
            if (ret != ErrorCode::SUCCESS) {
                return ErrorCode::IO_ERROR; // 数据源（内存+临时文件）全部缺失
            }
            std::vector<uint8_t> decompressed;
            ret = CompressionUtils::DecompressDataZstd(compressed, decompressed);
            if (ret != ErrorCode::SUCCESS) {
                return ret;
            }
            return AsyncWriteAll(output_path, decompressed);
        }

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
