#pragma once

#include "compression_utils.h"
#include <cstdint>
#include <ctime>
#include <string>
#include <functional>

/**
 * @file volume_metadata.h
 * @brief 卷镜像和文件元数据定义
 */

namespace volumemanager {

// 魔数标识 "VIMG"
constexpr uint64_t MAGIC_NUMBER = 0x56494D47ULL;
// v4: 文件分片元数据；user_data_offset/user_data_size/offset_in_volume 扩宽为 64 位。
constexpr uint32_t CURRENT_VERSION = 4;
// 卷镜像头固定大小（字节），须与 Serializer::SerializeVolumeMetadata 的写入顺序一致
constexpr uint32_t VOLUME_METADATA_SIZE = 8 + 4 + 8 + 8 + 4 + 4 + 4 + 4 + 8 + 8 + 4;
// 文件元数据固定部分大小（字节），即两个字符串之前的定长字段
constexpr uint32_t FILE_METADATA_FIXED_SIZE =
    8 + 8 + 8 + 8 + 8 + 4 + sizeof(time_t) + 1 + 1 + 1 + 8 + 4 + 4 + 8 + 8;
// 非法卷镜像ID
constexpr uint64_t INVALID_VOLUME_ID = 0ULL;
// 非法inode ID
constexpr uint64_t INVALID_INODE_ID = 0ULL;

/**
 * @brief 卷镜像元数据结构
 */
struct VolumeMetadata {
    uint64_t magic_number;        // 魔数标识 "VIMG" (0x56494D47)
    uint32_t version;              // 卷镜像格式版本号
    uint64_t volume_id;           // 全局唯一的卷镜像ID
    uint64_t volume_size;         // 卷镜像总大小
    uint32_t metadata_offset;     // 元数据区偏移
    uint32_t metadata_size;        // 元数据区大小
    uint32_t directory_offset;     // 目录数据区偏移
    uint32_t directory_size;       // 目录数据区大小
    uint64_t user_data_offset;     // 用户数据区偏移
    uint64_t user_data_size;       // 用户数据区大小
    uint32_t file_count;           // 文件数量

    /**
     * @brief 构造函数，初始化默认值
     */
    VolumeMetadata()
        : magic_number(MAGIC_NUMBER)
        , version(CURRENT_VERSION)
        , volume_id(INVALID_VOLUME_ID)
        , volume_size(0)
        , metadata_offset(0)
        , metadata_size(0)
        , directory_offset(0)
        , directory_size(0)
        , user_data_offset(0)
        , user_data_size(0)
        , file_count(0) {}
};

/**
 * @brief 文件元数据结构（Linux文件系统标准元数据）
 */
struct FileMetadata {
    uint64_t inode_id;               // 卷内 inode ID；同一文件的所有分片使用同一个值
    uint64_t file_size;              // 本分片的原始字节数
    uint64_t compressed_size;         // 压缩后文件大小
    uint64_t volume_id;               // 所属的卷镜像ID，未封装时为非法值
    uint64_t offset_in_volume;       // 在卷镜像中的绝对偏移量，未封装时无意义
    std::string file_name;           // 原始文件名（不含路径）
    std::string compressed_file_name;  // 压缩文件名
    uint32_t file_mode;              // 文件权限和类型信息（st_mode）
    time_t last_modified;            // 最后修改时间（st_mtime）
    bool is_directory;               // 是否为目录
    bool is_compressed;              // 是否为压缩文件
    CompressionAlgorithm compression_algorithm;  // 压缩算法
    uint64_t total_file_size;        // 完整逻辑文件大小
    uint32_t chunk_index;            // 从 0 开始的分片序号
    uint32_t chunk_count;            // 分片总数
    uint64_t next_volume_id;         // 下一片所在卷；0 表示最后一片
    uint64_t next_inode_id;          // 下一片卷内 inode；0 表示最后一片

    /**
     * @brief 构造函数，初始化默认值
     */
    FileMetadata()
        : inode_id(INVALID_INODE_ID)
        , file_size(0)
        , compressed_size(0)
        , volume_id(INVALID_VOLUME_ID)
        , offset_in_volume(0)
        , file_mode(0)
        , last_modified(0)
        , is_directory(false)
        , is_compressed(false)
        , compression_algorithm(CompressionAlgorithm::ZSTD)
        , total_file_size(0)
        , chunk_index(0)
        , chunk_count(1)
        , next_volume_id(INVALID_VOLUME_ID)
        , next_inode_id(INVALID_INODE_ID) {}
};

struct VolumeInodeKey {
    uint64_t volume_id;
    uint64_t inode_id;

    bool operator==(const VolumeInodeKey& other) const {
        return volume_id == other.volume_id && inode_id == other.inode_id;
    }
};

struct VolumeInodeKeyHash {
    size_t operator()(const VolumeInodeKey& key) const {
        const size_t a = std::hash<uint64_t>{}(key.volume_id);
        const size_t b = std::hash<uint64_t>{}(key.inode_id);
        return a ^ (b + 0x9e3779b9 + (a << 6) + (a >> 2));
    }
};

/**
 * @brief 原始文件缓存条目
 *
 * 在缓存模式下，AddFileToCollect 读取文件后不立即压缩，
 * 而是将原始数据暂存于此。FlushCache 时批量压缩所有条目。
 */
struct RawFileCacheEntry {
    FileMetadata metadata;               // 文件元数据（compressed_size 在压缩前为 0）
    std::vector<uint8_t> raw_data;       // 原始未压缩文件内容
    std::vector<uint8_t> compressed_data; // 压缩后内容（FlushCache 后填充）
    bool is_compressed;                   // true 表示已压缩，compressed_data 有效

    RawFileCacheEntry()
        : is_compressed(false) {}

    /// 返回当前占用的内存字节数
    uint64_t MemoryFootprint() const {
        return is_compressed ? compressed_data.size() : raw_data.size();
    }
};

} // namespace volumemanager
