#pragma once

#include "compression_utils.h"
#include <cstdint>
#include <string>
#include <functional>
#include <vector>

/**
 * @file volume_metadata.h
 * @brief 卷镜像和文件元数据定义
 */

namespace volumemanager {

// 魔数标识 "VIMG"
constexpr uint64_t MAGIC_NUMBER = 0x56494D47ULL;
// V4 文件记录包含分片定位信息和上层提供的原始归档字节。
constexpr uint32_t CURRENT_VERSION = 4;
// 卷镜像头固定大小（字节），须与 Serializer::SerializeVolumeMetadata 的写入顺序一致
constexpr uint32_t VOLUME_METADATA_SIZE = 8 + 4 + 8 + 8 + 4 + 4 + 4 + 4 + 8 + 8 + 4;
// V4 固定字段 + 全局元数据、卷表的两个字节长度前缀。
constexpr uint32_t FILE_METADATA_FIXED_SIZE = 5 * 8 + 3 + 8 + 2 * 4;
constexpr uint32_t FILE_METADATA_BASE_SIZE = FILE_METADATA_FIXED_SIZE + 2 * sizeof(uint32_t);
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

// 解压和定位只使用这些字段。全局元数据不参与文件读取。
struct FileRecord {
    uint64_t inode_id = INVALID_INODE_ID;
    uint64_t file_size = 0;          // 本卷分片的原始字节数
    uint64_t compressed_size = 0;
    uint64_t volume_id = INVALID_VOLUME_ID;
    uint64_t offset_in_volume = 0;   // 压缩数据的卷内绝对偏移
    bool is_directory = false;
    bool is_compressed = false;
    CompressionAlgorithm compression_algorithm = CompressionAlgorithm::ZSTD;
    uint64_t total_file_size = 0;
    uint32_t slice_start = 0;
    uint32_t slice_end = 0;          // 排他上界
    std::vector<uint64_t> volume_table; // 跨卷尾部按文件顺序保存全部卷号

    // 完整文件和跨卷尾卷都是读入口，跨卷前卷只推进分片进度。
    bool IsFrontFragment() const { return file_size < total_file_size && volume_table.empty(); }
};

struct FileMetadata : FileRecord {
    std::string global_metadata;     // 上层提供的任意字节，可为空，原样归档
};

// 挂载索引只记录全局元数据的位置，GetFileMetadata 按需读取。
struct FileIndex : FileRecord {
    uint32_t global_offset = 0;
    uint32_t global_size = 0;
};

inline std::string FileIdName(uint64_t volume_id, uint64_t inode_id) {
    return "v" + std::to_string(volume_id) + "_i" + std::to_string(inode_id);
}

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

} // namespace volumemanager
