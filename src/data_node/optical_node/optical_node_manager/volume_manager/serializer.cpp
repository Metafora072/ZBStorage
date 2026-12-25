#include "serializer.h"
#include "slice_volume_planner.h"
#include <cstring>
#include <array>
#include <unordered_set>

namespace volumemanager {

// 卷镜像头/文件条目固定大小由 volume_metadata.h 统一定义

template <typename T>
void AppendValue(const T& value, std::vector<uint8_t>& output) {
    const uint8_t* bytes = reinterpret_cast<const uint8_t*>(&value);
    output.insert(output.end(), bytes, bytes + sizeof(value));
}

template <typename T>
void ReadValue(const uint8_t*& input, T& value) {
    std::memcpy(&value, input, sizeof(value));
    input += sizeof(value);
}

ErrorCode Serializer::SerializeVolumeMetadata(const VolumeMetadata& metadata,
                                                std::vector<uint8_t>& output) {
    output.resize(VOLUME_METADATA_SIZE);

    uint8_t* ptr = output.data();

    // 写入魔数（8字节）
    std::memcpy(ptr, &metadata.magic_number, sizeof(uint64_t));
    ptr += sizeof(uint64_t);

    // 写入版本号（4字节）
    std::memcpy(ptr, &metadata.version, sizeof(uint32_t));
    ptr += sizeof(uint32_t);

    // 写入卷镜像ID（8字节）
    std::memcpy(ptr, &metadata.volume_id, sizeof(uint64_t));
    ptr += sizeof(uint64_t);

    // 写入卷镜像总大小（8字节）
    std::memcpy(ptr, &metadata.volume_size, sizeof(uint64_t));
    ptr += sizeof(uint64_t);

    // 写入元数据区偏移（4字节）
    std::memcpy(ptr, &metadata.metadata_offset, sizeof(uint32_t));
    ptr += sizeof(uint32_t);

    // 写入元数据区大小（4字节）
    std::memcpy(ptr, &metadata.metadata_size, sizeof(uint32_t));
    ptr += sizeof(uint32_t);

    // 写入目录数据区偏移（4字节）
    std::memcpy(ptr, &metadata.directory_offset, sizeof(uint32_t));
    ptr += sizeof(uint32_t);

    // 写入目录数据区大小（4字节）
    std::memcpy(ptr, &metadata.directory_size, sizeof(uint32_t));
    ptr += sizeof(uint32_t);

    // 写入用户数据区偏移（8字节）
    std::memcpy(ptr, &metadata.user_data_offset, sizeof(uint64_t));
    ptr += sizeof(uint64_t);

    // 写入用户数据区大小（8字节）
    std::memcpy(ptr, &metadata.user_data_size, sizeof(uint64_t));
    ptr += sizeof(uint64_t);

    // 写入文件数量（4字节）
    std::memcpy(ptr, &metadata.file_count, sizeof(uint32_t));

    return ErrorCode::SUCCESS;
}

ErrorCode Serializer::DeserializeVolumeMetadata(const std::vector<uint8_t>& input,
                                                VolumeMetadata& metadata) {
    if (input.size() < VOLUME_METADATA_SIZE) {
        return ErrorCode::SERIALIZATION_ERROR;
    }

    const uint8_t* ptr = input.data();

    // 读取魔数（8字节）
    std::memcpy(&metadata.magic_number, ptr, sizeof(uint64_t));
    ptr += sizeof(uint64_t);

    // 读取版本号（4字节）
    std::memcpy(&metadata.version, ptr, sizeof(uint32_t));
    ptr += sizeof(uint32_t);

    // 读取卷镜像ID（8字节）
    std::memcpy(&metadata.volume_id, ptr, sizeof(uint64_t));
    ptr += sizeof(uint64_t);

    // 读取卷镜像总大小（8字节）
    std::memcpy(&metadata.volume_size, ptr, sizeof(uint64_t));
    ptr += sizeof(uint64_t);

    // 读取元数据区偏移（4字节）
    std::memcpy(&metadata.metadata_offset, ptr, sizeof(uint32_t));
    ptr += sizeof(uint32_t);

    // 读取元数据区大小（4字节）
    std::memcpy(&metadata.metadata_size, ptr, sizeof(uint32_t));
    ptr += sizeof(uint32_t);

    // 读取目录数据区偏移（4字节）
    std::memcpy(&metadata.directory_offset, ptr, sizeof(uint32_t));
    ptr += sizeof(uint32_t);

    // 读取目录数据区大小（4字节）
    std::memcpy(&metadata.directory_size, ptr, sizeof(uint32_t));
    ptr += sizeof(uint32_t);

    // 读取用户数据区偏移（8字节）
    std::memcpy(&metadata.user_data_offset, ptr, sizeof(uint64_t));
    ptr += sizeof(uint64_t);

    // 读取用户数据区大小（8字节）
    std::memcpy(&metadata.user_data_size, ptr, sizeof(uint64_t));
    ptr += sizeof(uint64_t);

    // 读取文件数量（4字节）
    std::memcpy(&metadata.file_count, ptr, sizeof(uint32_t));

    return ErrorCode::SUCCESS;
}

namespace {
void ReadFixed(const uint8_t* p, FileRecord& record) {
    ReadValue(p, record.inode_id);
    ReadValue(p, record.file_size);
    ReadValue(p, record.compressed_size);
    ReadValue(p, record.volume_id);
    ReadValue(p, record.offset_in_volume);
    record.is_directory = *p++ != 0;
    record.is_compressed = *p++ != 0;
    record.compression_algorithm = static_cast<CompressionAlgorithm>(*p++);
    ReadValue(p, record.total_file_size);
    ReadValue(p, record.slice_start);
    ReadValue(p, record.slice_end);
}

bool ValidTableLength(uint32_t bytes) {
    return bytes % sizeof(uint64_t) == 0 && bytes / sizeof(uint64_t) <= MAX_VOLUMES_PER_FILE;
}
} // namespace

ErrorCode Serializer::SerializeFileMetadata(const FileMetadata& metadata,
                                             std::vector<uint8_t>& output) {
    uint32_t bytes;
    if (SliceRecordMetadataSize(metadata.global_metadata.size(), metadata.volume_table.size(),
                                bytes) != ErrorCode::SUCCESS)
        return ErrorCode::VOLUME_FULL;
    output.clear();
    output.reserve(bytes);
    AppendValue(metadata.inode_id, output);
    AppendValue(metadata.file_size, output);
    AppendValue(metadata.compressed_size, output);
    AppendValue(metadata.volume_id, output);
    AppendValue(metadata.offset_in_volume, output);
    output.push_back(metadata.is_directory);
    output.push_back(metadata.is_compressed);
    output.push_back(static_cast<uint8_t>(metadata.compression_algorithm));
    AppendValue(metadata.total_file_size, output);
    AppendValue(metadata.slice_start, output);
    AppendValue(metadata.slice_end, output);
    AppendValue(static_cast<uint32_t>(metadata.global_metadata.size()), output);
    output.insert(output.end(), metadata.global_metadata.begin(), metadata.global_metadata.end());
    AppendValue(static_cast<uint32_t>(metadata.volume_table.size() * sizeof(uint64_t)), output);
    for (auto id : metadata.volume_table) AppendValue(id, output);
    return output.size() == bytes ? ErrorCode::SUCCESS : ErrorCode::SERIALIZATION_ERROR;
}

ErrorCode Serializer::DeserializeFileMetadata(const std::vector<uint8_t>& input,
                                               FileMetadata& metadata) {
    if (input.size() < FILE_METADATA_BASE_SIZE || input.size() > UINT32_MAX)
        return ErrorCode::SERIALIZATION_ERROR;
    const uint8_t* p = input.data() + FILE_METADATA_FIXED_SIZE;
    uint32_t global_size, table_size;
    ReadValue(p, global_size);
    const size_t remaining = input.size() - FILE_METADATA_BASE_SIZE;
    if (global_size > remaining) return ErrorCode::SERIALIZATION_ERROR;
    const char* global = reinterpret_cast<const char*>(p);
    p += global_size;
    ReadValue(p, table_size);
    if (table_size != remaining - global_size || !ValidTableLength(table_size))
        return ErrorCode::SERIALIZATION_ERROR;

    ReadFixed(input.data(), metadata);
    metadata.global_metadata.assign(global, global_size);
    metadata.volume_table.resize(table_size / sizeof(uint64_t));
    if (table_size) std::memcpy(metadata.volume_table.data(), p, table_size);
    return ErrorCode::SUCCESS;
}

ErrorCode Serializer::ReadFileIndex(std::istream& input, uint64_t& cursor,
                                    uint64_t end, FileIndex& index) {
    if (cursor > end || end > UINT32_MAX || end - cursor < FILE_METADATA_BASE_SIZE)
        return ErrorCode::INVALID_VOLUME_FORMAT;
    auto read = [&](void* dst, uint32_t bytes) {
        if (bytes > end - cursor || !input.read(static_cast<char*>(dst), bytes)) return false;
        cursor += bytes;
        return true;
    };
    std::array<uint8_t, FILE_METADATA_FIXED_SIZE> fixed;
    if (!read(fixed.data(), fixed.size())) return ErrorCode::INVALID_VOLUME_FORMAT;
    ReadFixed(fixed.data(), index);
    // 只定位归档字节，先验证边界再跳过，避免按不可信长度分配。
    if (!read(&index.global_size, sizeof(index.global_size)) ||
        index.global_size > end - cursor - sizeof(uint32_t))
        return ErrorCode::INVALID_VOLUME_FORMAT;
    index.global_offset = static_cast<uint32_t>(cursor);
    if (index.global_size && !input.seekg(index.global_size, std::ios::cur))
        return ErrorCode::INVALID_VOLUME_FORMAT;
    cursor += index.global_size;

    uint32_t bytes;
    if (!read(&bytes, sizeof(bytes)) || !ValidTableLength(bytes) || bytes > end - cursor)
        return ErrorCode::INVALID_VOLUME_FORMAT;
    index.volume_table.resize(bytes / sizeof(uint64_t));
    if (bytes && !read(index.volume_table.data(), bytes)) return ErrorCode::INVALID_VOLUME_FORMAT;
    return ErrorCode::SUCCESS;
}

bool Serializer::ValidateFileRecord(const FileRecord& m, const VolumeMetadata& volume) {
    if (!m.inode_id || m.volume_id != volume.volume_id || m.file_size > m.total_file_size ||
        m.compression_algorithm != CompressionAlgorithm::ZSTD ||
        m.offset_in_volume < volume.user_data_offset ||
        m.offset_in_volume - volume.user_data_offset > volume.user_data_size ||
        m.compressed_size > volume.user_data_size - (m.offset_in_volume - volume.user_data_offset)) return false;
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

bool Serializer::ValidateVolumeMetadata(const VolumeMetadata& metadata) {
    // 验证魔数
    if (metadata.magic_number != MAGIC_NUMBER) {
        return false;
    }

    // 验证卷镜像格式版本
    if (metadata.version != CURRENT_VERSION) {
        return false;
    }

    // 验证卷镜像ID
    if (metadata.volume_id == INVALID_VOLUME_ID) {
        return false;
    }

    // 验证各区域偏移和大小的合法性
    // 元数据区偏移应该大于等于卷镜像头大小（VOLUME_METADATA_SIZE）
    if (metadata.metadata_offset < VOLUME_METADATA_SIZE) {
        return false;
    }

    // 目录区偏移应该大于元数据区结束位置
    uint64_t metadata_end = static_cast<uint64_t>(metadata.metadata_offset) + metadata.metadata_size;
    if (metadata.directory_offset < metadata_end) {
        return false;
    }

    // 用户数据区偏移应该大于目录区结束位置
    uint64_t directory_end = static_cast<uint64_t>(metadata.directory_offset) + metadata.directory_size;
    if (metadata.user_data_offset < directory_end) {
        return false;
    }

    // 用户数据区结束位置应该不超过卷镜像总大小（64 位运算，避免溢出）
    if (metadata.user_data_offset > metadata.volume_size ||
        metadata.user_data_size > metadata.volume_size - metadata.user_data_offset) {
        return false;
    }

    return true;
}

} // namespace volumemanager
