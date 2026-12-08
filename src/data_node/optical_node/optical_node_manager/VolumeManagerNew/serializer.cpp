#include "serializer.h"
#include "slice_volume_planner.h"
#include <cstring>
#include <stdexcept>
#include <iostream>

namespace volumemanager {

// 卷镜像头/文件条目固定大小由 volume_metadata.h 统一定义

template <typename T>
void AppendValue(const T& value, std::vector<uint8_t>& output) {
    const uint8_t* bytes = reinterpret_cast<const uint8_t*>(&value);
    output.insert(output.end(), bytes, bytes + sizeof(value));
}

template <typename T>
void ReadValue(const std::vector<uint8_t>& input, uint32_t& offset, T& value) {
    std::memcpy(&value, input.data() + offset, sizeof(value));
    offset += sizeof(value);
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

void Serializer::WriteString(const std::string& str, std::vector<uint8_t>& output) {
    uint32_t length = static_cast<uint32_t>(str.size());
    output.reserve(output.size() + sizeof(uint32_t) + length);

    // 写入字符串长度
    const uint8_t* length_ptr = reinterpret_cast<const uint8_t*>(&length);
    output.insert(output.end(), length_ptr, length_ptr + sizeof(uint32_t));

    // 写入字符串内容
    if (!str.empty()) {
        output.insert(output.end(), str.begin(), str.end());
    }
}

ErrorCode Serializer::ReadString(const std::vector<uint8_t>& input,
                                   uint32_t& offset,
                                   std::string& str) {
    if (offset + sizeof(uint32_t) > input.size()) {
        return ErrorCode::SERIALIZATION_ERROR;
    }

    // 读取字符串长度
    uint32_t length;
    std::memcpy(&length, input.data() + offset, sizeof(uint32_t));
    offset += sizeof(uint32_t);

    if (length > input.size() - offset) {
        return ErrorCode::SERIALIZATION_ERROR;
    }

    // 读取字符串内容
    str.assign(reinterpret_cast<const char*>(input.data() + offset), length);
    offset += length;

    return ErrorCode::SUCCESS;
}

ErrorCode Serializer::SerializeFileMetadata(const FileMetadata& metadata,
                                              std::vector<uint8_t>& output) {
    uint32_t bytes;
    if (metadata.volume_table.size() > MAX_VOLUMES_PER_FILE ||
        SliceRecordMetadataSize(metadata.file_name.size(), metadata.compressed_file_name.size(),
                                metadata.volume_table.size(), bytes) != ErrorCode::SUCCESS)
        return ErrorCode::VOLUME_FULL;
    output.clear();
    output.reserve(bytes);

    // 写入inode_id（8字节）
    const uint8_t* ptr = reinterpret_cast<const uint8_t*>(&metadata.inode_id);
    output.insert(output.end(), ptr, ptr + sizeof(uint64_t));

    // 写入file_size（8字节）
    ptr = reinterpret_cast<const uint8_t*>(&metadata.file_size);
    output.insert(output.end(), ptr, ptr + sizeof(uint64_t));

    // 写入compressed_size（8字节）
    ptr = reinterpret_cast<const uint8_t*>(&metadata.compressed_size);
    output.insert(output.end(), ptr, ptr + sizeof(uint64_t));

    // 写入volume_id（8字节）
    ptr = reinterpret_cast<const uint8_t*>(&metadata.volume_id);
    // std::cout << "序列化的volume_id" << metadata.volume_id << std::endl;
    output.insert(output.end(), ptr, ptr + sizeof(uint64_t));

    // 写入offset_in_volume（8字节）
    ptr = reinterpret_cast<const uint8_t*>(&metadata.offset_in_volume);
    output.insert(output.end(), ptr, ptr + sizeof(uint64_t));

    // 写入file_mode（4字节）
    ptr = reinterpret_cast<const uint8_t*>(&metadata.file_mode);
    output.insert(output.end(), ptr, ptr + sizeof(uint32_t));

    // 写入last_modified（8字节）
    ptr = reinterpret_cast<const uint8_t*>(&metadata.last_modified);
    output.insert(output.end(), ptr, ptr + sizeof(time_t));

    // 写入is_directory（1字节）
    output.push_back(metadata.is_directory ? 1 : 0);

    // 写入is_compressed（1字节）
    output.push_back(metadata.is_compressed ? 1 : 0);

    // 写入compression_algorithm（1字节）
    output.push_back(static_cast<uint8_t>(metadata.compression_algorithm));

    AppendValue(metadata.total_file_size, output);
    AppendValue(metadata.slice_start, output);
    AppendValue(metadata.slice_end, output);

    // 写入file_name（字符串）
    WriteString(metadata.file_name, output);

    // 写入compressed_file_name（字符串）
    WriteString(metadata.compressed_file_name, output);
    AppendValue(static_cast<uint32_t>(metadata.volume_table.size() * sizeof(uint64_t)), output);
    for (uint64_t id : metadata.volume_table) AppendValue(id, output);

    return ErrorCode::SUCCESS;
}

ErrorCode Serializer::DeserializeFileMetadata(const std::vector<uint8_t>& input,
                                              FileMetadata& metadata) {
    constexpr uint32_t FIXED_SIZE = FILE_METADATA_FIXED_SIZE;

    if (input.size() < FIXED_SIZE || input.size() > UINT32_MAX) {
        return ErrorCode::SERIALIZATION_ERROR;
    }

    uint32_t offset = 0;
    const uint8_t* ptr = input.data();

    // 读取inode_id（8字节）
    std::memcpy(&metadata.inode_id, ptr, sizeof(uint64_t));
    ptr += sizeof(uint64_t);
    offset += sizeof(uint64_t);

    // 读取file_size（8字节）
    std::memcpy(&metadata.file_size, ptr, sizeof(uint64_t));
    ptr += sizeof(uint64_t);
    offset += sizeof(uint64_t);

    // 读取compressed_size（8字节）
    std::memcpy(&metadata.compressed_size, ptr, sizeof(uint64_t));
    ptr += sizeof(uint64_t);
    offset += sizeof(uint64_t);

    // 读取volume_id（8字节）
    std::memcpy(&metadata.volume_id, ptr, sizeof(uint64_t));
    ptr += sizeof(uint64_t);
    offset += sizeof(uint64_t);

    // 读取offset_in_volume（8字节）
    std::memcpy(&metadata.offset_in_volume, ptr, sizeof(uint64_t));
    ptr += sizeof(uint64_t);
    offset += sizeof(uint64_t);

    // 读取file_mode（4字节）
    std::memcpy(&metadata.file_mode, ptr, sizeof(uint32_t));
    ptr += sizeof(uint32_t);
    offset += sizeof(uint32_t);

    // 读取last_modified（8字节）
    std::memcpy(&metadata.last_modified, ptr, sizeof(time_t));
    ptr += sizeof(time_t);
    offset += sizeof(time_t);

    // 读取is_directory（1字节）
    metadata.is_directory = (input[offset] != 0);
    offset += 1;

    // 读取is_compressed（1字节）
    metadata.is_compressed = (input[offset] != 0);
    offset += 1;

    // 读取compression_algorithm（1字节）
    metadata.compression_algorithm = static_cast<CompressionAlgorithm>(input[offset]);
    offset += 1;

    ReadValue(input, offset, metadata.total_file_size);
    ReadValue(input, offset, metadata.slice_start);
    ReadValue(input, offset, metadata.slice_end);

    // 读取file_name（字符串）
    ErrorCode ret = ReadString(input, offset, metadata.file_name);
    if (ret != ErrorCode::SUCCESS) {
        return ret;
    }

    // 读取compressed_file_name（字符串）
    ret = ReadString(input, offset, metadata.compressed_file_name);
    if (ret != ErrorCode::SUCCESS || input.size() - offset < sizeof(uint32_t))
        return ErrorCode::SERIALIZATION_ERROR;
    uint32_t length;
    ReadValue(input, offset, length);
    if (length != input.size() - offset || length % sizeof(uint64_t) ||
        length / sizeof(uint64_t) > MAX_VOLUMES_PER_FILE) return ErrorCode::SERIALIZATION_ERROR;
    metadata.volume_table.resize(length / sizeof(uint64_t));
    for (auto& id : metadata.volume_table) ReadValue(input, offset, id);
    return ErrorCode::SUCCESS;
}


bool Serializer::ValidateVolumeMetadata(const VolumeMetadata& metadata) {
    // 验证魔数
    if (metadata.magic_number != MAGIC_NUMBER) {
        return false;
    }

    // 验证版本号（仅支持当前版本）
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
