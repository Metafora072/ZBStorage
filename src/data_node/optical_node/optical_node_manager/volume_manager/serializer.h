#pragma once

#include "volume_metadata.h"
#include "error_codes.h"
#include <istream>
#include <vector>

/**
 * @file serializer.h
 * @brief 序列化/反序列化接口
 */

namespace volumemanager {

/**
 * @brief 序列化器类，用于元数据的序列化和反序列化
 */
class Serializer {
public:
    /**
     * @brief 序列化卷镜像元数据
     * @param metadata 卷镜像元数据
     * @param output 输出二进制数据
     * @return ErrorCode 操作结果
     */
    static ErrorCode SerializeVolumeMetadata(const VolumeMetadata& metadata,
                                              std::vector<uint8_t>& output);

    /**
     * @brief 反序列化卷镜像元数据
     * @param input 输入二进制数据
     * @param metadata 输出卷镜像元数据
     * @return ErrorCode 操作结果
     */
    static ErrorCode DeserializeVolumeMetadata(const std::vector<uint8_t>& input,
                                              VolumeMetadata& metadata);

    /**
     * @brief 序列化文件元数据
     * @param metadata 文件元数据
     * @param output 输出二进制数据
     * @return ErrorCode 操作结果
     */
    static ErrorCode SerializeFileMetadata(const FileMetadata& metadata,
                                            std::vector<uint8_t>& output);

    /**
     * @brief 反序列化文件元数据
     * @param input 输入二进制数据
     * @param metadata 输出文件元数据
     * @return ErrorCode 操作结果
     */
    static ErrorCode DeserializeFileMetadata(const std::vector<uint8_t>& input,
                                            FileMetadata& metadata);

    /**
     * @brief 验证卷镜像元数据
     * @param metadata 卷镜像元数据
     * @return true 如果有效，false 如果无效
     */
    static bool ValidateVolumeMetadata(const VolumeMetadata& metadata);
    static bool ValidateFileRecord(const FileRecord& record, const VolumeMetadata& volume);

    // 从挂载流读取一条索引。cursor 是绝对偏移，end 是元数据区的排他上界。
    static ErrorCode ReadFileIndex(std::istream& input, uint64_t& cursor,
                                   uint64_t end, FileIndex& index);
};

} // namespace volumemanager
