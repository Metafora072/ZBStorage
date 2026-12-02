#pragma once

#include "error_codes.h"
#include <cstdint>
#include <string>
#include <vector>

/**
 * @file compression_utils.h
 * @brief 压缩/解压缩工具类
 */

namespace volumemanager {

/// @brief 压缩算法枚举
enum class CompressionAlgorithm : uint8_t {
    ZSTD = 0,  ///< zstd 压缩
};

/**
 * @brief 压缩/解压缩工具类
 */
class CompressionUtils {
public:
    // ========================================================================
    // zstd 压缩/解压
    // ========================================================================

    /**
     * @brief zstd 压缩数据
     * @param input 输入数据
     * @param output 输出压缩数据
     * @param compression_level 压缩级别（1-22，默认3；级别越高压缩率越高但越慢）
     * @return ErrorCode 操作结果
     */
    static ErrorCode CompressDataZstd(const std::vector<uint8_t>& input,
                                       std::vector<uint8_t>& output,
                                       int compression_level = 3);

    /**
     * @brief zstd 解压数据（自动从帧头提取原始大小）
     * @param input 输入压缩数据
     * @param output 输出解压数据
     * @return ErrorCode 操作结果
     */
    static ErrorCode DecompressDataZstd(const std::vector<uint8_t>& input,
                                         std::vector<uint8_t>& output);

    /**
     * @brief zstd 压缩文件
     * @param input_path 输入文件路径
     * @param output_path 输出压缩文件路径
     * @param compression_level 压缩级别
     * @return ErrorCode 操作结果
     */
    static ErrorCode CompressFileZstd(const std::string& input_path,
                                       const std::string& output_path,
                                       int compression_level = 3);

    /**
     * @brief zstd 解压文件
     * @param input_path 输入压缩文件路径
     * @param output_path 输出解压文件路径
     * @return ErrorCode 操作结果
     */
    static ErrorCode DecompressFileZstd(const std::string& input_path,
                                         const std::string& output_path);

    // ========================================================================
    // 文件名后缀工具
    // ========================================================================

    /**
     * @brief 获取压缩文件名（追加 .zst 后缀）
     * @param original_name 原始文件名
     * @return 压缩文件名
     */
    static std::string GetCompressedFileName(const std::string& original_name);

    /**
     * @brief 从压缩文件名获取原始文件名
     * @param compressed_name 压缩文件名
     * @return 原始文件名
     */
    static std::string GetOriginalFileName(const std::string& compressed_name);

    /**
     * @brief 检查是否为压缩文件名（识别 .zst 后缀）
     * @param filename 文件名
     * @return true 如果是压缩文件名
     */
    static bool IsCompressedFileName(const std::string& filename);

    /**
     * @brief 从文件名后缀检测压缩算法
     * @param filename 文件名
     * @return CompressionAlgorithm
     */
    static CompressionAlgorithm GetAlgorithmFromFileName(const std::string& filename);

private:
    // 压缩后缀
    static constexpr const char* COMPRESSED_ZSTD_SUFFIX = ".zst";
};

} // namespace volumemanager
