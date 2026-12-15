#pragma once

#include "error_codes.h"
#include <cstdio>
#include <cstdint>
#include <functional>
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

struct FrameDecodeResult {
    uint64_t compressed_bytes = 0;
    uint64_t frame_count = 0;
    uint64_t output_bytes = 0;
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

    // 偏移相对于当前记录。调用方保证读取范围落在记录内。
    using FrameReader = std::function<ErrorCode(uint64_t, uint8_t*, size_t)>;
    static ErrorCode FindFrameSize(const FrameReader& read, uint64_t offset,
                                   uint64_t remaining, uint64_t& length);
    // 向已打开的流写一帧。调用方负责关闭流和发布文件。
    static ErrorCode DecodeFrameToStream(const FrameReader& read, uint64_t offset, uint64_t length,
                                         uint64_t output_limit, std::FILE* file,
                                         FrameDecodeResult& result,
                                         std::vector<uint8_t>* raw_cache = nullptr);
    static ErrorCode DecodeFrameToFile(const FrameReader& read, uint64_t offset, uint64_t length,
                                       uint64_t output_limit, const std::string& path,
                                       FrameDecodeResult& result,
                                       std::vector<uint8_t>* raw_cache = nullptr);

    /**
     * @brief 解压连续的完整 zstd 帧
     * @param input 输入压缩数据
     * @param output 输出解压数据
     * @return ErrorCode 操作结果
     */
    static ErrorCode DecompressDataZstd(const std::vector<uint8_t>& input,
                                         std::vector<uint8_t>& output);

    // 精确消费输入并校验解压总长。仅成功时发布输出和统计。
    static ErrorCode DecompressFramesToMemory(const std::vector<uint8_t>& input,
                                              uint64_t expected_size,
                                              std::vector<uint8_t>& output,
                                              FrameDecodeResult& result);
    static ErrorCode DecompressFramesToFile(const std::string& input_path,
                                            uint64_t offset, uint64_t compressed_size,
                                            uint64_t expected_size,
                                            const std::string& output_path,
                                            FrameDecodeResult& result);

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
