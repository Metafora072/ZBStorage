#pragma once

#include "error_codes.h"
#include <atomic>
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

// 每帧的输入和输出缓冲上限。Zstd 上下文由库单独管理。
struct FrameDecodeOptions {
    static constexpr size_t header_bytes = 4096;
    static constexpr size_t buffer_limit = 640 * 1024;
    size_t buffer_bytes = buffer_limit;
    const std::atomic<ErrorCode>* failure = nullptr;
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

    // 将非空输入压成独立帧。输入和输出区域不重叠，成功时返回实际写入长度。
    static ErrorCode CompressFrameZstd(const uint8_t* input, size_t length,
                                       uint8_t* output, size_t capacity, size_t& written,
                                       int compression_level = 3);

    // 偏移相对于当前记录。调用方保证读取范围落在记录内。
    using FrameReader = std::function<ErrorCode(uint64_t, uint8_t*, size_t)>;
    static ErrorCode FindFrameSize(const FrameReader& read, uint64_t offset,
                                   uint64_t remaining, uint64_t& length);
    // 向已打开的流写一帧。调用方负责关闭流和发布文件。
    static ErrorCode DecodeFrameToStream(const FrameReader& read, uint64_t offset, uint64_t length,
                                         uint64_t output_limit, std::FILE* file,
                                         FrameDecodeResult& result, FrameDecodeOptions options = {});
    static ErrorCode DecodeFrameToFile(const FrameReader& read, uint64_t offset, uint64_t length,
                                       uint64_t output_limit, const std::string& path,
                                       FrameDecodeResult& result);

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
};

} // namespace volumemanager
