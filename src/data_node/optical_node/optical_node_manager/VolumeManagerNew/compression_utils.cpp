#include "compression_utils.h"
#include "async_file_io.h"
#include <cstdint>
#include <zstd.h>
#include <cstring>

namespace volumemanager {

// 工具函数声明（在utils.cpp中定义）
ErrorCode ReadFileContent(const std::string& path, std::vector<uint8_t>& content);
ErrorCode WriteFileContent(const std::string& path, const std::vector<uint8_t>& content);

// ========================================================================
// zstd 实现
// ========================================================================

ErrorCode CompressionUtils::CompressDataZstd(const std::vector<uint8_t>& input,
                                              std::vector<uint8_t>& output,
                                              int compression_level) {
    if (input.empty()) {
        output.clear();
        return ErrorCode::SUCCESS;
    }

    // 计算压缩后的缓冲区上限
    size_t bound = ZSTD_compressBound(input.size());

    try {
        output.resize(bound);
    } catch (const std::bad_alloc&) {
        return ErrorCode::OUT_OF_MEMORY;
    }

    // 执行压缩
    size_t compressed_size = ZSTD_compress(
        output.data(), bound,
        input.data(), input.size(),
        compression_level);

    if (ZSTD_isError(compressed_size)) {
        return ErrorCode::SERIALIZATION_ERROR;
    }

    output.resize(compressed_size);
    return ErrorCode::SUCCESS;
}

ErrorCode CompressionUtils::DecompressDataZstd(const std::vector<uint8_t>& input,
                                                std::vector<uint8_t>& output) {
    if (input.empty()) {
        output.clear();
        return ErrorCode::SUCCESS;
    }

    // zstd 帧头自动包含原始大小，不需要外部传入
    unsigned long long original_size = ZSTD_getFrameContentSize(
        input.data(), input.size());

    if (original_size == ZSTD_CONTENTSIZE_ERROR ||
        original_size == ZSTD_CONTENTSIZE_UNKNOWN) {
        return ErrorCode::SERIALIZATION_ERROR;
    }

    try {
        output.resize(static_cast<size_t>(original_size));
    } catch (const std::bad_alloc&) {
        return ErrorCode::OUT_OF_MEMORY;
    }

    size_t result = ZSTD_decompress(
        output.data(), original_size,
        input.data(), input.size());

    if (ZSTD_isError(result)) {
        return ErrorCode::SERIALIZATION_ERROR;
    }

    return ErrorCode::SUCCESS;
}

ErrorCode CompressionUtils::CompressFileZstd(const std::string& input_path,
                                              const std::string& output_path,
                                              int compression_level) {
    std::vector<uint8_t> input_data;
    ErrorCode ret = AsyncReadAll(input_path, input_data);
    if (ret != ErrorCode::SUCCESS) {
        return ret;
    }

    std::vector<uint8_t> compressed_data;
    ret = CompressDataZstd(input_data, compressed_data, compression_level);
    if (ret != ErrorCode::SUCCESS) {
        return ret;
    }

    return AsyncWriteAll(output_path, compressed_data);
}

ErrorCode CompressionUtils::DecompressFileZstd(const std::string& input_path,
                                                const std::string& output_path) {
    std::vector<uint8_t> compressed_data;
    ErrorCode ret = AsyncReadAll(input_path, compressed_data);
    if (ret != ErrorCode::SUCCESS) {
        return ret;
    }

    std::vector<uint8_t> decompressed_data;
    ret = DecompressDataZstd(compressed_data, decompressed_data);
    if (ret != ErrorCode::SUCCESS) {
        return ret;
    }

    return AsyncWriteAll(output_path, decompressed_data);
}

// ========================================================================
// 文件名后缀工具
// ========================================================================

std::string CompressionUtils::GetCompressedFileName(
    const std::string& original_name) {
    return original_name + COMPRESSED_ZSTD_SUFFIX;
}

std::string CompressionUtils::GetOriginalFileName(const std::string& compressed_name) {
    size_t suffix_len = strlen(COMPRESSED_ZSTD_SUFFIX);
    if (compressed_name.size() > suffix_len) {
        size_t pos = compressed_name.rfind(COMPRESSED_ZSTD_SUFFIX);
        if (pos != std::string::npos &&
            pos + suffix_len == compressed_name.size()) {
            return compressed_name.substr(0, pos);
        }
    }
    return compressed_name;
}

bool CompressionUtils::IsCompressedFileName(const std::string& filename) {
    size_t suffix_len = strlen(COMPRESSED_ZSTD_SUFFIX);
    if (filename.size() > suffix_len) {
        size_t pos = filename.rfind(COMPRESSED_ZSTD_SUFFIX);
        if (pos != std::string::npos &&
            pos + suffix_len == filename.size()) {
            return true;
        }
    }
    return false;
}

CompressionAlgorithm CompressionUtils::GetAlgorithmFromFileName(
    const std::string& filename) {
    size_t suffix_len = strlen(COMPRESSED_ZSTD_SUFFIX);
    if (filename.size() > suffix_len) {
        size_t pos = filename.rfind(COMPRESSED_ZSTD_SUFFIX);
        if (pos != std::string::npos &&
            pos + suffix_len == filename.size()) {
            return CompressionAlgorithm::ZSTD;
        }
    }
    return CompressionAlgorithm::ZSTD;
}

} // namespace volumemanager
