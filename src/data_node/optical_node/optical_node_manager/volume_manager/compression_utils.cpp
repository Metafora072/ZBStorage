#include "compression_utils.h"
#include "async_file_io.h"
#include <cstdint>
#include <zstd.h>
#include <cstring>
#include <algorithm>
#include <fstream>
#include <memory>
#include <optional>
#include <stdexcept>

namespace volumemanager {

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

    size_t written;
    const auto ret = CompressFrameZstd(input.data(), input.size(), output.data(), bound,
                                       written, compression_level);
    if (ret == ErrorCode::SUCCESS) output.resize(written);
    return ret;
}

ErrorCode CompressionUtils::CompressFrameZstd(const uint8_t* input, size_t length,
                                               uint8_t* output, size_t capacity, size_t& written,
                                               int compression_level) {
    if (!input || !length || !output || !capacity) return ErrorCode::INVALID_PARAMETER;
    // 压缩上下文仅在线程内复用。每帧独立设置级别和校验和，避免继承上次任务的配置。
    thread_local std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> ctx(nullptr, ZSTD_freeCCtx);
    if (!ctx) ctx.reset(ZSTD_createCCtx());
    if (!ctx) return ErrorCode::OUT_OF_MEMORY;
    if (ZSTD_isError(ZSTD_CCtx_setParameter(ctx.get(), ZSTD_c_compressionLevel, compression_level)) ||
        ZSTD_isError(ZSTD_CCtx_setParameter(ctx.get(), ZSTD_c_checksumFlag, 1))) {
        ctx.reset();
        return ErrorCode::SERIALIZATION_ERROR;
    }
    const size_t compressed_size = ZSTD_compress2(ctx.get(), output, capacity, input, length);

    // 高压缩级别可能申请很大的工作区，避免由空闲线程长期保留。
    constexpr size_t max_retained_bytes = 2U << 20;
    if (ZSTD_isError(compressed_size) || ZSTD_sizeof_CCtx(ctx.get()) > max_retained_bytes)
        ctx.reset();
    if (ZSTD_isError(compressed_size)) {
        return ErrorCode::SERIALIZATION_ERROR;
    }

    written = compressed_size;
    return ErrorCode::SUCCESS;
}

namespace {
// read_block 提供下一段输入视图，其内存有效期持续到下一次读取。
template <class ReadBlock, class WriteBlock>
ErrorCode DecodeFrames(uint64_t length, std::optional<uint64_t> expected_size,
                       ReadBlock read_block, WriteBlock write_block, FrameDecodeResult& result,
                       uint64_t output_limit = UINT64_MAX, size_t input_block = ZSTD_DStreamInSize(),
                       size_t output_block = ZSTD_DStreamOutSize()) {
    FrameDecodeResult stats;
    if (length == 0) {
        if (expected_size.value_or(0) != 0) return ErrorCode::INVALID_VOLUME_FORMAT;
        result = stats;
        return ErrorCode::SUCCESS;
    }
    std::unique_ptr<ZSTD_DStream, decltype(&ZSTD_freeDStream)> stream(
        ZSTD_createDStream(), ZSTD_freeDStream);
    if (!stream) return ErrorCode::OUT_OF_MEMORY;
    if (ZSTD_isError(ZSTD_initDStream(stream.get()))) return ErrorCode::SERIALIZATION_ERROR;

    // 帧可由多个线程同时解码，每帧只保留一块输入和一块输出。
    const size_t block_size = std::min<uint64_t>(output_block, expected_size.value_or(output_limit));
    std::vector<uint8_t> buffer(std::max<size_t>(1, block_size));
    ZSTD_inBuffer input{};
    bool frame_start = true;
    while (stats.compressed_bytes < length || !frame_start) {
        if (input.pos == input.size && stats.compressed_bytes < length) {
            size_t size = std::min<uint64_t>(input_block, length - stats.compressed_bytes);
            const uint8_t* data = read_block(stats.compressed_bytes, size);
            if (!data) return ErrorCode::IO_ERROR;
            input = {data, size, 0};
        }
        // 标准 zstd 帧有独立魔数。跳过帧不表示一个可还原的 slice。
        if (frame_start && static_cast<const uint8_t*>(input.src)[input.pos] != (ZSTD_MAGICNUMBER & 0xff)) {
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }
        const size_t before = input.pos;
        ZSTD_outBuffer output{buffer.data(), buffer.size(), 0};
        const size_t next = ZSTD_decompressStream(stream.get(), &output, &input);
        if (ZSTD_isError(next)) return ErrorCode::INVALID_VOLUME_FORMAT;
        stats.compressed_bytes += input.pos - before;
        if (output.pos > expected_size.value_or(output_limit) - stats.output_bytes) {
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }
        if (output.pos != 0) {
            const ErrorCode ret = write_block(buffer.data(), output.pos);
            if (ret != ErrorCode::SUCCESS) return ret;
            stats.output_bytes += output.pos;
        }
        frame_start = next == 0;
        if (frame_start) ++stats.frame_count;
        if (!frame_start && input.pos == before && output.pos == 0) {
            return ErrorCode::INVALID_VOLUME_FORMAT;  // 范围耗尽，末帧仍不完整
        }
    }
    if (expected_size && stats.output_bytes != *expected_size) return ErrorCode::INVALID_VOLUME_FORMAT;
    result = stats;
    return ErrorCode::SUCCESS;
}

ErrorCode DecodeMemory(const std::vector<uint8_t>& input, std::optional<uint64_t> expected_size,
                       std::vector<uint8_t>& output, FrameDecodeResult& result) try {
    std::vector<uint8_t> decoded;
    auto read = [&](uint64_t offset, size_t) { return input.data() + offset; };
    auto write = [&](const uint8_t* data, size_t size) {
        decoded.insert(decoded.end(), data, data + size);
        return ErrorCode::SUCCESS;
    };
    const ErrorCode ret = DecodeFrames(input.size(), expected_size, read, write, result);
    if (ret == ErrorCode::SUCCESS) output.swap(decoded);
    return ret;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
} catch (const std::length_error&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode DecodeFile(const std::string& input_path, uint64_t offset,
                     std::optional<uint64_t> compressed_size, std::optional<uint64_t> expected_size,
                     const std::string& output_path, FrameDecodeResult& result) try {
    std::ifstream input(input_path, std::ios::binary | std::ios::ate);
    if (!input) return ErrorCode::FILE_NOT_FOUND;
    const std::streamoff end = input.tellg();
    if (end < 0) return ErrorCode::IO_ERROR;
    if (offset > static_cast<uint64_t>(end)) return ErrorCode::INVALID_VOLUME_FORMAT;
    const uint64_t available = static_cast<uint64_t>(end) - offset;
    const uint64_t length = compressed_size.value_or(available);
    if (length > available) return ErrorCode::INVALID_VOLUME_FORMAT;
    if (!input.seekg(static_cast<std::streamoff>(offset))) return ErrorCode::IO_ERROR;

    std::vector<uint8_t> buffer(std::min<uint64_t>(length, ZSTD_DStreamInSize()));
    auto read = [&](uint64_t, size_t size) -> const uint8_t* {
        if (!input.read(reinterpret_cast<char*>(buffer.data()), size)) return nullptr;
        return buffer.data();
    };
    FrameDecodeResult stats;
    const ErrorCode ret = WriteFileAtomically(output_path, [&](std::FILE* file) {
        auto write = [&](const uint8_t* data, size_t size) {
            return std::fwrite(data, 1, size, file) == size ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
        };
        return DecodeFrames(length, expected_size, read, write, stats);
    });
    if (ret == ErrorCode::SUCCESS) result = stats;
    return ret;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}
} // namespace

// Zstandard 帧由帧头、连续的三字节块头及其负载、可选校验和组成。
// 只读头部即可为 worker 定界；解码器负责校验块内容、校验和和实际帧数。
ErrorCode CompressionUtils::FindFrameSize(const FrameReader& read, uint64_t offset,
                                         uint64_t remaining, uint64_t& length) {
    uint8_t header[5];
    if (remaining > UINT64_MAX - offset || remaining < sizeof(header)) return ErrorCode::INVALID_VOLUME_FORMAT;
    auto ret = read(offset, header, sizeof(header));
    if (ret != ErrorCode::SUCCESS) return ret;
    if (std::memcmp(header, "\x28\xb5\x2f\xfd", 4) || (header[4] & 0x08))
        return ErrorCode::INVALID_VOLUME_FORMAT;
    const bool single_segment = (header[4] & 0x20) != 0;
    constexpr unsigned dict_bytes[] = {0, 1, 2, 4};
    const unsigned content_flag = header[4] >> 6;
    const unsigned content_bytes = content_flag ? (1U << content_flag) : unsigned(single_segment);
    uint64_t pos = sizeof(header) + !single_segment + dict_bytes[header[4] & 3] + content_bytes;
    bool last;
    do {
        uint8_t block[3];
        if (pos > remaining || remaining - pos < sizeof(block)) return ErrorCode::INVALID_VOLUME_FORMAT;
        ret = read(offset + pos, block, sizeof(block));
        if (ret != ErrorCode::SUCCESS) return ret;
        pos += sizeof(block);
        const uint32_t bits = block[0] | (uint32_t{block[1]} << 8) | (uint32_t{block[2]} << 16);
        last = bits & 1;
        const unsigned type = (bits >> 1) & 3;
        const unsigned size = bits >> 3;
        if (type == 3 || size > ZSTD_BLOCKSIZE_MAX) return ErrorCode::INVALID_VOLUME_FORMAT;
        const unsigned stored = type == 1 ? 1 : size;
        if (stored > remaining - pos) return ErrorCode::INVALID_VOLUME_FORMAT;
        pos += stored;
    } while (!last);
    if (header[4] & 4) {
        if (remaining - pos < 4) return ErrorCode::INVALID_VOLUME_FORMAT;
        pos += 4;
    }
    length = pos;
    return ErrorCode::SUCCESS;
}

ErrorCode CompressionUtils::DecodeFrameToStream(const FrameReader& read, uint64_t offset,
                                               uint64_t length, uint64_t output_limit,
                                               std::FILE* file, FrameDecodeResult& result,
                                               FrameDecodeOptions options) {
    if (!file) return ErrorCode::INVALID_PARAMETER;
    if (options.buffer_bytes < 2) return ErrorCode::OUT_OF_MEMORY;
    const size_t bytes = std::min(options.buffer_bytes, FrameDecodeOptions::buffer_limit);
    const size_t write_block = std::max<size_t>(1, bytes / 5);
    const size_t read_block = bytes - write_block;
    std::vector<uint8_t> buffer(std::min<uint64_t>(length, read_block));
    auto input = [&](uint64_t pos, size_t size) -> const uint8_t* {
        return read(offset + pos, buffer.data(), size) == ErrorCode::SUCCESS ? buffer.data() : nullptr;
    };
    FrameDecodeResult stats;
    auto write = [&](const uint8_t* data, size_t size) {
        if (options.failure) {
            const auto error = options.failure->load();
            if (error != ErrorCode::SUCCESS) return error;
        }
        return std::fwrite(data, 1, size, file) == size ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
    };
    auto ret = DecodeFrames(length, std::nullopt, input, write, stats, output_limit, read_block, write_block);
    if (ret != ErrorCode::SUCCESS) return ret;
    if (stats.frame_count != 1 || !stats.output_bytes) return ErrorCode::INVALID_VOLUME_FORMAT;
    result = stats;
    return ErrorCode::SUCCESS;
}

ErrorCode CompressionUtils::DecodeFrameToFile(const FrameReader& read, uint64_t offset,
                                             uint64_t length, uint64_t output_limit,
                                             const std::string& path, FrameDecodeResult& result) {
    FrameDecodeResult stats;
    const auto status = WriteFileAtomically(path, [&](std::FILE* file) {
        return DecodeFrameToStream(read, offset, length, output_limit, file, stats);
    });
    if (status == ErrorCode::SUCCESS) result = stats;
    return status;
}

ErrorCode CompressionUtils::DecompressFramesToMemory(const std::vector<uint8_t>& input,
                                                     uint64_t expected_size,
                                                     std::vector<uint8_t>& output,
                                                     FrameDecodeResult& result) {
    return DecodeMemory(input, expected_size, output, result);
}

ErrorCode CompressionUtils::DecompressFramesToFile(const std::string& input_path,
                                                   uint64_t offset, uint64_t compressed_size,
                                                   uint64_t expected_size,
                                                   const std::string& output_path,
                                                   FrameDecodeResult& result) {
    return DecodeFile(input_path, offset, compressed_size, expected_size, output_path, result);
}

ErrorCode CompressionUtils::DecompressDataZstd(const std::vector<uint8_t>& input,
                                               std::vector<uint8_t>& output) {
    FrameDecodeResult stats;
    const ErrorCode ret = DecodeMemory(input, std::nullopt, output, stats);
    return ret == ErrorCode::INVALID_VOLUME_FORMAT ? ErrorCode::SERIALIZATION_ERROR : ret;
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
    FrameDecodeResult stats;
    const ErrorCode ret = DecodeFile(input_path, 0, std::nullopt, std::nullopt, output_path, stats);
    return ret == ErrorCode::INVALID_VOLUME_FORMAT ? ErrorCode::SERIALIZATION_ERROR : ret;
}

} // namespace volumemanager
