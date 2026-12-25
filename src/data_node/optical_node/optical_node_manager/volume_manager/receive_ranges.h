#pragma once

#include "error_codes.h"
#include <cstdint>
#include <cstring>
#include <iterator>
#include <map>
#include <string_view>
#include <vector>

namespace volumemanager {

// 整文件和分片使用同一套覆盖检查。调用方保证缓冲区已 reserve(size)，并串行更新。
struct ReceiveRanges {
    uint64_t prefix = 0; // [0, prefix) 已写满，顺序下载无需分配区间节点
    std::map<uint64_t, uint64_t> ranges; // 前缀之后已收到的半开区间

    ErrorCode Write(std::vector<uint8_t>& data, uint64_t size, uint64_t offset,
                    std::string_view bytes) try {
        if (offset > size || bytes.size() > size - offset)
            return ErrorCode::INVALID_PARAMETER;
        if (bytes.empty()) return ErrorCode::SUCCESS;

        // 新区间须完全位于两个已收区间之间。合并紧邻区间，记录数只随缺口数增长。
        const uint64_t end = offset + bytes.size();
        auto next = ranges.lower_bound(offset);
        auto& previous_end = next == ranges.begin() ? prefix : std::prev(next)->second;
        if (offset < previous_end || (next != ranges.end() && next->first < end))
            return ErrorCode::INVALID_PARAMETER;
        const bool join_next = next != ranges.end() && next->first == end;
        const auto merged_end = join_next ? next->second : end;
        if (offset == previous_end) previous_end = merged_end;
        else ranges.emplace_hint(next, offset, merged_end);
        if (join_next) ranges.erase(next);

        // 调用前已预留容量。顺序接收直接追加，仅乱序时补齐缺口。
        if (offset >= data.size()) {
            if (offset > data.size()) data.resize(offset);
            const auto* src = reinterpret_cast<const uint8_t*>(bytes.data());
            data.insert(data.end(), src, src + bytes.size());
        } else {
            std::memcpy(data.data() + offset, bytes.data(), bytes.size());
        }
        return ErrorCode::SUCCESS;
    } catch (const std::bad_alloc&) {
        return ErrorCode::OUT_OF_MEMORY;
    }
};

} // namespace volumemanager
