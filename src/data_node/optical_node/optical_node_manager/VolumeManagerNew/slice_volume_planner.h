#pragma once

#include "error_codes.h"
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>

namespace volumemanager {

constexpr uint32_t MAX_VOLUMES_PER_FILE = 1024;

// slice 布局的序列化记录长度，包含两个文件名和卷表的长度前缀。
ErrorCode SliceRecordMetadataSize(size_t file_name_bytes, size_t compressed_name_bytes,
                                  uint32_t table_entries, uint32_t& metadata_size);

struct SliceVolumeRange {
    uint32_t slice_start = 0;
    uint32_t slice_end = 0;  // 排他上界
    uint64_t compressed_size = 0;
    uint32_t table_entries = 0;  // 前卷及普通单卷为 0，尾卷为全文件卷数
};

// 每个文件一个定卷器。仅持有当前连续范围的计数，按序消费完整帧的实际长度。
class SliceVolumePlanner {
public:
    SliceVolumePlanner(uint64_t capacity, std::string_view file_name,
                       std::string_view compressed_file_name, uint32_t first_slice = 0,
                       uint32_t previous_volumes = 0);

    // 成功时消费当前帧。产生的前卷由调用方保存并交接；发生错误时不推进状态。
    ErrorCode AppendFrame(uint64_t slice_index, uint64_t compressed_size,
                          std::optional<SliceVolumeRange>& front);

    // 输入结束时取得普通或尾部候选。可重复获取同一结果。
    ErrorCode Finish(SliceVolumeRange& tail);

private:
    bool Fits(uint32_t table_entries, uint64_t payload, uint64_t extra) const;

    uint64_t capacity_;
    size_t file_name_bytes_;
    size_t compressed_name_bytes_;
    SliceVolumeRange current_;
    bool finished_ = false;
};

} // namespace volumemanager
