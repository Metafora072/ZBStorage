#include "slice_volume_planner.h"
#include "volume_metadata.h"

namespace volumemanager {

ErrorCode SliceRecordMetadataSize(size_t file_name_bytes, size_t compressed_name_bytes,
                                  uint32_t table_entries, uint32_t& metadata_size) {
    if (file_name_bytes > UINT32_MAX || compressed_name_bytes > UINT32_MAX ||
        table_entries > MAX_VOLUMES_PER_FILE) {
        return ErrorCode::VOLUME_FULL;
    }

    const uint64_t size = uint64_t{FILE_METADATA_FIXED_SIZE} + 3 * sizeof(uint32_t) + file_name_bytes +
                          compressed_name_bytes + uint64_t{table_entries} * sizeof(uint64_t);
    if (size > UINT32_MAX) return ErrorCode::VOLUME_FULL;
    metadata_size = static_cast<uint32_t>(size);
    return ErrorCode::SUCCESS;
}

SliceVolumePlanner::SliceVolumePlanner(uint64_t capacity, std::string_view file_name,
                                     std::string_view compressed_file_name, uint32_t first_slice,
                                     uint32_t previous_volumes)
    : capacity_(capacity), file_name_bytes_(file_name.size()),
      compressed_name_bytes_(compressed_file_name.size()),
      current_{first_slice, first_slice, 0, previous_volumes ? previous_volumes + 1 : 0} {}

bool SliceVolumePlanner::Fits(uint32_t table_entries, uint64_t payload, uint64_t extra) const {
    uint32_t metadata_size;
    if (SliceRecordMetadataSize(file_name_bytes_, compressed_name_bytes_, table_entries,
                                metadata_size) != ErrorCode::SUCCESS) {
        return false;
    }
    const uint64_t data_offset = uint64_t{VOLUME_METADATA_SIZE} + metadata_size;
    if (data_offset > UINT32_MAX || data_offset > capacity_) return false;
    const uint64_t available = capacity_ - data_offset;
    return payload <= available && extra <= available - payload;
}

ErrorCode SliceVolumePlanner::AppendFrame(uint64_t slice_index, uint64_t compressed_size,
                                          std::optional<SliceVolumeRange>& front) {
    if (finished_ || compressed_size == 0) return ErrorCode::INVALID_PARAMETER;
    if (slice_index >= UINT32_MAX) return ErrorCode::VOLUME_FULL;
    if (slice_index != current_.slice_end) return ErrorCode::INVALID_PARAMETER;

    if (Fits(current_.table_entries, current_.compressed_size, compressed_size)) {
        ++current_.slice_end;
        current_.compressed_size += compressed_size;
        front.reset();
        return ErrorCode::SUCCESS;
    }

    // 当前候选已按尾卷开销验证。去掉卷表后，它就是为下一卷留一帧的最长前缀。
    const uint32_t next_entries = current_.table_entries == 0 ? 2 : current_.table_entries + 1;
    if (current_.slice_start == current_.slice_end || !Fits(next_entries, 0, compressed_size)) {
        return ErrorCode::VOLUME_FULL;
    }

    front = current_;
    front->table_entries = 0;
    current_ = {current_.slice_end, static_cast<uint32_t>(slice_index + 1),
                compressed_size, next_entries};
    return ErrorCode::SUCCESS;
}

ErrorCode SliceVolumePlanner::Finish(SliceVolumeRange& tail) {
    // 空文件没有调用过 AppendFrame，也需要检查卷头和空记录是否装得下。
    if (!Fits(current_.table_entries, current_.compressed_size, 0)) return ErrorCode::VOLUME_FULL;
    finished_ = true;
    tail = current_;
    return ErrorCode::SUCCESS;
}

} // namespace volumemanager
