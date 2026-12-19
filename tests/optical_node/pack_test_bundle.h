#pragma once

#include <array>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <zlib.h>

#include "volume_manager/serializer.h"
#include "volume_manager/volume_manager.h"

namespace optical_test {

enum class Form { Whole, Empty, Front, Tail, MultiFrame };

// 交接、上报和组盘测试共用同一套 V4 目录。分段样本有未引用的字节和逆序区间。
inline volumemanager::PackReport Publish(const std::filesystem::path& temp, uint64_t capacity,
                                         uint64_t id, Form form) {
    namespace fs = std::filesystem;
    using namespace volumemanager;
    auto require = [](ErrorCode result) {
        if (result != ErrorCode::SUCCESS) throw std::runtime_error("cannot serialize V4 test bundle");
    };
    PackReport report{};
    report.trigger = form == Form::Front ? PackTrigger::AutoOverflow : PackTrigger::ForceSeal;
    report.result = ErrorCode::SUCCESS;
    report.volume_id = id;
    const auto path = temp / std::to_string(id);
    fs::create_directory(path);
    report.volume_path = path.string();
    FileMetadata f;
    f.volume_id = id;
    f.inode_id = 93;
    f.global_metadata.assign(20000, '\0');
    f.global_metadata.back() = 'x';
    f.is_compressed = true;
    if (form != Form::Empty) {
        f.file_size = 32;
        f.total_file_size = form == Form::Front || form == Form::Tail ? 64 : 32;
        f.compressed_size = 4;
        f.slice_start = form == Form::Tail ? 1 : 0;
        f.slice_end = f.slice_start + (form == Form::MultiFrame ? 2 : 1);
        if (form == Form::Tail) f.volume_table = {91, id};
    }
    std::vector<FileMetadata> fragments{std::move(f)};
    if (form == Form::Tail) {
        FileMetadata empty;
        empty.inode_id = 94;
        empty.volume_id = id;
        empty.is_compressed = true;
        fragments.push_back(empty);
    }
    VolumeMetadata volume;
    volume.volume_size = capacity;
    volume.volume_id = id;
    volume.file_count = report.file_count = fragments.size();
    volume.metadata_offset = VOLUME_METADATA_SIZE;
    std::vector<uint8_t> bytes;
    for (const auto& fragment : fragments) {
        require(Serializer::SerializeFileMetadata(fragment, bytes));
        volume.metadata_size += bytes.size();
        volume.user_data_size += fragment.compressed_size;
    }
    volume.directory_offset = volume.metadata_offset + volume.metadata_size;
    volume.user_data_offset = volume.directory_offset;
    report.user_data_size = volume.user_data_size;
    report.image_size = volume.user_data_offset + volume.user_data_size;
    require(Serializer::SerializeVolumeMetadata(volume, bytes));
    std::ofstream out(path / "volume.meta", std::ios::binary);
    out.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    uint32_t crc = ::crc32(0, bytes.data(), bytes.size());
    uint64_t offset = volume.user_data_offset;
    for (auto& fragment : fragments) {
        fragment.offset_in_volume = offset;
        offset += fragment.compressed_size;
        if (form != Form::Front) report.inode_ids.push_back(fragment.inode_id);
        require(Serializer::SerializeFileMetadata(fragment, bytes));
        crc = ::crc32(crc, bytes.data(), bytes.size());
        out.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
    }
    std::ofstream plan(path / "manifest", std::ios::binary);
    auto append = [&](std::array<uint64_t, 4> row) {
        plan.write(reinterpret_cast<const char*>(row.data()), sizeof(row));
    };
    append({0x5a42504c414e0001ULL, id, report.image_size, volume.user_data_offset});
    if (form == Form::MultiFrame) {
        // 同一暂存段的两个区间按清单顺序组成 data，不能对整个文件求摘要。
        append({0, 6, 2, volume.user_data_offset});
        append({0, 2, 2, volume.user_data_offset + 2});
        std::ofstream(path / "0.zst") << "XXtaYYdaZZ";
    } else if (volume.user_data_size) {
        append({0, 0, volume.user_data_size, volume.user_data_offset});
        std::ofstream(path / "0.zst") << "data";
    }
    const uint64_t extents = form == Form::MultiFrame ? 2 : (volume.user_data_size ? 1 : 0);
    report.handoff_crc = report.ComputeHandoffCrc(crc, extents);
    return report;
}
}  // namespace optical_test
