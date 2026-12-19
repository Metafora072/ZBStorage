#pragma once

#include "error_codes.h"
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>

namespace volumemanager {

struct VolumeBundleInfo {
    uint64_t image_size = 0;
    uint32_t metadata_crc = 0;
    uint32_t plan_crc = 0;  // manifest 和源文件身份、长度、修改时间，不含压缩帧内容
};

// 上报前只读元数据与清单，检查每个源文件的类型和区间，不读取压缩帧。
ErrorCode InspectVolumeBundle(const std::string& directory, uint64_t volume_id,
                              VolumeBundleInfo& info);

// 按 V4 镜像顺序输出元文件和压缩区间。manifest 仅用于寻址，不输出。
// 接收者在回调返回前消费当前块。失败时停止，调用者负责丢弃未完成的输出。
using VolumeSink = std::function<ErrorCode(const uint8_t*, size_t)>;
ErrorCode StreamVolumeBundle(const std::string& directory, uint64_t volume_id,
                             const VolumeSink& sink, const VolumeBundleInfo* expected = nullptr);

} // namespace volumemanager
