#pragma once

#include "error_codes.h"
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>

namespace volumemanager {

// 按 V4 镜像顺序输出元文件和压缩区间。manifest 仅用于寻址，不输出。
// 接收者在回调返回前消费当前块。失败时停止，调用者负责丢弃未完成的输出。
using VolumeSink = std::function<ErrorCode(const uint8_t*, size_t)>;
ErrorCode StreamVolumeBundle(const std::string& directory, uint64_t volume_id,
                             const VolumeSink& sink);

} // namespace volumemanager
