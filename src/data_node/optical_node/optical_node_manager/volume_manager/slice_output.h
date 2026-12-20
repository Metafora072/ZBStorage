#pragma once

#include "prepared_file.h"
#include "volume_metadata.h"
#include <cstdio>
#include <functional>
#include <map>
#include <memory>
#include <optional>

namespace volumemanager {

// 持有未交接的文件或目录。缺卷时随 FileReadTask 保留，交接前失败或放弃时清理。
class SliceOutput {
public:
    SliceOutput() = default;
    ~SliceOutput();
    SliceOutput(const SliceOutput&) = delete;
    SliceOutput& operator=(const SliceOutput&) = delete;

    ErrorCode Open(const std::string& root, uint64_t task_id, const FileRecord& entry);
    ErrorCode WriteFrame(uint32_t index, const std::function<ErrorCode(std::FILE*)>& write) const;
    ErrorCode Accept(uint64_t volume, uint32_t index, uint64_t bytes);
    ErrorCode Publish(const FileRecord& entry, std::string& output);
    void HandOff() noexcept { staging_.clear(); }

private:
    std::string FramePath(uint32_t index) const;
    ErrorCode WriteManifest(const FileRecord& entry) const;

    uint64_t task_id_ = 0;
    std::string staging_, destination_;
    std::optional<PreparedFile::Stamp> published_;
    std::unique_ptr<std::FILE, decltype(&std::fclose)> single_file_{nullptr, std::fclose};
    // 只为实际到达的帧建索引，尾卷先到也不按未验证的 slice_end 分配。
    std::map<uint32_t, PreparedSlice> slices_;
};

} // namespace volumemanager
