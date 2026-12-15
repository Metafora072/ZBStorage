#pragma once

#include "error_codes.h"
#include <cstdint>
#include <string>
#include <vector>

namespace volumemanager {

struct PreparedSlice {
    uint64_t volume_id;
    uint64_t offset;  // 原始文件的逻辑字节偏移
    uint64_t size;
};

// 成功打开后只保存索引。文件或目录由调用方保留，多个读者可以并发调用 ReadRange。
class PreparedFile {
public:
    // 接受 ReadFile 返回的 task_<id>.raw 文件或 task_<id> 目录。
    ErrorCode Open(const std::string& path);
    // 返回 [offset, offset + size) 与文件的交集。成功时替换 data，失败时保留原值。
    ErrorCode ReadRange(uint64_t offset, uint64_t size, std::string& data) const;

    uint64_t task_id() const { return task_id_; }
    // 单帧 .raw 不含清单，卷号和 inode 返回 0，原文件名为空。
    uint64_t volume_id() const { return volume_id_; }  // 单卷或尾卷
    uint64_t inode_id() const { return inode_id_; }
    uint64_t total_file_size() const { return total_file_size_; }
    const std::string& file_name() const { return file_name_; }
    const std::vector<PreparedSlice>& slices() const { return slices_; }

private:
    std::string path_, file_name_;
    bool single_file_ = false;
    uint64_t task_id_ = 0, volume_id_ = 0, inode_id_ = 0, total_file_size_ = 0;
    std::vector<PreparedSlice> slices_;  // 下标即全局 slice 序号
};

} // namespace volumemanager
