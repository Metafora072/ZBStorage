#pragma once

#include "error_codes.h"
#include <cstdint>
#include <string>
#include <sys/stat.h>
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
    // 接受 ReadFile 返回的 v<卷号>_i<inode>.raw 文件或同名目录。
    ErrorCode Open(const std::string& path);
    // 返回 [offset, offset + size) 与文件的交集。成功时替换 data，失败时保留原值。
    ErrorCode ReadRange(uint64_t offset, uint64_t size, std::string& data) const;
    // 所有读者退出后由产物所有者调用。仅删除 Open 验证的文件，成功后清空索引，可重复调用。
    ErrorCode Remove();

    // 仅分片清单记录任务号，单帧文件返回 0。
    uint64_t task_id() const { return task_id_; }
    uint64_t volume_id() const { return volume_id_; }  // 单卷或尾卷
    uint64_t inode_id() const { return inode_id_; }
    uint64_t total_file_size() const { return total_file_size_; }
    const std::vector<PreparedSlice>& slices() const { return slices_; }

private:
    friend class SliceOutput;
    struct Stamp {
        dev_t device{};
        ino_t inode{};
        timespec changed{};
        Stamp() = default;
        explicit Stamp(const struct stat& st)
            : device(st.st_dev), inode(st.st_ino), changed(st.st_ctim) {}
        bool Matches(const struct stat& st) const {
            return device == st.st_dev && inode == st.st_ino &&
                   (S_ISDIR(st.st_mode) || (changed.tv_sec == st.st_ctim.tv_sec &&
                                            changed.tv_nsec == st.st_ctim.tv_nsec));
        }
    };
    Stamp root_, manifest_;
    std::vector<Stamp> frames_;
    std::string path_;
    bool single_file_ = false;
    uint64_t task_id_ = 0, volume_id_ = 0, inode_id_ = 0, total_file_size_ = 0;
    std::vector<PreparedSlice> slices_;  // 下标即全局 slice 序号
};

} // namespace volumemanager
