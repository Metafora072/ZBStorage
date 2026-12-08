#pragma once

#include "volume_metadata.h"
#include <map>

namespace volumemanager {

// 单个读任务的私有暂存目录。连续前缀写入私有文件，整件校验后发布，同源帧可重复投递。
class SliceReadAssembly {
public:
    SliceReadAssembly(uint64_t inode, uint64_t total) : inode_(inode), total_(total) {}
    ~SliceReadAssembly();
    SliceReadAssembly(const SliceReadAssembly&) = delete;
    SliceReadAssembly& operator=(const SliceReadAssembly&) = delete;
    ErrorCode Open(const std::string& root);
    std::string FramePath(uint64_t volume, uint32_t index) const;
    ErrorCode Accept(uint64_t volume, uint32_t begin, uint32_t end, uint64_t bytes);
    ErrorCode ReadRawRange(const FileMetadata& m, std::vector<uint8_t>& raw) const;
    ErrorCode Publish(uint32_t end, const std::string& destination);
private:
    struct Piece {
        uint64_t volume;
        uint32_t end;
        uint64_t bytes;
    };
    uint64_t inode_, total_;
    uint32_t next_ = 0;
    uint64_t bytes_ = 0;
    std::string directory_, prefix_;
    std::map<uint32_t, Piece> ready_;
    // 每个卷只对应一个连续范围，已拼接的帧无需逐帧保留索引。
    struct Appended {
        uint32_t begin, end;
        uint64_t offset;
    };
    std::map<uint64_t, Appended> appended_;
};

} // namespace volumemanager
