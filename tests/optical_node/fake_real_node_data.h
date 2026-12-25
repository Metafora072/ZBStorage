#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

namespace zb::optical_node::test {

struct ObjectInfo {
    uint64_t inode_id;
    uint64_t object_index;
    uint64_t length;
    std::string object_id;
};

struct CorpusFile {
    uint64_t inode_id;
    uint64_t file_size;
    uint64_t object_unit_size;
    std::string node_id{"real-1"};
    std::string disk_id{"disk0"};
    std::vector<ObjectInfo> objects;
};

// 只保存对象布局。热节点按对象切片生成字节，读回校验按逻辑文件偏移独立生成。
class Corpus {
public:
    void Add(uint64_t inode, uint64_t size, uint64_t unit);
    const CorpusFile* Find(uint64_t inode) const;
    const ObjectInfo* FindObject(const std::string& object_id) const;
    std::string Range(uint64_t inode, uint64_t offset, size_t size) const;

private:
    std::unordered_map<uint64_t, CorpusFile> files_;
    std::unordered_map<std::string, ObjectInfo> objects_;
};

}  // namespace zb::optical_node::test
