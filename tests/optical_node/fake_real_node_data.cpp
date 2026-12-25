#include "fake_real_node_data.h"

#include <algorithm>
#include <cstring>
#include <stdexcept>

namespace zb::optical_node::test {

void Corpus::Add(uint64_t inode, uint64_t size, uint64_t unit) {
    if (!unit || !inode || files_.count(inode)) throw std::invalid_argument("invalid corpus file");
    auto& file = files_.emplace(inode, CorpusFile{inode, size, unit}).first->second;
    for (uint64_t offset = 0; offset < size; offset += unit) {
        const auto index = offset / unit;
        ObjectInfo obj{inode, index, std::min(unit, size - offset),
                       "obj-" + std::to_string(inode) + "-" + std::to_string(index)};
        objects_.emplace(obj.object_id, obj);
        file.objects.push_back(std::move(obj));
    }
}

const CorpusFile* Corpus::Find(uint64_t inode) const {
    const auto it = files_.find(inode);
    return it == files_.end() ? nullptr : &it->second;
}

const ObjectInfo* Corpus::FindObject(const std::string& object_id) const {
    const auto it = objects_.find(object_id);
    return it == objects_.end() ? nullptr : &it->second;
}

std::string Corpus::Range(uint64_t inode, uint64_t offset, size_t size) const {
    const auto& file = files_.at(inode);
    if (offset > file.file_size || size > file.file_size - offset)
        throw std::out_of_range("range exceeds source file");
    std::string bytes(size, '\0');
    // SplitMix64 可按下标定位。对象、压缩帧、客户端分段的边界可任意错开。
    for (size_t pos = 0; pos < size;) {
        const auto start = offset + pos;
        uint64_t word = (inode << 40) + (start / 8 + 1) * 0x9e3779b97f4a7c15ULL;
        word = (word ^ (word >> 30)) * 0xbf58476d1ce4e5b9ULL;
        word = (word ^ (word >> 27)) * 0x94d049bb133111ebULL;
        word ^= word >> 31;
        const size_t count = std::min<size_t>(size - pos, 8 - start % 8);
        std::memcpy(bytes.data() + pos, reinterpret_cast<const char*>(&word) + start % 8, count);
        pos += count;
    }
    return bytes;
}

}  // namespace zb::optical_node::test
