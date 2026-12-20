#include "read_image_registry.h"
#include "serializer.h"
#include <algorithm>
#include <cerrno>
#include <fstream>

namespace volumemanager {
namespace {
using PendingIndex = ReadImageRegistry::PendingIndex;
using Image = ReadImageRegistry::Image;
using Failure = const std::atomic<ErrorCode>*;

ErrorCode OpenImage(std::ifstream& file, const std::string& path, uint64_t id, VolumeMetadata& meta) {
    file.open(path, std::ios::binary);
    if (!file) return errno == ENOENT ? ErrorCode::FILE_NOT_FOUND : ErrorCode::IO_ERROR;
    std::vector<uint8_t> header(VOLUME_METADATA_SIZE);
    if (!file.read(reinterpret_cast<char*>(header.data()), header.size()) ||
        Serializer::DeserializeVolumeMetadata(header, meta) != ErrorCode::SUCCESS ||
        !Serializer::ValidateVolumeMetadata(meta) ||
        meta.file_count > meta.metadata_size / FILE_METADATA_BASE_SIZE)
        return ErrorCode::INVALID_VOLUME_FORMAT;
    if (meta.volume_id != id) return ErrorCode::INVALID_VOLUME_ID;
    file.seekg(0, std::ios::end);
    const std::streamoff size = file.tellg();
    if (size < 0 || static_cast<uint64_t>(size) < meta.user_data_offset + meta.user_data_size)
        return ErrorCode::INVALID_VOLUME_FORMAT;
    return ErrorCode::SUCCESS;
}

ErrorCode Reopen(std::ifstream& file, const Image& image) {
    VolumeMetadata meta;
    const auto& old = image.metadata;
    const auto ret = OpenImage(file, image.path, old.volume_id, meta);
    if (ret != ErrorCode::SUCCESS) return ret;
    if (meta.file_count != old.file_count || meta.metadata_offset != old.metadata_offset ||
        meta.metadata_size != old.metadata_size || meta.volume_size != old.volume_size ||
        meta.user_data_offset != old.user_data_offset || meta.user_data_size != old.user_data_size)
        return ErrorCode::INVALID_VOLUME_FORMAT;
    return ErrorCode::SUCCESS;
}

// 登记、按需重建和顺序查找使用同一套边界检查。只有已登记的单文件查询允许提前结束。
template<class Visitor>
ErrorCode Scan(std::ifstream& file, const VolumeMetadata& meta, Failure failure, Visitor visit) {
    uint64_t cursor = meta.metadata_offset;
    const uint64_t end = cursor + meta.metadata_size;
    if (!file.seekg(cursor)) return ErrorCode::IO_ERROR;
    for (uint32_t i = 0; i < meta.file_count; ++i) {
        if (failure) {
            const auto error = failure->load();
            if (error != ErrorCode::SUCCESS) return error;
        }
        FileIndex item;
        if (Serializer::ReadFileIndex(file, cursor, end, item) != ErrorCode::SUCCESS ||
            !Serializer::ValidateFileRecord(item, meta)) return ErrorCode::INVALID_VOLUME_FORMAT;
        if (!visit(i, item)) return ErrorCode::SUCCESS;
    }
    return cursor == end ? ErrorCode::SUCCESS : ErrorCode::INVALID_VOLUME_FORMAT;
}

// 无法缓存时仍须在登记阶段查出重复 inode。分批排序并检查后续记录，
// 每次仅保留一批 inode，避免为超大卷另建一个无上限的哈希表。
ErrorCode ValidateUncached(std::ifstream& file, const VolumeMetadata& meta, uint64_t& bytes) {
    constexpr uint32_t batch = 128 * 1024;
    std::vector<uint64_t> ids;
    ids.reserve(std::min(batch, meta.file_count));
    bytes = uint64_t{meta.file_count} * sizeof(FileIndex);
    for (uint32_t start = 0; start < meta.file_count; start += batch) {
        ids.clear();
        bool duplicate = false;
        const auto end = std::min(meta.file_count, start + batch);
        const auto ret = Scan(file, meta, nullptr, [&](uint32_t i, const FileIndex& item) {
            if (!start) bytes += item.volume_table.capacity() * sizeof(uint64_t);
            if (i < start) return true;
            if (i < end) {
                ids.push_back(item.inode_id);
                if (i + 1 == end) {
                    std::sort(ids.begin(), ids.end());
                    duplicate = std::adjacent_find(ids.begin(), ids.end()) != ids.end();
                }
            } else {
                duplicate = std::binary_search(ids.begin(), ids.end(), item.inode_id);
            }
            return !duplicate;
        });
        if (ret != ErrorCode::SUCCESS) return ret;
        if (duplicate) return ErrorCode::INVALID_VOLUME_FORMAT;
    }
    return ErrorCode::SUCCESS;
}

// 初次登记先预留定长数组，再按实际卷表补足。重建时使用登记阶段已算出的完整大小。
ErrorCode Build(std::ifstream& file, const VolumeMetadata& meta, PendingIndex& index,
                uint64_t& bytes, bool registering, Failure failure) {
    uint64_t used = uint64_t{meta.file_count} * sizeof(FileIndex);
    index.entries.push_back({meta.volume_id, std::make_unique<FileIndex[]>(meta.file_count)});
    auto* first = index.entries.front().files.get();
    const auto ret = Scan(file, meta, failure, [&](uint32_t i, FileIndex& item) {
        const uint64_t extra = item.volume_table.capacity() * sizeof(uint64_t);
        used += extra;
        if (used > index.reserved && (!registering || !index.Reserve(extra))) return false;
        first[i] = std::move(item);
        return true;
    });
    if (ret != ErrorCode::SUCCESS) return ret;
    if (used != index.reserved) {
        if (!registering) return ErrorCode::INVALID_VOLUME_FORMAT;
        index.Reset();
        return ValidateUncached(file, meta, bytes);
    }
    auto* last = first + meta.file_count;
    std::sort(first, last, [](const FileIndex& a, const FileIndex& b) { return a.inode_id < b.inode_id; });
    for (uint32_t i = 1; i < meta.file_count; ++i)
        if (first[i-1].inode_id == first[i].inode_id) return ErrorCode::INVALID_VOLUME_FORMAT;
    bytes = used;
    return ErrorCode::SUCCESS;
}
} // namespace

void ReadImageRegistry::PendingIndex::Reset() {
    if (!reserved) return;
    entries.clear();
    std::lock_guard<std::mutex> lock(owner.mutex);
    owner.stats.reserved_bytes -= reserved;
    reserved = 0;
}

bool ReadImageRegistry::PendingIndex::Reserve(uint64_t bytes) {
    std::lock_guard<std::mutex> admission(owner.admission_mutex_);
    std::unique_lock<std::mutex> lock(owner.mutex);
    auto& stats = owner.stats;
    if (bytes > stats.limit_bytes - reserved) return false;
    const auto available = stats.limit_bytes - stats.reserved_bytes;
    if (bytes > available) {
        // 可回收索引不足时直接扫描，避免无效淘汰或持有 BUSY 等待其他读者。
        auto end = owner.lru_.begin();
        auto needed = bytes - available;
        while (needed) {
            if (end == owner.lru_.end()) return false;
            const auto id = (end++)->id;
            if (!owner.BusyLocked(id))
                needed -= std::min(needed, owner.images.at(id).index_bytes);
        }
        PendingIndex retiring(owner);
        auto it = owner.lru_.begin();
        while (it != end) {
            const auto id = (it++)->id;
            if (owner.BusyLocked(id)) continue;
            retiring.RetireLocked(owner.images.at(id));
            ++stats.evictions;
        }
        lock.unlock();
        retiring.Reset();
        lock.lock();
    }
    stats.reserved_bytes += bytes;
    stats.peak_bytes = std::max(stats.peak_bytes, stats.reserved_bytes);
    reserved += bytes;
    return true;
}

void ReadImageRegistry::PendingIndex::PublishLocked(const Image& image) {
    if (entries.empty()) return;
    image.cached = entries.begin();
    owner.lru_.splice(owner.lru_.end(), entries);
    ++owner.stats.cached_images;
    reserved = 0;
}

void ReadImageRegistry::PendingIndex::RetireLocked(const Image& image) {
    if (!image.cached) return;
    entries.splice(entries.end(), owner.lru_, *image.cached);
    image.cached.reset();
    reserved += image.index_bytes;
    --owner.stats.cached_images;
}

ErrorCode ReadImageRegistry::Prepare(uint64_t id, const std::string& path, VolumeMetadata& meta,
                                     uint64_t& bytes, PendingIndex& index) {
    std::ifstream file;
    const auto ret = OpenImage(file, path, id, meta);
    if (ret != ErrorCode::SUCCESS) return ret;
    if (!meta.file_count) return meta.metadata_size ? ErrorCode::INVALID_VOLUME_FORMAT : ErrorCode::SUCCESS;
    if (!index.Reserve(uint64_t{meta.file_count} * sizeof(FileIndex)))
        return ValidateUncached(file, meta, bytes);
    return Build(file, meta, index, bytes, true, nullptr);
}

ErrorCode ReadImageRegistry::EnsureIndex(const Image& image, Failure failure, const FileIndex*& files) {
    // Pin 保证返回的数组在读者离开前不会被淘汰。只有冷卷才需要排队等同卷重建。
    auto hit = [&] {
        std::lock_guard<std::mutex> lock(mutex);
        if (!image.cached) return false;
        lru_.splice(lru_.end(), lru_, *image.cached);
        files = (*image.cached)->files.get();
        return true;
    };
    if (hit() || !image.index_bytes) return ErrorCode::SUCCESS;
    std::lock_guard<std::mutex> build(image.build_mutex);
    if (hit()) return ErrorCode::SUCCESS;
    PendingIndex index(*this);
    if (!index.Reserve(image.index_bytes)) {
        std::lock_guard<std::mutex> lock(mutex);
        ++stats.bypasses;
        return ErrorCode::SUCCESS;
    }
    std::ifstream file;
    auto ret = Reopen(file, image);
    if (ret != ErrorCode::SUCCESS) return ret;
    auto bytes = image.index_bytes;
    ret = Build(file, image.metadata, index, bytes, false, failure);
    if (ret != ErrorCode::SUCCESS) return ret;
    std::lock_guard<std::mutex> lock(mutex);
    index.PublishLocked(image);
    files = (*image.cached)->files.get();
    ++stats.rebuilds;
    return ErrorCode::SUCCESS;
}

ErrorCode ReadImageRegistry::Lookup(const Image& image, uint64_t inode, FileIndex& result,
                                    Failure failure) {
    const FileIndex* files = nullptr;
    auto ret = EnsureIndex(image, failure, files);
    if (ret != ErrorCode::SUCCESS) return ret;
    if (files) {
        const auto end = files + image.metadata.file_count;
        const auto it = std::lower_bound(files, end, inode,
            [](const FileIndex& item, uint64_t id) { return item.inode_id < id; });
        if (it == end || it->inode_id != inode) return ErrorCode::INODE_NOT_FOUND;
        result = *it;
        return ErrorCode::SUCCESS;
    }
    std::ifstream file;
    ret = Reopen(file, image);
    if (ret != ErrorCode::SUCCESS) return ret;
    bool found = false;
    ret = Scan(file, image.metadata, failure, [&](uint32_t, FileIndex& item) {
        if (item.inode_id != inode) return true;
        result = std::move(item);
        found = true;
        return false;
    });
    if (ret != ErrorCode::SUCCESS) return ret;
    return found ? ErrorCode::SUCCESS : ErrorCode::INODE_NOT_FOUND;
}

ErrorCode ReadImageRegistry::Visit(const Image& image, const std::function<void(const FileIndex&)>& visit) {
    const FileIndex* files = nullptr;
    auto ret = EnsureIndex(image, nullptr, files);
    if (ret != ErrorCode::SUCCESS) return ret;
    if (files) {
        for (uint32_t i = 0; i < image.metadata.file_count; ++i) visit(files[i]);
        return ErrorCode::SUCCESS;
    }
    std::ifstream file;
    ret = Reopen(file, image);
    if (ret != ErrorCode::SUCCESS) return ret;
    return Scan(file, image.metadata, nullptr, [&](uint32_t, const FileIndex& item) {
        visit(item);
        return true;
    });
}

} // namespace volumemanager
