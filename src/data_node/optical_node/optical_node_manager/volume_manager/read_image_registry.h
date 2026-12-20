#pragma once

#include "volume_metadata.h"
#include "read_image_usage.h"
#include <atomic>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>

namespace volumemanager {

// 登记表与文件索引的生命周期分离。使用者持有 Pin，淘汰只回收非忙卷的文件索引。
struct ReadImageRegistry {
    explicit ReadImageRegistry(uint64_t limit) { stats.limit_bytes = limit; }
    struct CachedIndex {
        uint64_t id;
        std::unique_ptr<FileIndex[]> files;
    };
    using IndexList = std::list<CachedIndex>;
    struct Image {
        Image(const VolumeMetadata& meta, const std::string& name, uint64_t bytes)
            : metadata(meta), path(name), index_bytes(bytes) {}
        const VolumeMetadata metadata;
        const std::string path;
        const uint64_t index_bytes;
        // 同一镜像只有一个重建者。文件 I/O 期间不占用登记表锁。
        mutable std::mutex build_mutex;
        mutable std::optional<IndexList::iterator> cached;
    };
    struct Usage {
        size_t required = 0;
        size_t busy = 0;
    };

    std::mutex mutex;
    std::unordered_map<uint64_t, Image> images;
    std::unordered_map<uint64_t, Usage> usage;
    ReadIndexCacheStats stats;

    // 构建或回收中的索引也计入预算。锁内只转移链表节点，锁外析构数组后再归还额度。
    struct PendingIndex {
        explicit PendingIndex(ReadImageRegistry& owner) : owner(owner) {}
        ~PendingIndex() { Reset(); }
        void Reset();
        bool Reserve(uint64_t bytes);
        void PublishLocked(const Image& image);
        void RetireLocked(const Image& image);
        ReadImageRegistry& owner;
        uint64_t reserved = 0;
        IndexList entries;
    };

    ErrorCode Prepare(uint64_t id, const std::string& path, VolumeMetadata& meta,
                      uint64_t& bytes, PendingIndex& index);
    // 以下入口要求调用方持有对应卷的 Pin，不持有登记表锁。
    ErrorCode Lookup(const Image& image, uint64_t inode, FileIndex& result,
                     const std::atomic<ErrorCode>* failure = nullptr);
    ErrorCode Visit(const Image& image, const std::function<void(const FileIndex&)>& visit);

    bool BusyLocked(uint64_t id) const {
        const auto it = usage.find(id);
        return it != usage.end() && it->second.busy;
    }

    void ReleaseLocked(uint64_t id, size_t Usage::*counter) {
        auto it = usage.find(id);
        --(it->second.*counter);
        if (!it->second.required && !it->second.busy) usage.erase(it);
    }

    // 登记前也持有引用，覆盖打开文件、解析元数据、发布索引和所有失败路径。
    class Pin {
    public:
        Pin(ReadImageRegistry& registry, uint64_t id) : registry_(registry), id_(id) {}
        Pin(const Pin&) = delete;
        Pin& operator=(const Pin&) = delete;
        ~Pin() {
            if (!held_) return;
            std::lock_guard<std::mutex> lock(registry_.mutex);
            registry_.ReleaseLocked(id_, &Usage::busy);
        }
        void AcquireLocked() {
            ++registry_.usage[id_].busy;
            held_ = true;
        }
        const Image* FindAndAcquire() {
            std::lock_guard<std::mutex> lock(registry_.mutex);
            const auto it = registry_.images.find(id_);
            if (it == registry_.images.end()) return nullptr;
            AcquireLocked();
            return &it->second;
        }

    private:
        ReadImageRegistry& registry_;
        const uint64_t id_;
        bool held_ = false;
    };

private:
    IndexList lru_;  // 队首最旧，只有驻留的索引入链
    std::mutex admission_mutex_;  // 仅串行化预留及其所需的回收，不覆盖构建和查询
    ErrorCode EnsureIndex(const Image& image, const std::atomic<ErrorCode>* failure,
                          const FileIndex*& files);
};

} // namespace volumemanager
