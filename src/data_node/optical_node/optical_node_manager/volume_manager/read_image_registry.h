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

// 磁盘驻留由外部通知。索引只在持有 Pin 时按需挂载，卸载不影响磁盘驻留。
struct ReadImageRegistry {
    explicit ReadImageRegistry(uint64_t limit) { stats.limit_bytes = limit; }
    struct CachedIndex {
        uint64_t id;
        std::unique_ptr<FileIndex[]> files;
    };
    using IndexList = std::list<CachedIndex>;
    struct Image {
        Image(uint64_t volume, const std::string& name) : id(volume), path(name) {}
        const uint64_t id;
        const std::string path;
        bool removing = false;
        // 首次实际访问才校验卷头和文件记录。校验成功后保留卷头和所需额度，供换入时复核。
        mutable VolumeMetadata metadata;
        mutable uint64_t index_bytes = 0;
        mutable std::mutex build_mutex;
        mutable std::optional<IndexList::iterator> cached;
    };
    struct Usage {
        size_t required = 0;
        size_t busy = 0;
        bool first_read_protected = false;
    };

    std::mutex mutex;
    std::unordered_map<uint64_t, Image> disk_images; // 卷号是唯一驻留记录，路径由上层提供
    std::unordered_map<uint64_t, Usage> usage;
    ReadIndexCacheStats stats;
    using ReleaseCallback = std::shared_ptr<const std::function<void(uint64_t)>>;
    ReleaseCallback released;
    static void NotifyReleased(const ReleaseCallback& callback, uint64_t id) noexcept {
        if (!callback) return;
        try { (*callback)(id); } catch (...) {} // 析构路径不能传播上层异常
    }

    // 构建或回收中的索引也计入预算。锁内只转移链表节点，锁外析构数组后再归还额度。
    struct PendingIndex {
        explicit PendingIndex(ReadImageRegistry& owner) : owner(owner) {}
        ~PendingIndex() { Reset(); }
        void Reset();
        bool Reserve(uint64_t bytes);
        void PublishLocked(const Image& image);
        ReadImageRegistry& owner;
        uint64_t reserved = 0;
        IndexList entries;
    };

    bool AvailableLocked(uint64_t id) const {
        const auto it = disk_images.find(id);
        return it != disk_images.end() && !it->second.removing;
    }
    // 以下入口要求调用方持有对应卷的 Pin，不持有登记表锁。
    ErrorCode Lookup(const Image& image, uint64_t inode, FileIndex& result,
                     const std::atomic<ErrorCode>* failure = nullptr);
    ErrorCode Visit(const Image& image, const std::function<ErrorCode(const VolumeMetadata&)>& begin,
                    const std::function<void(const FileIndex&)>& visit);

    bool BusyLocked(uint64_t id) const {
        const auto it = usage.find(id);
        return it != usage.end() && it->second.busy;
    }

    bool RemovalBlockedLocked(uint64_t id) const {
        const auto it = usage.find(id);
        return it != usage.end() && (it->second.busy || it->second.first_read_protected);
    }

    bool ReleaseLocked(uint64_t id, size_t Usage::*counter) {
        auto it = usage.find(id);
        --(it->second.*counter);
        // 首次取得引用前所有需求消失时，随最后一个需求一并解除保护。
        const bool released = !it->second.busy &&
            (counter == &Usage::busy || (!it->second.required && it->second.first_read_protected));
        if (!it->second.required && !it->second.busy) usage.erase(it);
        return released;
    }

    // 引用覆盖挂载、查找、读取及所有失败路径。仅通知磁盘驻留时不取引用。
    class Pin {
    public:
        Pin(ReadImageRegistry& registry, uint64_t id) : registry_(registry), id_(id) {}
        Pin(const Pin&) = delete;
        Pin& operator=(const Pin&) = delete;
        ~Pin() {
            if (!held_) return;
            ReleaseCallback callback;
            {
                std::lock_guard<std::mutex> lock(registry_.mutex);
                if (registry_.ReleaseLocked(id_, &Usage::busy)) callback = registry_.released;
            }
            NotifyReleased(callback, id_);
        }
        void AcquireLocked() {
            auto& usage = registry_.usage[id_];
            ++usage.busy;
            usage.first_read_protected = false;
            held_ = true;
        }
        const Image* FindAndAcquire() {
            std::lock_guard<std::mutex> lock(registry_.mutex);
            const auto it = registry_.disk_images.find(id_);
            if (it == registry_.disk_images.end() || it->second.removing) return nullptr;
            AcquireLocked();
            return &it->second;
        }

    private:
        ReadImageRegistry& registry_;
        const uint64_t id_;
        bool held_ = false;
    };

private:
    friend class VolumeManager;
    IndexList lru_;  // 队首最旧，只有驻留的索引入链
    std::mutex admission_mutex_;  // 仅串行化预留及其所需的回收，不覆盖构建和查询
    ErrorCode MountVolume(const Image& image, const std::atomic<ErrorCode>* failure,
                          const FileIndex*& files);
    // 调用方持有 mutex 并已复核 BUSY，移出的索引由 retiring 在锁外析构。
    void UnmountVolume(const Image& image, PendingIndex& retiring);
};

} // namespace volumemanager
