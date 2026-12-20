#pragma once

#include "volume_metadata.h"
#include <mutex>
#include <unordered_map>

namespace volumemanager {

// 每卷索引一次性发布，登记后只读。锁内取得引用后即可在锁外使用，直到引用归还。
struct ReadImageRegistry {
    struct Image {
        VolumeMetadata metadata;
        std::string path;
        std::unordered_map<uint64_t, FileIndex> files;
    };
    struct Usage {
        size_t required = 0;
        size_t busy = 0;
    };

    std::mutex mutex;
    std::unordered_map<uint64_t, Image> images;
    std::unordered_map<uint64_t, Usage> usage;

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
};

} // namespace volumemanager
