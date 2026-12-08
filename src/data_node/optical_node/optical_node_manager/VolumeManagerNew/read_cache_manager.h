#pragma once

#include "volume_metadata.h"
#include "error_codes.h"
#include <cstdint>
#include <list>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace volumemanager {

struct ReadCacheStats {
    uint64_t raw_bytes;
    uint64_t compressed_bytes;
    uint64_t volume_bytes;
    size_t raw_count;
    size_t compressed_count;
    size_t volume_count;
    uint64_t raw_hits;
    uint64_t raw_misses;
    uint64_t compressed_hits;
    uint64_t compressed_misses;
    uint64_t volume_hits;
    uint64_t volume_misses;
    uint64_t raw_refills;
    uint64_t compressed_refills;
    uint64_t volume_refills;
    uint64_t raw_evictions;
    uint64_t compressed_evictions;
    uint64_t volume_evictions;
};

class ReadCacheManager {
public:
    ReadCacheManager();

    void SetCapacity(uint64_t raw_capacity,
                     uint64_t compressed_capacity,
                     uint64_t volume_capacity);
    void Clear();

    bool CanCacheRaw(uint64_t size) const;
    bool GetRaw(const VolumeInodeKey& key, std::vector<uint8_t>& data,
                FrameDecodeResult* verified = nullptr);
    void PutRaw(const VolumeInodeKey& key, const std::vector<uint8_t>& data,
                const FrameDecodeResult& verified = {});

    bool GetCompressed(const VolumeInodeKey& key, std::vector<uint8_t>& data);
    void PutCompressed(const VolumeInodeKey& key, const std::vector<uint8_t>& data);

    ErrorCode CacheVolumeImage(uint64_t volume_id,
                               const std::string& source_path,
                               const std::string& cache_dir,
                               std::string& cached_path);
    bool GetVolumePath(uint64_t volume_id, std::string& path);
    void RemoveVolume(uint64_t volume_id);

    ReadCacheStats GetStats() const;

private:
    struct DataEntry {
        FrameDecodeResult verified{};
        std::vector<uint8_t> data;
        std::list<VolumeInodeKey>::iterator lru_it;
    };

    struct VolumeEntry {
        std::string path;
        uint64_t size;
        std::list<uint64_t>::iterator lru_it;
    };

    bool PutData(const VolumeInodeKey& key,
                 const std::vector<uint8_t>& data,
                 uint64_t capacity,
                 uint64_t& bytes,
                 std::unordered_map<VolumeInodeKey, DataEntry, VolumeInodeKeyHash>& entries,
                 std::list<VolumeInodeKey>& lru,
                 uint64_t& eviction_count);

    bool GetData(const VolumeInodeKey& key,
                 std::vector<uint8_t>& data,
                 std::unordered_map<VolumeInodeKey, DataEntry, VolumeInodeKeyHash>& entries,
                 std::list<VolumeInodeKey>& lru);

    void TrimToCapacity(uint64_t capacity,
                        uint64_t& bytes,
                        std::unordered_map<VolumeInodeKey, DataEntry, VolumeInodeKeyHash>& entries,
                        std::list<VolumeInodeKey>& lru,
                        uint64_t& eviction_count);
    void TrimVolumesToCapacity(std::vector<std::string>& evicted_paths);
    std::string BuildVolumeCachePath(const std::string& cache_dir, uint64_t volume_id) const;

    mutable std::mutex mutex_;

    uint64_t raw_capacity_;
    uint64_t compressed_capacity_;
    uint64_t volume_capacity_;

    uint64_t raw_bytes_;
    uint64_t compressed_bytes_;
    uint64_t volume_bytes_;
    uint64_t raw_hits_;
    uint64_t raw_misses_;
    uint64_t compressed_hits_;
    uint64_t compressed_misses_;
    uint64_t volume_hits_;
    uint64_t volume_misses_;
    uint64_t raw_refills_;
    uint64_t compressed_refills_;
    uint64_t volume_refills_;
    uint64_t raw_evictions_;
    uint64_t compressed_evictions_;
    uint64_t volume_evictions_;

    std::unordered_map<VolumeInodeKey, DataEntry, VolumeInodeKeyHash> raw_entries_;
    std::unordered_map<VolumeInodeKey, DataEntry, VolumeInodeKeyHash> compressed_entries_;
    std::list<VolumeInodeKey> raw_lru_;
    std::list<VolumeInodeKey> compressed_lru_;

    std::unordered_map<uint64_t, VolumeEntry> volume_entries_;
    std::list<uint64_t> volume_lru_;
};

} // namespace volumemanager
