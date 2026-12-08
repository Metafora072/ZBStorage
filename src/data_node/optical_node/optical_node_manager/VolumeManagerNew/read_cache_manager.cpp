#include "read_cache_manager.h"
#include "async_file_io.h"
#include <filesystem>

namespace volumemanager {

ReadCacheManager::ReadCacheManager()
    : raw_capacity_(256 * 1024 * 1024)
    , compressed_capacity_(512 * 1024 * 1024)
    , volume_capacity_(0)
    , raw_bytes_(0)
    , compressed_bytes_(0)
    , volume_bytes_(0)
    , raw_hits_(0)
    , raw_misses_(0)
    , compressed_hits_(0)
    , compressed_misses_(0)
    , volume_hits_(0)
    , volume_misses_(0)
    , raw_refills_(0)
    , compressed_refills_(0)
    , volume_refills_(0)
    , raw_evictions_(0)
    , compressed_evictions_(0)
    , volume_evictions_(0) {}

void ReadCacheManager::SetCapacity(uint64_t raw_capacity,
                                   uint64_t compressed_capacity,
                                   uint64_t volume_capacity) {
    std::vector<std::string> evicted_paths;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        raw_capacity_ = raw_capacity;
        compressed_capacity_ = compressed_capacity;
        volume_capacity_ = volume_capacity;
        TrimToCapacity(raw_capacity_, raw_bytes_, raw_entries_, raw_lru_, raw_evictions_);
        TrimToCapacity(compressed_capacity_, compressed_bytes_, compressed_entries_,
                       compressed_lru_, compressed_evictions_);
        if (volume_capacity_ == 0) {
            for (const auto& entry : volume_entries_) {
                evicted_paths.push_back(entry.second.path);
            }
            volume_entries_.clear();
            volume_lru_.clear();
            volume_bytes_ = 0;
        } else {
            TrimVolumesToCapacity(evicted_paths);
        }
    }
    for (const auto& path : evicted_paths) {
        AsyncDeleteFile(path);
    }
}

void ReadCacheManager::Clear() {
    std::vector<std::string> volume_paths;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        raw_entries_.clear();
        compressed_entries_.clear();
        raw_lru_.clear();
        compressed_lru_.clear();
        for (const auto& entry : volume_entries_) {
            volume_paths.push_back(entry.second.path);
        }
        volume_entries_.clear();
        volume_lru_.clear();
        raw_bytes_ = 0;
        compressed_bytes_ = 0;
        volume_bytes_ = 0;
    }
    for (const auto& path : volume_paths) {
        AsyncDeleteFile(path);
    }
}

bool ReadCacheManager::CanCacheRaw(uint64_t size) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return raw_capacity_ && size <= raw_capacity_;
}

bool ReadCacheManager::GetRaw(const VolumeInodeKey& key, std::vector<uint8_t>& data,
                              FrameDecodeResult* verified) {
    std::lock_guard<std::mutex> lock(mutex_);
    const bool hit = GetData(key, data, raw_entries_, raw_lru_);
    if (hit && verified) *verified = raw_entries_.at(key).verified;
    hit ? ++raw_hits_ : ++raw_misses_;
    return hit;
}

void ReadCacheManager::PutRaw(const VolumeInodeKey& key, const std::vector<uint8_t>& data,
                              const FrameDecodeResult& verified) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (PutData(key, data, raw_capacity_, raw_bytes_, raw_entries_, raw_lru_, raw_evictions_)) {
        raw_entries_.at(key).verified = verified;
        ++raw_refills_;
    }
}

bool ReadCacheManager::GetCompressed(const VolumeInodeKey& key, std::vector<uint8_t>& data) {
    std::lock_guard<std::mutex> lock(mutex_);
    const bool hit = GetData(key, data, compressed_entries_, compressed_lru_);
    hit ? ++compressed_hits_ : ++compressed_misses_;
    return hit;
}

void ReadCacheManager::PutCompressed(const VolumeInodeKey& key, const std::vector<uint8_t>& data) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (PutData(key, data, compressed_capacity_, compressed_bytes_, compressed_entries_,
                compressed_lru_, compressed_evictions_)) {
        ++compressed_refills_;
    }
}

ErrorCode ReadCacheManager::CacheVolumeImage(uint64_t volume_id,
                                             const std::string& source_path,
                                             const std::string& cache_dir,
                                             std::string& cached_path) {
    if (volume_id == INVALID_VOLUME_ID) return ErrorCode::INVALID_VOLUME_ID;

    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = volume_entries_.find(volume_id);
        if (it != volume_entries_.end()) {
            volume_lru_.erase(it->second.lru_it);
            volume_lru_.push_front(volume_id);
            it->second.lru_it = volume_lru_.begin();
            cached_path = it->second.path;
            return ErrorCode::SUCCESS;
        }
        if (volume_capacity_ == 0) return ErrorCode::SUCCESS;
    }

    std::error_code error;
    const auto image_size = std::filesystem::file_size(source_path, error);
    if (error) {
        return error == std::errc::no_such_file_or_directory ? ErrorCode::FILE_NOT_FOUND : ErrorCode::IO_ERROR;
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (image_size > volume_capacity_) return ErrorCode::SUCCESS;
    }

    const std::string path = BuildVolumeCachePath(cache_dir, volume_id);
    ErrorCode ret = CopyFileAtomically(source_path, path, image_size);
    if (ret != ErrorCode::SUCCESS) return ret;

    std::vector<std::string> evicted_paths;
    {
        std::lock_guard<std::mutex> lock(mutex_);

        auto old = volume_entries_.find(volume_id);
        if (old != volume_entries_.end()) {
            volume_bytes_ -= old->second.size;
            volume_lru_.erase(old->second.lru_it);
            if (old->second.path != path) {
                evicted_paths.push_back(old->second.path);
            }
            volume_entries_.erase(old);
        }

        volume_lru_.push_front(volume_id);
        VolumeEntry entry;
        entry.path = path;
        entry.size = image_size;
        entry.lru_it = volume_lru_.begin();
        volume_bytes_ += entry.size;
        volume_entries_[volume_id] = entry;
        cached_path = path;
        ++volume_refills_;

        TrimVolumesToCapacity(evicted_paths);
    }

    for (const auto& evicted_path : evicted_paths) {
        AsyncDeleteFile(evicted_path);
    }
    return ErrorCode::SUCCESS;
}

bool ReadCacheManager::GetVolumePath(uint64_t volume_id, std::string& path) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = volume_entries_.find(volume_id);
    if (it == volume_entries_.end()) {
        ++volume_misses_;
        return false;
    }
    volume_lru_.erase(it->second.lru_it);
    volume_lru_.push_front(volume_id);
    it->second.lru_it = volume_lru_.begin();
    path = it->second.path;
    ++volume_hits_;
    return true;
}

void ReadCacheManager::RemoveVolume(uint64_t volume_id) {
    std::string volume_path;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto volume_it = volume_entries_.find(volume_id);
        if (volume_it != volume_entries_.end()) {
            volume_path = volume_it->second.path;
            volume_bytes_ -= volume_it->second.size;
            volume_lru_.erase(volume_it->second.lru_it);
            volume_entries_.erase(volume_it);
        }

        for (auto it = raw_entries_.begin(); it != raw_entries_.end(); ) {
            if (it->first.volume_id == volume_id) {
                raw_bytes_ -= it->second.data.size();
                raw_lru_.erase(it->second.lru_it);
                it = raw_entries_.erase(it);
            } else {
                ++it;
            }
        }

        for (auto it = compressed_entries_.begin(); it != compressed_entries_.end(); ) {
            if (it->first.volume_id == volume_id) {
                compressed_bytes_ -= it->second.data.size();
                compressed_lru_.erase(it->second.lru_it);
                it = compressed_entries_.erase(it);
            } else {
                ++it;
            }
        }
    }

    if (!volume_path.empty()) {
        AsyncDeleteFile(volume_path);
    }
}

ReadCacheStats ReadCacheManager::GetStats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    ReadCacheStats stats;
    stats.raw_bytes = raw_bytes_;
    stats.compressed_bytes = compressed_bytes_;
    stats.volume_bytes = volume_bytes_;
    stats.raw_count = raw_entries_.size();
    stats.compressed_count = compressed_entries_.size();
    stats.volume_count = volume_entries_.size();
    stats.raw_hits = raw_hits_;
    stats.raw_misses = raw_misses_;
    stats.compressed_hits = compressed_hits_;
    stats.compressed_misses = compressed_misses_;
    stats.volume_hits = volume_hits_;
    stats.volume_misses = volume_misses_;
    stats.raw_refills = raw_refills_;
    stats.compressed_refills = compressed_refills_;
    stats.volume_refills = volume_refills_;
    stats.raw_evictions = raw_evictions_;
    stats.compressed_evictions = compressed_evictions_;
    stats.volume_evictions = volume_evictions_;
    return stats;
}

bool ReadCacheManager::PutData(
    const VolumeInodeKey& key,
    const std::vector<uint8_t>& data,
    uint64_t capacity,
    uint64_t& bytes,
    std::unordered_map<VolumeInodeKey, DataEntry, VolumeInodeKeyHash>& entries,
    std::list<VolumeInodeKey>& lru,
    uint64_t& eviction_count) {
    auto old = entries.find(key);
    if (old != entries.end()) {
        bytes -= old->second.data.size();
        lru.erase(old->second.lru_it);
        entries.erase(old);
    }

    if (capacity == 0 || data.size() > capacity) {
        TrimToCapacity(capacity, bytes, entries, lru, eviction_count);
        return false;
    }

    lru.push_front(key);
    DataEntry entry;
    entry.data = data;
    entry.lru_it = lru.begin();
    bytes += entry.data.size();
    entries[key] = entry;

    TrimToCapacity(capacity, bytes, entries, lru, eviction_count);
    return entries.find(key) != entries.end();
}

bool ReadCacheManager::GetData(
    const VolumeInodeKey& key,
    std::vector<uint8_t>& data,
    std::unordered_map<VolumeInodeKey, DataEntry, VolumeInodeKeyHash>& entries,
    std::list<VolumeInodeKey>& lru) {
    auto it = entries.find(key);
    if (it == entries.end()) return false;

    lru.erase(it->second.lru_it);
    lru.push_front(key);
    it->second.lru_it = lru.begin();
    data = it->second.data;
    return true;
}

void ReadCacheManager::TrimToCapacity(
    uint64_t capacity,
    uint64_t& bytes,
    std::unordered_map<VolumeInodeKey, DataEntry, VolumeInodeKeyHash>& entries,
    std::list<VolumeInodeKey>& lru,
    uint64_t& eviction_count) {
    while (bytes > capacity && !lru.empty()) {
        VolumeInodeKey key = lru.back();
        lru.pop_back();
        auto it = entries.find(key);
        if (it != entries.end()) {
            bytes -= it->second.data.size();
            entries.erase(it);
            ++eviction_count;
        }
    }
}

void ReadCacheManager::TrimVolumesToCapacity(std::vector<std::string>& evicted_paths) {
    while (volume_bytes_ > volume_capacity_ && !volume_lru_.empty()) {
        uint64_t volume_id = volume_lru_.back();
        volume_lru_.pop_back();
        auto it = volume_entries_.find(volume_id);
        if (it != volume_entries_.end()) {
            volume_bytes_ -= it->second.size;
            evicted_paths.push_back(it->second.path);
            volume_entries_.erase(it);
            ++volume_evictions_;
        }
    }
}

std::string ReadCacheManager::BuildVolumeCachePath(const std::string& cache_dir,
                                                   uint64_t volume_id) const {
    if (!cache_dir.empty() && cache_dir.back() == '/') {
        return cache_dir + "volume_" + std::to_string(volume_id) + ".vimg";
    }
    return cache_dir + "/volume_" + std::to_string(volume_id) + ".vimg";
}

} // namespace volumemanager
