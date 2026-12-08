#include "volume_manager.h"
#include "slice_read_assembly.h"
#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <sys/stat.h>
#include <unistd.h>
#include <cstring>

namespace volumemanager {
namespace {
constexpr uint64_t kStreamThreshold = 64ULL << 20;
using Bytes = std::vector<uint8_t>;
using File = std::unique_ptr<std::FILE, decltype(&std::fclose)>;

struct RecordInput {
    File file{nullptr, std::fclose};
    Bytes compressed, raw;
    FrameDecodeResult verified;
    bool raw_hit = false, compressed_hit = false, fill_raw = false;
    uint64_t generation = 0;

    ErrorCode Open(ReadCacheManager& cache, const FileMetadata& m, const std::string& path,
                   const std::string& cache_dir, bool small) {
        const VolumeInodeKey key{m.volume_id, m.inode_id};
        raw_hit = small && cache.GetRaw(key, raw, &verified);
        if (raw_hit) return ErrorCode::SUCCESS;
        fill_raw = small && cache.CanCacheRaw(m.file_size);
        compressed_hit = small && cache.GetCompressed(key, compressed);
        if (compressed_hit) return compressed.size() == m.compressed_size
            ? ErrorCode::SUCCESS : ErrorCode::INVALID_VOLUME_FORMAT;

        std::string cached;
        if (!cache.GetVolumePath(m.volume_id, cached)) {
            auto ret = cache.CacheVolumeImage(m.volume_id, path, cache_dir, cached);
            if (ret != ErrorCode::SUCCESS) return ret;
        }
        file.reset(std::fopen((cached.empty() ? path : cached).c_str(), "rb"));
        if (!file) return ErrorCode::FILE_NOT_FOUND;
        struct stat st;
        if (fstat(fileno(file.get()), &st) != 0 || st.st_size < 0) return ErrorCode::IO_ERROR;
        const uint64_t end = st.st_size;
        if (m.offset_in_volume > end || m.compressed_size > end - m.offset_in_volume)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        if (small) {
            compressed.resize(m.compressed_size);
            auto ret = ReadExactAt(fileno(file.get()), m.offset_in_volume, compressed.data(), compressed.size());
            file.reset();
            return ret;
        }
        return ErrorCode::SUCCESS;
    }
};

struct Part {
    uint64_t id;
    uint32_t begin = 0, end = 0;
    bool done = false;
};

struct Job {
    uint32_t index;
    uint64_t compressed_size;
    std::string path;
    FrameDecodeResult decoded;
    std::future<ErrorCode> worker;
    bool done = false;
};

// 读取或投递下一帧失败时，仍等到所有 worker 归还对输入及临时目录的引用。
struct Window {
    std::list<Job> jobs;
    std::mutex mutex;
    std::condition_variable changed;

    std::list<Job>::iterator WaitReady() {
        std::unique_lock<std::mutex> lock(mutex);
        auto it = jobs.end();
        changed.wait(lock, [&] {
            it = std::find_if(jobs.begin(), jobs.end(), [](const Job& job) { return job.done; });
            return it != jobs.end();
        });
        return it;
    }
    ~Window() {
        for (auto& job : jobs) if (job.worker.valid()) job.worker.wait();
    }
};

bool Matches(const FrameDecodeResult& stats, const FileMetadata& m) {
    return stats.compressed_bytes == m.compressed_size && stats.output_bytes == m.file_size &&
           stats.frame_count == uint64_t{m.slice_end} - m.slice_start;
}
} // namespace

SliceReadAssembly::~SliceReadAssembly() {
    std::error_code ec;
    if (!directory_.empty()) std::filesystem::remove_all(directory_, ec);
}

ErrorCode SliceReadAssembly::Open(const std::string& root) {
    std::string pattern = root + ".vm-restore-XXXXXX";
    if (!mkdtemp(pattern.data())) return ErrorCode::IO_ERROR;
    directory_.swap(pattern);
    prefix_ = directory_ + "/assembled";
    bool created;
    return WriteNewFile(prefix_, {}, created);
}

std::string SliceReadAssembly::FramePath(uint64_t volume, uint32_t index) const {
    return directory_ + "/v" + std::to_string(volume) + "_i" + std::to_string(inode_) +
           "_s" + std::to_string(index);
}

ErrorCode SliceReadAssembly::Accept(uint64_t volume, uint32_t begin, uint32_t end, uint64_t bytes) {
    if (end <= begin || !bytes) return ErrorCode::INVALID_VOLUME_FORMAT;
    if (begin < next_) {
        auto range = appended_.find(volume);
        return range != appended_.end() && range->second.begin <= begin && end <= range->second.end
            ? ErrorCode::SUCCESS : ErrorCode::INVALID_VOLUME_FORMAT;
    }
    auto pos = ready_.lower_bound(begin);
    if (pos != ready_.end() && pos->first == begin) {
        const auto& p = pos->second;
        return p.volume == volume && p.end == end && p.bytes == bytes
            ? ErrorCode::SUCCESS : ErrorCode::INVALID_VOLUME_FORMAT;
    }
    if ((pos != ready_.end() && end > pos->first) ||
        (pos != ready_.begin() && std::prev(pos)->second.end > begin))
        return ErrorCode::INVALID_VOLUME_FORMAT;
    ready_.emplace_hint(pos, begin, Piece{volume, end, bytes});
    while (!ready_.empty() && ready_.begin()->first == next_) {
        const auto& item = ready_.begin()->second;
        if (item.bytes > total_ - bytes_) return ErrorCode::INVALID_VOLUME_FORMAT;
        auto range = appended_.try_emplace(item.volume, Appended{next_, next_, bytes_}).first;
        if (range->second.end != next_) return ErrorCode::INVALID_VOLUME_FORMAT;
        auto path = FramePath(item.volume, next_);
        auto ret = CopyFileAt(path, prefix_, bytes_, item.bytes);
        if (ret == ErrorCode::SUCCESS) ret = AsyncDeleteFile(path);
        if (ret != ErrorCode::SUCCESS) return ret;
        range->second.end = next_ = item.end;
        bytes_ += item.bytes;
        ready_.erase(ready_.begin());
    }
    return ErrorCode::SUCCESS;
}

// 一条已校验的记录要么全部进入前缀，要么仍按帧暂存。只在需要回填
// 小条目缓存时读取，直接写入目标缓冲，避免同时持有两份整条解压数据。
ErrorCode SliceReadAssembly::ReadRawRange(const FileMetadata& m, Bytes& raw) const {
    if (!m.file_size) { raw.clear(); return ErrorCode::SUCCESS; }
    auto range = appended_.find(m.volume_id);
    if (range != appended_.end()) {
        if (range->second.begin != m.slice_start || range->second.end != m.slice_end)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        return AsyncReadAt(prefix_, range->second.offset, m.file_size, raw);
    }
    raw.resize(m.file_size);
    size_t written = 0;
    auto it = ready_.lower_bound(m.slice_start);
    for (uint32_t i = m.slice_start; i < m.slice_end; ++i, ++it) {
        if (it == ready_.end() || it->first != i || it->second.volume != m.volume_id ||
            it->second.bytes > raw.size() - written) return ErrorCode::INVALID_VOLUME_FORMAT;
        File frame(std::fopen(FramePath(m.volume_id, i).c_str(), "rb"), std::fclose);
        if (!frame) return ErrorCode::IO_ERROR;
        auto ret = ReadExactAt(fileno(frame.get()), 0, raw.data() + written, it->second.bytes);
        if (ret != ErrorCode::SUCCESS) return ret;
        written += it->second.bytes;
    }
    return written == raw.size() ? ErrorCode::SUCCESS : ErrorCode::INVALID_VOLUME_FORMAT;
}

ErrorCode SliceReadAssembly::Publish(uint32_t end, const std::string& destination) {
    if (!ready_.empty() || next_ != end || bytes_ != total_) return ErrorCode::INVALID_VOLUME_FORMAT;
    struct stat st;
    if (stat(destination.c_str(), &st) == 0 && chmod(prefix_.c_str(), st.st_mode & 0777) != 0)
        return ErrorCode::IO_ERROR;
    return std::rename(prefix_.c_str(), destination.c_str()) == 0 ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
}

struct FileReadTask::State {
    VolumeManager* owner;
    FileMetadata entry;
    std::vector<Part> parts;
    std::string destination;
    SliceReadAssembly assembly;

    State(VolumeManager* manager, FileMetadata tail)
        : owner(manager), entry(std::move(tail)), assembly(entry.inode_id, entry.total_file_size) {}

    ErrorCode Initialize(const std::string& root) {
        if (entry.file_name.find('/') != std::string::npos || entry.file_name.find('\0') != std::string::npos)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        if (entry.volume_table.empty()) {
            if (entry.file_size != entry.total_file_size || entry.slice_start != 0)
                return ErrorCode::INVALID_PARAMETER; // 跨卷读取需要尾卷入口
            parts.push_back({entry.volume_id});
        } else {
            for (auto id : entry.volume_table) parts.push_back({id});
        }
        destination = root + "file_" + std::to_string(entry.volume_id) + "_" +
                      std::to_string(entry.inode_id) + "_" + entry.file_name;
        return assembly.Open(root);
    }

    bool ValidPart(size_t i, const FileMetadata& m) const {
        if (m.volume_id != parts[i].id || m.inode_id != entry.inode_id ||
            m.total_file_size != entry.total_file_size || m.file_name != entry.file_name ||
            m.compressed_file_name != entry.compressed_file_name || m.slice_end < m.slice_start ||
            m.slice_end > entry.slice_end || (i == 0 && m.slice_start != 0)) return false;
        if (i + 1 == parts.size()) {
            if (m.volume_table != entry.volume_table || m.slice_start != entry.slice_start ||
                m.slice_end != entry.slice_end || m.file_size != entry.file_size ||
                m.compressed_size != entry.compressed_size) return false;
        } else if (!m.volume_table.empty() || m.file_size >= entry.total_file_size) return false;
        if (i && parts[i-1].done && parts[i-1].end != m.slice_start) return false;
        if (i+1 < parts.size() && parts[i+1].done && parts[i+1].begin != m.slice_end) return false;
        return true;
    }

    ErrorCode Decode(ThreadPool& pool, const FileMetadata& m, RecordInput& source) {
        if (source.raw_hit) {
            if (!Matches(source.verified, m) || source.raw.size() != m.file_size)
                return ErrorCode::INVALID_VOLUME_FORMAT;
            if (source.raw.empty()) return ErrorCode::SUCCESS;
            auto path = assembly.FramePath(m.volume_id, m.slice_start);
            auto ret = AsyncWriteAll(path, source.raw);
            return ret == ErrorCode::SUCCESS
                ? assembly.Accept(m.volume_id, m.slice_start, m.slice_end, m.file_size) : ret;
        }

        CompressionUtils::FrameReader read = [&](uint64_t pos, uint8_t* data, size_t size) {
            if (pos > m.compressed_size || size > m.compressed_size - pos)
                return ErrorCode::INVALID_VOLUME_FORMAT;
            if (source.file) return ReadExactAt(fileno(source.file.get()), m.offset_in_volume + pos, data, size);
            std::memcpy(data, source.compressed.data() + pos, size);
            return ErrorCode::SUCCESS;
        };
        Window window;
        const auto workers = std::min<size_t>(4, pool.Size());
        uint64_t offset = 0, index = m.slice_start;
        FrameDecodeResult stats;
        while (offset < m.compressed_size || !window.jobs.empty()) {
            while (offset < m.compressed_size && window.jobs.size() < workers) {
                if (index >= m.slice_end) return ErrorCode::INVALID_VOLUME_FORMAT;
                uint64_t length;
                auto ret = CompressionUtils::FindFrameSize(read, offset, m.compressed_size - offset, length);
                if (ret != ErrorCode::SUCCESS) return ret;
                auto& job = window.jobs.emplace_back();
                job.index = static_cast<uint32_t>(index++);
                job.compressed_size = length;
                job.path = assembly.FramePath(m.volume_id, job.index);
                job.worker = pool.Enqueue([&, offset, length, &frame = job] {
                    ErrorCode result;
                    try {
                        result = CompressionUtils::DecodeFrameToFile(read, offset, length, m.file_size,
                                                                     frame.path, frame.decoded);
                    } catch (const std::bad_alloc&) {
                        result = ErrorCode::OUT_OF_MEMORY;
                    } catch (...) {
                        result = ErrorCode::IO_ERROR;
                    }
                    std::lock_guard<std::mutex> lock(window.mutex);
                    frame.done = true;
                    window.changed.notify_one();
                    return result;
                });
                offset += length;
            }
            auto ready = window.WaitReady();
            auto& job = *ready;
            auto ret = job.worker.get();
            if (ret != ErrorCode::SUCCESS) return ret;
            if (job.decoded.compressed_bytes != job.compressed_size || job.decoded.frame_count != 1 ||
                job.decoded.output_bytes > m.file_size - stats.output_bytes)
                return ErrorCode::INVALID_VOLUME_FORMAT;
            stats.output_bytes += job.decoded.output_bytes;
            stats.compressed_bytes += job.compressed_size;
            ++stats.frame_count;
            ret = assembly.Accept(m.volume_id, job.index, job.index + 1, job.decoded.output_bytes);
            if (ret != ErrorCode::SUCCESS) return ret;
            window.jobs.erase(ready);
        }
        if (!Matches(stats, m)) return ErrorCode::INVALID_VOLUME_FORMAT;
        source.verified = stats;
        return source.fill_raw ? assembly.ReadRawRange(m, source.raw) : ErrorCode::SUCCESS;
    }
};

FileReadTask::FileReadTask() = default;
FileReadTask::~FileReadTask() = default;

ErrorCode VolumeManager::ReadFile(uint64_t id, uint64_t inode, std::string& output) {
    FileReadTask task;
    return ReadFile(id, inode, output, task);
}

ErrorCode VolumeManager::ReadFile(uint64_t id, uint64_t inode, std::string& output,
                                  FileReadTask& task) try {
    if (!id) return ErrorCode::INVALID_VOLUME_ID;
    if (task.state_ && (task.state_->owner != this || task.state_->entry.volume_id != id ||
                        task.state_->entry.inode_id != inode)) return ErrorCode::INVALID_PARAMETER;
    if (!task.state_) {
        FileMetadata entry;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (!mounted_volumes_.count(id)) return ErrorCode::VOLUME_NOT_FOUND;
            auto it = file_metadata_cache_.find({id, inode});
            if (it == file_metadata_cache_.end()) return ErrorCode::INODE_NOT_FOUND;
            entry = it->second;
        }
        auto state = std::make_unique<FileReadTask::State>(this, std::move(entry));
        auto ret = state->Initialize(temp_dir_);
        if (ret != ErrorCode::SUCCESS) return ret;
        task.state_ = std::move(state);
    }
    auto& state = *task.state_;
    auto advance = [&]() -> ErrorCode {
        bool missing = false;
        for (size_t i = 0; i < state.parts.size(); ++i) {
            auto& part = state.parts[i];
            if (part.done) continue; // 同一任务再次收到该卷，复用已验证帧
            RecordInput source;
            FileMetadata m;
            bool small;
            {
                std::lock_guard<std::mutex> mount(mount_mutex_);
                std::string path;
                {
                    std::lock_guard<std::mutex> lock(state_mutex_);
                    auto volume = mounted_volume_paths_.find(part.id);
                    if (volume == mounted_volume_paths_.end()) {
                        missing = true;
                        continue;
                    }
                    path = volume->second;
                    auto it = file_metadata_cache_.find({part.id, inode});
                    if (it == file_metadata_cache_.end()) return ErrorCode::INVALID_VOLUME_FORMAT;
                    m = it->second;
                }
                if (!state.ValidPart(i, m)) return ErrorCode::INVALID_VOLUME_FORMAT;
                small = std::max(m.file_size, m.compressed_size) < kStreamThreshold;
                source.generation = read_generation_;
                auto ret = source.Open(read_cache_, m, path, temp_dir_ + "read_volume_cache", small);
                if (ret != ErrorCode::SUCCESS) return ret;
            }
            auto ret = state.Decode(thread_pool_, m, source);
            if (ret != ErrorCode::SUCCESS) return ret;
            if (small && !source.raw_hit) {
                std::lock_guard<std::mutex> mount(mount_mutex_);
                if (read_generation_ == source.generation) {
                    if (!source.compressed_hit) read_cache_.PutCompressed({part.id, inode}, source.compressed);
                    if (source.fill_raw) read_cache_.PutRaw({part.id, inode}, source.raw, source.verified);
                }
            }
            part = {part.id, m.slice_start, m.slice_end, true};
        }
        if (missing) return ErrorCode::VOLUME_NOT_FOUND;
        std::string result = state.destination;
        auto ret = state.assembly.Publish(state.entry.slice_end, result);
        if (ret != ErrorCode::SUCCESS) return ret;
        output.swap(result);
        return ErrorCode::SUCCESS;
    };
    for (;;) {
        const auto ret = advance();
        if (ret != ErrorCode::VOLUME_NOT_FOUND) {
            task.state_.reset();
            return ret;
        }
        // 解码期间可能又有卷挂载，在报告缺卷前重新核对。
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (std::none_of(state.parts.begin(), state.parts.end(), [&](const Part& part) {
                return !part.done && mounted_volume_paths_.count(part.id);
            })) return ret;
    }
} catch (const std::bad_alloc&) {
    task.state_.reset();
    return ErrorCode::OUT_OF_MEMORY;
} catch (...) {
    task.state_.reset();
    return ErrorCode::IO_ERROR;
}

} // namespace volumemanager
