#include "volume_manager.h"
#include "slice_output.h"
#include <algorithm>
#include <cstring>
#include <filesystem>
#include <sys/stat.h>
#include <unistd.h>

namespace volumemanager {
namespace {
using File = std::unique_ptr<std::FILE, decltype(&std::fclose)>;

// 持挂载锁时打开源镜像，解码期间由当前任务持有文件描述符。
ErrorCode OpenRecord(const FileRecord& m, const std::string& path, File& file) {
    file.reset(std::fopen(path.c_str(), "rb"));
    if (!file) return ErrorCode::FILE_NOT_FOUND;
    struct stat st{};
    if (fstat(fileno(file.get()), &st) != 0 || st.st_size < 0) return ErrorCode::IO_ERROR;
    const uint64_t end = st.st_size;
    if (m.offset_in_volume > end || m.compressed_size > end - m.offset_in_volume)
        return ErrorCode::INVALID_VOLUME_FORMAT;
    return ErrorCode::SUCCESS;
}

struct Part {
    uint64_t id;
    uint32_t begin = 0, end = 0;
    bool done = false;
};

struct Job {
    uint32_t index;
    uint64_t compressed_size;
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

bool Matches(const FrameDecodeResult& stats, const FileRecord& m) {
    return stats.compressed_bytes == m.compressed_size && stats.output_bytes == m.file_size &&
           stats.frame_count == uint64_t{m.slice_end} - m.slice_start;
}
} // namespace

struct FileReadTask::State {
    VolumeManager* owner;
    FileRecord entry;
    std::vector<Part> parts;
    SliceOutput slices;

    State(VolumeManager* manager, FileRecord tail)
        : owner(manager), entry(std::move(tail)) {}

    ErrorCode Initialize(const std::string& root, uint64_t task_id) {
        if (entry.volume_table.empty()) {
            if (entry.file_size != entry.total_file_size || entry.slice_start != 0)
                return ErrorCode::INVALID_PARAMETER; // 跨卷读取需要尾卷入口
            parts.push_back({entry.volume_id});
        } else {
            for (auto id : entry.volume_table) parts.push_back({id});
        }
        // 尾卷可能只有一帧，slice_end 才是整份文件的帧数。
        return slices.Open(root, task_id, entry);
    }

    bool ValidPart(size_t i, const FileRecord& m) const {
        if (m.volume_id != parts[i].id || m.inode_id != entry.inode_id ||
            m.total_file_size != entry.total_file_size || m.slice_end < m.slice_start ||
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

    ErrorCode Decode(ThreadPool& pool, const FileRecord& m, int fd) {
        CompressionUtils::FrameReader read = [&](uint64_t pos, uint8_t* data, size_t size) {
            if (pos > m.compressed_size || size > m.compressed_size - pos)
                return ErrorCode::INVALID_VOLUME_FORMAT;
            return ReadExactAt(fd, m.offset_in_volume + pos, data, size);
        };
        // 定界器单线程顺序扫描，相邻帧头及三字节块头复用同一段预读。
        // 解码线程独立 pread，不共享这块可变缓冲区。
        uint8_t headers[4096];
        uint64_t first = 0, end = 0;
        CompressionUtils::FrameReader readHeader = [&](uint64_t pos, uint8_t* data, size_t size) {
            if (pos > m.compressed_size || size > m.compressed_size - pos || size > sizeof(headers))
                return ErrorCode::INVALID_VOLUME_FORMAT;
            if (pos < first || pos + size > end) {
                const size_t n = std::min<uint64_t>(sizeof(headers), m.compressed_size - pos);
                const auto ret = read(pos, headers, n);
                if (ret != ErrorCode::SUCCESS) return ret;
                first = pos;
                end = pos + n;
            }
            std::memcpy(data, headers + (pos - first), size);
            return ErrorCode::SUCCESS;
        };
        Window window;
        const auto workers = std::min<size_t>(4, pool.Size());
        uint64_t offset = 0, index = m.slice_start;
        FrameDecodeResult stats;
        while (offset < m.compressed_size || !window.jobs.empty()) {
            while (offset < m.compressed_size && window.jobs.size() < workers) {
                if (index >= m.slice_end) return ErrorCode::INVALID_VOLUME_FORMAT;
                // 本卷最后一帧的长度就是记录余量。解码器仍要求恰好一个完整帧。
                uint64_t length = m.compressed_size - offset;
                if (index + 1 < m.slice_end) {
                    auto ret = CompressionUtils::FindFrameSize(readHeader, offset, m.compressed_size - offset, length);
                    if (ret != ErrorCode::SUCCESS) return ret;
                }
                auto& job = window.jobs.emplace_back();
                job.index = static_cast<uint32_t>(index++);
                job.compressed_size = length;
                job.worker = pool.Enqueue([&, offset, length, &frame = job] {
                    ErrorCode result;
                    try {
                        result = slices.WriteFrame(frame.index, [&](std::FILE* file) {
                            return CompressionUtils::DecodeFrameToStream(read, offset, length, m.file_size,
                                file, frame.decoded);
                        });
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
            ret = slices.Accept(m.volume_id, job.index, job.decoded.output_bytes);
            if (ret != ErrorCode::SUCCESS) return ret;
            window.jobs.erase(ready);
        }
        return Matches(stats, m) ? ErrorCode::SUCCESS : ErrorCode::INVALID_VOLUME_FORMAT;
    }
};

FileReadTask::FileReadTask() = default;
FileReadTask::FileReadTask(uint64_t task_id) : task_id_(task_id) {}
FileReadTask::~FileReadTask() = default;

ErrorCode VolumeManager::SetReadDir(const std::string& directory) {
    if (directory.empty() || directory.find('\0') != std::string::npos) return ErrorCode::INVALID_PATH;
    std::lock_guard<std::mutex> lock(state_mutex_);
    read_dir_ = directory;
    return ErrorCode::SUCCESS;
}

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
        FileRecord entry;
        std::string root;
        {
            std::lock_guard<std::mutex> lock(state_mutex_);
            if (!mounted_volumes_.count(id)) return ErrorCode::VOLUME_NOT_FOUND;
            auto it = file_metadata_cache_.find({id, inode});
            if (it == file_metadata_cache_.end()) return ErrorCode::INODE_NOT_FOUND;
            entry = it->second;
            root = read_dir_.empty() ? (std::filesystem::path(temp_dir_) / "read").string() : read_dir_;
        }
        auto state = std::make_unique<FileReadTask::State>(this, std::move(entry));
        auto ret = state->Initialize(root, task.task_id_);
        if (ret != ErrorCode::SUCCESS) return ret;
        task.state_ = std::move(state);
    }
    auto& state = *task.state_;
    auto advance = [&]() -> ErrorCode {
        bool missing = false;
        for (size_t i = 0; i < state.parts.size(); ++i) {
            auto& part = state.parts[i];
            if (part.done) continue; // 同一任务再次收到该卷，复用已验证帧
            File source{nullptr, std::fclose};
            FileRecord m;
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
                auto ret = OpenRecord(m, path, source);
                if (ret != ErrorCode::SUCCESS) return ret;
            }
            auto ret = state.Decode(thread_pool_, m, fileno(source.get()));
            if (ret != ErrorCode::SUCCESS) return ret;
            part = {part.id, m.slice_start, m.slice_end, true};
        }
        if (missing) return ErrorCode::VOLUME_NOT_FOUND;
        return state.slices.Publish(state.entry, output);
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
