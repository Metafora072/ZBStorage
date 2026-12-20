#include "volume_manager.h"
#include "read_image_registry.h"
#include "slice_output.h"
#include <algorithm>
#include <cstring>
#include <sys/stat.h>
#include <unistd.h>

namespace volumemanager {
namespace {
using File = std::unique_ptr<std::FILE, decltype(&std::fclose)>;

// 调用方持有该卷的使用引用，直到所有解码作业退出并关闭文件。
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
    std::weak_ptr<ReadImageRegistry> registry;
    const std::string root;
    FileRecord entry;
    std::vector<Part> parts;
    SliceOutput slices;
    bool initialized = false;

    // 异步任务每轮只占用一卷。调度时取引用，工作线程关掉源文件后归还。
    struct Source {
        size_t index;
        const ReadImageRegistry::Image& image;
        ReadImageRegistry::Pin pin;
        Source(size_t i, const ReadImageRegistry::Image& source, ReadImageRegistry& images, uint64_t id)
            : index(i), image(source), pin(images, id) { pin.AcquireLocked(); }
    };
    std::optional<Source> selected;

    void SelectSource(ReadImageRegistry& images) {
        std::lock_guard<std::mutex> lock(images.mutex);
        for (size_t i = 0; i < parts.size(); ++i) {
            if (parts[i].done) continue;
            const auto id = parts[i].id;
            const auto it = images.disk_images.find(id);
            if (it == images.disk_images.end() || it->second.removing) continue;
            selected.emplace(i, it->second, images, id);
            return;
        }
    }

    State(const std::shared_ptr<ReadImageRegistry>& images, std::string directory,
          uint64_t id, uint64_t inode)
        : registry(images), root(std::move(directory)), parts{{id}} {
        entry.volume_id = id;
        entry.inode_id = inode;
        std::lock_guard<std::mutex> lock(images->mutex);
        ++images->usage[id].required;
    }

    ~State() {
        // 缺卷期间调用方可以直接放弃任务，也可以比管理器更晚析构。
        if (auto images = registry.lock()) {
            ReadImageRegistry::ReleaseCallback callback;
            {
                std::lock_guard<std::mutex> lock(images->mutex);
                for (const auto& part : parts) {
                    if (!part.done && images->ReleaseLocked(part.id, &ReadImageRegistry::Usage::required))
                        callback = images->released;
                }
            }
            // 同一任务放弃多卷时只唤醒一次，不更新这些未读卷的 LRU。
            ReadImageRegistry::NotifyReleased(callback, 0);
        }
    }

    ErrorCode Initialize(ReadImageRegistry& images, const ReadImageRegistry::Image& image,
                         uint64_t task_id, const std::atomic<ErrorCode>* failure = nullptr) {
        FileIndex record;
        auto ret = images.Lookup(image, entry.inode_id, record, failure);
        if (ret != ErrorCode::SUCCESS) return ret;
        entry = std::move(record);
        if (entry.volume_table.empty()) {
            if (entry.file_size != entry.total_file_size || entry.slice_start != 0)
                return ErrorCode::INVALID_PARAMETER;
        } else {
            // 入口尾卷已有一份需求。逐项登记前卷，异常退出时 parts 始终对应已计数的卷。
            parts.reserve(entry.volume_table.size());
            std::lock_guard<std::mutex> lock(images.mutex);
            for (auto id : entry.volume_table) {
                if (id == entry.volume_id) continue;
                ++images.usage[id].required;
                parts.push_back({id});
            }
            std::rotate(parts.begin(), parts.begin() + 1, parts.end());
        }
        ret = slices.Open(root, task_id, entry);
        initialized = ret == ErrorCode::SUCCESS;
        return ret;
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

    ErrorCode Decode(ThreadPool& pool, size_t window_size, const FileRecord& m, int fd,
                     FrameDecodeOptions options) {
        auto status = [&] { return options.failure ? options.failure->load() : ErrorCode::SUCCESS; };
        CompressionUtils::FrameReader read = [&](uint64_t pos, uint8_t* data, size_t size) {
            const auto stopped = status();
            if (stopped != ErrorCode::SUCCESS) return stopped;
            if (pos > m.compressed_size || size > m.compressed_size - pos)
                return ErrorCode::INVALID_VOLUME_FORMAT;
            return ReadExactAt(fd, m.offset_in_volume + pos, data, size);
        };
        // 定界器单线程顺序扫描，相邻帧头及三字节块头复用同一段预读。
        // 解码线程独立 pread，不共享这块可变缓冲区。
        uint8_t headers[FrameDecodeOptions::header_bytes];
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
        // 在读池中推进文件时就地解码，避免所有工作线程都等待同池的帧任务。
        const bool local = pool.IsCurrentWorker();
        if (local) window_size = 1;
        Window window;
        uint64_t offset = 0, index = m.slice_start;
        FrameDecodeResult stats;
        while (offset < m.compressed_size || !window.jobs.empty()) {
            const auto stopped = status();
            if (stopped != ErrorCode::SUCCESS) return stopped;
            while (offset < m.compressed_size && window.jobs.size() < window_size) {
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
                auto decode = [&, offset, length, &frame = job] {
                    ErrorCode result;
                    try {
                        result = slices.WriteFrame(frame.index, [&](std::FILE* file) {
                            return CompressionUtils::DecodeFrameToStream(read, offset, length, m.file_size,
                                file, frame.decoded, options);
                        });
                    } catch (const std::bad_alloc&) {
                        result = ErrorCode::OUT_OF_MEMORY;
                    } catch (...) {
                        result = ErrorCode::IO_ERROR;
                    }
                    if (!local) {
                        std::lock_guard<std::mutex> lock(window.mutex);
                        frame.done = true;
                        window.changed.notify_one();
                    }
                    return result;
                };
                if (local) {
                    const auto ret = decode();
                    if (ret != ErrorCode::SUCCESS) return ret;
                } else {
                    job.worker = pool.Enqueue(std::move(decode));
                }
                offset += length;
            }
            auto ready = local ? window.jobs.begin() : window.WaitReady();
            auto& job = *ready;
            auto ret = local ? ErrorCode::SUCCESS : job.worker.get();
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

    ErrorCode ReadPart(size_t i, const ReadImageRegistry::Image& image, ReadImageRegistry& images,
                       ThreadPool& pool, size_t window, FrameDecodeOptions options) {
        FileIndex record;
        // 入口卷从 Initialize 到读完持有同一个 Pin。顺序查找时也只需扫描一次。
        const bool tail = i + 1 == parts.size();
        if (!tail) {
            const auto lookup = images.Lookup(image, entry.inode_id, record, options.failure);
            if (lookup == ErrorCode::INODE_NOT_FOUND) return ErrorCode::INVALID_VOLUME_FORMAT;
            if (lookup != ErrorCode::SUCCESS) return lookup;
        }
        const FileRecord& m = tail ? entry : static_cast<const FileRecord&>(record);
        if (!ValidPart(i, m)) return ErrorCode::INVALID_VOLUME_FORMAT;
        File source{nullptr, std::fclose};
        auto ret = OpenRecord(m, image.path, source);
        if (ret != ErrorCode::SUCCESS) return ret;
        ret = Decode(pool, window, m, fileno(source.get()), options);
        if (ret != ErrorCode::SUCCESS) return ret;
        parts[i] = {m.volume_id, m.slice_start, m.slice_end, true};
        std::lock_guard<std::mutex> lock(images.mutex);
        images.ReleaseLocked(m.volume_id, &ReadImageRegistry::Usage::required);
        return ErrorCode::SUCCESS;
    }
};

FileReadTask::FileReadTask() = default;
FileReadTask::FileReadTask(uint64_t task_id) : task_id_(task_id) {}
FileReadTask::~FileReadTask() = default;

void FileReadTask::Reset(bool handed_off) {
    if (handed_off) state_->slices.HandOff();
    state_.reset();
}

ErrorCode VolumeManager::StartRead(FileReadTask& task, uint64_t id, uint64_t inode) try {
    if (!id) return ErrorCode::INVALID_VOLUME_ID;
    // 至少要能容纳帧头预读、一个输入字节和一个输出字节。
    if (read_slot_bytes_ < read_header_bytes + 2) return ErrorCode::OUT_OF_MEMORY;
    std::string root;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (read_dir_.empty()) return ErrorCode::INVALID_PATH;
        root = read_dir_;
    }
    task.state_ = std::make_unique<FileReadTask::State>(read_images_, std::move(root), id, inode);
    return ErrorCode::SUCCESS;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode VolumeManager::ReadFile(uint64_t id, uint64_t inode, std::string& output) {
    FileReadTask task;
    return ReadFile(id, inode, output, task);
}

ErrorCode VolumeManager::ReadFile(uint64_t id, uint64_t inode, std::string& output,
                                  FileReadTask& task) {
    if (!id) return ErrorCode::INVALID_VOLUME_ID;
    if (task.state_ && (task.state_->registry.lock() != read_images_ ||
                        task.state_->entry.volume_id != id || task.state_->entry.inode_id != inode))
        return ErrorCode::INVALID_PARAMETER;
    if (!task.state_) {
        const auto ret = StartRead(task, id, inode);
        if (ret != ErrorCode::SUCCESS) return ret;
    }
    const auto ret = AdvanceRead(task, output);
    if (ret != ErrorCode::VOLUME_NOT_FOUND) task.Reset(ret == ErrorCode::SUCCESS);
    return ret;
}

ErrorCode VolumeManager::AdvanceRead(FileReadTask& task, std::string& output) try {
    auto& state = *task.state_;
    if (!state.initialized) {
        std::lock_guard<std::mutex> lock(read_images_->mutex);
        if (!read_images_->AvailableLocked(state.entry.volume_id)) return ErrorCode::VOLUME_NOT_FOUND;
    }
    // 等到至少有一帧额度后才持有镜像引用。查到入口记录后按可用额度补足窗口。
    struct Reservation {
        VolumeManager& vm;
        size_t slots = 0;
        ~Reservation() {
            std::lock_guard<std::mutex> lock(vm.read_mutex_);
            vm.ReleaseReadLocked(slots);
        }
    } reservation{*this};
    const bool local = read_thread_pool_.IsCurrentWorker();
    {
        std::unique_lock<std::mutex> lock(read_mutex_);
        const auto available = [this] { return read_processing_limit_ - read_reserved_ >= read_slot_bytes_; };
        // 回调重入同步读取时，不能占住读池线程等待另一个读池作业归还额度。
        if (local && !available()) return ErrorCode::OUT_OF_MEMORY;
        read_space_cv_.wait(lock, available);
        const size_t frames = std::max<size_t>(1, state.entry.slice_end);
        reservation.slots = ReserveReadLocked(local ? 1 : std::min(read_slice_window_, frames));
    }
    if (!state.initialized) {
        ReadImageRegistry::Pin pin(*read_images_, state.entry.volume_id);
        const auto* image = pin.FindAndAcquire();
        if (!image) return ErrorCode::VOLUME_NOT_FOUND;
        const auto ret = state.Initialize(*read_images_, *image, task.task_id_);
        if (ret != ErrorCode::SUCCESS) return ret;
        if (!local && state.entry.slice_end > 1) {
            std::lock_guard<std::mutex> lock(read_mutex_);
            reservation.slots += ReserveReadLocked(std::min<size_t>(read_slice_window_, state.entry.slice_end) - 1);
        }
        const auto result = state.ReadPart(state.parts.size() - 1, *image, *read_images_, read_thread_pool_,
                                           reservation.slots, {read_slot_bytes_ - read_header_bytes, nullptr});
        if (result != ErrorCode::SUCCESS) return result;
    }
    for (;;) {
        bool missing = false;
        for (size_t i = 0; i < state.parts.size(); ++i) {
            const auto& part = state.parts[i];
            if (part.done) continue;
            ReadImageRegistry::Pin pin(*read_images_, part.id);
            const auto* image = pin.FindAndAcquire();
            if (!image) {
                missing = true;
                continue;
            }
            const auto ret = state.ReadPart(i, *image, *read_images_, read_thread_pool_, reservation.slots,
                                            {read_slot_bytes_ - read_header_bytes, nullptr});
            if (ret != ErrorCode::SUCCESS) return ret;
        }
        if (!missing) return state.slices.Publish(state.entry, output);
        // 解码期间可能又有卷登记，在报告缺卷前重新核对。
        std::lock_guard<std::mutex> lock(read_images_->mutex);
        if (std::none_of(state.parts.begin(), state.parts.end(), [&](const Part& part) {
                return !part.done && read_images_->AvailableLocked(part.id);
            })) return ErrorCode::VOLUME_NOT_FOUND;
    }
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
} catch (...) {
    return ErrorCode::IO_ERROR;
}

// 受理时先登记入口卷，随后按尚未完成的分片补齐缺卷。可读卷与缺卷可以同时存在。
// 调用方持有 read_mutex_，登记发布和等待读取使用相同的锁顺序。
bool VolumeManager::IndexReadWaitersLocked(AsyncRead& task) {
    std::lock_guard<std::mutex> lock(read_images_->mutex);
    bool ready = false;
    for (const auto& part : task.progress.state_->parts) {
        if (part.done) continue;
        const auto it = read_images_->disk_images.find(part.id);
        const bool missing = it == read_images_->disk_images.end();
        if (!missing && !it->second.removing) {
            ready = true;
            continue;
        }
        // 正在逐出的卷只排队等通知。删除成功才申请调卷，回滚时直接续读。
        AddReadWaiterLocked(task, part.id, missing);
    }
    return ready;
}

void VolumeManager::DispatchRead(AsyncRead& task) try {
    // 已取得名额才持有卷引用。没有可读卷时由工作线程上报缺卷，不阻塞调度线程。
    if (task.failure.load() == ErrorCode::SUCCESS)
        task.progress.state_->SelectSource(*read_images_);
    read_thread_pool_.Enqueue([this, &task] { RunRead(task); });
} catch (const std::bad_alloc&) {
    FinishRead(task, ErrorCode::OUT_OF_MEMORY);
} catch (...) {
    FinishRead(task, ErrorCode::MANAGER_NOT_READY);
}

ErrorCode VolumeManager::ReadOneVolume(AsyncRead& task) {
    auto& state = *task.progress.state_;
    if (!state.selected) return ErrorCode::VOLUME_NOT_FOUND;
    auto i = state.selected->index;
    if (!state.initialized) {
        // 第一次选到的是入口卷。解析卷表后，该卷位于分片表末尾。
        const auto ret = state.Initialize(*read_images_, state.selected->image, task.report.task_id, &task.failure);
        if (ret != ErrorCode::SUCCESS) return ret;
        i = state.parts.size() - 1;
    }
    const auto ret = state.ReadPart(i, state.selected->image, *read_images_, read_thread_pool_,
                                    task.slots, {read_slot_bytes_ - read_header_bytes, &task.failure});
    state.selected.reset();
    if (ret != ErrorCode::SUCCESS) return ret;
    const auto stopped = task.failure.load();
    if (stopped != ErrorCode::SUCCESS) return stopped;
    if (std::any_of(state.parts.begin(), state.parts.end(), [](const Part& p) { return !p.done; }))
        return ErrorCode::TASK_NOT_FINISH;

    task.report.file_size = state.entry.total_file_size;
    return state.slices.Publish(state.entry, task.report.prepared_path);
}

} // namespace volumemanager
