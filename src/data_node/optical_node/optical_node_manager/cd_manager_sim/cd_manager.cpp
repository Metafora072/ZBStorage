#include <cd_manager_sim/cd_manager.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <random>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace cd_manager_sim {
namespace {

using Clock = std::chrono::steady_clock;
using Duration = Clock::duration;
using TimePoint = Clock::time_point;

// 将以秒表示的模型参数统一转换为 steady_clock 使用的时长，
// 这样调度逻辑就可以同时复用真实等待和预测完成时间的计算。
Duration SecondsToDuration(double seconds) {
    if (seconds <= 0.0) {
        return Duration::zero();
    }
    return std::chrono::duration_cast<Duration>(std::chrono::duration<double>(seconds));
}

// 货架某一维的随机下标上界（含）：维度 <= 1 时退化为 0（单一槽位）。
int RackIndexBound(double dimension) {
    const int cells = static_cast<int>(dimension);
    return cells > 1 ? cells - 1 : 0;
}

// 每个请求只生成自己的临时文件。长度、流返回值、文件同步都确认后才发布盘文件。
bool WriteVdisc(const std::string& path, uint64_t expected, const BurnSource& source,
                const std::atomic<bool>& stopping) {
    if (stopping.load()) return false;
    const auto parent = std::filesystem::path(path).parent_path();
    std::string tmp = path + ".tmp.XXXXXX";
    const int dir = ::open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir < 0) return false;
    const int fd = ::mkostemp(tmp.data(), O_CLOEXEC);
    if (fd < 0) {
        ::close(dir);
        return false;
    }

    uint64_t written = 0;
    bool ok = true;
    try {
        const bool complete = source([&](const uint8_t* bytes, size_t size) {
            // sink 拒写后保持失败，即使上游忽略返回值也不能发布。
            if (!ok || stopping.load() || (!bytes && size) || size > expected - written)
                return ok = false;
            while (size) {
                if (stopping.load()) return ok = false;
                const auto n = ::write(fd, bytes, size);
                if (n < 0 && errno == EINTR) continue;
                if (n <= 0) return ok = false;
                bytes += n;
                size -= n;
                written += n;
            }
            return true;
        });
        ok = ok && complete && written == expected && !stopping.load() && ::fsync(fd) == 0;
    } catch (...) {
        ok = false;
    }
    if (::close(fd) != 0) ok = false;
    if (!ok || stopping.load() || ::rename(tmp.c_str(), path.c_str()) != 0) {
        ::unlink(tmp.c_str());
        ok = false;
    } else {
        ok = ::fsync(dir) == 0;
    }
    return ::close(dir) == 0 && ok;
}

}  // namespace

struct CDManager::Impl {
    struct Point3D {
        double x;
        double y;
        double z;
        Point3D() : x(0.0), y(0.0), z(0.0) {}
        Point3D(double x_, double y_, double z_) : x(x_), y(y_), z(z_) {}
    };

    // 任务类型枚举
    enum class TaskType { READ, BURN };

    // ActiveTask 保存一个任务在模拟器中的完整生命周期状态：
    // 支持读任务和刻录任务，从进入队列、预测装盘/操作完成，到回调发出及资源释放。
    struct ActiveTask {
        TaskType type;
        ReadRequest read_request;
        BurnRequest burn_request;
        Point3D disc_location;
        TimePoint arrival_time;
        TimePoint predicted_complete_at;  // 读完成或刻录完成时刻
        TimePoint predicted_unload_complete_at;
        bool complete_notified;  // 读/刻录完成已通知标志
        // 预测与实际传输独立完成，只有调度线程合并两个结果。
        bool prediction_elapsed = false;
        std::optional<ReadCompleteEvent> read_result;
        std::optional<bool> stream_written;
        int assigned_drive_index;
        int assigned_load_arm_index;
        int assigned_unload_arm_index;
        uint64_t read_size_bytes;        // 实际读取字节数
        uint64_t burn_image_size_bytes;  // 实际待刻录镜像文件大小（字节）

        ActiveTask() : type(TaskType::READ), complete_notified(false),
                       assigned_drive_index(-1), assigned_load_arm_index(-1),
                       assigned_unload_arm_index(-1),
                       read_size_bytes(0),
                       burn_image_size_bytes(0) {}
    };

    struct ReadCompleteDeadline {
        TimePoint due_time;
        uint64_t task_id;

        ReadCompleteDeadline() : due_time(), task_id(0) {}
        ReadCompleteDeadline(TimePoint due, uint64_t id) : due_time(due), task_id(id) {}

        bool operator>(const ReadCompleteDeadline& other) const {
            if (due_time != other.due_time) {
                return due_time > other.due_time;
            }
            return task_id > other.task_id;
        }
    };

    struct BurnCompleteDeadline {
        TimePoint due_time;
        uint64_t task_id;

        BurnCompleteDeadline() : due_time(), task_id(0) {}
        BurnCompleteDeadline(TimePoint due, uint64_t id) : due_time(due), task_id(id) {}

        bool operator>(const BurnCompleteDeadline& other) const {
            if (due_time != other.due_time) {
                return due_time > other.due_time;
            }
            return task_id > other.task_id;
        }
    };

    explicit Impl(CDManagerConfig cfg)
        : config(std::move(cfg)),
          rng(std::random_device{}()),
          dist_row(0, RackIndexBound(config.rack_rows)),
          dist_col(0, RackIndexBound(config.rack_cols)),
          dist_depth(0, RackIndexBound(config.rack_depth)) {
        total_disc_count_ = std::max<uint64_t>(1, config.total_disc_count);
    }

    CDManagerConfig config;
    mutable std::mutex mutex;
    std::condition_variable cv;
    bool running = false;
    std::atomic<bool> stop_requested{false};
    std::mutex lifecycle_mutex;
    // 受理时分配队列节点，工作线程用 splice 交回结果，不在传输完成后重新分配。
    struct StreamJob {
        uint64_t id;
        ReadCompleteEvent read;
        bool written = false;
        explicit StreamJob(uint64_t task_id) : id(task_id) {}
    };
    struct StreamPool {
        std::condition_variable wake;
        std::list<StreamJob> pending;
        std::vector<std::thread> threads;
    };
    StreamPool read_stream_pool_, burn_stream_pool_;
    std::list<StreamJob> results;
    bool pools_stopped = false;
    ReadReadyCallback read_ready_callback;
    ReadDataCallback read_data_callback;
    std::thread worker;
    ReadCompleteCallback read_complete_callback;
    BurnCompleteCallback burn_complete_callback;

    std::unordered_map<uint64_t, ActiveTask> active_tasks;
    std::priority_queue<ReadCompleteDeadline,
                        std::vector<ReadCompleteDeadline>,
                        std::greater<ReadCompleteDeadline>> read_complete_heap;
    std::priority_queue<BurnCompleteDeadline,
                        std::vector<BurnCompleteDeadline>,
                        std::greater<BurnCompleteDeadline>> burn_complete_heap;
    bool schedule_dirty = false;

    // 库内总光盘数（构造时由 config 初始化，运行期不变）与已使用光盘数
    // （每完成一张盘的刻录 +1；由上层写入快照并在重启时通过 SetUsedDiscCount 注入）。
    uint64_t total_disc_count_ = 0;
    uint64_t used_disc_count_ = 0;

    std::mt19937 rng;
    std::uniform_int_distribution<int> dist_row;
    std::uniform_int_distribution<int> dist_col;
    std::uniform_int_distribution<int> dist_depth;

    void JoinPools() {
        read_stream_pool_.wake.notify_all();
        burn_stream_pool_.wake.notify_all();
        for (auto* pool : {&read_stream_pool_, &burn_stream_pool_}) {
            for (auto& thread : pool->threads) thread.join();
            pool->threads.clear();
        }
    }

    void Start() {
        std::lock_guard<std::mutex> lifecycle(lifecycle_mutex);
        std::unique_lock<std::mutex> lock(mutex);
        if (running) return;

        stop_requested = false;
        pools_stopped = false;
        try {
            const int count = std::max(1, config.num_drives);
            for (auto* pool : {&read_stream_pool_, &burn_stream_pool_}) {
                pool->threads.reserve(count);
                for (int i = 0; i < count; ++i)
                    pool->threads.emplace_back([this, pool] { StreamLoop(*pool); });
            }
            worker = std::thread([this] { WorkerLoop(); });
            running = true;
        } catch (...) {
            stop_requested = true;
            lock.unlock();
            JoinPools();
            throw;
        }
    }

    void Stop() {
        std::lock_guard<std::mutex> lifecycle(lifecycle_mutex);
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (!running) return;
            stop_requested = true;
            // 排队中的读任务没有在途回调，可以直接交给调度线程报告取消。
            results.splice(results.end(), read_stream_pool_.pending);
            burn_stream_pool_.pending.clear();
        }
        cv.notify_one();
        JoinPools();
        {
            std::lock_guard<std::mutex> lock(mutex);
            pools_stopped = true;
        }
        cv.notify_one();
        worker.join();

        // 未完成的刻录由节点持久化，锁外释放流源及其引用。
        decltype(active_tasks) aborted;
        {
            std::lock_guard<std::mutex> lock(mutex);
            aborted.swap(active_tasks);
            read_complete_heap = {};
            burn_complete_heap = {};
            schedule_dirty = false;
            running = false;
        }
    }

    // 先登记再唤醒。锁内拒绝的请求没有可见的队列节点，也不产生回调。
    bool EnqueueLocked(uint64_t id, ActiveTask task, StreamPool& pool) {
        task.disc_location = GenerateRandomDiscLocationLocked();
        task.arrival_time = Clock::now();
        auto inserted = active_tasks.emplace(id, std::move(task));
        if (!inserted.second) return false;
        try {
            pool.pending.emplace_back(id);
        } catch (...) {
            active_tasks.erase(inserted.first);
            return false;
        }
        schedule_dirty = true;
        pool.wake.notify_one();
        cv.notify_one();
        return true;
    }

    bool SubmitReadTask(const ReadRequest& request) {
        if (!request.image_size_bytes || request.disc_id.empty() ||
            request.disc_id.find('/') != std::string::npos ||
            request.disc_id.find('\0') != std::string::npos || config.workspace_root.empty() ||
            request.offset_in_disc > UINT64_MAX - request.image_size_bytes) return false;
        std::lock_guard<std::mutex> lock(mutex);
        if (!running || stop_requested || !read_ready_callback ||
            !read_data_callback || !read_complete_callback) return false;
        ActiveTask task;
        task.read_request = request;
        task.read_size_bytes = request.image_size_bytes;
        return EnqueueLocked(request.task_id, std::move(task), read_stream_pool_);
    }

    // 受理即异步拉流，不等模拟光驱空闲或装盘完成。调度锁不覆盖流回调和文件 IO。
    bool SubmitBurnTask(const BurnRequest& request) {
        namespace fs = std::filesystem;
        // 沿用原来的长度回退规则。预测和文件完整性校验使用相同的长度。
        const auto image_size = request.image_size_bytes ? request.image_size_bytes : config.burn_image_size;
        if (!request.stream || !image_size || request.disk_id.empty() ||
            request.disk_id.find('/') != std::string::npos || request.disk_id.find('\0') != std::string::npos ||
            config.workspace_root.empty()) return false;
        const auto root = fs::path(config.workspace_root);
        auto path = root / ("disc_" + request.disk_id + ".vdisc");
        if (!request.image_path.empty()) {
            const fs::path requested(request.image_path);
            if (request.image_path.find('\0') != std::string::npos || requested.extension() != ".vdisc")
                return false;
            path = root / requested.filename();
            if (requested.lexically_normal() != path.lexically_normal()) return false;
        }

        std::lock_guard<std::mutex> lock(mutex);
        if (!running || stop_requested || active_tasks.count(request.task_id)) return false;
        for (const auto& pair : active_tasks) {
            const auto& burn = pair.second.burn_request;
            if (pair.second.type == TaskType::BURN &&
                (burn.disk_id == request.disk_id || burn.image_path == path.native())) return false;
        }
        ActiveTask task;
        task.type = TaskType::BURN;
        task.burn_request = request;
        task.burn_request.image_path = path.string();
        task.burn_image_size_bytes = image_size;
        return EnqueueLocked(request.task_id, std::move(task), burn_stream_pool_);
    }

    ReadCompleteEvent ReadVdisc(const ReadRequest& request, const ReadReadyCallback& ready,
                                const ReadDataCallback& consume) const {
        ReadCompleteEvent result{request.task_id, ReadStatus::SinkRejected, 0};
        try {
            if (stop_requested || !ready(request.task_id) || stop_requested) return result;
        } catch (...) {
            return result;
        }

        result.status = ReadStatus::MediaError;
        const auto file = std::filesystem::path(config.workspace_root) /
                          ("disc_" + request.disc_id + ".vdisc");
        struct File {
            int fd;
            ~File() { if (fd >= 0) ::close(fd); }
        } input{::open(file.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW)};
        struct stat st {};
        if (input.fd < 0 || ::fstat(input.fd, &st) != 0 || !S_ISREG(st.st_mode) ||
            st.st_size < 0 || request.offset_in_disc + request.image_size_bytes >
                                static_cast<uint64_t>(st.st_size)) return result;

        std::vector<uint8_t> buffer(std::min<uint64_t>(1U << 20, request.image_size_bytes));
        while (!stop_requested && result.bytes_delivered < request.image_size_bytes) {
            const size_t size = std::min<uint64_t>(buffer.size(),
                                                   request.image_size_bytes - result.bytes_delivered);
            const auto offset = static_cast<off_t>(request.offset_in_disc + result.bytes_delivered);
            const auto n = ::pread(input.fd, buffer.data(), size, offset);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0 || stop_requested) return result;
            try {
                if (!consume(request.task_id, buffer.data(), n)) {
                    result.status = ReadStatus::SinkRejected;
                    return result;
                }
            } catch (...) {
                result.status = ReadStatus::SinkRejected;
                return result;
            }
            result.bytes_delivered += static_cast<size_t>(n);
        }
        result.status = stop_requested ? ReadStatus::Cancelled : ReadStatus::Success;
        return result;
    }

    void StreamLoop(StreamPool& pool) {
        std::list<StreamJob> current;
        std::unique_lock<std::mutex> lock(mutex);
        for (;;) {
            pool.wake.wait(lock, [&] { return stop_requested || !pool.pending.empty(); });
            if (stop_requested) return;
            current.splice(current.end(), pool.pending, pool.pending.begin());
            auto& job = current.front();
            // 在交回结果前，调度线程不会删除任务或修改请求。
            auto& task = active_tasks.at(job.id);
            if (task.type == TaskType::READ) {
                auto ready = read_ready_callback;
                auto consume = read_data_callback;
                lock.unlock();
                try {
                    job.read = ReadVdisc(task.read_request, ready, consume);
                } catch (...) {
                    job.read = {job.id, ReadStatus::MediaError, 0};
                }
            } else {
                auto source = std::move(task.burn_request.stream);
                lock.unlock();
                try {
                    job.written = WriteVdisc(task.burn_request.image_path,
                                             task.burn_image_size_bytes, source, stop_requested);
                } catch (...) {
                    job.written = false;
                }
            }
            lock.lock();
            results.splice(results.end(), current);
            cv.notify_one();
        }
    }

    void SetReadReadyCallback(ReadReadyCallback callback) {
        std::lock_guard<std::mutex> lock(mutex);
        read_ready_callback = std::move(callback);
    }

    void SetReadDataCallback(ReadDataCallback callback) {
        std::lock_guard<std::mutex> lock(mutex);
        read_data_callback = std::move(callback);
    }

    void SetReadCompleteCallback(ReadCompleteCallback callback) {
        std::lock_guard<std::mutex> lock(mutex);
        read_complete_callback = std::move(callback);
    }

    // 注册刻录完成回调，预测到点和文件发布由同一调度线程汇合。
    void SetBurnCompleteCallback(BurnCompleteCallback callback) {
        std::lock_guard<std::mutex> lock(mutex);
        burn_complete_callback = std::move(callback);
    }

    // 查询指定 task_id 是否仍然处于模拟器的活动集合中。
    bool HasActiveTask(uint64_t task_id) const {
        std::lock_guard<std::mutex> lock(mutex);
        return active_tasks.find(task_id) != active_tasks.end();
    }

    // 返回当前仍在模拟生命周期内的任务数量。
    std::size_t ActiveTaskCount() const {
        std::lock_guard<std::mutex> lock(mutex);
        return active_tasks.size();
    }

    // 返回库内总光盘数（启动时初始化，运行期不变）。
    uint64_t TotalDiscCount() const {
        std::lock_guard<std::mutex> lock(mutex);
        return total_disc_count_;
    }

    // 返回已使用光盘数（每完成一张盘的刻录 +1）。
    uint64_t UsedDiscCount() const {
        std::lock_guard<std::mutex> lock(mutex);
        return used_disc_count_;
    }

    // 注入已使用光盘数，供上层在重启时用快照值回填。
    void SetUsedDiscCount(uint64_t count) {
        std::lock_guard<std::mutex> lock(mutex);
        used_disc_count_ = count;
    }

    // 返回当前被活动任务占用的光驱数：按 assigned_drive_index 去重，
    // 同一光驱被多个任务短时共用（卸盘与新任务重叠）时只计一次。
    std::size_t BusyDriveCount() const {
        std::lock_guard<std::mutex> lock(mutex);
        std::unordered_set<int> busy_drives;
        const auto now = Clock::now();
        for (const auto& pair : active_tasks) {
            if (pair.second.assigned_drive_index >= 0 &&
                pair.second.predicted_unload_complete_at > now) {
                busy_drives.insert(pair.second.assigned_drive_index);
            }
        }
        return busy_drives.size();
    }

    // 返回当前正在执行的写(刻录)任务数（active_tasks 中 type == BURN 的数量）。
    std::size_t ActiveBurnTaskCount() const {
        std::lock_guard<std::mutex> lock(mutex);
        std::size_t count = 0;
        for (const auto& pair : active_tasks) {
            if (pair.second.type == TaskType::BURN) {
                ++count;
            }
        }
        return count;
    }

    // 只有调度线程发送完成通知。传输线程无需等待模拟光驱或预测时刻。
    void WorkerLoop() {
        std::unique_lock<std::mutex> lock(mutex);
        for (;;) {
            if (!results.empty()) {
                auto job = results.front();
                results.pop_front();
                auto& task = active_tasks.at(job.id);
                if (task.type == TaskType::READ) {
                    job.read.task_id = job.id;
                    task.read_result = job.read;
                    NotifyReadCompleteLocked(job.id, lock);
                } else if (!stop_requested) {
                    task.stream_written = job.written;
                    NotifyBurnCompleteLocked(job.id, lock);
                }
                continue;
            }
            if (stop_requested) {
                // 已传输完、尚在等待预测的读取也必须收到且只收到一次终态。
                for (const auto& entry : active_tasks) {
                    if (entry.second.read_result && !entry.second.complete_notified)
                        NotifyReadCompleteLocked(entry.first, lock);
                }
                if (pools_stopped && results.empty()) return;
                cv.wait(lock, [&] { return pools_stopped || !results.empty(); });
                continue;
            }
            DiscardStaleDeadlinesLocked();
            ReleaseCompletedResourcesLocked();

            // 先消费已经到期的事件，避免重排时重新计算已到期任务。
            const auto now = Clock::now();
            if (!read_complete_heap.empty() && read_complete_heap.top().due_time <= now) {
                const auto id = read_complete_heap.top().task_id;
                read_complete_heap.pop();
                active_tasks.at(id).prediction_elapsed = true;
                NotifyReadCompleteLocked(id, lock);
                continue;
            }
            if (!burn_complete_heap.empty() && burn_complete_heap.top().due_time <= now) {
                const auto id = burn_complete_heap.top().task_id;
                burn_complete_heap.pop();
                active_tasks.at(id).prediction_elapsed = true;
                NotifyBurnCompleteLocked(id, lock);
                continue;
            }
            if (schedule_dirty) {
                RebuildScheduleLocked();
                schedule_dirty = false;
                continue;
            }
            const auto next = NextWakeupTimeLocked();
            if (next) cv.wait_until(lock, *next);
            else cv.wait(lock);
        }
    }

    void NotifyReadCompleteLocked(uint64_t task_id, std::unique_lock<std::mutex>& lock) {
        auto& task = active_tasks.at(task_id);
        if (task.complete_notified || !task.read_result) return;
        auto event = *task.read_result;
        if (stop_requested) event.status = ReadStatus::Cancelled;
        if (event.status == ReadStatus::Success && !task.prediction_elapsed) return;

        task.complete_notified = true;
        if (event.status != ReadStatus::Success) task.predicted_unload_complete_at = Clock::now();
        auto callback = read_complete_callback;
        lock.unlock();
        try {
            if (callback) callback(event);
        } catch (...) {
            // 回调已经交付，不能重发或终止其他任务的调度。
        }
        lock.lock();
    }

    // 写入失败直接通知。成功必须同时满足预计刻录结束与实际文件发布完成。
    void NotifyBurnCompleteLocked(uint64_t task_id, std::unique_lock<std::mutex>& lock) {
        auto& task = active_tasks.at(task_id);
        if (task.complete_notified || !task.stream_written.has_value()) return;
        const bool written = *task.stream_written;
        if (written && !task.prediction_elapsed) return;

        task.complete_notified = true;
        if (written) ++used_disc_count_;
        else task.predicted_unload_complete_at = Clock::now();

        const auto& request = task.burn_request;
        const BurnCompleteEvent event{request.task_id, request.disk_id, request.volume_id,
                                      request.image_path, written};
        BurnCompleteCallback callback = burn_complete_callback;
        lock.unlock();
        try {
            if (callback) callback(event);
        } catch (...) {
            // 回调已经交付，不能重发或终止其他任务的调度。
        }
        lock.lock();
    }

    // 从当前状态中找出下一次需要线程醒来的时刻。
    std::optional<TimePoint> NextWakeupTimeLocked() const {
        std::optional<TimePoint> next_time;

        // 检查读完成堆
        if (!read_complete_heap.empty()) {
            next_time = read_complete_heap.top().due_time;
        }

        // 检查刻录完成堆
        if (!burn_complete_heap.empty()) {
            if (!next_time.has_value() || burn_complete_heap.top().due_time < *next_time) {
                next_time = burn_complete_heap.top().due_time;
            }
        }

        // 检查待卸盘任务的完成时间
        for (const auto& pair : active_tasks) {
            const ActiveTask& task = pair.second;
            if (!task.complete_notified) {
                continue;
            }
            if (!next_time.has_value() || task.predicted_unload_complete_at < *next_time) {
                next_time = task.predicted_unload_complete_at;
            }
        }
        return next_time;
    }

    // 清理那些已经完成卸盘阶段的任务。
    void ReleaseCompletedResourcesLocked() {
        const TimePoint now = Clock::now();
        for (auto it = active_tasks.begin(); it != active_tasks.end();) {
            if (it->second.complete_notified && it->second.predicted_unload_complete_at <= now) {
                it = active_tasks.erase(it);
            } else {
                ++it;
            }
        }
    }

    // 从最小堆顶开始移除已经失效的读完成事件。
    void DiscardStaleDeadlinesLocked() {
        // 清理失效的读完成事件
        while (!read_complete_heap.empty()) {
            const ReadCompleteDeadline top = read_complete_heap.top();
            const auto it = active_tasks.find(top.task_id);
            if (it == active_tasks.end() ||
                it->second.complete_notified ||
                it->second.type != TaskType::READ ||
                it->second.predicted_complete_at != top.due_time) {
                read_complete_heap.pop();
                continue;
            }
            break;
        }

        // 清理失效的刻录完成事件
        while (!burn_complete_heap.empty()) {
            const BurnCompleteDeadline top = burn_complete_heap.top();
            const auto it = active_tasks.find(top.task_id);
            if (it == active_tasks.end() ||
                it->second.complete_notified ||
                it->second.type != TaskType::BURN ||
                it->second.predicted_complete_at != top.due_time) {
                burn_complete_heap.pop();
                continue;
            }
            break;
        }
    }

    // 基于当前 active_tasks 从头重建整条预测调度时间线。
    // 调度语义贴合 ODL_simulation.cpp：
    // 1. 光驱在任务进入系统后先被占住，直到卸盘完成才释放；
    // 2. 机械臂在装盘完成后立即释放，不等待读盘/刻录；
    // 3. 完成后任务进入"等待卸盘臂"队列，机械臂优先处理卸盘；
    // 4. 读任务优先于刻录任务分配光驱。
    void RebuildScheduleLocked() {
        std::vector<uint64_t> pending_read_ids;
        std::vector<uint64_t> pending_burn_ids;
        pending_read_ids.reserve(active_tasks.size());
        pending_burn_ids.reserve(active_tasks.size());

        for (const auto& pair : active_tasks) {
            if (!pair.second.complete_notified && !pair.second.prediction_elapsed) {
                if (pair.second.type == TaskType::READ) {
                    pending_read_ids.push_back(pair.first);
                } else {
                    pending_burn_ids.push_back(pair.first);
                }
            }
        }

        std::priority_queue<ReadCompleteDeadline,
                            std::vector<ReadCompleteDeadline>,
                            std::greater<ReadCompleteDeadline>> new_read_heap;
        std::priority_queue<BurnCompleteDeadline,
                            std::vector<BurnCompleteDeadline>,
                            std::greater<BurnCompleteDeadline>> new_burn_heap;

        if (pending_read_ids.empty() && pending_burn_ids.empty()) {
            read_complete_heap = std::move(new_read_heap);
            burn_complete_heap = std::move(new_burn_heap);
            return;
        }

        // 按到达时间排序读任务
        std::sort(pending_read_ids.begin(), pending_read_ids.end(),
                  [this](uint64_t a, uint64_t b) {
                      const auto& lhs = active_tasks.at(a);
                      const auto& rhs = active_tasks.at(b);
                      if (lhs.arrival_time != rhs.arrival_time) {
                          return lhs.arrival_time < rhs.arrival_time;
                      }
                      return a < b;
                  });

        // 按到达时间排序刻录任务
        std::sort(pending_burn_ids.begin(), pending_burn_ids.end(),
                  [this](uint64_t a, uint64_t b) {
                      const auto& lhs = active_tasks.at(a);
                      const auto& rhs = active_tasks.at(b);
                      if (lhs.arrival_time != rhs.arrival_time) {
                          return lhs.arrival_time < rhs.arrival_time;
                      }
                      return a < b;
                  });

        const int num_drives = std::max(1, config.num_drives);
        const int num_arms = std::max(1, config.num_arms);
        const TimePoint now = Clock::now();

        std::vector<TimePoint> drive_available_at(num_drives, now);
        std::vector<TimePoint> arm_available_at(num_arms, now);

        // 已到期任务仍按原预测时间卸盘。实际数据回调阻塞不延长模拟光驱占用。
        for (const auto& entry : active_tasks) {
            const auto& task = entry.second;
            if (!task.prediction_elapsed || task.predicted_unload_complete_at <= now) continue;
            auto& drive = drive_available_at[task.assigned_drive_index];
            auto& arm = arm_available_at[task.assigned_unload_arm_index];
            drive = std::max(drive, task.predicted_unload_complete_at);
            arm = std::max(arm, task.predicted_unload_complete_at);
        }

        const Duration drive_load_duration = CalculateDriveLoadDuration();
        const Duration drive_eject_duration = CalculateDriveEjectDuration();

        struct PendingLoadTask {
            uint64_t task_id;
            TaskType type;
            TimePoint ready_time;
        };
        struct PendingUnloadTask {
            uint64_t task_id;
            TimePoint ready_time;
        };

        auto compare_ready_load = [](const PendingLoadTask& lhs, const PendingLoadTask& rhs) {
            if (lhs.ready_time != rhs.ready_time) {
                return lhs.ready_time > rhs.ready_time;
            }
            return lhs.task_id > rhs.task_id;
        };
        auto compare_ready_unload = [](const PendingUnloadTask& lhs, const PendingUnloadTask& rhs) {
            if (lhs.ready_time != rhs.ready_time) {
                return lhs.ready_time > rhs.ready_time;
            }
            return lhs.task_id > rhs.task_id;
        };

        std::priority_queue<PendingLoadTask,
                            std::vector<PendingLoadTask>,
                            decltype(compare_ready_load)> load_queue(compare_ready_load);
        std::priority_queue<PendingUnloadTask,
                            std::vector<PendingUnloadTask>,
                            decltype(compare_ready_unload)> unload_queue(compare_ready_unload);

        // 将读任务和刻录任务都加入装盘队列
        for (uint64_t task_id : pending_read_ids) {
            load_queue.push({task_id, TaskType::READ, active_tasks.at(task_id).arrival_time});
        }
        for (uint64_t task_id : pending_burn_ids) {
            load_queue.push({task_id, TaskType::BURN, active_tasks.at(task_id).arrival_time});
        }

        auto has_pending_work = [&]() {
            return !load_queue.empty() || !unload_queue.empty();
        };

        while (has_pending_work()) {
            const std::size_t load_arm_idx = IndexOfEarliestTime(arm_available_at);
            const TimePoint next_arm_available = arm_available_at[load_arm_idx];

            // 卸盘完成前不能复用同一台光驱。所有光驱均在用时先安排最早的卸盘。
            const auto drive_idx = IndexOfEarliestTime(drive_available_at);
            const auto next_load = std::max(next_arm_available, drive_available_at[drive_idx]);
            if (load_queue.empty() ||
                (!unload_queue.empty() && unload_queue.top().ready_time <= next_load)) {
                const PendingUnloadTask pending = unload_queue.top();
                unload_queue.pop();

                ActiveTask& task = active_tasks.at(pending.task_id);
                const TimePoint unload_start = std::max(next_arm_available, task.predicted_complete_at);
                const Duration unload_move = CalculateArmMoveDuration(task.disc_location);
                const TimePoint unload_complete = unload_start + drive_eject_duration + unload_move;

                task.assigned_unload_arm_index = static_cast<int>(load_arm_idx);
                task.predicted_unload_complete_at = unload_complete;
                arm_available_at[load_arm_idx] = unload_complete;
                if (task.assigned_drive_index >= 0 && task.assigned_drive_index < num_drives) {
                    drive_available_at[task.assigned_drive_index] = unload_complete;
                }
                continue;
            }

            // 处理装盘队列
            const PendingLoadTask pending = load_queue.top();
            load_queue.pop();

            ActiveTask& task = active_tasks.at(pending.task_id);
            const TimePoint drive_ready = drive_available_at[drive_idx];
            const std::size_t arm_idx = IndexOfEarliestTime(arm_available_at);
            const TimePoint arm_ready = arm_available_at[arm_idx];

            const Duration outbound_move = CalculateArmMoveDuration(task.disc_location);
            const double time_z = task.disc_location.z / config.arm_speed_z;
            const double time_xy = std::max(task.disc_location.x / config.arm_speed_x,
                                            task.disc_location.y / config.arm_speed_y);
            const Duration inbound_move = SecondsToDuration(time_z + time_xy);

            const TimePoint drive_allocated_at = std::max(task.arrival_time, drive_ready);
            const TimePoint load_start = std::max(drive_allocated_at, arm_ready);
            const TimePoint load_complete = load_start + outbound_move + inbound_move;

            // 根据任务类型选择不同的操作时长
            Duration operation_duration;
            if (pending.type == TaskType::READ) {
                operation_duration = CalculateReadDuration(task.read_size_bytes);
            } else {
                operation_duration = CalculateBurnDuration(task.burn_image_size_bytes);
            }

            const TimePoint complete = load_complete + drive_load_duration + operation_duration;

            task.assigned_drive_index = static_cast<int>(drive_idx);
            task.assigned_load_arm_index = static_cast<int>(arm_idx);
            task.assigned_unload_arm_index = -1;
            task.predicted_complete_at = complete;
            task.predicted_unload_complete_at = complete;

            arm_available_at[arm_idx] = load_complete;
            drive_available_at[drive_idx] = TimePoint::max();

            // 根据任务类型放入对应的完成堆
            if (pending.type == TaskType::READ) {
                new_read_heap.push({complete, pending.task_id});
            } else {
                new_burn_heap.push({complete, pending.task_id});
            }
            unload_queue.push({pending.task_id, complete});
        }

        read_complete_heap = std::move(new_read_heap);
        burn_complete_heap = std::move(new_burn_heap);
    }

    // 为新任务随机生成一个盘片在库位中的三维位置。
    Point3D GenerateRandomDiscLocationLocked() {
        const int r = dist_row(rng);
        const int c = dist_col(rng);
        const int d = dist_depth(rng);
        return Point3D(c * config.slot_width, r * config.slot_height, d * config.slot_depth);
    }

    // 估算一次读请求的纯读取阶段耗时。
    // 入参为实际读取的字节数，而不是固定用 config.volume_size。
    Duration CalculateReadDuration(uint64_t read_size_bytes) const {
        const double read_file_size_mb = static_cast<double>(read_size_bytes) / (1024.0 * 1024.0);
        const double transfer_time = read_file_size_mb / config.read_bandwidth_mbps;
        return SecondsToDuration(config.time_read_fixed_seconds + transfer_time);
    }

    // 估算一次刻录请求的纯刻录阶段耗时。
    // 参照 ODL_simulation.cpp 中的 calculate_burn_time()。
    // 优先使用请求携带的流长度，缺省时使用 config.burn_image_size。
    Duration CalculateBurnDuration(uint64_t image_size_bytes) const {
        const double burn_image_size_mb = static_cast<double>(image_size_bytes) / (1024.0 * 1024.0);
        const double transfer_time = burn_image_size_mb / config.burn_bandwidth_mbps;
        return SecondsToDuration(config.time_burn_fixed_seconds + transfer_time);
    }

    // 返回光驱执行装盘动作的固定耗时。
    Duration CalculateDriveLoadDuration() const {
        return SecondsToDuration(config.time_drive_load_seconds);
    }

    // 返回光驱执行退盘动作的固定耗时。
    Duration CalculateDriveEjectDuration() const {
        return SecondsToDuration(config.time_drive_eject_seconds);
    }

    // 根据盘片所在三维坐标估算机械臂的单程移动时间。
    Duration CalculateArmMoveDuration(const Point3D& disc_location) const {
        const double time_z = disc_location.z / config.arm_speed_z;
        const double time_xy = std::max(disc_location.x / config.arm_speed_x,
                                        disc_location.y / config.arm_speed_y);
        return SecondsToDuration(time_z + time_xy + config.time_grasp_seconds);
    }

    // 在一组资源可用时间中找到最早空闲的那一个。
    static std::size_t IndexOfEarliestTime(const std::vector<TimePoint>& times) {
        return static_cast<std::size_t>(std::distance(
            times.begin(),
            std::min_element(times.begin(), times.end())));
    }
};

// 构造 CDManager，并创建内部实现对象。
CDManager::CDManager(CDManagerConfig config)
    : impl_(std::make_unique<Impl>(std::move(config))) {}

// 析构时确保后台线程和内部模拟状态被安全停止并回收。
CDManager::~CDManager() {
    Stop();
}

// 启动内部实现维护的后台调度线程。
void CDManager::Start() {
    impl_->Start();
}

// 停止内部实现的后台调度线程。
void CDManager::Stop() {
    impl_->Stop();
}

// 向内部实现提交一个读请求。
bool CDManager::SubmitReadTask(const ReadRequest& request) {
    return impl_->SubmitReadTask(request);
}

// 向内部实现提交一个刻录请求。
bool CDManager::SubmitBurnTask(const BurnRequest& request) {
    return impl_->SubmitBurnTask(request);
}

void CDManager::SetReadReadyCallback(ReadReadyCallback callback) {
    impl_->SetReadReadyCallback(std::move(callback));
}

void CDManager::SetReadDataCallback(ReadDataCallback callback) {
    impl_->SetReadDataCallback(std::move(callback));
}

// 设置读完成事件的回调函数。
void CDManager::SetReadCompleteCallback(ReadCompleteCallback callback) {
    impl_->SetReadCompleteCallback(std::move(callback));
}

// 设置刻录完成事件的回调函数。
void CDManager::SetBurnCompleteCallback(BurnCompleteCallback callback) {
    impl_->SetBurnCompleteCallback(std::move(callback));
}

// 查询某个任务是否仍在内部调度器的活动集合中。
bool CDManager::HasActiveTask(uint64_t task_id) const {
    return impl_->HasActiveTask(task_id);
}

// 返回当前处于内部模拟生命周期中的任务总数。
std::size_t CDManager::ActiveTaskCount() const {
    return impl_->ActiveTaskCount();
}

// 返回库内总光盘数。
uint64_t CDManager::TotalDiscCount() const {
    return impl_->TotalDiscCount();
}

// 返回已使用光盘数。
uint64_t CDManager::UsedDiscCount() const {
    return impl_->UsedDiscCount();
}

// 注入已使用光盘数（重启恢复用）。
void CDManager::SetUsedDiscCount(uint64_t count) {
    impl_->SetUsedDiscCount(count);
}

// 返回当前忙光驱数。
std::size_t CDManager::BusyDriveCount() const {
    return impl_->BusyDriveCount();
}

// 返回当前正在执行的写(刻录)任务数。
std::size_t CDManager::ActiveBurnTaskCount() const {
    return impl_->ActiveBurnTaskCount();
}

}  // namespace cd_manager_sim
