#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <zlib.h>

#include "space_manager/space_manager.h"
#include "utils/sha256.h"
#include "volume_manager/serializer.h"
#include "volume_manager/volume_bundle.h"
#include "volume_manager/volume_manager.h"

// ============================================================================
// 以下内容来自 optical_node_manager_status.h
// ============================================================================

// 集中声明 OpticalNodeManager 用到的状态 / 阶段字符串常量。
// 字符串值需保持稳定，上层可直接做 == 比较或拼入日志 / RPC 返回。
namespace optical_node_manager {

// 配置仍以标准卷为单位。0 表示容量非法或换算溢出，由启动方报告配置错误。
inline uint64_t ImageCapacityBytes(uint64_t count, uint64_t volume_size) {
    return volume_size && count <= UINT64_MAX / volume_size ? count * volume_size : 0;
}

// 光盘库库存快照。镜像容量和占用直接取自 SpaceManager。
struct OpticalLibraryInventory {
    // 只读上报质量；当前盘片/光驱来自 cd_manager_sim，不等于硬件探测。
    bool inventory_valid{false};
    bool staging_valid{false};
    bool background_valid{false};
    bool metadata_ready{false};
    bool cache_healthy{false};
    uint64_t observed_at_ms{0};
    uint64_t pending_archive_batches{0};
    uint64_t background_tasks{0};
    std::string collection_error;
    uint32_t drive_total{0};              // 光驱总数
    uint32_t drive_busy{0};               // 忙光驱数（被活动任务占用）
    uint64_t disc_count{0};               // 库内光盘数量（cd_manager 总光盘数，= local_disc_count）
    uint64_t slot_count{0};               // 光盘架槽位数（cd_manager 总槽数，= total_slots）
    uint64_t disc_used{0};                // 已用光盘数（刻录完成计数，= recorded_disc_count）
    uint64_t disc_burning{0};             // 正在执行的刻录任务数（= recording_disc_count）
    uint64_t staging_capacity_bytes{0};
    uint64_t staging_used_bytes{0};
    uint64_t staging_write_bytes{0};
    uint64_t staging_read_bytes{0};
    uint64_t staging_used_images{0};      // 迁移判空时也要识别零占用镜像
    uint64_t pending_read_tasks{0};       // 非终态读任务（READ / CD_READ）
    uint64_t pending_write_tasks{0};      // 非终态写任务（WRITE）
};

namespace manager_status {

// Run() 尚未调用。
inline constexpr const char* kUninitialized = "UNINITIALIZED";

// Run() 已进入，正在初始化目录与组件。
inline constexpr const char* kInitializing  = "INITIALIZING";

// 启动失败；对外接口应拒绝服务，等待上层销毁或修复后重建。
inline constexpr const char* kStartFailed   = "START_FAILED";

// 所有后台线程与 cd_manager 已就绪，可对外提供服务。
inline constexpr const char* kRunning      = "RUNNING";

// 已请求停止，等待后台线程退出。
inline constexpr const char* kStopping     = "STOPPING";

// 停止流程已结束；可再次 Run()（任务队列不会重开）。
inline constexpr const char* kStopped      = "STOPPED";

}  // namespace manager_status

namespace start_failure_phase {

// 启动失败 / 运行期失败对应的 phase 字符串，仅用于 GetStatusDetail / 日志分流。
inline constexpr const char* kRunEntry      = "run_entry";
inline constexpr const char* kInitializeDir = "InitializeDir";
inline constexpr const char* kStartWorkers  = "StartBackgroundWorkers";
// 从 node_discs_meta 重建镜像定位索引（Run 内紧接 InitializeDir）。
inline constexpr const char* kRebuildDiscImageIndex = "RebuildDiscImageIndex";

// 后台线程创建失败的细分 phase。
inline constexpr const char* kThreadRead    = "StartBackgroundWorkers.thread=read";
inline constexpr const char* kThreadBurn    = "StartBackgroundWorkers.thread=burn";
inline constexpr const char* kThreadArchive = "StartBackgroundWorkers.thread=archive";

// 运行期链路 phase：上层按字段做 == 比较时使用这些常量。
inline constexpr const char* kRunGuard          = "RunGuard";
inline constexpr const char* kPrepareRead       = "PrepareRead";
inline constexpr const char* kAcquireReadSession = "AcquireReadSession";
inline constexpr const char* kReadPreparedFile  = "ReadPreparedFile";
inline constexpr const char* kReleaseReadSession = "ReleaseReadSession";
inline constexpr const char* kReleasePreparedRead = "ReleasePreparedRead";
inline constexpr const char* kSendArchiveMetadata = "SendArchiveMetadata";
inline constexpr const char* kArchiveTaskProcessor = "ArchiveTaskProcessor";
inline constexpr const char* kOnCDReadComplete  = "OnCDReadComplete";
inline constexpr const char* kOnCDBurnComplete  = "OnCDBurnComplete";
inline constexpr const char* kCDReadTaskProcessor = "CDReadTaskProcessor";
inline constexpr const char* kCDBurnTaskProcessor = "CDBurnTaskProcessor";
inline constexpr const char* kCleanupTaskProcessor = "CleanupTaskProcessor";
// 封印待打包光盘（分配 disk_id、定稿盘元数据、提交 DISC_BURN）。
inline constexpr const char* kSealPendingDiscAndSubmitBurn = "SealPendingDiscAndSubmitBurn";

// 运行期状态快照：关机落盘 / 重启恢复 / 恢复后幂等补齐。
inline constexpr const char* kPersistRuntimeState  = "PersistRuntimeState";
inline constexpr const char* kLoadRuntimeState     = "LoadRuntimeState";
inline constexpr const char* kReconcileAndReplay   = "ReconcileAndReplay";
// 重建时扫描 read/ 清理无任务认领的孤儿读产物。
inline constexpr const char* kCleanupOrphanReadArtifacts = "CleanupOrphanReadArtifacts";

}  // namespace start_failure_phase

}  // namespace optical_node_manager

// ============================================================================
// 以下内容来自 WR_task.h
// ============================================================================

namespace WR_task {

// 任务生命周期状态：START 已登记；WAITING 等底层调度；LOADING 已下发 cd_manager（仅 CD_READ）；
// READY 读产物已解压可读（仅 READ）；ZIPPED 压缩完成；CD_BURNING 刻录中（仅 CD_BURN / DISC_BURN）；
// FINISH 已消费完毕（READ 读完 / WRITE 压缩完 / CD_BURN 烧完 / DISC_BURN 刻录完 / CD_READ 调卷完成）；FAILED 终态。
// BURN_FINALIZING 表示刻录已确认，正在登记索引、上报或释放。追加枚举值以保留已有快照编号。
// FINISH 和 FAILED 分别按任务类型限制留存时间与条数。
enum class WRTaskState { START, WAITING, LOADING, READY, ZIPPED, CD_BURNING, FINISH, FAILED, BURN_FINALIZING };

inline const char* WRTaskStateToString(WRTaskState state) {
    switch (state) {
        case WRTaskState::START:   return "START";
        case WRTaskState::WAITING: return "WAITING";
        case WRTaskState::LOADING: return "LOADING";
        case WRTaskState::READY:   return "READY";
        case WRTaskState::ZIPPED:  return "ZIPPED";
        case WRTaskState::CD_BURNING: return "CD_BURNING";
        case WRTaskState::BURN_FINALIZING: return "BURN_FINALIZING";
        case WRTaskState::FINISH:  return "FINISH";
        case WRTaskState::FAILED:  return "FAILED";
    }
    return "UNKNOWN";
}

// 任务类型：
//   READ                 数据面读任务（客户端 PrepareRead 发起，产物为解压后的读文件）
//   WRITE                写任务（压缩并封装进卷镜像）
//   CD_BURN              单卷刻录任务（旧链路保留）
//   DISC_BURN            光盘级刻录任务：一张光盘包含多个卷镜像，volume_ids 有效
//   CD_READ              调卷任务，完成后在 image_dir_ 登记驻留
// 编号 4 已停用，保留其余任务在快照中的原编号。
enum class WRTaskType { READ, WRITE, CD_BURN, DISC_BURN, CD_READ = 5, ARCHIVE_FLUSH };

inline const char* WRTaskTypeToString(WRTaskType type) {
    switch (type) {
        case WRTaskType::READ:                 return "READ";
        case WRTaskType::WRITE:                return "WRITE";
        case WRTaskType::CD_BURN:              return "CD_BURN";
        case WRTaskType::DISC_BURN:            return "DISC_BURN";
        case WRTaskType::CD_READ:              return "CD_READ";
        case WRTaskType::ARCHIVE_FLUSH:        return "ARCHIVE_FLUSH";
    }
    return "UNKNOWN";
}

// 当前毫秒级时间戳（自 epoch 起的毫秒数）；只存 uint64_t，落日志时再转可读串。
inline uint64_t NowMs() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
}

// 任务元数据：含 task_id、类型、disk/volume/inode 定位信息、状态与失败上下文。
class WRTask {
public:
    uint64_t task_id;
    WRTaskType type;

    std::string disk_id;
    std::string volume_id;
    std::string inode_id;
    uint64_t inode_id_num;
    WRTaskState state;
    // 最近一次状态变更时刻（epoch 毫秒；构造 / MarkTaskState / MarkTaskFailed 时写入）；
    // 与 state 同批赋值，落审计日志时再转成可读时间串。
    uint64_t state_changed_at_ms;
    std::string file_path;

    // 仅 READ 有效：上层 PrepareRead 请求的关联与核对信息。
    // V3 保存请求标识和文件身份。通知会话只在本次进程有效，重启后按原任务号重新打开。
    std::string request_id;              // 客户端准备请求编号
    uint64_t session_id{0};              // 通知会话（0 表示无/未关联）
    uint64_t expected_file_size{0};      // 提交时给出的逻辑大小，用于就绪时核对
    bool     has_file_version{false};    // 是否携带版本
    uint64_t file_version{0};            // 携带时的版本值

    // 仅 READ 任务有效：读产物有效期（epoch 毫秒）；0 表示无有效期。
    // 在 READY 设置时与重启重建时赋值为「当前时间 + TTL」；到期且无读取引用时
    // 由清理线程回收产物并置 FINISH。不入快照（重建时按当前时间刷新）。
    uint64_t read_expire_at_ms{0};

    // 仅 DISC_BURN 有效：本张光盘包含的全部卷镜像 ID（顺序与光盘数据区顺序一致）。
    std::vector<std::string> volume_ids;

    // 仅 DISC_BURN 有效：包含卷尾、填充的完整刻录流长度。
    // 提交刻录任务时 vdisc 尚未生成，供 cd_manager 估算刻录时长，避免回退到默认值。
    uint64_t expected_image_size_bytes{0};

    // 仅当 state==FAILED 时有意义；task_map_->Get(id) 可读到具体失败码与上下文。
    volumemanager::ErrorCode last_error_code;
    std::string last_error_detail;

    // 任务被推回 WAITING 重新入队的次数；超上限后由调用方强制置 FAILED。
    uint32_t attempt_count;

    // 与 state==FAILED 同步的冗余标志，便于快照直接读出终态。
    bool is_failed_terminal;

    // 默认构造（随后由调用方 SetXxxTask 填充载荷）：新建任务即记录状态时间戳，
    // 其余字段保持既有语义（不在此初始化）。
    WRTask() : state_changed_at_ms(NowMs()) {}

    explicit WRTask(uint64_t task_id, WRTaskType type)
        : task_id(task_id),
          type(type),
          inode_id_num(INVALID_INODE_ID),
          state(WRTaskState::START),
          state_changed_at_ms(NowMs()),
          file_path("none"),
          last_error_code(volumemanager::ErrorCode::SUCCESS),
          last_error_detail(),
          attempt_count(0),
          is_failed_terminal(false) {
    }

    // 置为失败终态并记录错误码 / 上下文；调用方负责同步写回 task_map_。
    void SetFailed(volumemanager::ErrorCode code, const std::string& detail = std::string()) {
        state = WRTaskState::FAILED;
        state_changed_at_ms = NowMs();
        last_error_code = code;
        last_error_detail = detail;
        is_failed_terminal = true;
    }

    // 自增一次重试计数；终态任务会被静默忽略。
    // 只改 attempt_count，不改 state——任务状态一律由 OpticalNodeManager::MarkTaskState /
    // MarkTaskFailed 统一写入，避免绕过终态保护。
    void IncrementAttemptCount() {
        if (is_failed_terminal) {
            return;
        }
        attempt_count++;
    }

    // 设置读任务载荷并重置运行期状态；inode_id 会同步解析为 uint64_t。
    void SetReadTask(const std::string& disk_id,
                     const std::string& volume_id,
                     const std::string& inode_id) {
        this->disk_id = disk_id;
        this->volume_id = volume_id;
        this->inode_id = inode_id;
        this->inode_id_num = ParseInodeId(inode_id);
        this->type = WRTaskType::READ;
        state = WRTaskState::START;
        state_changed_at_ms = NowMs();
    }

    // 设置 READ 任务的准备上下文（PrepareRead 关联信息）；须在 SetReadTask 之后调用。
    void SetPrepareContext(const std::string& request_id,
                           uint64_t session_id,
                           uint64_t expected_file_size,
                           bool has_file_version,
                           uint64_t file_version) {
        this->request_id = request_id;
        this->session_id = session_id;
        this->expected_file_size = expected_file_size;
        this->has_file_version = has_file_version;
        this->file_version = file_version;
    }

    // 旧写任务的快照载荷。
    void SetWriteTask(const std::string& inode_id) {
        this->disk_id.clear();
        this->volume_id.clear();
        this->inode_id = inode_id;
        this->inode_id_num = ParseInodeId(inode_id);
        this->type = WRTaskType::WRITE;
        state = WRTaskState::START;
        state_changed_at_ms = NowMs();
    }

    // 设置刻录任务载荷；不含 inode_id。
    void SetCDBurnTask(const std::string& disk_id,
                     const std::string& volume_id,
                     const std::string& file_path) {
        this->disk_id = disk_id;
        this->volume_id = volume_id;
        this->file_path = file_path;
        this->inode_id.clear();
        this->inode_id_num = INVALID_INODE_ID;
        this->type = WRTaskType::CD_BURN;
        state = WRTaskState::START;
        state_changed_at_ms = NowMs();
    }

    // 设置光盘级刻录任务载荷。file_path 仅供仿真器输出，volume_ids 保持盘内顺序，
    // expected_image_size_bytes 为该盘封盘后应占的字节数；不含 inode_id。
    void SetDiscBurnTask(const std::string& disk_id,
                         const std::string& file_path,
                         const std::vector<std::string>& volume_ids,
                         uint64_t expected_image_size_bytes) {
        this->disk_id = disk_id;
        this->volume_id.clear();
        this->inode_id.clear();
        this->inode_id_num = INVALID_INODE_ID;
        this->file_path = file_path;
        this->volume_ids = volume_ids;
        this->expected_image_size_bytes = expected_image_size_bytes;
        this->type = WRTaskType::DISC_BURN;
        state = WRTaskState::START;
        state_changed_at_ms = NowMs();
    }

    // 设置光盘库读请求载荷：仅 disk_id / volume_id 有效，不携带 inode。
    void SetCDReadTask(const std::string& disk_id,
                       const std::string& volume_id) {
        this->disk_id = disk_id;
        this->volume_id = volume_id;
        this->inode_id.clear();
        this->inode_id_num = INVALID_INODE_ID;
        this->file_path.clear();
        this->type = WRTaskType::CD_READ;
        state = WRTaskState::START;
        state_changed_at_ms = NowMs();
    }

    // 任务是否已到达 FINISH 终态（通用语义：READ 读完 / WRITE 压缩完 / CD_BURN / DISC_BURN 刻录完 / batch 处理完）。
    bool isTaskFinish() const {
        return (this->state == WRTaskState::FINISH);
    }

    // READ 任务读产物是否已解压就绪可读（READY）；仅对 READ 任务调用有意义。
    bool isReadTaskReady() const {
        return (this->state == WRTaskState::READY);
    }

    // 任务是否处于不可推进的终态（FINISH / FAILED）。
    bool isTaskTerminal() const {
        return state == WRTaskState::FINISH || state == WRTaskState::FAILED;
    }

    // inode_id_num 无效时的哨兵值；用 UINT64_MAX 避免与合法 0 冲突。
    static constexpr uint64_t INVALID_INODE_ID = UINT64_MAX;

    // 解析字符串 inode_id 为 uint64_t；解析失败返回 INVALID_INODE_ID。
    static uint64_t ParseInodeId(const std::string& inode_id) {
        if (inode_id.empty()) {
            return INVALID_INODE_ID;
        }
        try {
            size_t consumed = 0;
            const unsigned long long value = std::stoull(inode_id, &consumed);
            if (consumed != inode_id.size()) {
                return INVALID_INODE_ID;
            }
            return static_cast<uint64_t>(value);
        } catch (const std::exception&) {
            return INVALID_INODE_ID;
        }
    }
};

// 任务的轻量句柄：仅携带 task_id 与 type，适合在队列中传递。
class WRTaskShort {
public:
    uint64_t task_id;
    WRTaskType type;

    explicit WRTaskShort(uint64_t task_id, WRTaskType type)
        : task_id(task_id),
          type(type) {
    }

    explicit WRTaskShort(const WRTask& task)
        : task_id(task.task_id),
          type(task.type) {
    }
};

// 多生产者/多消费者安全的阻塞任务队列；Close 后停止接收并唤醒所有消费者。
class WRTaskQueue {
public:
    WRTaskQueue() = default;

    WRTaskQueue(const WRTaskQueue&) = delete;
    WRTaskQueue& operator=(const WRTaskQueue&) = delete;

    // 队尾入队；关闭后静默丢弃。
    void Push(const WRTaskShort& task) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) {
                return;
            }
            queue_.push(task);
        }
        condition_variable_.notify_one();
    }

    void Push(WRTaskShort&& task) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) {
                return;
            }
            queue_.push(std::move(task));
        }
        condition_variable_.notify_one();
    }

    void Push(const WRTask& task) {
        Push(WRTaskShort(task));
    }

    void Push(WRTask&& task) {
        Push(WRTaskShort(task));
    }

    // 队首入队，适合失败重试时优先处理。
    void PushFront(const WRTaskShort& task) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) {
                return;
            }
            std::queue<WRTaskShort> new_queue;
            new_queue.push(task);
            while (!queue_.empty()) {
                new_queue.push(std::move(queue_.front()));
                queue_.pop();
            }
            queue_ = std::move(new_queue);
        }
        condition_variable_.notify_one();
    }

    void PushFront(WRTaskShort&& task) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) {
                return;
            }
            std::queue<WRTaskShort> new_queue;
            new_queue.push(task);
            while (!queue_.empty()) {
                new_queue.push(std::move(queue_.front()));
                queue_.pop();
            }
            queue_ = std::move(new_queue);
        }
        condition_variable_.notify_one();
    }

    void PushFront(const WRTask& task) {
        PushFront(WRTaskShort(task));
    }

    void PushFront(WRTask&& task) {
        PushFront(WRTaskShort(task));
    }

    // 阻塞出队；关闭后返回空值作为退出信号。
    std::optional<WRTaskShort> Pop() {
        std::unique_lock<std::mutex> lock(mutex_);
        condition_variable_.wait(lock, [this] {
            return closed_ || !queue_.empty();
        });

        if (queue_.empty()) {
            return std::nullopt;
        }

        WRTaskShort task = std::move(queue_.front());
        queue_.pop();
        return task;
    }

    // 非阻塞查看队首；空队列返回空值。
    std::optional<WRTaskShort> Peek() const {
        std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.empty()) {
            return std::nullopt;
        }

        return queue_.front();
    }

    // 把当前队首移到队尾；空队列或单元素时不变，返回 false。
    bool RequeueFront() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.size() <= 1) {
            return false;
        }

        queue_.push(std::move(queue_.front()));
        queue_.pop();
        return true;
    }

    // 非阻塞出队，成功写入 *task 返回 true。
    bool TryPop(WRTaskShort* task) {
        if (task == nullptr) {
            return false;
        }

        std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.empty()) {
            return false;
        }

        *task = std::move(queue_.front());
        queue_.pop();
        return true;
    }

    void Close() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closed_ = true;
        }
        condition_variable_.notify_all();
    }

    // 仅在上次运行的消费者全部退出、开始恢复快照前调用。
    void Reset() {
        std::lock_guard<std::mutex> lock(mutex_);
        queue_ = {};
        closed_ = false;
    }

    bool IsClosed() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return closed_;
    }

    bool Empty() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return queue_.empty();
    }

    std::size_t Size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return queue_.size();
    }

    // 按 FIFO 顺序导出当前队列内容的副本，供关机快照落盘。
    // 只读语义：不移动队首、不修改队列状态；调用方负责先把队列静止（Shutdown 在
    // 全部后台线程 join 之后调用）。
    std::vector<WRTaskShort> SnapshotAll() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<WRTaskShort> out;
        out.reserve(queue_.size());
        std::queue<WRTaskShort> copy = queue_;
        while (!copy.empty()) {
            out.push_back(copy.front());
            copy.pop();
        }
        return out;
    }

    // 批量按序入队（重启恢复用）：单次加锁，保持 tasks 的给定顺序。
    // 队列已 Close 时静默丢弃，语义与 Push 一致。
    void PushAll(const std::vector<WRTaskShort>& tasks) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) {
                return;
            }
            for (const WRTaskShort& task : tasks) {
                queue_.push(task);
            }
        }
        condition_variable_.notify_all();
    }

private:
    mutable std::mutex mutex_;
    std::condition_variable condition_variable_;
    std::queue<WRTaskShort> queue_;
    bool closed_ = false;
};

// 以 task_id 为键的线程安全任务索引表；返回副本避免外部持悬空引用。
class WRTaskMap {
    using Clock = std::chrono::steady_clock;

public:
    WRTaskMap() = default;
    WRTaskMap(const WRTaskMap&) = delete;
    WRTaskMap& operator=(const WRTaskMap&) = delete;

    struct Activity {
        size_t reads = 0;
        size_t writes = 0;
        size_t disc_burns = 0;
    };

    // 高频任务只累加计数，刻录和批尾保存日志字段，不复制整盘 volume_ids。
    struct Summary {
        WRTaskType type{};
        WRTaskState state{};
        uint64_t count = 0;
        uint64_t last_task_id = 0;
        volumemanager::ErrorCode last_error = volumemanager::ErrorCode::SUCCESS;
        uint32_t last_attempt_count = 0;
        bool detail_overflow = false;
    };

    struct LogDetail {
        uint64_t task_id;
        WRTaskType type;
        WRTaskState state;
        uint64_t state_changed_at_ms;
        uint32_t attempt_count;
        volumemanager::ErrorCode error;
        std::string disk_id, volume_id, inode_id, file_path, error_detail;
    };

    struct TaskLogs {
        std::vector<Summary> summaries;
        std::list<LogDetail> details;
    };

    void Insert(WRTask task) {
        Store(std::move(task), false);
    }

    bool Update(WRTask task) {
        return Store(std::move(task), true);
    }

    Activity GetActivity() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return activity_;
    }

    bool HasActiveDiscBurn() const { return GetActivity().disc_burns != 0; }

    std::optional<WRTask> Get(uint64_t task_id) const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = task_map_.find(task_id);
        if (it == task_map_.end()) return std::nullopt;
        return it->second.task;
    }

    bool Erase(uint64_t task_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = task_map_.find(task_id);
        if (it == task_map_.end()) return false;
        const auto& entry = it->second;
        if (entry.task.isTaskTerminal())
            histories_.at({entry.task.type, entry.task.state}).expiry.erase(entry.position);
        else
            RemoveActiveLocked(entry.task.type);
        task_map_.erase(it);
        return true;
    }

    // 每个 (类型, 终态) 每轮最多清理一批，互不占用额度。
    void ExpireTerminalTasks(Clock::time_point now) {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto& item : histories_) {
            auto& queue = item.second.expiry;
            for (size_t n = 0; n < 256 && !queue.empty() && queue.front().deadline <= now; ++n)
                DropOldestLocked(queue);
        }
    }

    // 只在明细达到水位或定期刷盘时打开日志文件。打开失败时保留待写记录。
    bool TaskLogsDue(bool periodic) const {
        std::lock_guard<std::mutex> lock(mutex_);
        if (!periodic) return detail_bytes_ >= kFlushDetailBytes;
        if (!details_.empty()) return true;
        for (const auto& item : histories_)
            if (item.second.summary.count) return true;
        return false;
    }

    TaskLogs TakeTaskLogs(bool include_summaries = true) {
        std::lock_guard<std::mutex> lock(mutex_);
        TaskLogs out;
        if (include_summaries) {
            out.summaries.reserve(histories_.size());
            for (auto& item : histories_) {
                auto& summary = item.second.summary;
                if (summary.count) out.summaries.push_back(std::exchange(summary, {}));
            }
        }
        out.details.swap(details_);
        detail_bytes_ = 0;
        return out;
    }

    std::vector<uint64_t> ExpiredReadyReads(uint64_t now_ms) const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<uint64_t> ids;
        for (const auto& item : task_map_) {
            const auto& task = item.second.task;
            if (task.type == WRTaskType::READ && task.isReadTaskReady() &&
                task.read_expire_at_ms && task.read_expire_at_ms <= now_ms)
                ids.push_back(task.task_id);
        }
        return ids;
    }

    bool Contains(uint64_t task_id) const {
        std::lock_guard<std::mutex> lock(mutex_);
        return task_map_.find(task_id) != task_map_.end();
    }

    // 归档查询可读取留存的终态历史，停机快照只复制在途任务。
    std::vector<WRTask> SnapshotAll(bool include_terminal = true) const {
        std::vector<WRTask> out;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            out.reserve(include_terminal ? task_map_.size() : activity_.reads + activity_.writes);
            for (const auto& kv : task_map_) {
                const auto& task = kv.second.task;
                if (include_terminal || !task.isTaskTerminal()) out.push_back(task);
            }
        }
        std::sort(out.begin(), out.end(), [](const WRTask& lhs, const WRTask& rhs) {
            return lhs.task_id < rhs.task_id;
        });
        return out;
    }

    void Clear() {
        std::lock_guard<std::mutex> lock(mutex_);
        task_map_.clear();
        histories_.clear();
        details_.clear();
        detail_bytes_ = 0;
        activity_ = {};
    }

    bool Empty() const {
        return Size() == 0;
    }

    std::size_t Size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return task_map_.size();
    }

private:
    struct Expiry {
        uint64_t id;
        Clock::time_point deadline;
    };
    using ExpiryList = std::list<Expiry>;
    struct History {
        ExpiryList expiry;
        Summary summary;
    };
    struct Entry {
        WRTask task;
        ExpiryList::iterator position{};  // 仅终态任务持有到期链表节点
    };

    // 只移除任务元数据。封盘标记、回执和 WRITE 源卷由刻录恢复流程管理。
    void DropOldestLocked(ExpiryList& queue) {
        task_map_.erase(queue.front().id);
        queue.pop_front();
    }

    static std::chrono::seconds Retention(WRTaskType type, WRTaskState state) {
        if (state == WRTaskState::FINISH) {
            if (type == WRTaskType::READ) return std::chrono::seconds(60);
            if (type == WRTaskType::CD_READ) return std::chrono::seconds(30);
            return std::chrono::minutes(10);
        }
        return type == WRTaskType::READ || type == WRTaskType::CD_READ
            ? std::chrono::minutes(30) : std::chrono::hours(24);
    }

    size_t& ActiveCountLocked(WRTaskType type) {
        return type == WRTaskType::READ || type == WRTaskType::CD_READ ? activity_.reads : activity_.writes;
    }

    void RemoveActiveLocked(WRTaskType type) {
        --ActiveCountLocked(type);
        if (type == WRTaskType::DISC_BURN) --activity_.disc_burns;
    }

    static constexpr size_t kFlushDetailBytes = 1u << 20;
    static constexpr size_t kMaxDetailBytes = 4u << 20;

    // 消费者停滞或日志目录不可写时，超出预算的明细转为带标记的分类汇总。
    bool QueueDetailLocked(const WRTask& task) {
        const size_t bytes = sizeof(LogDetail) + 2 * sizeof(void*) + task.disk_id.size() +
            task.volume_id.size() + task.inode_id.size() + task.file_path.size() + task.last_error_detail.size();
        if (bytes > kMaxDetailBytes - detail_bytes_) return false;
        details_.push_back({task.task_id, task.type, task.state, task.state_changed_at_ms,
                            task.attempt_count, task.last_error_code, task.disk_id, task.volume_id,
                            task.inode_id, task.file_path, task.last_error_detail});
        detail_bytes_ += bytes;
        return true;
    }

    bool Store(WRTask&& task, bool existing_only) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto id = task.task_id;
        auto it = task_map_.find(id);
        const bool replacing = it != task_map_.end();
        if (existing_only && !replacing) return false;
        // 拒绝旧副本覆盖终态，保证同一个任务只记一次日志。
        if (replacing && it->second.task.isTaskTerminal()) return false;
        const auto type = task.type;
        const auto old_type = replacing ? it->second.task.type : type;
        if (!task.isTaskTerminal()) {
            task_map_.insert_or_assign(id, Entry{std::move(task)});
            if (replacing && old_type == type) return true;
            if (replacing) RemoveActiveLocked(old_type);
            ++ActiveCountLocked(type);
            if (type == WRTaskType::DISC_BURN) ++activity_.disc_burns;
            return true;
        }

        // 锁内按单调时钟登记，同类同状态的到期顺序与登记顺序一致。
        const auto state = task.state;
        auto& history = histories_[{type, state}];
        auto& queue = history.expiry;
        queue.push_back({id, Clock::now() + Retention(type, state)});
        const bool detailed = type == WRTaskType::CD_BURN || type == WRTaskType::DISC_BURN ||
                              type == WRTaskType::ARCHIVE_FLUSH;
        const auto previous_bytes = detail_bytes_;
        bool queued = false;
        try {
            queued = detailed && QueueDetailLocked(task);
            it = task_map_.insert_or_assign(id, Entry{std::move(task), std::prev(queue.end())}).first;
        } catch (...) {
            if (queued) {
                details_.pop_back();
                detail_bytes_ = previous_bytes;
            }
            queue.pop_back();
            throw;
        }
        if (replacing) RemoveActiveLocked(old_type);
        if (!queued) {
            auto& summary = history.summary;
            const auto& stored = it->second.task;
            summary = {type, state, summary.count + 1, id, stored.last_error_code, stored.attempt_count, detailed};
        }
        if (queue.size() > (type == WRTaskType::READ ? 10000u : 1000u)) DropOldestLocked(queue);
        return true;
    }

    mutable std::mutex mutex_;
    Activity activity_;
    std::map<std::pair<WRTaskType, WRTaskState>, History> histories_;
    std::list<LogDetail> details_;
    size_t detail_bytes_ = 0;
    std::unordered_map<uint64_t, Entry> task_map_;
};

}  // namespace WR_task

// ============================================================================
// 读取产物、会话与归档接口
// ============================================================================

namespace optical_node_manager {

// 多个 READ 准备引用、打开的会话及正在执行的区间读取共享一个已校验的产物。
struct ReadArtifact {
    volumemanager::PreparedFile file;
    std::string path;
};

// 一次独立打开的读取会话记录。
struct ReadSession {
    uint64_t read_handle{0};
    uint64_t task_id{0};
    std::shared_ptr<ReadArtifact> artifact;
    uint64_t file_size{0};
    uint32_t max_read_bytes{0};
};

// AcquireReadSession 的成功结果。
struct AcquireReadSessionResult {
    uint64_t read_handle{0};
    uint64_t file_size{0};
    uint32_t max_read_bytes{0};
};

// ReadPreparedFile 的本次区间读取结果。
struct ReadPreparedFileResult {
    uint64_t bytes_read{0};  // 实际返回长度，等于 data 长度
    bool eof{false};         // 本次请求到达文件末尾
};

// 读会话表：read_handle -> 会话，并跟踪每个 task 的准备引用 / 读取引用状态。
// 独立加锁，不复用 WRTaskMap 的「取副本—改—Update」路径，避免并发打开时丢引用。
//
// 「是否允许新打开、加读取引用、建会话」与「释放准备引用、判引用是否归零」都走同一把
// mutex_，使 AcquireReadSession 与 ReleasePreparedRead 成为不可中途打断的状态变更。
class ReadSessionTable {
    using Clock = std::chrono::steady_clock;
    struct Entry {
        ReadSession session;
        Clock::time_point last_active = Clock::now();
        size_t active_reads = 0;
    };
    using Sessions = std::unordered_map<uint64_t, Entry>;

public:
    // Acquire 的结果。
    enum class AcquireOutcome {
        kAcquired,          // 会话已建立
        kPrepareReleased,   // 该任务准备引用已释放，不再允许新打开
        kInvalidArgument,   // artifact_path 为空或 max_read_bytes 为 0
    };

    explicit ReadSessionTable(std::chrono::seconds idle_timeout = std::chrono::minutes(30))
        : idle_timeout_(idle_timeout) {}
    ReadSessionTable(const ReadSessionTable&) = delete;
    ReadSessionTable& operator=(const ReadSessionTable&) = delete;
    std::chrono::seconds IdleTimeout() const { return idle_timeout_; }

    // 建立会话并 +1 读取引用；准备引用已释放时拒绝。
    // 检查 released、插入会话、递增引用在同一把锁内完成。
    AcquireOutcome Acquire(uint64_t task_id, const std::string& artifact_path,
                           uint64_t file_size, uint32_t max_read_bytes,
                           uint64_t* out_read_handle,
                           std::shared_ptr<ReadArtifact> artifact = {}) {
        if (out_read_handle == nullptr) {
            return AcquireOutcome::kInvalidArgument;
        }
        *out_read_handle = 0;
        if (artifact_path.empty() || max_read_bytes == 0) {
            return AcquireOutcome::kInvalidArgument;
        }

        std::lock_guard<std::mutex> lock(mutex_);
        if (prepare_released_.find(task_id) != prepare_released_.end()) {
            return AcquireOutcome::kPrepareReleased;
        }
        const uint64_t read_handle = next_read_handle_.fetch_add(1);
        ReadSession session;
        session.read_handle = read_handle;
        session.task_id = task_id;
        session.artifact = std::move(artifact);
        session.file_size = file_size;
        session.max_read_bytes = max_read_bytes;
        sessions_.emplace(read_handle, Entry{std::move(session)});
        ++task_read_refs_[task_id];
        *out_read_handle = read_handle;
        return AcquireOutcome::kAcquired;
    }

    // 读开始和空闲判定共用一把锁。区间读取期间仅持有产物副本，不持锁做 I/O。
    class ReadGuard {
    public:
        ReadGuard(ReadSessionTable& table, uint64_t handle) : table_(table) {
            std::lock_guard<std::mutex> lock(table_.mutex_);
            auto it = table_.sessions_.find(handle);
            if (it == table_.sessions_.end() || table_.ExpiredLocked(it->second, Clock::now())) return;
            session_ = it->second.session;
            ++it->second.active_reads;
        }
        ~ReadGuard() {
            if (!session_.read_handle) return;
            std::lock_guard<std::mutex> lock(table_.mutex_);
            auto it = table_.sessions_.find(session_.read_handle);
            if (it == table_.sessions_.end()) return;  // 并发显式关闭或停机
            if (--it->second.active_reads == 0) it->second.last_active = Clock::now();
        }
        ReadGuard(const ReadGuard&) = delete;
        ReadGuard& operator=(const ReadGuard&) = delete;
        const ReadSession& session() const { return session_; }

    private:
        ReadSessionTable& table_;
        ReadSession session_;
    };

    // 仅撤销空闲句柄。准备引用已释放且最后一个句柄消失时，交给调用方在锁外清理。
    std::vector<uint64_t> ExpireIdleSessions(Clock::time_point now) {
        std::vector<uint64_t> cleanable;
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = sessions_.begin(); it != sessions_.end();) {
            auto current = it++;
            if (!ExpiredLocked(current->second, now)) continue;
            bool cleanup = false;
            const auto task_id = ReleaseLocked(current, &cleanup);
            if (cleanup) cleanable.push_back(task_id);
        }
        return cleanable;
    }

    // 该任务是否仍有打开的读会话（读取引用 > 0）；供有效期回收判定。
    bool HasReaders(uint64_t task_id) const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = task_read_refs_.find(task_id);
        return it != task_read_refs_.end() && it->second > 0;
    }

    // Node-owned TTL eviction: atomically check idle and prevent any new Acquire.
    // A separate HasReaders() check followed by unlink would race a new open.
    bool ExpireIfIdle(uint64_t task_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = task_read_refs_.find(task_id);
        if (it != task_read_refs_.end() && it->second > 0) return false;
        prepare_released_.insert(task_id);
        if (!IsCleanableLocked(task_id)) return false;
        artifact_cleaned_.insert(task_id);
        return true;
    }

    // 关闭会话并减读取引用；返回所属 task_id（0 表示会话不存在）。
    // *out_cleanable = true 表示此刻「准备引用已释放且读取引用归零」且为首次判定，
    // 调用方应清理该任务的准备产物。
    uint64_t Release(uint64_t read_handle, bool* out_cleanable) {
        if (out_cleanable != nullptr) {
            *out_cleanable = false;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = sessions_.find(read_handle);
        if (it == sessions_.end()) {
            return 0;
        }
        return ReleaseLocked(it, out_cleanable);
    }

    // 标记准备引用已释放（幂等）。
    // 返回 true 表示此刻读取引用已归零且为首次判定，调用方应清理该任务的准备产物。
    bool ReleasePrepare(uint64_t task_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        prepare_released_.insert(task_id);
        if (IsCleanableLocked(task_id)) {
            artifact_cleaned_.insert(task_id);
            return true;
        }
        return false;
    }

    // 准备任务已进入 FINISH，后续打开先由任务表拒绝。
    void Forget(uint64_t task_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        prepare_released_.erase(task_id);
        artifact_cleaned_.erase(task_id);
    }

    // 快照只保存下一个可用句柄号，重启后不复用已失效的旧句柄。
    uint64_t NextHandle() const { return next_read_handle_.load(); }
    void RestoreNextHandle(uint64_t next) {
        next_read_handle_.store(std::max(next, NextHandle()));
    }

    // 关机关闭会话。已释放准备引用的业务任务不能随快照复活。
    std::unordered_set<uint64_t> CloseAll() {
        std::lock_guard<std::mutex> lock(mutex_);
        sessions_.clear();
        task_read_refs_.clear();
        artifact_cleaned_.clear();
        return std::exchange(prepare_released_, {});
    }

private:
    bool ExpiredLocked(const Entry& entry, Clock::time_point now) const {
        return !entry.active_reads && now - entry.last_active >= idle_timeout_;
    }

    uint64_t ReleaseLocked(Sessions::iterator it, bool* out_cleanable) {
        const uint64_t task_id = it->second.session.task_id;
        sessions_.erase(it);
        auto ref = task_read_refs_.find(task_id);
        if (ref != task_read_refs_.end() && --ref->second == 0) task_read_refs_.erase(ref);
        if (out_cleanable && IsCleanableLocked(task_id)) {
            artifact_cleaned_.insert(task_id);
            *out_cleanable = true;
        }
        return task_id;
    }

    // 调用方需持有 mutex_：准备引用已释放、读取引用归零、且尚未判定过清理。
    bool IsCleanableLocked(uint64_t task_id) const {
        if (prepare_released_.find(task_id) == prepare_released_.end()) {
            return false;
        }
        if (artifact_cleaned_.find(task_id) != artifact_cleaned_.end()) {
            return false;
        }
        auto it = task_read_refs_.find(task_id);
        return it == task_read_refs_.end() || it->second == 0;
    }

    // 无正常关机快照时也避免每次进程启动都从相同的句柄号开始。
    std::atomic<uint64_t> next_read_handle_{static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count())};
    mutable std::mutex mutex_;
    // read_handle -> 会话。
    const std::chrono::seconds idle_timeout_;
    Sessions sessions_;
    // task_id -> 读取引用数。
    std::unordered_map<uint64_t, uint32_t> task_read_refs_;
    // 已释放准备引用的 task。
    std::unordered_set<uint64_t> prepare_released_;
    // 已判定清理的 task（保证产物清理只触发一次）。
    std::unordered_set<uint64_t> artifact_cleaned_;
};

// 归档下载背压判定的一次快照：记录「为什么暂停/放行」，便于日志与排查。
// raw 空间是否足够容纳下个文件或帧，由卷管理器在申请时判断。
struct ArchiveBackpressureState {
    uint64_t write_bytes{0};          // image_dir 中 WRITE 去重后的分配空间
    uint64_t write_byte_limit{0};     // 写镜像背压水位
    uint64_t input_pending_bytes{0};  // 已提交及在途预留的 raw 字节数
    uint64_t input_pending_limit{0};  // raw 缓存容量
    bool write_overloaded{false};     // 写镜像占用达到水位
    bool input_overloaded{false};     // raw 缓存已满
    bool throttled{false};            // 实际暂停下载，软水位需结合可释放空间的刻录任务判断
};

// MDS 下发的单个归档文件信息（对应设计文档中的 ArchiveFile）。
// 只包含从 real_node 下载文件数据所需的最小字段集；
// 目录名称、父子关系、权限和时间等权威元数据仍保存在 MDS，不在此结构中。
struct ArchiveFileInfo {
    uint64_t inode_id{0};              // 文件 inode；同时作为文件在镜像中的内部标识
    uint64_t size{0};                  // 文件总大小，用于读取和安排镜像空间
    uint64_t object_unit_size{0};      // 文件分片大小
    std::string target_node_id;        // 热数据节点 id，由光盘节点向 scheduler 查询 node_address
    std::string target_disk_id;        // 文件所在磁盘 id，用于定位文件
};

// MDS 下发的一批归档文件元数据（对应 SendArchiveMetadataRequest）。
// 批内文件允许并发下载，批尾标记在本批所有接收结束后提交。
struct SendArchiveMetadataRequest {
    uint64_t batch_id{0};
    std::vector<ArchiveFileInfo> files;
    bool end_of_batch{false};  // 文件接收完成后，先刷新尾盘再消费下一批
};

// 一批归档文件的并行下载。Rpc 由节点实现，让仅使用任务和快照的调用方无需链接 brpc。
// 下载线程独占文件、额度、channel 和 raw 句柄，异步回调仅通知请求完成。
template<class Rpc>
class ArchiveDownloads {
    using Manager = typename Rpc::Manager;
    using ErrorCode = volumemanager::ErrorCode;
    static constexpr size_t kMaxDownloadRpcs = 16;
    static constexpr size_t kMaxNodeRpcs = 8;
    static constexpr size_t kMaxFileRpcs = 4;

    static std::string ResolveAddress(const std::unordered_map<std::string, std::string>& addresses,
                                      const std::string& id) {
        auto it = addresses.find(id);
        if (it != addresses.end() && !it->second.empty()) return it->second;
        // 虚节点回退到对应的物理节点，同一地址共用并发额度。
        const auto suffix = id.rfind("-v");
        if (suffix != std::string::npos && suffix > 0) {
            it = addresses.find(id.substr(0, suffix));
            if (it != addresses.end()) return it->second;
        }
        return {};
    }

    struct Source {
        std::string address;
        std::deque<size_t> queue;
        size_t outstanding = 0;
        bool reconnect = false;
    };

    enum class Stage { Resolve, Reserve, BeginSlices, Acquire, Read, Complete, Failed };
    struct File {
        File(size_t index, const ArchiveFileInfo& info, Source& source, Manager& node)
            : index(index), info(info), source(source), operation(Rpc::StartWrite(node)) {}

        size_t index;
        const ArchiveFileInfo& info;
        Source& source;
        typename Rpc::Operation operation;
        Stage stage = Stage::Resolve;
        bool waiting_for_raw = false;
        size_t outstanding = 0;
        typename Rpc::Layout layout;
        volumemanager::CollectHandle whole;
        volumemanager::SliceCollectHandle sliced;
        volumemanager::RawSliceHandle frame;
        uint64_t next = 0;       // 下一个待发起的绝对偏移，已返回的范围由 raw 句柄校验
        uint64_t end = 0;        // 本帧或整文件的排他上界
        int part = 0;
        uint64_t part_end = 0;
    };

    struct Call final : Rpc {
        Call(ArchiveDownloads& owner, File& file) : owner(owner), file(file) {}
        void Run() override {
            std::lock_guard<std::mutex> lock(owner.mutex);
            ready = true;
            owner.completed.notify_one();
        }
        ArchiveDownloads& owner;
        File& file;
        uint64_t offset = 0;
        bool ready = false;
    };

    Manager& node;
    volumemanager::VolumeManager& vm;
    std::vector<ArchiveFileInfo>& files;
    std::vector<bool> finished;
    std::unordered_map<std::string, Source> sources;
    std::deque<Source*> waiting;
    std::list<File> active;
    File* slicing = nullptr; // 卷管理器同时只允许一个网络分帧会话
    std::mutex mutex;
    std::condition_variable completed;
    std::list<Call> calls;

public:
    explicit ArchiveDownloads(Manager& node)
        : node(node), vm(*node.volume_manager_), files(node.pending_archive_request_->files),
          finished(files.size()) {}

    ~ArchiveDownloads() { CancelPending(); }

    bool Download(const std::unordered_map<std::string, std::string>& addresses) {
        GroupFiles(addresses);
        Run();
        CancelPending();
        active.clear();
        for (const auto& [address, source] : sources)
            if (source.reconnect) node.data_node_channels_.erase(address);
        // 停机时压紧乱序完成留下的空位，沿用原快照的单一文件下标。
        auto& next = node.pending_archive_file_index_;
        while (next < files.size() && finished[next]) ++next;
        if (next == files.size()) return true;
        size_t write = next;
        for (size_t i = next; i < files.size(); ++i) {
            if (finished[i]) continue;
            if (write != i) files[write] = std::move(files[i]);
            ++write;
        }
        files.resize(write);
        return false;
    }

private:
    void CancelPending() {
        // 等待所有回调退出后，再释放请求、响应和接收句柄。
        for (auto& call : calls) call.Cancel();
        for (auto& call : calls) call.Join();
        calls.clear();
    }

    bool Stopping() const { return node.stop_requested_.load(std::memory_order_relaxed); }

    void Fail(File& file, const char* reason, const std::string& detail) {
        file.stage = Stage::Failed;
        node.ArchiveFailure(reason, "inode_id=" + std::to_string(file.info.inode_id) + " " + detail);
    }

    void GroupFiles(const std::unordered_map<std::string, std::string>& addresses) {
        for (size_t index = node.pending_archive_file_index_; index < files.size() && !Stopping(); ++index) {
            const auto& info = files[index];
            const auto address = ResolveAddress(addresses, info.target_node_id);
            if (!info.inode_id || address.empty()) {
                node.ArchiveFailure("invalid_download_target", "target_node_id=" + info.target_node_id +
                                    " inode_id=" + std::to_string(info.inode_id));
                finished[index] = true;
                continue;
            }
            auto& source = sources[address];
            if (source.queue.empty()) {
                source.address = address;
                waiting.push_back(&source);
            }
            source.queue.push_back(index);
        }
    }

    // 即使 MDS 按节点排列文件，也轮转取件。重复 inode 必须等上次接收结束后再尝试续传。
    void Admit() {
        size_t skipped = 0;
        while (!Stopping() && active.size() < kMaxDownloadRpcs && skipped < waiting.size() &&
               !node.ArchiveWriteThrottled(node.space_manager_->GetWriteBytes())) {
            auto& source = *waiting.front();
            waiting.pop_front();
            const auto index = source.queue.front();
            const auto& info = files[index];
            if (std::any_of(active.begin(), active.end(), [&](const File& file) {
                    return file.info.inode_id == info.inode_id;
                })) {
                ++skipped;
            } else {
                skipped = 0;
                source.queue.pop_front();
                active.emplace_back(index, info, source, node);
            }
            if (!source.queue.empty()) waiting.push_back(&source);
        }
    }

    void Validate(File& file) {
        const auto& layout = file.layout;
        if (!layout.has_status() || layout.status().code() != Rpc::kOk)
            return Fail(file, "ResolveFileRead_status", layout.status().message());
        const auto& meta = layout.meta();
        const uint64_t unit = meta.object_unit_size();
        const uint64_t size = file.info.size;
        if (meta.inode_id() != file.info.inode_id || meta.file_size() != size || (!unit && size))
            return Fail(file, "file_meta_mismatch", {});
        uint64_t expected = 0;
        for (const auto& part : layout.slices()) {
            if (!unit || !part.length() || part.object_id().empty() ||
                part.object_index() != expected / unit || part.object_offset() != expected % unit ||
                part.length() > unit - part.object_offset() || part.length() > size - expected)
                return Fail(file, "invalid_slice", "offset=" + std::to_string(expected));
            expected += part.length();
        }
        if (expected != size) return Fail(file, "slice_total_mismatch", {});
        file.stage = Stage::Reserve;
    }

    void Start(File& file) {
        auto* channel = Rpc::Connect(node, file.source.address);
        if (!channel) return Fail(file, "data_channel_init_failed", file.source.address);
        auto& call = calls.emplace_back(*this, file);
        ++file.outstanding;
        ++file.source.outstanding;
        if (file.stage == Stage::Resolve) {
            call.resolve.set_inode_id(file.info.inode_id);
            call.resolve.set_offset(0);
            call.resolve.set_size(file.info.size);
            call.resolve.set_disk_id(file.info.target_disk_id);
            call.resolve.set_object_unit_size_hint(file.info.object_unit_size);
            call.Resolve(channel, file.layout);
            return;
        }

        // 续传可落在对象中间。网络块在帧尾截断，保证每个异步响应只属于一个已预留的句柄。
        while (file.next >= file.part_end)
            file.part_end += file.layout.slices(file.part++).length();
        const auto& part = file.layout.slices(file.part - 1);
        call.offset = file.next;
        call.read.set_disk_id(part.disk_id());
        call.read.set_object_id(part.object_id());
        call.read.set_offset(file.next % file.layout.meta().object_unit_size());
        call.read.set_size(std::min<uint64_t>(std::min(file.end, file.part_end) - file.next, Manager::kMaxReadBytes));
        file.next += call.read.size();
        call.Read(channel);
    }

    void Receive(Call& call) {
        auto& file = call.file;
        --file.outstanding;
        --file.source.outstanding;
        if (file.stage == Stage::Failed) return;
        if (call.controller.Failed()) {
            file.source.reconnect = true;
            return Fail(file, file.stage == Stage::Resolve ? "ResolveFileRead_failed" : "ReadObject_failed",
                        call.controller.ErrorText());
        }
        if (file.stage == Stage::Resolve) return Validate(file);
        const auto& reply = call.reply;
        if (!reply.has_status() || reply.status().code() != Rpc::kOk ||
            reply.bytes() != call.read.size() || reply.data().size() != call.read.size())
            return Fail(file, "ReadObject_bad_response", "object_id=" + call.read.object_id() +
                        " offset=" + std::to_string(call.offset));
        const auto ret = slicing == &file ? file.frame.Write(call.offset, reply.data())
                                          : file.whole.Write(call.offset, reply.data());
        if (ret != ErrorCode::SUCCESS) Fail(file, "raw_write_failed", volumemanager::GetErrorMessage(ret));
    }

    // 没有剩余 RPC 且本帧的全部区间均已写入，才能移交 raw 所有权。
    void Advance(File& file) {
        if (file.outstanding) return;
        file.waiting_for_raw = false;
        const auto& info = file.info;
        if (file.stage == Stage::Reserve) {
            if (node.ArchiveWriteThrottled(node.space_manager_->GetWriteBytes())) return;
            const auto ret = vm.BeginCollect(info.inode_id, info.size, {}, file.whole);
            if (ret == ErrorCode::RAW_CACHE_FULL) {
                file.waiting_for_raw = true;
                return;
            }
            if (ret == ErrorCode::SUCCESS) {
                file.end = info.size;
                file.stage = Stage::Read;
            } else if (ret == ErrorCode::SLICE_REQUIRED || (ret == ErrorCode::INVALID_PARAMETER && info.size)) {
                // 已交付前卷的断点仍占用 inode。分帧入口核对源版本、长度和运行状态。
                file.stage = Stage::BeginSlices;
            } else {
                return Fail(file, "BeginCollect_failed", volumemanager::GetErrorMessage(ret));
            }
        }
        if (file.stage == Stage::BeginSlices) {
            if (slicing) return;
            const auto ret = vm.BeginSliceCollect(info.inode_id, info.size, {}, file.sliced, file.layout.meta().version());
            if (ret != ErrorCode::SUCCESS)
                return Fail(file, "BeginSliceCollect_failed", volumemanager::GetErrorMessage(ret));
            slicing = &file;
            file.stage = Stage::Acquire;
        }
        if (file.stage == Stage::Read && file.next == file.end) {
            if (slicing == &file) {
                const auto ret = vm.SubmitSlice(file.frame);
                if (ret != ErrorCode::SUCCESS)
                    return Fail(file, "SubmitSlice_failed", volumemanager::GetErrorMessage(ret));
                file.stage = Stage::Acquire;
            }
            if (file.next == info.size) {
                const auto ret = slicing == &file ? vm.FinishSliceCollect(file.sliced) : vm.FinishCollect(file.whole);
                if (ret != ErrorCode::SUCCESS)
                    return Fail(file, "finish_download_failed", volumemanager::GetErrorMessage(ret));
                file.operation.SetBytes(info.size);
                file.stage = Stage::Complete;
                return;
            }
        }
        if (file.stage == Stage::Acquire) {
            // 已经收到的帧先提交，只在申请下一帧之前暂停。
            if (node.ArchiveWriteThrottled(node.space_manager_->GetWriteBytes())) return;
            const auto ret = vm.AcquireSlice(file.sliced, file.frame);
            if (ret == ErrorCode::RAW_CACHE_FULL) {
                file.waiting_for_raw = true;
                return;
            }
            if (ret != ErrorCode::SUCCESS)
                return Fail(file, "AcquireSlice_failed", volumemanager::GetErrorMessage(ret));
            const uint64_t offset = file.frame.Offset();
            if (offset > info.size || !file.frame.Size() || file.frame.Size() > info.size - offset ||
                (file.next && file.next != offset)) return Fail(file, "invalid_frame_range", {});
            file.next = offset;
            file.end = offset + file.frame.Size();
            file.stage = Stage::Read;
        }
    }

    // 每次向一个文件发一个 RPC 后将其移至队尾，避免大文件持续占用刚归还的额度。
    void Dispatch() {
        size_t skipped = 0;
        while (!Stopping() && calls.size() < kMaxDownloadRpcs && skipped < active.size()) {
            auto& file = active.front();
            active.splice(active.end(), active, active.begin());
            const bool ready = (file.stage == Stage::Resolve && !file.outstanding) ||
                               (file.stage == Stage::Read && file.next < file.end);
            if (!ready || file.outstanding >= kMaxFileRpcs || file.source.outstanding >= kMaxNodeRpcs) {
                ++skipped;
                continue;
            }
            skipped = 0;
            Start(file);
        }
    }

    void ReceiveReady() {
        std::unique_lock<std::mutex> lock(mutex);
        completed.wait_for(lock, std::chrono::milliseconds(50), [&] {
            return Stopping() || std::any_of(calls.begin(), calls.end(), [](const Call& c) { return c.ready; });
        });
        for (auto it = calls.begin(); it != calls.end() && !Stopping();) {
            if (!it->ready) {
                ++it;
                continue;
            }
            lock.unlock();
            it->Join();
            Receive(*it);
            it = calls.erase(it);
            lock.lock();
        }
    }

    // 只有所有在途 RPC 都已处理完才能等待 raw，否则释放空间所需的回包会无人处理。
    void WaitForRaw() {
        for (auto& file : active) {
            if (!file.waiting_for_raw) continue;
            uint64_t bytes = file.info.size - file.next;
            if (file.stage == Stage::Acquire)
                bytes = std::min({bytes, node.volume_options_.slices.slice_bytes, node.RawCacheLimit()});
            const auto ret = vm.WaitForCacheSpace(bytes, std::chrono::milliseconds(100));
            if (ret != ErrorCode::SUCCESS && ret != ErrorCode::RAW_CACHE_FULL)
                Fail(file, "WaitForCacheSpace_failed", volumemanager::GetErrorMessage(ret));
            return;
        }
    }

    void Run() {
        while (!Stopping() && (!waiting.empty() || !active.empty())) {
            for (auto it = active.begin(); it != active.end() && !Stopping();) {
                Advance(*it);
                if (!it->outstanding && (it->stage == Stage::Complete || it->stage == Stage::Failed)) {
                    finished[it->index] = true;
                    if (slicing == &*it) slicing = nullptr;
                    it = active.erase(it);
                } else {
                    ++it;
                }
            }
            if (!waiting.empty() && active.size() < kMaxDownloadRpcs) Admit();
            Dispatch();
            // 先处理在途回包。最后一项已经移交时直接返回，让批尾越过下载水位。
            if (!calls.empty()) {
                ReceiveReady();
            } else if (!Stopping() && (!waiting.empty() || !active.empty())) {
                if (node.ArchiveWriteThrottled(node.space_manager_->GetWriteBytes())) {
                    if (!node.WaitIfArchiveDownloadThrottled()) break;
                } else {
                    WaitForRaw();
                }
            }
        }
    }
};

// SubmitPrepareTask 的入参：一次整文件异步准备请求的定位信息与上层关联信息。
// disk_id / volume_id 为已剥离前缀的尾部序号；request_id / session_id 由本层原样保存，
// 不做解释，仅在任务 READY 时回传给协调层。
struct PrepareReadParams {
    std::string disk_id;
    std::string volume_id;
    std::string inode_id;
    std::string request_id;
    uint64_t session_id{0};
    uint64_t expected_file_size{0};
    bool     has_file_version{false};
    uint64_t file_version{0};
};

// 一个准备任务变为 READY 时，回传给协调层用于发送 ReadReady 的完整上下文。
// 由 OpticalNodeManager 在 READY 发布后构造，协调层序列化为 ReadReadyEvent 后写入通知 Stream。
struct PreparedFileReadyEvent {
    uint64_t task_id{0};
    uint64_t session_id{0};          // 通知会话；0 表示无通知目标
    std::string request_id;
    uint64_t inode_id{0};
    uint64_t file_size{0};           // 产物实际大小
    bool     has_file_version{false};
    uint64_t file_version{0};
};

// 归档请求队列：多生产者（MDS RPC 线程）/ 单消费者（archive_task_thread_）。
// 关闭与入队在同一锁内判定，保证已确认的结束标记进入队列或关机快照。
class ArchiveRequestQueue {
public:
    ArchiveRequestQueue() = default;

    ArchiveRequestQueue(const ArchiveRequestQueue&) = delete;
    ArchiveRequestQueue& operator=(const ArchiveRequestQueue&) = delete;

    bool Push(SendArchiveMetadataRequest request) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) return false;
            queue_.push(std::move(request));
        }
        condition_variable_.notify_one();
        return true;
    }

    // 阻塞出队；关闭后返回空值作为退出信号。
    std::optional<SendArchiveMetadataRequest> Pop() {
        std::unique_lock<std::mutex> lock(mutex_);
        condition_variable_.wait(lock, [this] {
            return closed_ || !queue_.empty();
        });

        if (queue_.empty()) {
            return std::nullopt;
        }

        SendArchiveMetadataRequest request = std::move(queue_.front());
        queue_.pop();
        return request;
    }

    void Close() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closed_ = true;
        }
        condition_variable_.notify_all();
    }

    // 仅在上次运行的消费者全部退出、开始恢复快照前调用。
    void Reset() {
        std::lock_guard<std::mutex> lock(mutex_);
        queue_ = {};
        closed_ = false;
    }

    bool IsClosed() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return closed_;
    }

    std::size_t Size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return queue_.size();
    }

    // 按 FIFO 顺序导出当前归档批次的副本，供关机快照落盘（只读语义，同 WRTaskQueue）。
    std::vector<SendArchiveMetadataRequest> SnapshotAll() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<SendArchiveMetadataRequest> out;
        out.reserve(queue_.size());
        std::queue<SendArchiveMetadataRequest> copy = queue_;
        while (!copy.empty()) {
            out.push_back(copy.front());
            copy.pop();
        }
        return out;
    }

    // 批量按序入队（重启恢复用）：单次加锁，保持 requests 的给定顺序。
    // 队列已 Close 时静默丢弃，语义与 Push 一致。
    void PushAll(const std::vector<SendArchiveMetadataRequest>& requests) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) {
                return;
            }
            for (const SendArchiveMetadataRequest& request : requests) {
                queue_.push(request);
            }
        }
        condition_variable_.notify_all();
    }

private:
    mutable std::mutex mutex_;
    std::condition_variable condition_variable_;
    std::queue<SendArchiveMetadataRequest> queue_;
    bool closed_ = false;
};

// ============================================================================
// 卷目录交接、持久化记录和后台通知
// ============================================================================

// 文件级信息只保留首次上报所需的 inode，顺序与 PackReport 一致。
struct PackedVolume {
    uint64_t sequence;
    uint64_t volume_id;
    uint64_t image_size;
    uint32_t file_count;
    uint32_t metadata_crc = 0;
    // 空列表表示跨卷前卷，无需上报。仅从交接记录恢复的任务没有列表。
    std::optional<std::vector<uint64_t>> inode_ids = std::nullopt;
};

class PackHandoff {
    using ErrorCode = volumemanager::ErrorCode;
    using PackReport = volumemanager::PackReport;

public:
    // 启动阶段在恢复镜像表之后、卷号分配之前调用。先完成中断的交接，再开放接收。
    ErrorCode Open(space_manager::SpaceManager& space, const std::string& temp_dir,
                   const std::string& meta_dir, uint64_t volume_size,
                   const std::unordered_set<uint64_t>& sealed = {}) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (space_ || !volume_size) return ErrorCode::INVALID_PARAMETER;
        last_failure_.clear();
        ResetQueueLocked();
        volume_size_ = volume_size;
        ErrorCode ret = ErrorCode::IO_ERROR;
        try {
            temp_dir_ = DirectoryName(temp_dir);
            meta_dir_ = DirectoryName(meta_dir);
            const auto image = DirectoryName(space.image_dir_path());
            struct stat src {}, dst {}, meta {};
            if (::lstat(temp_dir_.c_str(), &src) != 0 || !S_ISDIR(src.st_mode) ||
                ::lstat(image.c_str(), &dst) != 0 || !S_ISDIR(dst.st_mode) ||
                ::lstat(meta_dir_.c_str(), &meta) != 0 || !S_ISDIR(meta.st_mode) ||
                src.st_dev != dst.st_dev)
                return ErrorCode::INVALID_PATH;
            space_ = &space;
            ret = RestoreLocked(sealed);
        } catch (const std::bad_alloc&) {
            ret = ErrorCode::OUT_OF_MEMORY;
        } catch (const std::exception&) {
            ret = ErrorCode::IO_ERROR;
        }
        if (ret != ErrorCode::SUCCESS) {
            space_ = nullptr;
            ResetQueueLocked();
        }
        return ret;
    }

    ErrorCode Accept(const PackReport& report) {
        std::lock_guard<std::mutex> lock(mutex_);
        // 失败通知可能没有目录和镜像长度，批次及已绑定卷号均由卷管理器保留。
        auto ret = report.result;
        if (ret == ErrorCode::SUCCESS) {
            try {
                if (!space_) ret = ErrorCode::MANAGER_NOT_READY;
                else if (!report.volume_id) ret = ErrorCode::INVALID_VOLUME_ID;
                else {
                    PackedVolume task{};
                    ret = DeliverLocked(report.volume_id, &report, task);
                    if (ret == ErrorCode::SUCCESS && task.sequence > last_enqueued_) {
                        EnqueueLocked(std::move(task));
                        available_.notify_one();
                    }
                }
            } catch (const std::bad_alloc&) {
                ret = ErrorCode::OUT_OF_MEMORY;
            } catch (const std::exception&) {
                ret = ErrorCode::IO_ERROR;
            }
        }
        // 可等待刻录释放的容量不足由节点在原回调内重试，无需记作打包失败。
        if (ret != ErrorCode::SUCCESS && ret != ErrorCode::VOLUME_FULL_NO_READABLE &&
            ret != ErrorCode::VOLUME_BUSY && processing_error_ == ErrorCode::SUCCESS) {
            last_failure_ = "volume_id=" + std::to_string(report.volume_id) +
                            " trigger=" + std::to_string(static_cast<int>(report.trigger)) +
                            " files=" + std::to_string(report.file_count) +
                            " code=" + std::to_string(static_cast<int>(ret));
        }
        return ret;
    }

    void Close() {
        std::lock_guard<std::mutex> lock(mutex_);
        space_ = nullptr;
        available_.notify_all();
        processed_.notify_all();
    }

    // 关闭时唤醒等待者并返回空值。出队不删除持久化记录。
    std::optional<PackedVolume> WaitPop() {
        std::unique_lock<std::mutex> lock(mutex_);
        available_.wait(lock, [this] { return !space_ || !pending_.empty(); });
        if (!space_) return std::nullopt;
        auto task = std::move(pending_.front());
        pending_.pop();
        processing_ = true;
        return task;
    }

    // 批尾只等到调用时已交接的最后一卷。出队、上报中均不算处理完成。
    ErrorCode WaitProcessed() {
        std::unique_lock<std::mutex> lock(mutex_);
        const uint64_t target = last_enqueued_;
        processed_.wait(lock, [&] {
            return !space_ || last_processed_ >= target || processing_error_ != ErrorCode::SUCCESS;
        });
        if (!space_) return ErrorCode::MANAGER_NOT_READY;
        return last_processed_ >= target ? ErrorCode::SUCCESS : processing_error_;
    }

    size_t PendingCount(bool include_processing = false) const {
        std::lock_guard<std::mutex> lock(mutex_);
        return pending_.size() + (include_processing && processing_);
    }

    // 启动时检查重放队列与已刻录索引、刻录回执之间的卷号冲突。
    std::vector<uint64_t> RestoredVolumeIds() const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto tasks = pending_;
        std::vector<uint64_t> ids;
        ids.reserve(tasks.size());
        while (!tasks.empty()) {
            ids.push_back(tasks.front().volume_id);
            tasks.pop();
        }
        return ids;
    }

    std::string LastFailure() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return last_failure_;
    }

private:
    friend class PackResultProcessor;

    void Finish(const PackedVolume& task, ErrorCode ret, const std::string& detail) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (ret == ErrorCode::SUCCESS) {
            last_processed_ = task.sequence;
            processing_ = false;
        } else {
            processing_error_ = ret;
            last_failure_ = "volume_id=" + std::to_string(task.volume_id) +
                            " sequence=" + std::to_string(task.sequence) +
                            " code=" + std::to_string(static_cast<int>(ret)) + " " + detail;
        }
        processed_.notify_all();
    }

    // 与 V4、manifest 相同，逐字段按本机字节序保存。后缀 .preparing / .state
    // 分别表示接管意图和已交付，最终确认只需改名，无需改写记录。
    static constexpr uint64_t kReceiptV1 = 0x5a425041434b0001ULL;
    static constexpr uint64_t kManifestV1 = 0x5a42504c414e0001ULL;
    using ReceiptBytes = std::array<uint64_t, 9>;
    struct Receipt {
        PackedVolume task{};
        uint64_t device = 0;
        uint64_t inode = 0;
    };

    using File = std::unique_ptr<FILE, decltype(&std::fclose)>;

    static File OpenRegular(const std::string& path, uint64_t& bytes) {
        const int fd = ::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK);
        if (fd < 0) return {nullptr, std::fclose};
        struct stat st {};
        if (::fstat(fd, &st) == 0 && S_ISREG(st.st_mode) && st.st_size >= 0) {
            bytes = static_cast<uint64_t>(st.st_size);
            if (auto* file = ::fdopen(fd, "rb")) return {file, std::fclose};
        }
        ::close(fd);
        return {nullptr, std::fclose};
    }

    static bool SyncDirectory(const std::string& path) {
        const int fd = ::open(path.c_str(), O_DIRECTORY | O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
        if (fd < 0) return false;
        const bool ok = ::fsync(fd) == 0;
        return ::close(fd) == 0 && ok;
    }

    template<size_t N>
    static uint32_t ReceiptChecksum(const std::array<uint64_t, N>& raw) {
        return ::crc32(0, reinterpret_cast<const Bytef*>(raw.data()), sizeof(raw) - sizeof(uint64_t));
    }

    static ErrorCode LoadReceipt(const std::string& path, uint64_t id, Receipt& record) {
        ReceiptBytes raw{};
        uint64_t bytes = 0;
        auto file = OpenRegular(path, bytes);
        if (!file) return ErrorCode::IO_ERROR;
        if (bytes != sizeof(raw) || std::fread(raw.data(), 1, sizeof(raw), file.get()) != sizeof(raw) ||
            raw[0] != kReceiptV1 || !raw[1] || raw[2] != id || !raw[3] ||
            !raw[4] || raw[4] > UINT32_MAX || raw[7] > UINT32_MAX || raw[8] != ReceiptChecksum(raw))
            return ErrorCode::INVALID_VOLUME_FORMAT;
        record = {{raw[1], id, raw[3], static_cast<uint32_t>(raw[4]), static_cast<uint32_t>(raw[7])},
                  raw[5], raw[6]};
        return ErrorCode::SUCCESS;
    }

    static ErrorCode RenameExclusive(const std::string& from, const std::string& to) {
        if (::renameat2(AT_FDCWD, from.c_str(), AT_FDCWD, to.c_str(), RENAME_NOREPLACE) == 0)
            return ErrorCode::SUCCESS;
        return errno == EEXIST ? ErrorCode::VOLUME_ALREADY_EXISTS : ErrorCode::IO_ERROR;
    }

    static ErrorCode WriteIntent(const std::string& path, const Receipt& record) {
        const auto& task = record.task;
        ReceiptBytes raw{kReceiptV1, task.sequence, task.volume_id, task.image_size, task.file_count,
                         record.device, record.inode, task.metadata_crc, 0};
        raw.back() = ReceiptChecksum(raw);
        return WriteRecord(path, raw, false);
    }

    template<size_t N>
    static ErrorCode WriteRecord(const std::string& path, const std::array<uint64_t, N>& raw, bool replace) {
        std::string tmp = path + ".tmp.XXXXXX";
        const int fd = ::mkostemp(tmp.data(), O_CLOEXEC);
        if (fd < 0) return ErrorCode::IO_ERROR;
        size_t written = 0;
        while (written < sizeof(raw)) {
            const auto n = ::write(fd, reinterpret_cast<const char*>(raw.data()) + written,
                                   sizeof(raw) - written);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) break;
            written += static_cast<size_t>(n);
        }
        const bool synced = written == sizeof(raw) && ::fsync(fd) == 0;
        const bool closed = ::close(fd) == 0;
        auto ret = ErrorCode::IO_ERROR;
        if (synced && closed) {
            if (!replace) ret = RenameExclusive(tmp, path);
            else if (::rename(tmp.c_str(), path.c_str()) == 0) ret = ErrorCode::SUCCESS;
        }
        if (ret != ErrorCode::SUCCESS) ::unlink(tmp.c_str());
        return ret;
    }

    static ErrorCode CheckReport(const PackReport& report, const std::string& source, uint64_t capacity) {
        if (report.volume_path != source && report.volume_path != source + "/")
            return ErrorCode::INVALID_PATH;
        if (!report.file_count || report.image_size > capacity ||
            report.image_size < volumemanager::VOLUME_METADATA_SIZE ||
            report.user_data_size > report.image_size - volumemanager::VOLUME_METADATA_SIZE)
            return ErrorCode::INVALID_VOLUME_FORMAT;

        // 只有独占前卷没有文件入口。其余卷的上报名单与卷内记录一一对应。
        if (report.inode_ids.empty()) {
            if (report.file_count != 1 || !report.user_data_size) return ErrorCode::INVALID_VOLUME_FORMAT;
        } else if (report.inode_ids.size() != report.file_count ||
                   std::find(report.inode_ids.begin(), report.inode_ids.end(), 0) != report.inode_ids.end()) {
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }
        return ErrorCode::SUCCESS;
    }

    // 只读 V4 元文件和 manifest 头。刻录时才读取压缩帧和计算整卷摘要。
    static ErrorCode CheckBundle(const std::string& path, const PackReport* report, uint64_t capacity,
                                 Receipt& record, bool first) {
        const auto& task = record.task;
        struct stat st {};
        if (::lstat(path.c_str(), &st) != 0) return ErrorCode::IO_ERROR;
        if (!S_ISDIR(st.st_mode)) return ErrorCode::INVALID_VOLUME_FORMAT;
        if (!first && (record.device != st.st_dev || record.inode != st.st_ino))
            return ErrorCode::VOLUME_ALREADY_EXISTS;

        uint64_t meta_size = 0, plan_size = 0;
        auto meta = OpenRegular(path + "/volume.meta", meta_size);
        auto manifest = OpenRegular(path + "/manifest", plan_size);
        if (!meta || !manifest) return ErrorCode::IO_ERROR;
        std::array<uint64_t, 4> plan{};
        std::vector<uint8_t> bytes(volumemanager::VOLUME_METADATA_SIZE);
        volumemanager::VolumeMetadata volume;
        using volumemanager::Serializer;
        if (plan_size < sizeof(plan) || plan_size % sizeof(plan) || meta_size < bytes.size() ||
            meta_size > task.image_size || meta_size > UINT32_MAX ||
            std::fread(plan.data(), 1, sizeof(plan), manifest.get()) != sizeof(plan) ||
            plan[0] != kManifestV1 || plan[1] != task.volume_id || plan[2] != task.image_size ||
            plan[3] != meta_size ||
            std::fread(bytes.data(), 1, bytes.size(), meta.get()) != bytes.size() ||
            Serializer::DeserializeVolumeMetadata(bytes, volume) != ErrorCode::SUCCESS ||
            !Serializer::ValidateVolumeMetadata(volume) || volume.volume_id != task.volume_id ||
            volume.file_count != task.file_count || volume.volume_size != capacity ||
            volume.metadata_offset != bytes.size() || volume.metadata_size != meta_size - bytes.size() ||
            volume.user_data_offset != meta_size || volume.user_data_size != task.image_size - meta_size ||
            (report && report->user_data_size != volume.user_data_size))
            return ErrorCode::INVALID_VOLUME_FORMAT;

        // 写卷端已校验文件记录并计算校验值。这里按固定缓冲区核对落盘前缀，
        // 交接记录仍只存 volume.meta 的 CRC，重启恢复沿用原格式。
        uint32_t crc = ::crc32(0, bytes.data(), bytes.size());
        uint64_t left = volume.metadata_size;
        std::array<uint8_t, 16384> chunk;
        while (left) {
            const auto n = static_cast<size_t>(std::min<uint64_t>(left, chunk.size()));
            if (std::fread(chunk.data(), 1, n, meta.get()) != n) return ErrorCode::IO_ERROR;
            crc = ::crc32(crc, chunk.data(), n);
            left -= n;
        }
        if (report && report->ComputeHandoffCrc(crc, plan_size / sizeof(plan) - 1) != report->handoff_crc)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        if (!first && task.metadata_crc != crc) return ErrorCode::VOLUME_ALREADY_EXISTS;
        record.device = st.st_dev;
        record.inode = st.st_ino;
        record.task.metadata_crc = crc;
        return ErrorCode::SUCCESS;
    }

    static std::string DirectoryName(std::string path) {
        while (path.size() > 1 && path.back() == '/') path.pop_back();
        return path;
    }

    void ResetQueueLocked() {
        while (!pending_.empty()) pending_.pop();
        last_sequence_ = last_enqueued_ = last_processed_ = 0;
        processing_ = false;
        processing_error_ = ErrorCode::SUCCESS;
    }

    void EnqueueLocked(PackedVolume&& task) {
        // 入队成功后再更新序号，分配失败时仍可凭 .state 重投。
        pending_.push(std::move(task));
        last_enqueued_ = pending_.back().sequence;
    }

    ErrorCode RestoreLocked(const std::unordered_set<uint64_t>& sealed) {
        // 先收集再恢复，避免在遍历 meta/ 时改名。跳过未发布的 .tmp.* 残片。
        std::unordered_set<uint64_t> ids, sealed_sequences, results;
        for (const auto& file : std::filesystem::directory_iterator(meta_dir_)) {
            const auto name = file.path().filename().string();
            if (name.compare(0, 5, "pack_") != 0) continue;
            const auto suffix = file.path().extension();
            if (suffix != ".preparing" && suffix != ".state" && suffix != ".result") continue;
            const auto end = name.data() + name.rfind('.');
            uint64_t id = 0;
            const auto parsed = std::from_chars(name.data() + 5, end, id);
            if (parsed.ec != std::errc{} || parsed.ptr != end || !id || name[5] == '0')
                return ErrorCode::INVALID_VOLUME_FORMAT;
            if (suffix == ".result") {
                if (!sealed.count(id)) {
                    if (!std::filesystem::is_regular_file(file.symlink_status())) return ErrorCode::INVALID_VOLUME_FORMAT;
                    results.insert(id);
                }
                continue;
            }
            // 封盘已接管这些卷。释放可能中断在目录删除与回执删除之间，
            // 不再检查目录内容或交给 PackResultProcessor 重复上报。
            if (!ids.insert(id).second) return ErrorCode::VOLUME_ALREADY_EXISTS;
            if (sealed.count(id)) {
                Receipt receipt;
                if (suffix != ".state" || LoadReceipt(file.path().string(), id, receipt) != ErrorCode::SUCCESS)
                    return ErrorCode::INVALID_VOLUME_FORMAT;
                if (!sealed_sequences.insert(receipt.task.sequence).second)
                    return ErrorCode::VOLUME_ALREADY_EXISTS;
                if (space_->HasWriteBundle(id)) {
                    const auto path = DirectoryName(space_->image_dir_path()) + "/volume_" +
                                      std::to_string(id) + ".bundle";
                    struct stat st {};
                    if (::lstat(path.c_str(), &st) || !S_ISDIR(st.st_mode) ||
                        st.st_dev != receipt.device || st.st_ino != receipt.inode)
                        return ErrorCode::VOLUME_ALREADY_EXISTS;
                }
                last_sequence_ = std::max(last_sequence_, receipt.task.sequence);
                last_processed_ = last_enqueued_ = last_sequence_;
                continue;
            }
        }
        for (const auto id : results) {
            if (!ids.count(id)) {
                last_failure_ = "orphan pack result volume_id=" + std::to_string(id);
                return ErrorCode::INVALID_VOLUME_FORMAT;
            }
        }
        std::vector<PackedVolume> restored;
        restored.reserve(ids.size());
        for (uint64_t id : ids) {
            if (sealed.count(id)) continue;
            PackedVolume task{};
            const auto ret = DeliverLocked(id, nullptr, task);
            if (ret != ErrorCode::SUCCESS) {
                last_failure_ = "restore volume_id=" + std::to_string(id);
                return ret;
            }
            restored.push_back(std::move(task));
        }
        // 缺少交接记录时不能根据卷号猜测顺序，也不能让待刻录卷一直占用未跟踪的名额。
        for (const auto& image : space_->SnapshotImageEntries()) {
            if (image.category == space_manager::ImageCategory::WRITE &&
                !ids.count(image.volume_id) && space_->HasWriteBundle(image.volume_id)) {
                last_failure_ = "missing receipt volume_id=" + std::to_string(image.volume_id);
                return ErrorCode::INVALID_VOLUME_FORMAT;
            }
        }
        // 只有恢复时目录遍历顺序不确定。按原交接序号排序，禁止不同卷共用序号。
        std::sort(restored.begin(), restored.end(), [](const PackedVolume& a, const PackedVolume& b) {
            return a.sequence < b.sequence;
        });
        for (auto& task : restored) {
            // 单消费者顺序上报，未封盘卷的 .result 只能形成前缀。
            // 后卷已有回执时不能把缺失的前卷回执当作从未上报而重发。
            if (!results.erase(task.volume_id) && !results.empty()) {
                last_failure_ = "missing pack result volume_id=" + std::to_string(task.volume_id);
                return ErrorCode::INVALID_VOLUME_FORMAT;
            }
            if (task.sequence <= last_enqueued_) {
                last_failure_ = "duplicate pack sequence=" + std::to_string(task.sequence);
                return ErrorCode::VOLUME_ALREADY_EXISTS;
            }
            EnqueueLocked(std::move(task));
        }
        return ErrorCode::SUCCESS;
    }

    ErrorCode DeliverLocked(uint64_t id, const PackReport* report, PackedVolume& task) {
        const auto number = std::to_string(id);
        const auto source = temp_dir_ + "/" + number;
        const auto stem = meta_dir_ + "/pack_" + number;
        const auto intent = stem + ".preparing";
        const auto adopted = stem + ".state";

        // 在检查源目录之前按卷号查交接记录。不能把确认丢失后的源目录缺失当作写卷失败。
        struct stat st {};
        const bool committed = ::lstat(adopted.c_str(), &st) == 0;
        if (!committed && errno != ENOENT) return ErrorCode::IO_ERROR;
        const bool preparing = ::lstat(intent.c_str(), &st) == 0;
        if (!preparing && errno != ENOENT) return ErrorCode::IO_ERROR;
        if (committed && preparing) return ErrorCode::VOLUME_ALREADY_EXISTS;
        const bool first = !committed && !preparing;
        // 后台失败后不接新卷，已完成交接的重投仍可按原记录确认。
        if (first && processing_error_ != ErrorCode::SUCCESS) return processing_error_;
        const bool moved = space_->HasWriteBundle(id);
        if (first && moved) return ErrorCode::VOLUME_ALREADY_EXISTS;
        if (committed && !moved) return ErrorCode::VOLUME_NOT_FOUND;

        Receipt record;
        if (report) {
            const auto check = CheckReport(*report, source, volume_size_);
            if (check != ErrorCode::SUCCESS) return check;
        }
        if (first) {
            if (!report || last_sequence_ == UINT64_MAX) return ErrorCode::INVALID_VOLUME_FORMAT;
            // 卷管理器串行交付，前一卷写入意图后若发生错误，须先完成该卷的重投。
            if (last_sequence_ != last_enqueued_) return ErrorCode::MANAGER_NOT_READY;
            space_->ReadLock();
            const bool occupied = space_->HasImage(id);
            space_->ReadUnlock();
            if (occupied) return ErrorCode::VOLUME_ALREADY_EXISTS;
            record.task = {last_sequence_ + 1, id, report->image_size, report->file_count};
        } else {
            const auto ret = LoadReceipt(committed ? adopted : intent, id, record);
            if (ret != ErrorCode::SUCCESS) return ret;
            if (report && (report->file_count != record.task.file_count ||
                           report->image_size != record.task.image_size))
                return ErrorCode::VOLUME_ALREADY_EXISTS;
        }

        std::string path = source;
        if (moved) {
            const auto ret = space_->GetWriteBundlePath(id, path);
            if (ret != ErrorCode::SUCCESS) return ret;
        }
        auto ret = CheckBundle(path, report, volume_size_, record, first);
        if (ret != ErrorCode::SUCCESS) return ret;
        const auto sequence = record.task.sequence;
        if (!committed && sequence <= last_enqueued_) return ErrorCode::VOLUME_ALREADY_EXISTS;

        if (first) {
            // 空间已被不可淘汰的 WRITE 占满时，不先落一条启动时无法完成的意图。
            ret = space_->CheckWriteBundleCapacity(source);
            if (ret != ErrorCode::SUCCESS) return ret;
            ret = WriteIntent(intent, record);
            if (ret != ErrorCode::SUCCESS) return ret;
        }
        last_sequence_ = std::max(last_sequence_, sequence);
        if (committed) {
            // 已提交记录保证移动和两个父目录的同步已完成。若源目录再次出现须拒绝冲突。
            if (::lstat(source.c_str(), &st) == 0) return ErrorCode::VOLUME_ALREADY_EXISTS;
            if (errno != ENOENT) return ErrorCode::IO_ERROR;
        } else {
            if (!SyncDirectory(meta_dir_)) return ErrorCode::IO_ERROR;
            // .preparing 可能停在 rename 之后。重入空间管理器补齐目录同步，核对移动的目录身份。
            ret = space_->AdoptWriteBundle(id, source);
            if (ret != ErrorCode::SUCCESS) return ret;
            ret = space_->GetWriteBundlePath(id, path);
            if (ret != ErrorCode::SUCCESS) return ret;
            if (::lstat(path.c_str(), &st) != 0) return ErrorCode::IO_ERROR;
            if (record.device != st.st_dev || record.inode != st.st_ino) return ErrorCode::VOLUME_ALREADY_EXISTS;
            ret = RenameExclusive(intent, adopted);
            if (ret != ErrorCode::SUCCESS) return ret;
        }
        // 已入队的卷（含已出队）重投时只核实交接记录及目录，不重复通知。
        if (sequence > last_enqueued_ && !SyncDirectory(meta_dir_)) return ErrorCode::IO_ERROR;
        task = std::move(record.task);
        if (report && sequence > last_enqueued_) task.inode_ids = report->inode_ids;
        return ErrorCode::SUCCESS;
    }

    // 与 VolumeManager 的串行交付一致，关闭与重建也不能穿过一次接管。
    mutable std::mutex mutex_;
    std::condition_variable available_;
    std::condition_variable processed_;
    space_manager::SpaceManager* space_ = nullptr;
    std::string temp_dir_;
    std::string meta_dir_;
    uint64_t volume_size_ = 0;
    uint64_t last_sequence_ = 0;  // 已分配的最大交接序号，含未完成的交接
    uint64_t last_enqueued_ = 0;  // 已成功入队的最大序号，出队后仍用于去重
    uint64_t last_processed_ = 0;
    bool processing_ = false;
    ErrorCode processing_error_ = ErrorCode::SUCCESS;
    std::queue<PackedVolume> pending_;
    std::string last_failure_;
};

// ============================================================================
// 光盘打包领域结构：超级块 / 元数据区 / 镜像记录
//
// 光盘文件（vdisc）布局，三个区域均按 block_size_bytes 对齐：
//   [超级块 DISC_SUPERBLOCK_SIZE]
//   [元数据区 DiscMetaHeader + N × DiscImageEntry]
//   [逻辑卷 0][64 字节 SHA-256][块填充][逻辑卷 1][64 字节 SHA-256][块填充]...
//
// 编码约定与 volume_manager/Serializer 一致：定长字段按本机字节序 memcpy，
// 尾部保留区补零；字符串写入定长区，不足处补零（天然以 '\0' 结尾），超长截断。
// ============================================================================

// 光盘格式版本；字段布局或编码方式变化时必须递增。
constexpr uint32_t DISC_FORMAT_VERSION = 2;  // V2 按卷追加 SHA-256，逻辑卷长度不含卷尾。

// 超级块魔数标识 "ZBDC"。
constexpr uint32_t DISC_SUPERBLOCK_MAGIC = 0x5A424443u;
// 超级块固定大小（字节）。
constexpr uint32_t DISC_SUPERBLOCK_SIZE = 4096;
// 超级块中公共路径前缀字段的容量（含结尾 '\0'）。
constexpr uint32_t DISC_PATH_PREFIX_CAPACITY = 256;
// 超级块中 path_prefix 之前的定长字段总大小（字节），须与 Serialize 的写入顺序一致。
constexpr uint32_t DISC_SUPERBLOCK_FIXED_SIZE = 4 + 4 + 8 + 8 + 8 + 4 + 4 + 8 + 8 + 8 + 8;

// 元数据区魔数标识 "ZBDM"。
constexpr uint32_t DISC_META_MAGIC = 0x5A42444Du;
// 元数据区头部固定大小（字节）。
constexpr uint32_t DISC_META_HEADER_SIZE = 32;
// 元数据区中单条镜像记录的固定大小（字节）。
constexpr uint32_t DISC_IMAGE_RECORD_SIZE = 128;

// 校验算法标识：SHA-256。
constexpr uint32_t DISC_CHECKSUM_SHA256 = 1;
// SHA-256 十六进制串长度（不含结尾 '\0'）。
constexpr uint32_t DISC_SHA256_HEX_LENGTH = 64;
constexpr uint64_t DISC_VOLUME_TRAILER_BYTES = DISC_SHA256_HEX_LENGTH;  // 小写 ASCII，无结尾零

// node_discs_meta 中每张光盘追加块的魔数标识 "ZBDI"。
constexpr uint32_t DISC_INDEX_MAGIC = 0x5A424449u;
// node_discs_meta 追加块头部固定大小（字节）。
constexpr uint32_t DISC_INDEX_HEADER_SIZE = 32;
// 追加块头部中 disc_id 之前的定长字段总大小（字节），须与 Serialize 顺序一致。
constexpr uint32_t DISC_INDEX_HEADER_FIXED_SIZE = 4 + 4 + 4 + 4;

// 元数据区总大小（字节）：头部 + entry_count 条定长记录。
inline uint64_t DiscMetaAreaSize(uint64_t entry_count) {
    return static_cast<uint64_t>(DISC_META_HEADER_SIZE) +
           entry_count * static_cast<uint64_t>(DISC_IMAGE_RECORD_SIZE);
}

// 从定长区读取字符串：读到 '\0' 或读满 capacity 为止（对应写入时的补零语义）。
inline std::string ReadFixedString(const uint8_t* field, size_t capacity) {
    size_t len = 0;
    while (len < capacity && field[len] != '\0') {
        ++len;
    }
    return std::string(reinterpret_cast<const char*>(field), len);
}

/**
 * @brief 元数据区头部：固定 DISC_META_HEADER_SIZE 字节，后跟 entry_count 条镜像记录
 *
 * 封盘时生成的 disc_<id>_meta 直接作为光盘元数据区的有效内容。
 */
struct DiscMetaHeader {
    uint32_t magic_number{DISC_META_MAGIC};        // 魔数 "ZBDM"
    uint32_t format_version{DISC_FORMAT_VERSION};  // 格式版本
    uint32_t record_size{DISC_IMAGE_RECORD_SIZE};  // 单条记录大小（字节）
    uint32_t entry_count{0};                       // 记录条数

    // 序列化为固定 DISC_META_HEADER_SIZE 字节（尾部保留区补零）。
    void Serialize(std::vector<uint8_t>& out) const {
        out.assign(DISC_META_HEADER_SIZE, 0);
        uint8_t* p = out.data();
        std::memcpy(p, &magic_number, sizeof(magic_number));
        p += sizeof(magic_number);
        std::memcpy(p, &format_version, sizeof(format_version));
        p += sizeof(format_version);
        std::memcpy(p, &record_size, sizeof(record_size));
        p += sizeof(record_size);
        std::memcpy(p, &entry_count, sizeof(entry_count));
    }

    // 反序列化；缓冲区过短或魔数 / 格式版本 / 记录大小不符时返回 false。
    static bool Parse(const uint8_t* header, size_t header_size, DiscMetaHeader& out) {
        if (header == nullptr || header_size < DISC_META_HEADER_SIZE) {
            return false;
        }
        const uint8_t* p = header;
        std::memcpy(&out.magic_number, p, sizeof(out.magic_number));
        p += sizeof(out.magic_number);
        std::memcpy(&out.format_version, p, sizeof(out.format_version));
        p += sizeof(out.format_version);
        std::memcpy(&out.record_size, p, sizeof(out.record_size));
        p += sizeof(out.record_size);
        std::memcpy(&out.entry_count, p, sizeof(out.entry_count));

        return out.magic_number == DISC_META_MAGIC &&
               out.format_version == DISC_FORMAT_VERSION &&
               out.record_size == DISC_IMAGE_RECORD_SIZE;
    }
};

/**
 * @brief 光盘数据区中的单条卷镜像记录
 *
 * offset_in_disc 为该镜像在光盘文件中的起始偏移，读回时据此从 vdisc 中
 * 复制出所需镜像；sha256_hex 用于校验复制出的内容。
 */
struct DiscImageEntry {
    uint64_t volume_id{0};           // 卷镜像 ID（与 volume_<id>.vimg 一致）
    uint64_t image_size_bytes{0};    // 逻辑镜像长度，独立于磁盘块占用、卷尾和填充
    uint64_t aligned_size_bytes{0};  // 按光盘数据块对齐后占用的字节数
    uint64_t offset_in_disc{0};      // vimg 在光盘文件中的起始偏移
    std::string sha256_hex;          // 已刻录索引使用，V2 盘上记录此字段留空
    uint32_t metadata_crc{0};         // 交接时核对的 volume.meta CRC，用于流式输出时复核
    uint32_t plan_crc{0};             // 已核对的区间和源文件信息

    // 序列化为固定 DISC_IMAGE_RECORD_SIZE 字节（尾部保留区补零）。
    void Serialize(std::vector<uint8_t>& out) const {
        out.assign(DISC_IMAGE_RECORD_SIZE, 0);
        uint8_t* p = out.data();
        std::memcpy(p, &volume_id, sizeof(volume_id));
        p += sizeof(volume_id);
        std::memcpy(p, &image_size_bytes, sizeof(image_size_bytes));
        p += sizeof(image_size_bytes);
        std::memcpy(p, &aligned_size_bytes, sizeof(aligned_size_bytes));
        p += sizeof(aligned_size_bytes);
        std::memcpy(p, &offset_in_disc, sizeof(offset_in_disc));
        p += sizeof(offset_in_disc);

        const size_t copy_len = std::min<size_t>(sha256_hex.size(), DISC_SHA256_HEX_LENGTH);
        if (copy_len > 0) {
            std::memcpy(p, sha256_hex.data(), copy_len);
        }
        p += DISC_SHA256_HEX_LENGTH;
        std::memcpy(p, &metadata_crc, sizeof(metadata_crc));
        std::memcpy(p + sizeof(metadata_crc), &plan_crc, sizeof(plan_crc));
    }

    // 反序列化；缓冲区长度不符时返回 false。
    static bool Parse(const uint8_t* record, size_t record_size, DiscImageEntry& out) {
        if (record == nullptr || record_size != DISC_IMAGE_RECORD_SIZE) {
            return false;
        }
        const uint8_t* p = record;
        std::memcpy(&out.volume_id, p, sizeof(out.volume_id));
        p += sizeof(out.volume_id);
        std::memcpy(&out.image_size_bytes, p, sizeof(out.image_size_bytes));
        p += sizeof(out.image_size_bytes);
        std::memcpy(&out.aligned_size_bytes, p, sizeof(out.aligned_size_bytes));
        p += sizeof(out.aligned_size_bytes);
        std::memcpy(&out.offset_in_disc, p, sizeof(out.offset_in_disc));
        p += sizeof(out.offset_in_disc);
        out.sha256_hex = ReadFixedString(p, DISC_SHA256_HEX_LENGTH);
        p += DISC_SHA256_HEX_LENGTH;
        std::memcpy(&out.metadata_crc, p, sizeof(out.metadata_crc));
        std::memcpy(&out.plan_crc, p + sizeof(out.metadata_crc), sizeof(out.plan_crc));
        return true;
    }
};

// 排盘只保留卷级信息，文件清单在首次上报完成后释放。
struct ReadyVolume {
    uint64_t sequence = 0;
    DiscImageEntry image;
};

struct PackReportOutcome {
    bool ok;
    uint64_t updated_files;
};

// 单消费者顺序处理。回调线程只做 PackHandoff 交接，清单检查、上报和排盘都在锁外。
class PackResultProcessor {
    using ErrorCode = volumemanager::ErrorCode;
    using Inodes = std::vector<uint64_t>;

public:
    using Reporter = std::function<PackReportOutcome(uint64_t, const Inodes&)>;
    using Consumer = std::function<ErrorCode(ReadyVolume&&, const Inodes&)>;

    PackResultProcessor(PackHandoff& handoff, space_manager::SpaceManager& space,
                        const std::atomic<bool>& stop)
        : handoff_(handoff), space_(space), stop_(stop) {}

    // 发布目录已经原子改名，但还未创建 .preparing 时中断。只根据卷头、文件记录和
    // manifest 恢复原交接信息，压缩源仅做 stat 检查。正常打包仍直接使用回调。
    ErrorCode RestorePublished(const std::string& path, uint64_t id, volumemanager::PackReport& report) const {
        volumemanager::VolumeBundleInfo info;
        auto ret = volumemanager::InspectVolumeBundle(path, id, info);
        if (ret != ErrorCode::SUCCESS) return ret;
        uint64_t bytes = 0;
        auto meta = PackHandoff::OpenRegular(path + "/volume.meta", bytes);
        std::vector<uint8_t> header(volumemanager::VOLUME_METADATA_SIZE);
        volumemanager::VolumeMetadata volume;
        if (!meta || std::fread(header.data(), 1, header.size(), meta.get()) != header.size() ||
            volumemanager::Serializer::DeserializeVolumeMetadata(header, volume) != ErrorCode::SUCCESS ||
            volume.volume_size != handoff_.volume_size_ || !volume.file_count)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        auto plan = PackHandoff::OpenRegular(path + "/manifest", bytes);
        constexpr auto row = sizeof(std::array<uint64_t, 4>);
        if (!plan || bytes < row || bytes % row) return ErrorCode::INVALID_VOLUME_FORMAT;
        report = {};
        report.result = ErrorCode::SUCCESS;
        report.volume_id = id;
        report.volume_path = path;
        report.file_count = volume.file_count;
        report.image_size = info.image_size;
        report.user_data_size = volume.user_data_size;
        const PackedVolume task{0, id, info.image_size, volume.file_count, info.metadata_crc};
        ret = RestoreInodes(path, task, report.inode_ids);
        if (ret != ErrorCode::SUCCESS) return ret;
        report.handoff_crc = report.ComputeHandoffCrc(info.metadata_crc, bytes / row - 1);
        return PackHandoff::CheckReport(report, path, handoff_.volume_size_);
    }

    void Run(const Reporter& report, const Consumer& consume) {
        while (!stop_.load(std::memory_order_relaxed)) {
            const auto task = handoff_.WaitPop();
            if (!task) return;
            std::string detail;
            ErrorCode ret;
            try {
                ret = Process(*task, report, consume, detail);
            } catch (const std::bad_alloc&) {
                ret = ErrorCode::OUT_OF_MEMORY;
            } catch (const std::exception& ex) {
                detail += std::string(" what=") + ex.what();
                ret = ErrorCode::IO_ERROR;
            } catch (...) {
                ret = ErrorCode::IO_ERROR;
            }
            handoff_.Finish(*task, ret, detail);
            // 保留 .state 和 WRITE 目录。顺序消费不能跳过出错卷。
            if (ret != ErrorCode::SUCCESS) return;
        }
    }

private:
    ErrorCode Process(const PackedVolume& task, const Reporter& report, const Consumer& consume,
                      std::string& detail) {
        detail = "stage=locate";
        std::string path;
        auto ret = space_.GetWriteBundlePath(task.volume_id, path);
        if (ret != ErrorCode::SUCCESS) return ret;

        ReadyVolume ready;
        ready.sequence = task.sequence;
        ready.image.volume_id = task.volume_id;
        ready.image.image_size_bytes = task.image_size;
        ready.image.metadata_crc = task.metadata_crc;
        detail = "stage=index";
        Inodes recovered;
        if (!task.inode_ids) {
            ret = RestoreInodes(path, task, recovered);
            if (ret != ErrorCode::SUCCESS) return ret;
        }
        const auto& inodes = task.inode_ids ? *task.inode_ids : recovered;
        if (inodes.size() > 1 && std::unordered_set<uint64_t>(inodes.begin(), inodes.end()).size() != inodes.size())
            return ErrorCode::INVALID_VOLUME_FORMAT;

        detail = "stage=inspect";
        volumemanager::VolumeBundleInfo info;
        ret = volumemanager::InspectVolumeBundle(path, task.volume_id, info);
        if (ret != ErrorCode::SUCCESS) return ret;
        if (info.image_size != task.image_size || info.metadata_crc != task.metadata_crc)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        ready.image.plan_crc = info.plan_crc;

        detail = "stage=report";
        ret = ReportOnce(task, info.plan_crc, inodes, report, detail);
        if (ret != ErrorCode::SUCCESS) return ret;
        if (stop_.load(std::memory_order_relaxed)) return ErrorCode::MANAGER_NOT_READY;
        detail = "stage=ready";
        return consume(std::move(ready), inodes);
    }

    // 重启时 .state 只包含卷级定位信息，按回调相同的规则重建上报名单。
    ErrorCode RestoreInodes(const std::string& path, const PackedVolume& task, Inodes& inodes) const {
        using volumemanager::Serializer;
        std::ifstream input(path + "/volume.meta", std::ios::binary);
        std::vector<uint8_t> header(volumemanager::VOLUME_METADATA_SIZE);
        if (!input.read(reinterpret_cast<char*>(header.data()), header.size())) return ErrorCode::IO_ERROR;
        volumemanager::VolumeMetadata volume;
        if (Serializer::DeserializeVolumeMetadata(header, volume) != ErrorCode::SUCCESS ||
            !Serializer::ValidateVolumeMetadata(volume) || volume.volume_id != task.volume_id ||
            volume.file_count != task.file_count || volume.metadata_offset != header.size() ||
            volume.user_data_offset != header.size() + volume.metadata_size ||
            volume.user_data_offset > task.image_size ||
            volume.user_data_size != task.image_size - volume.user_data_offset)
            return ErrorCode::INVALID_VOLUME_FORMAT;

        const auto meta_bytes = volume.user_data_offset;
        uint64_t cursor = header.size(), offset = meta_bytes;
        for (uint32_t i = 0; i < task.file_count; ++i) {
            if (stop_.load(std::memory_order_relaxed)) return ErrorCode::MANAGER_NOT_READY;
            // 跳过二进制 global_metadata，不把它复制到队列或 RPC。
            volumemanager::FileIndex file;
            const auto ret = Serializer::ReadFileIndex(input, cursor, meta_bytes, file);
            if (ret != ErrorCode::SUCCESS) return ret;
            if (!file.inode_id || file.volume_id != task.volume_id ||
                file.offset_in_volume != offset || file.compressed_size > task.image_size - offset ||
                file.file_size > file.total_file_size)
                return ErrorCode::INVALID_VOLUME_FORMAT;
            offset += file.compressed_size;
            if (file.IsFrontFragment()) {
                if (task.file_count != 1) return ErrorCode::INVALID_VOLUME_FORMAT;
                continue;
            }
            if (!file.volume_table.empty()) {
                if (file.file_size == file.total_file_size || file.volume_table.size() < 2 ||
                    file.volume_table.back() != task.volume_id)
                    return ErrorCode::INVALID_VOLUME_FORMAT;
            }
            inodes.push_back(file.inode_id);  // 含空文件和单卷多帧文件
        }
        if (cursor != meta_bytes || offset != task.image_size) return ErrorCode::INVALID_VOLUME_FORMAT;
        return ErrorCode::SUCCESS;
    }

    // 与交接记录分开保存，避免改写 .state。先同步 Reporting，再调用 MDS。
    // 若服务端可能已提交部分 inode，重启也不得自动重发或推进到排盘。
    enum Status : uint64_t { Local = 1, Reporting, Reported, Uncertain };
    static constexpr uint64_t kResultV1 = 0x5a42524553550001ULL;
    static constexpr uint64_t kResultV2 = 0x5a42524553550002ULL;
    // V2 在上报时仅记录清单校验值。SHA-256 在实际刻录时计算并输出到卷尾。
    static constexpr size_t kStatus = 7;
    static constexpr size_t kUpdated = kStatus + 1;
    using ResultBytes = std::array<uint64_t, kUpdated + 2>;

    ErrorCode ReportOnce(const PackedVolume& task, uint32_t plan_crc, const Inodes& inodes,
                         const Reporter& report, std::string& detail) const {
        const auto path = handoff_.meta_dir_ + "/pack_" + std::to_string(task.volume_id) + ".result";
        ResultBytes raw{kResultV2, task.sequence, task.volume_id, task.image_size,
                        task.metadata_crc, inodes.size(), plan_crc};
        const bool send = report && !inodes.empty();
        struct stat st {};
        const bool exists = ::lstat(path.c_str(), &st) == 0;
        if (!exists && errno != ENOENT) return ErrorCode::IO_ERROR;
        if (exists) {
            uint64_t size = 0;
            auto file = PackHandoff::OpenRegular(path, size);
            if (!file) return ErrorCode::IO_ERROR;
            ResultBytes saved{};
            if (size == sizeof(saved)) {
                if (std::fread(saved.data(), 1, sizeof(saved), file.get()) != sizeof(saved) ||
                    saved.back() != PackHandoff::ReceiptChecksum(saved) ||
                    !std::equal(raw.begin(), raw.begin() + kStatus, saved.begin()))
                    return ErrorCode::INVALID_VOLUME_FORMAT;
            } else {
                // 已存在的第三阶段上报回执仍有效，不为升级重复上报或重读载荷。
                std::array<uint64_t, 17> v1{};
                if (size != sizeof(v1) || std::fread(v1.data(), 1, sizeof(v1), file.get()) != sizeof(v1) ||
                    v1.front() != kResultV1 || v1.back() != PackHandoff::ReceiptChecksum(v1) ||
                    !std::equal(raw.begin() + 1, raw.begin() + 6, v1.begin() + 1))
                    return ErrorCode::INVALID_VOLUME_FORMAT;
                saved[kStatus] = v1[14];
                saved[kUpdated] = v1[15];
            }
            if (saved[kStatus] == Reported && saved[kUpdated] == inodes.size() && send)
                return ErrorCode::SUCCESS;
            if (saved[kStatus] == Reporting || saved[kStatus] == Uncertain) {
                detail += " unconfirmed updated_files=" + std::to_string(saved[kUpdated]) +
                          " expected=" + std::to_string(inodes.size());
                return ErrorCode::PACK_FAILED;
            }
            if (saved[kStatus] == Local && !saved[kUpdated] && !send) return ErrorCode::SUCCESS;
            // 本地卷号与 MDS 分配的卷号不能在重启时互换。
            detail += " incompatible result or reporting mode";
            return ErrorCode::INVALID_VOLUME_FORMAT;
        }

        auto persist = [&](Status status, uint64_t updated, bool replace) {
            raw[kStatus] = status;
            raw[kUpdated] = updated;
            raw.back() = PackHandoff::ReceiptChecksum(raw);
            auto ret = PackHandoff::WriteRecord(path, raw, replace);
            if (ret == ErrorCode::SUCCESS && !PackHandoff::SyncDirectory(handoff_.meta_dir_))
                ret = ErrorCode::IO_ERROR;
            return ret;
        };
        if (stop_.load(std::memory_order_relaxed)) return ErrorCode::MANAGER_NOT_READY;
        if (!send) return persist(Local, 0, false);
        auto ret = persist(Reporting, 0, false);
        if (ret != ErrorCode::SUCCESS) return ret;
        if (stop_.load(std::memory_order_relaxed)) {
            // 确知尚未发出 RPC，撤销本次独占创建的意图，重启后可安全重试。
            if (::unlink(path.c_str()) != 0 || !PackHandoff::SyncDirectory(handoff_.meta_dir_))
                return ErrorCode::IO_ERROR;
            return ErrorCode::MANAGER_NOT_READY;
        }
        const auto reply = report(task.volume_id, inodes);
        const bool confirmed = reply.ok && reply.updated_files == inodes.size();
        if (!confirmed)
            detail += " unconfirmed updated_files=" + std::to_string(reply.updated_files) +
                      " expected=" + std::to_string(inodes.size());
        ret = persist(confirmed ? Reported : Uncertain, reply.updated_files, true);
        if (ret != ErrorCode::SUCCESS) return ret;
        return confirmed ? ErrorCode::SUCCESS : ErrorCode::PACK_FAILED;
    }

    PackHandoff& handoff_;
    space_manager::SpaceManager& space_;
    const std::atomic<bool>& stop_;
};

/**
 * @brief node_discs_meta 中一张光盘的追加块头部：固定 DISC_INDEX_HEADER_SIZE 字节，
 *        后跟 entry_count 条 DiscImageEntry 记录
 *
 * node_discs_meta 为纯追加文件：每张光盘刻录完成后追加一个「头部 + 镜像记录」块，
 * 记录该盘全部镜像（volume_id → offset_in_disc / image_size_bytes / sha256），
 * 供读回时按 volume_id 定位镜像在 vdisc 中的偏移与大小。
 */
struct DiscIndexHeader {
    uint32_t magic_number{DISC_INDEX_MAGIC};        // 魔数 "ZBDI"
    uint32_t format_version{DISC_FORMAT_VERSION};   // 格式版本
    uint32_t record_size{DISC_IMAGE_RECORD_SIZE};   // 单条记录大小（字节）
    uint32_t entry_count{0};                        // 记录条数
    uint64_t disc_id{0};                            // 光盘全局 ID

    // 序列化为固定 DISC_INDEX_HEADER_SIZE 字节（尾部保留区补零）。
    void Serialize(std::vector<uint8_t>& out) const {
        out.assign(DISC_INDEX_HEADER_SIZE, 0);
        uint8_t* p = out.data();
        std::memcpy(p, &magic_number, sizeof(magic_number));
        p += sizeof(magic_number);
        std::memcpy(p, &format_version, sizeof(format_version));
        p += sizeof(format_version);
        std::memcpy(p, &record_size, sizeof(record_size));
        p += sizeof(record_size);
        std::memcpy(p, &entry_count, sizeof(entry_count));
        p += sizeof(entry_count);
        std::memcpy(p, &disc_id, sizeof(disc_id));
    }

    // 反序列化；缓冲区过短或魔数 / 格式版本 / 记录大小不符时返回 false。
    static bool Parse(const uint8_t* header, size_t header_size, DiscIndexHeader& out) {
        if (header == nullptr || header_size < DISC_INDEX_HEADER_SIZE) {
            return false;
        }
        const uint8_t* p = header;
        std::memcpy(&out.magic_number, p, sizeof(out.magic_number));
        p += sizeof(out.magic_number);
        std::memcpy(&out.format_version, p, sizeof(out.format_version));
        p += sizeof(out.format_version);
        std::memcpy(&out.record_size, p, sizeof(out.record_size));
        p += sizeof(out.record_size);
        std::memcpy(&out.entry_count, p, sizeof(out.entry_count));
        p += sizeof(out.entry_count);
        std::memcpy(&out.disc_id, p, sizeof(out.disc_id));

        return out.magic_number == DISC_INDEX_MAGIC &&
               (out.format_version == 1 || out.format_version == DISC_FORMAT_VERSION) &&
               out.record_size == DISC_IMAGE_RECORD_SIZE;
    }
};

/**
 * @brief 内存索引条目：某卷镜像在已刻录光盘中的位置
 *
 * 是 node_discs_meta 在内存中的等价视图，供读回时定位 vdisc 文件与复制区间。
 */
struct DiscImageLocation {
    std::string disk_id;             // 所属光盘 ID（光盘文件名为 disc_<disk_id>.vdisc）
    uint64_t offset_in_disc{0};      // 镜像在光盘文件中的起始偏移
    uint64_t image_size_bytes{0};    // 镜像实际字节数
    std::string sha256_hex;          // 镜像 SHA-256，供复制回 image_dir_ 后校验
};

/**
 * @brief 光盘超级块：固定 4 KB，位于光盘文件起始处
 *
 * 记录整张光盘的全局信息与三个区域的布局。path_prefix 为镜像在节点内的
 * 公共路径前缀（由上层给出），供后续校验镜像来源。
 */
struct DiscSuperblock {
    uint32_t magic_number{DISC_SUPERBLOCK_MAGIC};   // 魔数 "ZBDC"
    uint32_t format_version{DISC_FORMAT_VERSION};   // 光盘格式版本
    uint64_t disc_id{0};                            // 光盘全局 ID
    uint64_t capacity_bytes{0};                     // 光盘容量（字节）
    uint64_t created_at_ms{0};                      // 创建时间（epoch 毫秒）
    uint32_t block_size_bytes{0};                   // 数据块对齐大小（字节）
    uint32_t checksum_algo{DISC_CHECKSUM_SHA256};   // 校验算法标识
    uint64_t image_count{0};                        // 数据区镜像条数
    uint64_t metadata_offset{0};                    // 元数据区起始偏移
    uint64_t metadata_size{0};                      // 元数据区大小（字节）
    uint64_t data_offset{0};                        // 数据区起始偏移
    std::string path_prefix;                        // 镜像公共路径前缀
    uint32_t metadata_crc{0};                       // V2 元数据区有效字节的 CRC，不含填充

    // 序列化为固定 DISC_SUPERBLOCK_SIZE 字节（含 path_prefix 定长区，其余补零）。
    void Serialize(std::vector<uint8_t>& out) const {
        out.assign(DISC_SUPERBLOCK_SIZE, 0);
        uint8_t* p = out.data();
        std::memcpy(p, &magic_number, sizeof(magic_number));
        p += sizeof(magic_number);
        std::memcpy(p, &format_version, sizeof(format_version));
        p += sizeof(format_version);
        std::memcpy(p, &disc_id, sizeof(disc_id));
        p += sizeof(disc_id);
        std::memcpy(p, &capacity_bytes, sizeof(capacity_bytes));
        p += sizeof(capacity_bytes);
        std::memcpy(p, &created_at_ms, sizeof(created_at_ms));
        p += sizeof(created_at_ms);
        std::memcpy(p, &block_size_bytes, sizeof(block_size_bytes));
        p += sizeof(block_size_bytes);
        std::memcpy(p, &checksum_algo, sizeof(checksum_algo));
        p += sizeof(checksum_algo);
        std::memcpy(p, &image_count, sizeof(image_count));
        p += sizeof(image_count);
        std::memcpy(p, &metadata_offset, sizeof(metadata_offset));
        p += sizeof(metadata_offset);
        std::memcpy(p, &metadata_size, sizeof(metadata_size));
        p += sizeof(metadata_size);
        std::memcpy(p, &data_offset, sizeof(data_offset));
        p += sizeof(data_offset);

        // 公共路径前缀：定长区末尾留 '\0'，超长截断。
        const size_t copy_len =
            std::min<size_t>(path_prefix.size(), DISC_PATH_PREFIX_CAPACITY - 1);
        if (copy_len > 0) {
            std::memcpy(p, path_prefix.data(), copy_len);
        }
        std::memcpy(p + DISC_PATH_PREFIX_CAPACITY, &metadata_crc, sizeof(metadata_crc));
        const uint32_t crc = ::crc32(0, out.data(), DISC_SUPERBLOCK_SIZE - sizeof(uint32_t));
        std::memcpy(out.data() + DISC_SUPERBLOCK_SIZE - sizeof(crc), &crc, sizeof(crc));
    }

    // 反序列化；缓冲区过短或魔数 / 格式版本不符时返回 false。
    static bool Parse(const std::vector<uint8_t>& in, DiscSuperblock& out) {
        if (in.size() < DISC_SUPERBLOCK_SIZE) {
            return false;
        }
        const uint8_t* p = in.data();
        std::memcpy(&out.magic_number, p, sizeof(out.magic_number));
        p += sizeof(out.magic_number);
        std::memcpy(&out.format_version, p, sizeof(out.format_version));
        p += sizeof(out.format_version);
        std::memcpy(&out.disc_id, p, sizeof(out.disc_id));
        p += sizeof(out.disc_id);
        std::memcpy(&out.capacity_bytes, p, sizeof(out.capacity_bytes));
        p += sizeof(out.capacity_bytes);
        std::memcpy(&out.created_at_ms, p, sizeof(out.created_at_ms));
        p += sizeof(out.created_at_ms);
        std::memcpy(&out.block_size_bytes, p, sizeof(out.block_size_bytes));
        p += sizeof(out.block_size_bytes);
        std::memcpy(&out.checksum_algo, p, sizeof(out.checksum_algo));
        p += sizeof(out.checksum_algo);
        std::memcpy(&out.image_count, p, sizeof(out.image_count));
        p += sizeof(out.image_count);
        std::memcpy(&out.metadata_offset, p, sizeof(out.metadata_offset));
        p += sizeof(out.metadata_offset);
        std::memcpy(&out.metadata_size, p, sizeof(out.metadata_size));
        p += sizeof(out.metadata_size);
        std::memcpy(&out.data_offset, p, sizeof(out.data_offset));
        p += sizeof(out.data_offset);
        out.path_prefix = ReadFixedString(p, DISC_PATH_PREFIX_CAPACITY);
        std::memcpy(&out.metadata_crc, p + DISC_PATH_PREFIX_CAPACITY, sizeof(out.metadata_crc));
        uint32_t crc = 0;
        std::memcpy(&crc, in.data() + DISC_SUPERBLOCK_SIZE - sizeof(crc), sizeof(crc));
        return crc == ::crc32(0, in.data(), DISC_SUPERBLOCK_SIZE - sizeof(crc)) &&
               out.magic_number == DISC_SUPERBLOCK_MAGIC &&
               out.format_version == DISC_FORMAT_VERSION;
    }
};

// ============================================================================
// 运行期状态快照：log/runtime_state_snapshot
//
// 正常关机（Shutdown）时把 task_map_、各任务队列、任务计数、可用 ID 池与打包中间态
// 写入 log/runtime_state_snapshot；进程重启（Run）时读回，继续关机前未完成的任务。
//
// 文件布局：
//   [RuntimeStateMetaHeader]                       // 定长 24B
//   [section 0][section 1]...                      // 每段 [tag u32][payload_len u64][payload]
//
// 编码约定与 volume_manager/Serializer、DiscMetaHeader 一致：定长字段按本机字节序
// memcpy，变长字符串用「u32 长度 + 字节」；解析侧全部带边界检查，截断 / 越界一律
// 返回 false。V3 在应用任何段之前先核验整个段区的 CRC32，仅接受当前版本。
//
// 段缺失即表示对应状态为空，因此新增段天然向后兼容；字段布局变化时递增
// RUNTIME_STATE_FORMAT_VERSION。
// ============================================================================

// LoadRuntimeState() 的结果。区分「本来就没有快照」与「有快照但没读成功」：
// 前者是首次启动的正常退化，后者是异常，需要显式告知上层
//（sidecar 是单槽字符串，运行期其它失败会把它覆盖掉）。
enum class RuntimeStateLoadResult {
    kNoSnapshot,   // 没有快照文件（首次启动 / 上次非正常退出）—— 正常
    kLoaded,       // 快照载入成功
    kLoadFailed,   // 快照存在但读取 / 解析失败 —— 异常
};

// 快照文件魔数标识 "ZBRS"。
constexpr uint32_t RUNTIME_STATE_MAGIC = 0x5A425253u;
// 快照格式版本；字段布局或编码方式变化时必须递增。
constexpr uint32_t RUNTIME_STATE_FORMAT_VERSION = 3;
// 快照文件头固定大小（字节），须与 RuntimeStateMetaHeader::Serialize 的写入顺序一致。
constexpr uint32_t RUNTIME_STATE_HEADER_SIZE = 4 + 4 + 4 + 4 + 8;
// 单个 section 头固定大小（字节）：[tag u32][payload_len u64]。
constexpr uint32_t RUNTIME_STATE_SECTION_HEADER_SIZE = 4 + 8;

// section 标识：每段承载一类相互独立的状态，便于按需扩展与容错降级。
enum class RuntimeStateSectionTag : uint32_t {
    kCounters = 1,         // task / volume / disk / read_handle 的下一可用编号
    kAvailableIds = 2,     // available_volume_ids + available_disk_ids
    kTasks = 3,            // task_map_ 中的非终态任务（WRTask blob 序列）
    kQueues = 4,           // 刻录队列的 FIFO 内容
    kArchiveQueue = 5,     // archive_task_queue_ + 归档下载断点
    kPendingFiles = 7,     // 旧 WRITE 快照保留编号
    kImages = 8,           // space_manager_ 管理表全量快照（volume_id + category，按 LRU 由旧到新）
    kDiscUsage = 9,        // cd_manager 的已使用光盘数（总光盘数由启动配置决定，不落盘）
};

/**
 * @brief 快照文件头：固定 RUNTIME_STATE_HEADER_SIZE 字节，后跟 section_count 个 section
 */
struct RuntimeStateMetaHeader {
    uint32_t magic_number{RUNTIME_STATE_MAGIC};        // 魔数 "ZBRS"
    uint32_t format_version{RUNTIME_STATE_FORMAT_VERSION};  // 格式版本
    uint32_t section_count{0};                         // section 数量
    uint32_t reserved{0};                              // 全部 section 的 CRC32
    uint64_t created_at_ms{0};                         // 快照生成时刻（epoch 毫秒）

    // 序列化为固定 RUNTIME_STATE_HEADER_SIZE 字节。
    void Serialize(std::vector<uint8_t>& out) const {
        out.assign(RUNTIME_STATE_HEADER_SIZE, 0);
        uint8_t* p = out.data();
        std::memcpy(p, &magic_number, sizeof(magic_number));
        p += sizeof(magic_number);
        std::memcpy(p, &format_version, sizeof(format_version));
        p += sizeof(format_version);
        std::memcpy(p, &section_count, sizeof(section_count));
        p += sizeof(section_count);
        std::memcpy(p, &reserved, sizeof(reserved));
        p += sizeof(reserved);
        std::memcpy(p, &created_at_ms, sizeof(created_at_ms));
    }

    // 反序列化；缓冲区过短或魔数 / 格式版本不符时返回 false。
    static bool Parse(const uint8_t* header, size_t header_size, RuntimeStateMetaHeader& out) {
        if (header == nullptr || header_size < RUNTIME_STATE_HEADER_SIZE) {
            return false;
        }
        const uint8_t* p = header;
        std::memcpy(&out.magic_number, p, sizeof(out.magic_number));
        p += sizeof(out.magic_number);
        std::memcpy(&out.format_version, p, sizeof(out.format_version));
        p += sizeof(out.format_version);
        std::memcpy(&out.section_count, p, sizeof(out.section_count));
        p += sizeof(out.section_count);
        std::memcpy(&out.reserved, p, sizeof(out.reserved));
        p += sizeof(out.reserved);
        std::memcpy(&out.created_at_ms, p, sizeof(out.created_at_ms));

        return out.magic_number == RUNTIME_STATE_MAGIC &&
               out.format_version == RUNTIME_STATE_FORMAT_VERSION;
    }
};

// ---- 编码原语：写入侧 ----

inline void AppendU8(std::vector<uint8_t>& out, uint8_t value) {
    out.push_back(value);
}

inline void AppendU32(std::vector<uint8_t>& out, uint32_t value) {
    const uint8_t* p = reinterpret_cast<const uint8_t*>(&value);
    out.insert(out.end(), p, p + sizeof(value));
}

inline void AppendU64(std::vector<uint8_t>& out, uint64_t value) {
    const uint8_t* p = reinterpret_cast<const uint8_t*>(&value);
    out.insert(out.end(), p, p + sizeof(value));
}

inline void AppendI32(std::vector<uint8_t>& out, int32_t value) {
    const uint8_t* p = reinterpret_cast<const uint8_t*>(&value);
    out.insert(out.end(), p, p + sizeof(value));
}

// 变长字符串：[u32 长度][字节]（不写结尾 '\0'）。
inline void AppendString(std::vector<uint8_t>& out, const std::string& value) {
    AppendU32(out, static_cast<uint32_t>(value.size()));
    out.insert(out.end(), value.begin(), value.end());
}

// 追加一个 section：[tag u32][payload_len u64][payload]
inline void AppendSection(std::vector<uint8_t>& out,
                          RuntimeStateSectionTag tag,
                          const std::vector<uint8_t>& payload) {
    AppendU32(out, static_cast<uint32_t>(tag));
    AppendU64(out, static_cast<uint64_t>(payload.size()));
    out.insert(out.end(), payload.begin(), payload.end());
}

// ---- 编码原语：读取侧 ----

/**
 * @brief 快照字节流读取游标
 *
 * 所有读取都做边界检查：数据不足 / 越界一律返回 false，不抛异常、不读越界。
 * 解析侧据此把「截断的尾部记录」判为失败并放弃，而不是崩溃。
 */
class RuntimeStateReader {
public:
    // 默认构造：空视图（remaining() == 0）。供 SubReader 的目标对象与调用方局部变量使用。
    RuntimeStateReader() = default;

    RuntimeStateReader(const uint8_t* data, size_t size)
        : data_(data), size_(size) {
    }

    bool ReadU8(uint8_t* out) {
        return ReadRaw(out, sizeof(*out));
    }

    bool ReadU32(uint32_t* out) {
        return ReadRaw(out, sizeof(*out));
    }

    bool ReadU64(uint64_t* out) {
        return ReadRaw(out, sizeof(*out));
    }

    bool ReadI32(int32_t* out) {
        return ReadRaw(out, sizeof(*out));
    }

    // 读取变长字符串；长度超出剩余字节时返回 false。
    bool ReadString(std::string* out) {
        if (out == nullptr) {
            return false;
        }
        uint32_t len = 0;
        if (!ReadU32(&len)) {
            return false;
        }
        if (static_cast<size_t>(len) > size_ - cursor_) {
            return false;
        }
        out->assign(reinterpret_cast<const char*>(data_ + cursor_), len);
        cursor_ += len;
        return true;
    }

    // 从当前位置切出长度为 len 的子读取器（用于 section payload / 单条记录）。
    bool SubReader(uint64_t len, RuntimeStateReader* out) {
        if (out == nullptr || len > static_cast<uint64_t>(size_ - cursor_)) {
            return false;
        }
        *out = RuntimeStateReader(data_ + cursor_, static_cast<size_t>(len));
        cursor_ += static_cast<size_t>(len);
        return true;
    }

    // 剩余可读字节数。
    size_t remaining() const {
        return size_ - cursor_;
    }

    // 当前未读字节的只读起始地址（不移动游标）。
    // 用于把「已按长度切出的子段」直接交给更专门的解析函数（如 ParseWRTaskBlob）。
    const uint8_t* remaining_data() const {
        return data_ + cursor_;
    }

private:
    bool ReadRaw(void* out, size_t len) {
        if (out == nullptr || len > size_ - cursor_) {
            return false;
        }
        std::memcpy(out, data_ + cursor_, len);
        cursor_ += len;
        return true;
    }

    const uint8_t* data_{nullptr};
    size_t size_{0};
    size_t cursor_{0};
};

// ---- 单条记录编解码 ----

/**
 * @brief 把单个 WRTask 编码为自描述 blob
 *
 * 故意**不**落盘 inode_id_num：解析时由 inode_id 重新推导（WRTask::ParseInodeId），
 * 避免冗余字段在恢复后与 inode_id 不一致。
 * 通用字段（state）与失败字段（last_error_code / detail）全量落盘，
 * 以便恢复后既知道任务做什么，也知道上次失败在哪一步。
 */
inline std::vector<uint8_t> SerializeWRTaskBlob(const WR_task::WRTask& task) {
    std::vector<uint8_t> out;
    out.reserve(160);
    AppendU64(out, task.task_id);
    AppendU32(out, static_cast<uint32_t>(task.type));
    AppendU32(out, static_cast<uint32_t>(task.state));
    AppendString(out, task.disk_id);
    AppendString(out, task.volume_id);
    AppendString(out, task.inode_id);
    AppendString(out, task.file_path);
    AppendU64(out, task.state_changed_at_ms);
    AppendU32(out, static_cast<uint32_t>(task.volume_ids.size()));
    for (const std::string& id : task.volume_ids) {
        AppendString(out, id);
    }
    AppendU64(out, task.expected_image_size_bytes);
    AppendI32(out, static_cast<int32_t>(task.last_error_code));
    AppendString(out, task.last_error_detail);
    AppendU32(out, task.attempt_count);
    AppendU8(out, task.is_failed_terminal ? 1 : 0);
    if (task.type == WR_task::WRTaskType::READ) {
        AppendString(out, task.request_id);
        AppendU64(out, task.expected_file_size);
        AppendU8(out, task.has_file_version ? 1 : 0);
        AppendU64(out, task.file_version);
    }
    return out;
}

/**
 * @brief 反序列化 WRTask blob
 *
 * 任一步数据不足、尾部有多余字节、type / state 超出枚举范围都返回 false。
 * 成功时 out 的每个字段都被显式赋值（WRTask 默认构造并不初始化全部字段）。
 */
inline bool ParseWRTaskBlob(const uint8_t* data, size_t size, WR_task::WRTask& out) {
    RuntimeStateReader reader(data, size);

    uint64_t task_id = 0;
    uint32_t type = 0;
    uint32_t state = 0;
    std::string disk_id;
    std::string volume_id;
    std::string inode_id;
    std::string file_path;
    uint64_t state_changed_at_ms = 0;
    uint32_t volume_ids_count = 0;
    uint64_t expected_image_size_bytes = 0;
    int32_t last_error_code = 0;
    std::string last_error_detail;
    uint32_t attempt_count = 0;
    uint8_t is_failed_terminal = 0;

    if (!reader.ReadU64(&task_id) ||
        !reader.ReadU32(&type) ||
        !reader.ReadU32(&state) ||
        !reader.ReadString(&disk_id) ||
        !reader.ReadString(&volume_id) ||
        !reader.ReadString(&inode_id) ||
        !reader.ReadString(&file_path) ||
        !reader.ReadU64(&state_changed_at_ms) ||
        !reader.ReadU32(&volume_ids_count)) {
        return false;
    }
    if (type == 4 || type > static_cast<uint32_t>(WR_task::WRTaskType::ARCHIVE_FLUSH) ||
        state > static_cast<uint32_t>(WR_task::WRTaskState::BURN_FINALIZING)) {
        return false;
    }

    // 计数合理性校验：每条 volume_id 至少占 4 字节（u32 长度前缀）。
    // 截断数据会把后续字段的字节误读成巨大的计数，若不先按剩余字节收紧，
    // reserve 会抛 std::length_error / std::bad_alloc —— 解析必须只返回 false。
    if (volume_ids_count > reader.remaining() / 4) {
        return false;
    }

    std::vector<std::string> volume_ids;
    volume_ids.reserve(volume_ids_count);
    for (uint32_t i = 0; i < volume_ids_count; ++i) {
        std::string volume_id_item;
        if (!reader.ReadString(&volume_id_item)) {
            return false;
        }
        volume_ids.push_back(std::move(volume_id_item));
    }

    if (!reader.ReadU64(&expected_image_size_bytes) ||
        !reader.ReadI32(&last_error_code) ||
        !reader.ReadString(&last_error_detail) ||
        !reader.ReadU32(&attempt_count) ||
        !reader.ReadU8(&is_failed_terminal) || is_failed_terminal > 1) {
        return false;
    }

    WR_task::WRTask parsed;
    parsed.task_id = task_id;
    parsed.type = static_cast<WR_task::WRTaskType>(type);
    parsed.disk_id = std::move(disk_id);
    parsed.volume_id = std::move(volume_id);
    parsed.inode_id = std::move(inode_id);
    parsed.inode_id_num = WR_task::WRTask::ParseInodeId(parsed.inode_id);
    parsed.state = static_cast<WR_task::WRTaskState>(state);
    parsed.state_changed_at_ms = state_changed_at_ms;
    parsed.file_path = std::move(file_path);
    parsed.volume_ids = std::move(volume_ids);
    parsed.expected_image_size_bytes = expected_image_size_bytes;
    parsed.last_error_code = static_cast<volumemanager::ErrorCode>(last_error_code);
    parsed.last_error_detail = std::move(last_error_detail);
    parsed.attempt_count = attempt_count;
    parsed.is_failed_terminal = (is_failed_terminal != 0);
    if (parsed.type == WR_task::WRTaskType::READ) {
        uint8_t has_version = 0;
        if (!reader.ReadString(&parsed.request_id) ||
            !reader.ReadU64(&parsed.expected_file_size) || !reader.ReadU8(&has_version) ||
            has_version > 1 || !reader.ReadU64(&parsed.file_version)) return false;
        parsed.has_file_version = has_version != 0;
    }
    if (reader.remaining()) return false;

    out = std::move(parsed);
    return true;
}

// 文件数最高位保存批尾标记。单个快照 blob 长度为 u32，每项至少 32 字节，
// 老快照的合法计数不会占用此位，并保持原有长度和截断检查。
inline constexpr uint32_t kArchiveBatchEnd = 1u << 31;
// 编码一批归档文件元数据（对应 SendArchiveMetadataRequest）：batch_id + files 全量字段。
// target_node_id / target_disk_id 是恢复后重新下载文件的唯一定位依据，必须落盘。
inline std::vector<uint8_t> SerializeArchiveRequestBlob(const SendArchiveMetadataRequest& request) {
    std::vector<uint8_t> out;
    out.reserve(64 + request.files.size() * 80);
    AppendU64(out, request.batch_id);
    AppendU32(out, static_cast<uint32_t>(request.files.size()) | (request.end_of_batch ? kArchiveBatchEnd : 0));
    for (const ArchiveFileInfo& file : request.files) {
        AppendU64(out, file.inode_id);
        AppendU64(out, file.size);
        AppendU64(out, file.object_unit_size);
        AppendString(out, file.target_node_id);
        AppendString(out, file.target_disk_id);
    }
    return out;
}

// 反序列化归档批次 blob；数据不足 / 尾部有多余字节返回 false。
inline bool ParseArchiveRequestBlob(const uint8_t* data,
                                    size_t size,
                                    SendArchiveMetadataRequest& out) {
    RuntimeStateReader reader(data, size);

    uint64_t batch_id = 0;
    uint32_t file_count = 0;
    if (!reader.ReadU64(&batch_id) || !reader.ReadU32(&file_count)) {
        return false;
    }

    const bool end_of_batch = (file_count & kArchiveBatchEnd) != 0;
    file_count &= ~kArchiveBatchEnd;
    // 计数合理性校验：每个文件至少占 3 个 u64 定长字段（24 字节）+ 两个字符串
    // 长度前缀（8 字节）= 32 字节。截断数据误读出的巨大计数必须先被拒绝，
    // 否则 reserve 会抛 std::length_error / std::bad_alloc。
    if (file_count > reader.remaining() / 32) {
        return false;
    }

    SendArchiveMetadataRequest parsed;
    parsed.batch_id = batch_id;
    parsed.end_of_batch = end_of_batch;
    parsed.files.reserve(file_count);
    for (uint32_t i = 0; i < file_count; ++i) {
        ArchiveFileInfo file;
        if (!reader.ReadU64(&file.inode_id) ||
            !reader.ReadU64(&file.size) ||
            !reader.ReadU64(&file.object_unit_size) ||
            !reader.ReadString(&file.target_node_id) ||
            !reader.ReadString(&file.target_disk_id)) {
            return false;
        }
        parsed.files.push_back(std::move(file));
    }
    if (reader.remaining() != 0) {
        return false;
    }

    out = std::move(parsed);
    return true;
}

}  // namespace optical_node_manager
