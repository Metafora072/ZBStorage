#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>

namespace cd_manager_sim {

// 每次调卷只读取指定字节区间。文件身份与预期摘要由上层管理。
struct ReadRequest {
    uint64_t task_id = 0;
    std::string disc_id;
    uint64_t offset_in_disc = 0;
    uint64_t image_size_bytes = 0;
};

using ReadReadyCallback = std::function<bool(uint64_t task_id)>;
// 同一任务依序交付，缓冲区仅在回调期间有效。返回 true 表示已完整接收当前块。
using ReadDataCallback = std::function<bool(uint64_t task_id, const uint8_t* data, size_t size)>;

enum class ReadStatus { Success, MediaError, SinkRejected, Cancelled };

struct ReadCompleteEvent {
    uint64_t task_id = 0;
    ReadStatus status = ReadStatus::MediaError;
    uint64_t bytes_delivered = 0;
};

// 光盘库准备好接收数据后调用 stream。sink 同步消费当前块，返回 false 立即中止。
// 只有 stream 返回 true 且光盘库写入成功，才能确认刻录完成。Stop 返回前须结束所有调用。
using BurnSink = std::function<bool(const uint8_t*, size_t)>;
using BurnSource = std::function<bool(const BurnSink&)>;

// BurnRequest 表示一个刻录任务输入。
// 刻录任务不经过缓存，直接由 cd_manager 调度执行。
struct BurnRequest {
    uint64_t task_id = 0;
    std::string disk_id;
    std::string volume_id;
    std::string image_path;
    uint64_t image_size_bytes = 0;  // 含卷尾、填充的流总长度
    BurnSource stream;              // image_path 只供仿真器作为输出位置
};

// BurnCompleteEvent 表示 cd_manager 对外通知的"刻录阶段完成事件"。
// stream_written 为 true 时文件已发布且已到预测时刻，false 表示本次写入失败。
struct BurnCompleteEvent {
    uint64_t task_id = 0;
    std::string disk_id;
    std::string volume_id;
    std::string image_path;
    bool stream_written = false;  // 仅到达预测时刻不能确认写入成功
};

// CDManagerConfig 用于集中管理 cd_manager 的基础配置。
// 配置项命名与 ODL_simulation 中的 SimConfig 保持一致，便于两边对齐。
struct CDManagerConfig {
    int num_drives = 20;
    int num_arms = 4;
    // 库内光盘数量（对应 Scheduler 的 local_disc_count）。启动时初始化，运行期不变；
    // 0 或非法值按 1 生效。
    uint64_t total_disc_count = 1000;
    // 光盘库槽位数（光盘架总槽数，对应 Scheduler 的 total_slots）。应 >= total_disc_count。
    uint64_t slot_count = 100000;
    uint64_t volume_size = 1024ULL * 1024ULL * 1024ULL;
    // 刻录相关参数
    uint64_t burn_image_size = 10ULL * 1024ULL * 1024ULL * 1024ULL;  // 默认10GB镜像大小
    double burn_bandwidth_mbps = 20.0;  // 刻录带宽 MB/s
    double time_burn_fixed_seconds = 1.0;  // 刻录固定延迟
    // 读盘相关参数
    double read_bandwidth_mbps = 100.0;    // 读盘带宽 MB/s
    double time_read_fixed_seconds = 0.5;  // 读盘固定延迟
    // 光驱 / 机械臂动作耗时（秒）
    double time_drive_load_seconds = 12.0;   // 装盘
    double time_drive_eject_seconds = 3.0;   // 退盘
    double time_grasp_seconds = 2.0;         // 抓取
    // 机械臂移动速度（米/秒）
    double arm_speed_x = 2.0;
    double arm_speed_y = 1.0;
    double arm_speed_z = 1.0;
    // 货架几何（行/列/深度，用于随机盘位分配）
    double rack_rows = 50.0;
    double rack_cols = 200.0;
    double rack_depth = 10.0;
    // 单个盘位尺寸（米），用于机械臂移动距离估算
    double slot_width = 0.015;
    double slot_height = 0.15;
    double slot_depth = 0.3;
    std::string workspace_root = "/tmp/cd_manager/";
};

class CDManager {
public:
    // 传输成功且预测到期后报告成功。失败或停机取消时无需等待预测。
    using ReadCompleteCallback = std::function<void(const ReadCompleteEvent& event)>;

    // BurnCompleteCallback 由上层注册。
    // 成功在预测时刻和文件写完两者中较晚的时刻通知，写入失败立即通知。
    using BurnCompleteCallback = std::function<void(const BurnCompleteEvent& event)>;

    explicit CDManager(CDManagerConfig config = {});
    ~CDManager();

    CDManager(const CDManager&) = delete;
    CDManager& operator=(const CDManager&) = delete;

    // Start() 启动 cd_manager 内部后台线程与调度循环。
    // 若重复调用，后续实现可选择静默忽略。
    void Start();

    // Stop() 请求后台线程退出，并等待其完成清理。
    // 未完成的读取在就绪及数据回调退出后报告 Cancelled。返回后无在途回调。
    void Stop();

    // 受理后立即异步触发就绪回调，每个已受理请求恰好收到一次完成事件。
    // 返回 false 表示未受理，无回调。上层读取需求消失不影响已提交的调卷。
    bool SubmitReadTask(const ReadRequest& request);

    // 受理后立即异步拉流，写入 workspace_root/disc_<disk_id>.vdisc。
    // 需要非空 stream、盘号及准确的流长度（0 沿用配置长度）。
    // 可用 image_path 指定 workspace_root 内的其他 .vdisc 文件。
    // 返回 false 代表未受理，不会产生完成回调。
    bool SubmitBurnTask(const BurnRequest& request);

    // Start 前注册三个回调。就绪和数据回调在同一读取池线程中执行。
    void SetReadReadyCallback(ReadReadyCallback callback);
    void SetReadDataCallback(ReadDataCallback callback);
    void SetReadCompleteCallback(ReadCompleteCallback callback);

    // SetBurnCompleteCallback() 注册刻录完成回调。
    // 建议在 Start() 前完成注册，以避免运行中替换回调带来的同步复杂度。
    void SetBurnCompleteCallback(BurnCompleteCallback callback);

    // HasActiveTask() 用于调试或上层状态核对，判断某任务当前是否仍在 cd_manager 的活跃集合中。
    bool HasActiveTask(uint64_t task_id) const;

    // ActiveTaskCount() 返回当前仍由 cd_manager 管理的活跃任务数量。
    std::size_t ActiveTaskCount() const;

    // TotalDiscCount() 返回库内总光盘数（由 CDManagerConfig::total_disc_count 在
    // 启动时初始化，运行期不变）。
    uint64_t TotalDiscCount() const;

    // UsedDiscCount() 返回已使用光盘数：每完成一张盘的刻录后递增一次。
    uint64_t UsedDiscCount() const;

    // SetUsedDiscCount() 注入已使用光盘数，供上层在重启时用快照值回填。
    void SetUsedDiscCount(uint64_t count);

    // BusyDriveCount() 返回当前被活动任务占用的光驱数（按 assigned_drive_index 去重）。
    std::size_t BusyDriveCount() const;

    // ActiveBurnTaskCount() 返回当前正在执行的写（刻录）任务数。
    std::size_t ActiveBurnTaskCount() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace cd_manager_sim
