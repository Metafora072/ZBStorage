#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <queue>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <cd_manager_sim/cd_manager.h>
#include <optical_node_manager_classes.h>
#include <space_manager/space_manager.h>
#include <volume_manager/volume_manager.h>

// 仅用于调度器出站 channel / 指标采集器的不透明持有，避免在头文件引入 brpc / metrics 依赖。
namespace brpc { class Channel; }
namespace zb::metrics { class NodeMetricsCollector; }

namespace optical_node_manager {

// 顶层读写管理：协调 volume_manager 缓存、cd_manager 异步光盘调度与后台工作线程。
class OpticalNodeManager : private volumemanager::IPackReporter,
                           private volumemanager::IReadReporter {
public:
    // #region 1. 构造 / 析构

    // volume_options 指定单卷容量、临时盘倍率、写缓存、分片参数和工作线程数。
    // root_dir / capacity_in_images / available_id_count 为启动所需的工作目录、
    // image_dir 的标准卷容量倍数与可用 ID 池容量上限（volume_id / disk_id 两个池共用）。
    // disc_capacity_bytes / standard_images_per_disc / disc_block_size_bytes 为光盘有关参数
    // （单张光盘容量上限、标准镜像数基线、数据块对齐大小）。
    // max_write_images 乘单卷容量得到下载软水位，有刻录任务可释放空间时暂停新下载。
    // scheduler_addr 为 scheduler 服务地址，供归档线程查询全量节点视图（node_id→address）。
    // cd_manager_config 为光盘库/模拟参数（光驱数、机械臂数、总光盘数、刻录与读盘带宽、
    // 动作耗时、机械臂速度、货架几何等），由上层从节点配置逐项透传；InitializeDir 仅
    // 覆盖其中的 workspace_root。
    OpticalNodeManager(volumemanager::VolumeManagerOptions volume_options,
                       const std::string& root_dir,
                       uint64_t capacity_in_images,
                       uint8_t available_id_count,
                       uint64_t disc_capacity_bytes,
                       uint32_t standard_images_per_disc,
                       uint64_t disc_block_size_bytes,
                       uint32_t max_write_images,
                       const std::string& scheduler_addr,
                       cd_manager_sim::CDManagerConfig cd_manager_config,
                       std::chrono::seconds read_session_idle_timeout = std::chrono::minutes(30));

    // Configure before Run; empty address retains standalone local-ID mode.
    void ConfigureArchiveMds(const std::string& address, const std::string& node,
                             const std::string& node_address);
    ~OpticalNodeManager() override;

    OpticalNodeManager(const OpticalNodeManager&) = delete;

    OpticalNodeManager& operator=(const OpticalNodeManager&) = delete;
    // #endregion

    // #region 1. 状态查询

    // 当前运行状态字符串（manager_status::k*）。
    std::string GetStatus() const;

    // 简化判断：等价于 GetStatus() == kRunning。
    bool IsReady() const;

    // 返回状态及其原因的快照，附加最近一次请求、任务和组件错误，用于排障。
    std::string GetStatusDetail() const;

    // 采集一次光盘库库存快照（光驱忙闲 / 盘片 / 暂存区 / 后台任务）。
    // 线程安全、纯只读；未初始化或组件缺失的项保持为 0。
    OpticalLibraryInventory GetInventory() const;

    // 只读暴露已有持久盘片索引与卷内元数据，供 MDS 查询；不修改归档/刻录算法。
    struct ArchivedImage {
        uint64_t volume_id{0};
        DiscImageLocation location;
    };
    std::vector<ArchivedImage> ListArchivedImages();
    std::vector<WR_task::WRTask> ListArchiveTasks();
    bool ArchiveIndexReady() const { return telemetry_archive_index_ready_.load(); }
    bool ReadArchivedImageFiles(const ArchivedImage& image,
                               std::vector<volumemanager::FileMetadata>* files,
                               std::string* error);
    bool HashArchivedFile(const ArchivedImage&, const volumemanager::FileMetadata&, std::string*, std::string*);

    // 注入数据面指标采集器（延迟绑定：须在 Run() 之前调用）。
    // cache_hit：客户端缓存命中的区间读；disc：归档下载写 + 从光盘回读镜像的 I/O。
    // 为空则对应路径不记账。
    void SetMetricsCollectors(zb::metrics::NodeMetricsCollector* cache_hit,
                              zb::metrics::NodeMetricsCollector* disc);
    // #endregion

    // #region 2. 生命周期（启动 / 关机）

    // 初始化目录、构造底层组件并启动后台线程；成功后状态切到 RUNNING。
    bool Run();

    // 正常关机：停止后台工作线程并停掉 cd_manager，然后把运行期内存态
    // （task_map_ / 各任务队列 / ID 计数器与可用 ID 池 / 归档下载断点 /
    //  镜像管理表）原子写入 log/runtime_state_snapshot，
    // 供下次 Run() 恢复关机前未完成的任务。生成快照前等卷管理器内部线程退出。
    //
    // 幂等：已 STOPPED 或从未 Run 过时直接返回 true。
    // kStartFailed 下只收尾不落盘——此时 runtime_state_snapshot 可能仍是上次未消费的
    // 快照，用当前空状态覆盖会让下次启动丢失可恢复状态。
    // 落盘失败不影响关机（原因记入附加错误信息）。
    bool Shutdown();
    // #endregion

    // #region 5. 对外接口（归档下发 / 数据面读写）

    // 接收 MDS 下发的一批归档文件信息（对应 OpticalNodeService.SendArchiveMetadata）。
    // 仅校验并入队 archive_task_queue_，立即返回；由 archive_task_thread_ 异步按
    // target_node_id/target_disk_id 从热数据节点下载文件并封装到镜像，封装/刻录结果通过
    // 两次上报（ReportFilesPackedToImage / ReportImagesBurnedToDisc）异步通知 MDS，
    // 本接口不等待这些阶段完成。
    volumemanager::ErrorCode SendArchiveMetadata(const SendArchiveMetadataRequest& request);

    // 提交整文件异步准备任务（对应 OpticalNodeService.PrepareRead），立即返回 task_id。
    // 先登记任务（含 session_id / request_id 关联），再入队，保证后台执行前通知关系已就绪。
    // 成功（READ_DELAY）只表示受理，不代表文件可读；可读由后续 READY / ReadReady 表达。
    // 不写 inode→task 索引：新链路按 task_id 定位，不按 inode 取最近任务。
    volumemanager::ErrorCode SubmitPrepareTask(const PrepareReadParams& params, uint64_t* task_id);

    // 准备完成回调：准备任务变为 READY 时由后台线程调用，把通知上下文交给协调层发送 ReadReady。
    // 须在 Run() 之前注册；注册后不再变更，后台线程只读，无需加锁。
    using PreparedFileReadyCallback = std::function<void(const PreparedFileReadyEvent&)>;
    void SetPreparedFileReadyCallback(PreparedFileReadyCallback cb);

    // 为一次独立打开建立读会话（对应 OpticalNodeService.AcquireReadSession）。
    // 仅对尚未过期的 READY 任务有效；不触发新准备、不等待未完成任务；
    // 每次调用产生独立 read_handle 并增加该任务的读取引用。
    volumemanager::ErrorCode AcquireReadSession(uint64_t task_id, AcquireReadSessionResult* out);

    // 在已建立的读会话上同步读取文件区间（对应 OpticalNodeService.ReadPreparedFile）。
    // offset 为文件内绝对偏移，size 不得超过会话的 max_read_bytes；数据追加到 *out 末尾。
    // eof 仅表示本次请求到达文件末尾，不释放会话或缓存；服务端不维护隐式读游标。
    volumemanager::ErrorCode ReadPreparedFile(uint64_t read_handle,
                                              uint64_t offset,
                                              uint64_t size,
                                              std::string* out,
                                              ReadPreparedFileResult* result);

    // 关闭一次读取会话（对应 OpticalNodeService.ReleaseReadSession）。
    // 显式关闭和空闲超时均只撤销本句柄的读取引用。准备引用仍有效时可再次打开。
    volumemanager::ErrorCode ReleaseReadSession(uint64_t read_handle);

    // 释放本轮准备的准备引用（对应 OpticalNodeService.ReleasePreparedRead）。
    // 之后不再接受该任务的新 AcquireReadSession；已有读会话继续可读。
    // 准备引用与读取引用都归零时清理本次准备的临时产物。
    volumemanager::ErrorCode ReleasePreparedRead(uint64_t task_id);

private:
    std::string archive_mds_address_, archive_node_id_, archive_node_address_;
    uint64_t AllocateArchiveId(bool image);

    // #endregion

    // #region 1. 状态设置

    // 一次发布状态及原因。请求错误、清理错误不能改写生命周期状态的原因。
    struct StatusSnapshot {
        std::string state{manager_status::kUninitialized};
        std::string reason;
        std::string last_failure;
        std::string sidecar;
    };
    void SetStatus(std::string state, std::string reason = {});
    void SetLastFailure(std::string failure);
    void SetSidecarFailure(std::string failure);
    bool CheckRunning(const char* phase);
    StatusSnapshot GetStatusSnapshot() const;
    // #endregion

    // #region 2. 生命周期（启动 / 关机）

    // 重启时只从持久化状态恢复，关闭的队列与上次运行的任务不能继续使用。
    void ResetForRestart();
    // 与状态查询同步摘下卷管理器，调用方在锁外等待其内部线程退出。
    std::unique_ptr<volumemanager::VolumeManager> DetachVolumeManager();
    // 启动 cd_manager 与后台工作线程；任一失败回滚并返回 false。
    bool StartBackgroundWorkers(std::string& failure);

    // 请求后台线程退出并完成资源回收。
    void StopBackgroundWorkers();
    // #endregion

    // #region 3. 初始化与目录

    // 规范化 root_dir_，创建七个子目录并初始化底层组件；失败回滚本次新建的目录。
    bool InitializeDir(std::string& failure);

    // 三个管理器全部就绪后再交给节点。image/ 由空间管理器管理。
    bool InitializeManagers(std::string& failure);

    // 倒序删除 InitializeDir 内部本次新建的目录；非空 / 无权限时静默跳过。
    void RollbackCreatedDirs(const std::vector<std::string>& created_dirs);

    // 从 meta/node_discs_meta 重建「镜像 → 光盘」定位索引 disc_image_index_：
    // 按「32B 块头 + N×128B 记录」顺序扫描追加块，恢复 volume_id → vdisc 偏移。
    // 文件不存在（首次启动）视为空索引；尾部截断 / 块头损坏时保留已解析部分，
    // 启动前用成功回执核对残块，无法安全续写时阻止重放。
    void RebuildDiscImageIndex();
    // #endregion

    // #region 4. 运行期状态持久化与恢复（含已刻录光盘索引）

    // 把运行期内存态序列化为 log/runtime_state_snapshot（先写 .tmp 再 fsync + rename，
    // 中断只会留下 .tmp，不会产生半截快照）。
    // 仅 Shutdown 调用，此时全部后台线程已 join、cd_manager 已 Stop，无并发写入，
    // 因此各容器可直接快照而无需逐字段加锁。
    // 失败返回 false，原因记入附加错误信息，不影响关机流程。
    bool PersistRuntimeState();

    // 尚未交接的卷、成功回执及仿真文件可能占有快照未记录的编号。
    struct RecoveryIds {
        std::unordered_set<uint64_t> volumes, discs;
    };
    bool DiscoverRecoveryFiles(RecoveryIds& reserved);

    // 读回 log/runtime_state_snapshot，恢复关机前的内存态：任务表 / 刻录队列 /
    // ID 计数器与可用 ID 池 / 归档队列与下载断点 / 镜像管理表。
    // 这里只加载，所有盘片验证通过后再消费快照。
    //
    // 快照缺失（首次启动 / 上次异常退出）或某段损坏都不阻塞启动：
    // 只接受 V3。版本、校验和或分段边界错误时舍弃快照，依靠盘上记录恢复。
    //
    // 无论有无快照都会执行 ID 计数与可用 ID 池的对齐：若快照缺失而计数器仍从 1 重来，
    // MoveFrom 的 rename 会直接覆盖 image/ 中已有的 volume_<id>.vimg，故对齐是必须的。
    RuntimeStateLoadResult LoadRuntimeState(RecoveryIds reserved);
    bool ConsumeRuntimeSnapshot();

    // 已封盘的卷由刻录回执管理，重启时从打包队列排除。
    volumemanager::ErrorCode OpenPackHandoff(space_manager::SpaceManager& space);
    // 启动前按封盘文件和刻录回执恢复任务，区分待刻录及待收尾的光盘。
    bool ReconcileAndReplay();

    // 把一张光盘登记进「已刻录光盘」索引：幂等地追加 meta/node_discs_meta 并同步
    // 内存索引 disc_image_index_。若该盘的全部 volume_id 已按同一 disk_id 登记过
    //（回调被重放 / 崩溃后重跑），跳过追加只同步内存索引。
    bool IndexBurnedDisc(uint64_t disc_id,
                         const std::string& disk_id,
                         const std::vector<DiscImageEntry>& entries);

    // 把一张光盘的元数据块（DiscIndexHeader + 镜像记录）以追加方式写入
    // meta/node_discs_meta：记录该盘全部镜像的偏移 / 大小 / SHA-256，供读回时定位。
    // 由 BurnResultProcessor 持有索引锁调用。
    bool AppendToNodeDiscsMeta(uint64_t disc_id, const std::vector<DiscImageEntry>& entries);
    // #endregion

    // #region 6. ID / 任务状态 / 通用工具

    // 分配单调递增的 task_id。
    uint64_t GenerateTaskId();

    // 仅由补号线程调用。集成模式向 MDS 申请 image_id，独立模式本地递增。
    uint64_t GenerateVolumeId();

    // 盘号由 MDS 分配，独立模式本地递增。
    uint64_t GenerateDiskId();

    // 后台预取卷号，池满时休眠，取号失败后等下一次请求再尝试。
    void EnsureAvailableVolumeIds();

    // 盘号池由 pending_disc_mutex_ 保护，远端按需申请，本地批量预取。
    void EnsureAvailableDiskIds();

    // 更新任务状态；终态保护（FINISH/FAILED 不再回退中间态）。
    bool MarkTaskState(uint64_t task_id, WR_task::WRTaskState new_state);

    // 置 FAILED 终态并写入细分错误码 + 上下文；终态保护；同步记录最近一次失败。
    bool MarkTaskFailed(uint64_t task_id,
                        volumemanager::ErrorCode code,
                        const std::string& detail = "");

    // 任务 attempt_count 是否已达上限（防止重试风暴）。
    bool ShouldGiveUpRetry(uint64_t task_id) const;

    volumemanager::ErrorCode RetryBusyImages(
        const std::function<volumemanager::ErrorCode()>& operation);

    // 按本轮清理时间追加到 log/task_done_YYYYMMDD.log，保留当天及前 29 个本地自然日。
    // 写入失败仅记录 sidecar 原因，不影响清理主流程。
    void AppendTaskLogs(const std::vector<WR_task::WRTask>& tasks, uint64_t now_ms);

    // 准备任务 READY 后触发完成回调：读取 task_id 对应任务，组装 PreparedFileReadyEvent
    // 交给已注册的回调（session_id==0 或未注册回调时静默跳过）。
    // 只用 task_id 重新取任务，不使用可能已被 Update(std::move(...)) 移空的本地副本。
    void NotifyPreparedFileReady(uint64_t task_id);

    // 准备和会话引用归零后结束业务任务，最后一个共享引用退出后删除产物。
    void CleanupPreparedArtifact(uint64_t task_id);

    // 单线程恢复 READY 共享关系，清理无人认领的读取产物，再启动工作线程重提等待任务。
    volumemanager::ErrorCode RestoreReadyRead(const WR_task::WRTask& task);
    void CleanupOrphanReadArtifacts();
    // #endregion

    // #region 7. 线程主体（进程循环）

    // 消费 cd_read_task_queue_，把 CD_READ 任务提交给 cd_manager。
    void CDReadTaskProcessor();


    // 按交接序号检查卷清单、上报文件入口并持久化排盘结果。
    void ProcessPackResults();

    // 消费 cd_burn_task_queue_，将刻录任务提交给 cd_manager。
    void CDBurnTaskProcessor();

    // 并行从热节点下载到 raw，接收结束后在归档线程内完成批尾封卷与封盘。
    void ArchiveTaskProcessor();

    // 清理线程主体：周期性扫描 task_map_，移除 FINISH 终态任务（含 inode 索引清理）。
    void CleanupTaskProcessor();
    // #endregion

    // #region 8. cd_read 线程辅助与回调

    struct CDReadTask;
    volumemanager::ErrorCode OnVolumesRequired(const std::vector<uint64_t>& volumes) override;
    volumemanager::ErrorCode OnReadFinished(const volumemanager::ReadReport& report) override;
    CDReadTask* FindCDRead(uint64_t task_id);
    // 真实装盘占用共享光驱时不能阻塞刻录。仿真器的独立流线程不占用光驱。
    enum class ReadDrive { Simulated, Mounted };
    bool OnCDReadReady(uint64_t task_id, ReadDrive drive);
    bool OnCDReadData(uint64_t task_id, const uint8_t* data, size_t size);
    void OnCDReadComplete(const cd_manager_sim::ReadCompleteEvent& event);
    void SubmitCDRead(std::list<CDReadTask>& task);
    void FinishCDRead(CDReadTask& task);
    void NotifyReadSpace();
    // #endregion

    // #region 9. 压缩 / 打包与封盘

    // 卷管理器在封卷前申请卷号，发布后以回调返回值确认卷目录的交接。
    volumemanager::ErrorCode RequestVolumeId(uint64_t& volume_id) override;
    volumemanager::ErrorCode OnPackFinished(const volumemanager::PackReport& report) override;

    // 上报完整文件和跨卷尾卷的 inode，保留 MDS 实际更新数供确认。
    PackReportOutcome ReportPackedInodes(uint64_t volume_id, const std::vector<uint64_t>& inodes);

    volumemanager::ErrorCode FlushArchiveTail();
    bool ProcessArchiveFlush(uint64_t task_id);

    // 顺序积累已上报卷。重启时由交接记录和上报回执重放，封盘时才固化布局。
    volumemanager::ErrorCode AccumulatePackedImage(const ReadyVolume& ready);
    volumemanager::ErrorCode SealPendingDiscAndSubmitBurn();
    // 调用方持有 pending_disc_mutex_，直到元数据定稿、任务入队和清空待封盘集合。
    volumemanager::ErrorCode SealPendingDiscLocked();
    volumemanager::ErrorCode CheckPendingDiscLocked();
    uint64_t DiscDataCapacity(uint64_t count) const;
    bool CanAppendToDiscLocked(uint64_t aligned_bytes) const;
    void ClearPendingDiscLocked();
    // 仅在已排盘卷无法再靠正常刻录释放空间时使用。blocked 指本次交接空间不足的卷目录。
    volumemanager::ErrorCode SealUnderPressureLocked(const std::string& blocked = {});
    uint64_t CreateDiscBurnTask(uint64_t disc_id, const std::vector<DiscImageEntry>& entries, uint64_t bytes);
    // #endregion

    // #region 10. 刻录与物化

    // 请求按盘提供数据源。把输出回调交给光盘库后，节点不持有驱动或仿真文件句柄。
    cd_manager_sim::BurnRequest MakeBurnRequest(const WR_task::WRTask& task);
    bool SubmitCDBurnTaskToCDManager(const WR_task::WRTask& task);
    void OnCDBurnComplete(const cd_manager_sim::BurnCompleteEvent& event);

    // 流输出成功只提供摘要。光盘库确认成功后才持久化，并移交给单个后台线程。
    struct BurnResult {
        uint64_t task_id = 0;
        uint64_t disc_id = 0;
        std::vector<DiscImageEntry> entries;
        bool persisted = false;
        bool reported = false;
    };
    bool SaveBurnResult(const BurnResult& result) const;
    bool LoadBurnResult(uint64_t id, BurnResult& result) const;
    void QueueBurnResult(BurnResult result, unsigned delay_seconds = 0);
    void BurnResultProcessor();
    using BurnReporter = std::function<bool(const std::string&, const std::vector<DiscImageEntry>&)>;
    bool FinalizeBurn(BurnResult& result, const BurnReporter& report);

    // 第二次上报（镜像 → 光盘）：把本盘包含的全部镜像上报给 MDS。
    // 集成模式同步上报 MDS；独立模式只输出日志
    // （格式与 proto 字段对齐：disc_id + image_ids）。
    bool ReportImagesBurnedToDisc(const std::string& disc_id,
                                  const std::vector<DiscImageEntry>& entries);
    // #endregion

    // #region 11. 归档下载与背压

    uint64_t RawCacheLimit() const;
    ArchiveBackpressureState GetArchiveBackpressureState() const;
    bool ArchiveWriteThrottled(uint64_t write_bytes) const;
    bool WaitIfArchiveDownloadThrottled();
    // blocked 为空时等待可继续下载的容量，否则等待足以接管指定目录的实际空间。
    volumemanager::ErrorCode WaitForWriteSpace(const std::string& blocked);
    void NotifyArchiveCompressionProgress();
    bool ArchiveFailure(const char* reason, const std::string& detail = {});

    // 向 scheduler 拉取全量节点视图并建立热节点地址映射。
    bool BuildNodeAddressMap(std::unordered_map<std::string, std::string>* out);
    struct ArchiveRpc;
    friend class ArchiveDownloads<ArchiveRpc>;
    // 同一批内按热节点、文件分配 RPC。停机时保留未完成的文件供原有断点逻辑保存。
    bool DownloadArchiveBatch(const std::unordered_map<std::string, std::string>& addresses);
    // #endregion

private:

    // 状态查询在 Run 前和 Shutdown 后也需要卷容量。
    const volumemanager::VolumeManagerOptions volume_options_;
    // 每次调卷只有一个上下文。提交、传输和完成在三条链表间转移同一个节点。
    std::mutex cd_read_mutex_;
    std::condition_variable cd_read_cv_;
    std::list<CDReadTask> cd_read_task_queue_, cd_read_active_, cd_read_completed_;
    std::list<CDReadTask> cd_read_waiting_for_space_;
    std::unordered_map<uint64_t, std::list<CDReadTask>::iterator> cd_read_by_id_;
    bool cd_reads_closed_ = false;
    // 等待归档消费线程处理的任务队列（MDS 下发的批次）。
    ArchiveRequestQueue* archive_task_queue_;
    // scheduler 服务地址，构造注入；供归档线程查询节点视图。
    std::string scheduler_addr_;
    // 出站 scheduler channel：仅归档线程访问，懒初始化；RPC 失败时 reset 以便下批重建。
    std::unique_ptr<brpc::Channel> scheduler_channel_;
    // real_node 出站 channel 缓存（key = node_address）：仅归档线程访问，懒初始化。
    std::unordered_map<std::string, std::unique_ptr<brpc::Channel>> data_node_channels_;
    // 等待提交 cd_manager 的刻录任务队列。
    WR_task::WRTaskQueue* cd_burn_task_queue_;
    // 任务元数据索引（按 task_id）。
    WR_task::WRTaskMap* task_map_;

    // 准备完成回调；仅 Run() 之前的 SetPreparedFileReadyCallback 写入，之后只读。
    PreparedFileReadyCallback prepared_file_ready_callback_;

    // 读会话表：read_handle -> 会话，并跟踪每个任务的读取引用数。
    ReadSessionTable read_sessions_;

    // 入口卷号和 inode 决定产物路径。同一路径只允许一份相同版本和大小的产物。
    using ReadKey = std::pair<uint64_t, uint64_t>;
    struct SharedRead {
        explicit SharedRead(const WR_task::WRTask& task)
            : execution_id(task.task_id), size(task.expected_file_size),
              has_version(task.has_file_version), version(task.file_version) {}
        bool Matches(const WR_task::WRTask& task) const {
            return size == task.expected_file_size && has_version == task.has_file_version &&
                   (!has_version || version == task.file_version);
        }
        uint64_t execution_id;
        uint64_t size;
        bool has_version;
        uint64_t version;
        std::unordered_set<uint64_t> tasks;
        std::shared_ptr<ReadArtifact> artifact;
        bool removing = false;
        bool retry_remove = false;
    };
    std::mutex prepared_mutex_;
    std::map<ReadKey, SharedRead> shared_reads_;
    volumemanager::ErrorCode SubmitFileRead(WR_task::WRTask task);
    void TryRemoveArtifact(const ReadKey& key);
    void RetryArtifactCleanup();

    // 启动前恢复、停机后快照。运行期间补号线程和打包回调共用这把锁。
    std::queue<uint64_t> available_volume_ids;
    std::mutex volume_id_mutex_;
    std::condition_variable volume_id_cv_;
    volumemanager::ErrorCode volume_id_status_{volumemanager::ErrorCode::MANAGER_NOT_READY};
    uint64_t volume_id_rpc_id_{0};  // 在途补号 RPC 的 brpc::CallId，停机时用于取消
    uint64_t disk_id_rpc_id_{0};  // 封盘申请盘号时的在途 RPC
    uint64_t burn_report_rpc_id_{0};  // 刻录结果上报，由 volume_id_mutex_ 保护
    uint64_t pack_report_rpc_id_{0};  // 首次上报使用独立句柄，同样由 volume_id_mutex_ 保护
    // 光盘 ID 仍在封印时取队首，元数据定稿成功后才 pop。
    std::queue<uint64_t> available_disk_ids;
    // 两个可用 ID 池共用的容量上限（OPTICAL_ARCHIVE_AVAILABLE_ID_COUNT）。
    uint8_t available_id_count_{0};

    // 负责缓存未命中的底层光盘读 / 刻录调度。
    std::unique_ptr<cd_manager_sim::CDManager> cd_manager_;

    // 卷镜像目录的容量管理 + LRU 淘汰；InitializeDir 阶段构造。
    std::unique_ptr<space_manager::SpaceManager> space_manager_;

    // 回调使用的交接记录和有序通知。生命周期覆盖卷管理器内部的打包线程。
    PackHandoff pack_handoff_;
    // 单个打包令牌最多留下一个已发布但尚未交接的卷，由归档线程先于新下载重投。
    std::optional<volumemanager::PackReport> published_pack_;
    bool resume_archive_flush_{false};

    // 在启动节点线程前配置好 input/、temp/、read/，在线程退出后释放。
    std::unique_ptr<volumemanager::VolumeManager> volume_manager_;

    // 后台工作线程：卷号预取 / 打包结果 / 调卷 / 刻录 / 归档。
    std::thread volume_id_thread_;
    std::thread pack_result_thread_;
    std::thread cd_read_task_thread_;
    std::thread cd_burn_task_thread_;
    std::thread burn_result_thread_;
    std::thread archive_task_thread_;
    // 清理线程：周期性移除 task_map_ 中的 FINISH 终态任务。
    std::thread cleanup_thread_;

    // 全局停止标志。
    std::atomic<bool> stop_requested_{false};
    // 异步任务 ID 单调递增计数器。
    std::atomic<uint64_t> next_task_id_{1};
    // 本地 volume_id（对应 MDS image_id）单调递增计数器。
    std::atomic<uint64_t> next_volume_id_{1};
    // 本地 disk_id（对应 MDS disc_id）单调递增计数器。
    std::atomic<uint64_t> next_disk_id_{1};
    // 仅供 Scheduler 观测，不参与下载/压缩/刻录决策；覆盖队列与当前在途批次。
    std::atomic<uint64_t> telemetry_archive_batches_{0};
    std::atomic<bool> telemetry_metadata_ready_{false};
    // 独立记录盘片索引是否完整重建；不可把“部分索引”作为完整空清单提供给 MDS。
    std::atomic<bool> telemetry_archive_index_ready_{false};

    // pending_disc_mutex_ 保护当前盘的交接顺序、卷号索引和已对齐数据量。
    // 盘元数据区可能随条目数增长，各卷绝对偏移只在封盘时确定。
    struct PendingDiscEntry {
        uint64_t volume_id;
        uint64_t image_size_bytes;
        uint32_t metadata_crc;
        uint32_t plan_crc;
    };
    std::vector<PendingDiscEntry> pending_disc_entries_;
    std::unordered_map<uint64_t, size_t> pending_disc_index_;
    uint64_t pending_disc_data_bytes_{0};  // 包含卷尾与对齐填充，不含盘头和盘元数据
    // 已封盘但未完成释放的卷，不能再次积累到新盘。
    std::unordered_map<uint64_t, uint64_t> sealed_volume_sizes_;
    friend struct DiscAssemblyTest;
    std::mutex pending_disc_mutex_;

    // 首次处理和失败重试按到期时间取出，单盘上报故障不阻塞后续盘的刻录提交。
    mutable std::mutex burn_result_mutex_;
    std::condition_variable burn_result_cv_;
    std::unordered_map<uint64_t, BurnResult> streamed_discs_;
    std::multimap<std::chrono::steady_clock::time_point, BurnResult> burn_results_;
    std::string burn_result_error_;

    // node_discs_meta 的内存索引：volume_id → 镜像在已刻录光盘中的位置。
    // 读回时据此定位 vdisc 文件与复制区间；由 BurnResultProcessor 在追加元数据后同步。
    std::unordered_map<uint64_t, DiscImageLocation> disc_image_index_;
    std::mutex disc_image_index_mutex_;
    // 只有确实读到残块时，才允许用相符的成功回执补全索引尾部。
    std::optional<size_t> disc_index_tail_;

    // InitializeDir 派生的七个子目录路径。
    std::string root_dir_;
    std::string input_file_dir_;
    std::string temp_dir_;
    std::string image_dir_;
    std::string read_dir_;
    std::string disc_sim_dir_;
    std::string meta_dir_;
    std::string log_dir_;

    // 启动时由标准卷容量换算的 image_dir 字节上限。
    uint64_t capacity_bytes_{0};

    // 构造函数给出的光盘打包参数：单张光盘容量上限（字节）、单张光盘标准镜像数基线、
    // 光盘数据块对齐大小（字节）。standard_images_per_disc 仅作元数据区预留基线，
    // 不作硬上限；实际容纳镜像数以 disc_capacity_bytes 为准。
    uint64_t disc_capacity_bytes_{0};
    uint32_t standard_images_per_disc_{0};
    uint64_t disc_block_size_bytes_{0};

    // 光盘库/模拟参数（构造注入，运行期不变），InitializeDir 时下发给 cd_manager。
    cd_manager_sim::CDManagerConfig cd_manager_config_{};

    // 数据面指标采集器（延迟注入，须在 Run() 之前经 SetMetricsCollectors 设置）。
    // 指针在 Run() 前确定、运行期不变；采集器内部自带锁，跨线程写入安全。
    zb::metrics::NodeMetricsCollector* metrics_cache_hit_{nullptr};
    zb::metrics::NodeMetricsCollector* metrics_disc_{nullptr};

    // 下载软水位。未满容量且没有刻录任务可释放空间时，继续接收以便凑盘。
    uint64_t max_write_bytes_{0};

    // 下载线程按写镜像字节数节流，raw 空间由卷管理器独立控制。
    mutable std::mutex archive_backpressure_mutex_;
    std::condition_variable archive_backpressure_cv_;
    // 等待期间不持有目录锁、任务锁或卷索引锁。
    std::mutex read_space_mutex_;
    std::condition_variable read_space_cv_;
    std::atomic<uint64_t> read_image_epoch_{0};
    std::string archive_failure_;

    // 下载断点：当前未下完的 MDS 请求与其下一个待下载文件下标；阻塞时不丢请求。
    std::optional<SendArchiveMetadataRequest> pending_archive_request_;
    size_t pending_archive_file_index_{0};


    // 只保护状态值。读取归档、刻录、打包等组件的详情前须先释放此锁。
    mutable std::mutex status_mutex_;
    StatusSnapshot status_;

    // 单任务重试上限；超限后由 ShouldGiveUpRetry 强制置 FAILED。
    static constexpr uint32_t attempt_count_max_ = 32;

    // 客户端读会话和归档下载的单次读取上限，须 > 0。
    static constexpr uint32_t kMaxReadBytes = 4 * 1024 * 1024;

    // 读产物有效期：READY 后保留 2 小时；到期且无读取引用时由清理线程回收产物。
    static constexpr uint64_t kReadTaskTtlMs = 2ull * 60ull * 60ull * 1000ull;

    // 清理线程扫描间隔：每 10 分钟移除一次 task_map_ 中的 FINISH 任务。
    static constexpr std::chrono::seconds cleanup_interval_ = std::chrono::seconds(600);

};

}  // namespace optical_node_manager
