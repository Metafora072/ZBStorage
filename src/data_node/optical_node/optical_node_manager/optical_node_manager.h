#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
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
class OpticalNodeManager {
public:
    // #region 1. 构造 / 析构

    // volume_options 指定单卷容量、临时盘倍率、写缓存、分片参数和工作线程数。
    // root_dir / capacity_in_images / available_id_count 为启动所需的工作目录、
    // image_dir 镜像数上限与可用 ID 池容量上限（volume_id / disk_id 两个池共用该上限）。
    // disc_capacity_bytes / standard_images_per_disc / disc_block_size_bytes 为光盘有关参数
    // （单张光盘容量上限、标准镜像数基线、数据块对齐大小）。
    // max_write_images 为下载侧背压阈值：image_dir 中允许同时存在的写镜像数上限，
    // 超过即暂停下载原始文件（须大于单盘可容纳的镜像数，否则无法封盘）。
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
                       cd_manager_sim::CDManagerConfig cd_manager_config);

    // Configure before Run; empty address retains standalone local-ID mode.
    void ConfigureArchiveMds(const std::string& address, const std::string& node,
                             const std::string& node_address);
    ~OpticalNodeManager();

    OpticalNodeManager(const OpticalNodeManager&) = delete;

    OpticalNodeManager& operator=(const OpticalNodeManager&) = delete;
    // #endregion

    // #region 1. 状态查询

    // 当前运行状态字符串（manager_status::k*）。
    std::string GetStatus() const;

    // 简化判断：等价于 GetStatus() == kRunning。
    bool IsReady() const;

    // 在状态字符串后追加最近一次失败原因，仅用于排障 / 日志。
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
    //  未封盘文件集 / 镜像管理表）原子写入 log/runtime_state_snapshot，
    // 供下次 Run() 恢复关机前未完成的任务。快照结束后释放卷管理器。
    //
    // 幂等：已 STOPPED 或从未 Run 过时直接返回 true。
    // kStartFailed 下只收尾不落盘——此时 runtime_state_snapshot 可能仍是上次未消费的
    // 快照，用当前空状态覆盖会让下次启动丢失可恢复状态。
    // 落盘失败不影响关机（原因记入 last_sidecar_failure_reason_buf_）。
    bool Shutdown();
    // #endregion

    // #region 5. 对外接口（归档下发 / 数据面读写）

    // 接收 MDS 下发的一批归档文件信息（对应 OpticalNodeService.SendArchiveMetadata）。
    // 仅校验并入队 archive_task_queue_，立即返回；由 archive_task_thread_ 异步逐个按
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
    // 仅对 READY 的 READ 任务有效；不触发新准备、不等待未完成任务；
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
    // 只删除读会话并减少读取引用；不释放准备引用、不清理产物，
    // 因此 close 后仍可对同一 READY 任务再次 AcquireReadSession。
    volumemanager::ErrorCode ReleaseReadSession(uint64_t read_handle);

    // 释放本轮准备的准备引用（对应 OpticalNodeService.ReleasePreparedRead）。
    // 之后不再接受该任务的新 AcquireReadSession；已有读会话继续可读。
    // 准备引用与读取引用都归零时清理本次准备的临时产物。
    volumemanager::ErrorCode ReleasePreparedRead(uint64_t task_id);

private:
    std::string archive_mds_address_, archive_node_id_, archive_node_address_;
    uint64_t AllocateArchiveId(bool image);
    volumemanager::ErrorCode FlushArchiveTail();

    // #endregion

    // #region 1. 状态设置

    // 原子地更新 status_ 与 last_status_reason_；提供稳定的字符串生命周期。
    void SetStatus(const std::string& new_status, const std::string& reason = std::string());
    // #endregion

    // #region 2. 生命周期（启动 / 关机）

    // 启动 cd_manager 与后台工作线程；任一失败回滚并返回 false。
    bool StartBackgroundWorkers();

    // 请求后台线程退出并完成资源回收。
    void StopBackgroundWorkers();
    // #endregion

    // #region 3. 初始化与目录

    // 规范化 root_dir_，创建七个子目录并初始化底层组件；失败回滚本次新建的目录。
    bool InitializeDir();

    // 三个管理器全部就绪后再交给节点。image/ 由空间管理器管理。
    bool InitializeManagers();

    // 倒序删除 InitializeDir 内部本次新建的目录；非空 / 无权限时静默跳过。
    void RollbackCreatedDirs(const std::vector<std::string>& created_dirs);

    // 从 meta/node_discs_meta 重建「镜像 → 光盘」定位索引 disc_image_index_：
    // 按「32B 块头 + N×128B 记录」顺序扫描追加块，恢复 volume_id → vdisc 偏移。
    // 文件不存在（首次启动）视为空索引；尾部截断 / 块头损坏时保留已解析部分，
    // 只写 sidecar 原因，不阻塞启动。
    void RebuildDiscImageIndex();
    // #endregion

    // #region 4. 运行期状态持久化与恢复（含已刻录光盘索引）

    // 把运行期内存态序列化为 log/runtime_state_snapshot（先写 .tmp 再 fsync + rename，
    // 中断只会留下 .tmp，不会产生半截快照）。
    // 仅 Shutdown 调用，此时全部后台线程已 join、cd_manager 已 Stop，无并发写入，
    // 因此各容器可直接快照而无需逐字段加锁。
    // 失败返回 false，原因写在 last_sidecar_failure_reason_buf_，不影响关机流程。
    bool PersistRuntimeState();

    // 读回 meta/pending_disc_meta，恢复 pending_disc_entries_（未封盘光盘的镜像集合）。
    // 文件不存在（首次启动 / 关机时没有待封盘镜像）视为空集，不是错误。
    // 其中每条镜像是否仍在磁盘上，由 ReconcileAndReplay 后续核对。
    void LoadPendingDiscMeta();

    // 读回 log/runtime_state_snapshot，恢复关机前的内存态：任务表 / 三个任务队列 /
    // ID 计数器与可用 ID 池 / 归档队列与下载断点 / 卷读索引 / 未封盘文件集 / 镜像管理表。
    // 成功后把快照改名为 .loaded，保证只重放一次。返回是否载入了快照。
    //
    // 快照缺失（首次启动 / 上次异常退出）或某段损坏都不阻塞启动：
    // 各段独立解析，坏段丢弃并记 sidecar，其余段照常恢复。
    //
    // 无论有无快照都会执行 ID 计数与可用 ID 池的对齐：若快照缺失而计数器仍从 1 重来，
    // MoveFrom 的 rename 会直接覆盖 image/ 中已有的 volume_<id>.vimg，故对齐是必须的。
    RuntimeStateLoadResult LoadRuntimeState();

    // 恢复后的一致性校验与幂等补齐，在 StartBackgroundWorkers() 之前单线程执行。
    // 覆盖三类「磁盘残留但内存态已丢」的场景：
    //   A. 封印后未刻完：meta/disc_<id>_meta 在、vdisc 不在，且没有活跃刻录任务
    //      → 重新提交该盘刻录（写镜像都还在，回调会重新物化 vdisc）；
    //   B. 物化完成但索引缺失：vdisc 在、node_discs_meta 未登记 → 补登记并同步内存索引，
    //      顺带补一次写镜像释放（物化中途释放失败时留下的残项）；
    //   C. 半截物化：disc_<id>.vdisc.tmp 残留 → 删除；
    //      若该盘的部分卷镜像已被释放（物化中途进程消失），数据不可恢复 → 只记 sidecar。
    void ReconcileAndReplay();

    // 把一张光盘登记进「已刻录光盘」索引：幂等地追加 meta/node_discs_meta 并同步
    // 内存索引 disc_image_index_。若该盘的全部 volume_id 已按同一 disk_id 登记过
    //（回调被重放 / 崩溃后重跑），跳过追加只同步内存索引。
    // 由 OnCDBurnComplete 与 ReconcileAndReplay 共用，保证两条路径的登记语义一致。
    bool IndexBurnedDisc(uint64_t disc_id,
                         const std::string& disk_id,
                         const std::vector<DiscImageEntry>& entries);

    // 把一张光盘的元数据块（DiscIndexHeader + 镜像记录）以追加方式写入
    // meta/node_discs_meta：记录该盘全部镜像的偏移 / 大小 / SHA-256，供读回时定位。
    // 刻录完成后由 OnCDBurnComplete 调用。
    bool AppendToNodeDiscsMeta(uint64_t disc_id, const std::vector<DiscImageEntry>& entries);
    // #endregion

    // #region 6. ID / 任务状态 / 通用工具

    // 分配单调递增的 task_id。
    uint64_t GenerateTaskId();

    // 本地递增生成一个可用 volume_id（对应 MDS 的 image_id）。
    // MDS 的 AllocateAvailableImageId 尚未实现，暂由节点自行分配作为替代；
    // 本地序号与 MDS 分配的 image_id 数值空间不做隔离，接入 MDS 后需整体替换。
    uint64_t GenerateVolumeId();

    // 本地递增生成一个 disk_id（对应 MDS 的 disc_id）。
    // MDS 的 AllocateAvailableDiscId 尚未实现，且光盘库刻录细节未完善，
    // 该值当前仅作为光盘级刻录任务（DISC_BURN）与超级块的占位标识，
    // 不参与实际调度语义。任务中的 disk_id 字段取其十进制字符串形式。
    uint64_t GenerateDiskId();

    // 取用 volume_id 前补齐 available_volume_ids：元素数少于 available_id_count_ 时，
    // 循环本地生成（GenerateVolumeId），直到达到该数量。
    // 仅 ZipTaskProcessor 调用，单线程访问队列，无需加锁。
    void EnsureAvailableVolumeIds();

    // 取用 disk_id 前补齐 available_disk_ids：元素数少于 available_id_count_ 时，
    // 循环本地生成（GenerateDiskId），直到达到该数量；与 volume_id 池共用同一容量上限。
    // 仅 ZipTaskProcessor 调用（封印的唯一调用方），单线程访问队列，无需加锁。
    void EnsureAvailableDiskIds();

    // 更新任务状态；终态保护（FINISH/FAILED 不再回退中间态）。
    bool MarkTaskState(uint64_t task_id, WR_task::WRTaskState new_state);

    // 置 FAILED 终态并写入细分错误码 + 上下文；终态保护；同步写入 last_failure_reason_buf_。
    bool MarkTaskFailed(uint64_t task_id,
                        volumemanager::ErrorCode code,
                        const std::string& detail = "");

    // 任务 attempt_count 是否已达上限（防止重试风暴）。
    bool ShouldGiveUpRetry(uint64_t task_id) const;

    // image_dir_ 下卷镜像的绝对路径：image_dir_ + "volume_<volume_id>.vimg"。
    std::string VolumeImagePath(const std::string& volume_id) const;

    // 把 volume_id 对应读镜像的 LRU 访问时间推前（命中后推迟淘汰）。
    // 解析失败 / 未登记时静默跳过（best-effort）；调用方需已持有 space_manager_ 的读锁。
    void TouchVolume(const std::string& volume_id);

    // 把即将被清理的终态任务摘要追加写入 log_dir_/task_done_<yyyymmdd>.log；
    // 同一天追加，文件不存在时新建。写入失败仅记录 sidecar 原因，不影响清理主流程。
    void AppendTaskDoneLog(const WR_task::WRTask& task);

    // 准备任务 READY 后触发完成回调：读取 task_id 对应任务，组装 PreparedFileReadyEvent
    // 交给已注册的回调（session_id==0 或未注册回调时静默跳过）。
    // 只用 task_id 重新取任务，不使用可能已被 Update(std::move(...)) 移空的本地副本。
    void NotifyPreparedFileReady(uint64_t task_id);

    // 准备引用与读取引用都归零后清理该任务的准备产物：
    // unlink 提取出来的临时文件，并把任务置 FINISH（交由清理线程移除记录）。
    // 只清理本任务产物，不删除光盘归档原件、不改元数据。调用方须已确认引用归零。
    void CleanupPreparedArtifact(uint64_t task_id);

    // 重建阶段（单线程、起线程之前）扫描 read_dir_，删除没有被任何 READ 任务
    // file_path 认领的孤儿产物文件。只删普通文件，不删目录。
    void CleanupOrphanReadArtifacts();
    // #endregion

    // #region 7. 线程主体（进程循环）

    // 消费 cd_read_task_queue_，把 CD_READ 任务提交给 cd_manager。
    void CDReadTaskProcessor();

    // 消费 zip_task_queue_：READ 走缓存 / MountVolume / 异步等待；WRITE 走压缩封装。
    void ZipTaskProcessor();

    // 消费 cd_burn_task_queue_，将刻录任务提交给 cd_manager。
    void CDBurnTaskProcessor();

    // 消费 archive_task_queue_：每批次重建节点映射，逐文件从 real_node 下载并重组为
    // input_file_dir_/<inode_id>.archive，再建 WRITE 任务入 zip_task_queue_。
    void ArchiveTaskProcessor();

    // 清理线程主体：周期性扫描 task_map_，移除 FINISH 终态任务（含 inode 索引清理）。
    void CleanupTaskProcessor();
    // #endregion

    // #region 8. cd_read 线程辅助与回调

    // 构造一个 CD_READ 任务（光盘库读请求）并登记入 task_map_ / cd_read_task_queue_；
    // 仅 ZipTaskProcessor 调用（单线程），无需加锁。
    void EnqueueCDReadTask(const std::string& disk_id, const std::string& volume_id);

    // 把 CD_READ 任务包装为 cd_manager 的 ReadRequest 并提交。
    bool SubmitCDReadTaskToCDManager(const WR_task::WRTask& task);

    // cd_manager 读完成回调（对应 CD_READ 任务）：镜像转移 + 触发按卷批量读。
    void OnCDReadComplete(const cd_manager_sim::ReadCompleteEvent& event);
    // #endregion

    // #region 9. 压缩 / 打包与封盘

    // 封装触发后调用：扫描 temp_dir_ 剩余 temp_*.compressed，与待打包集合 diff，
    // 从集合移除本次已打包的 inode_id，并把 volume_id → inode_ids 对应关系打印到控制台
    // 集成模式同步上报 MDS，返回 false 表示上报失败。
    bool ReportPackedInodes(const std::string& volume_id);

    // 把已登记到 image_dir_ 的写镜像纳入待打包光盘：
    //   1) 计算 vimg 实大小与 SHA-256，构造 DiscImageEntry；
    //   2) 若加入后超出光盘容量，先把当前待打包集合封印为一张光盘
    //      （见 SealPendingDiscAndSubmitBurn）；
    //   3) 追加进 pending_disc_entries_，按光盘布局回填 aligned_size_bytes /
    //      offset_in_disc，并原子重写 meta/pending_disc_meta。
    // 仅 ZipTaskProcessor 调用（单线程）；失败返回对应错误码。
    volumemanager::ErrorCode AccumulatePackedImage(const std::string& image_path,
                                                   uint64_t volume_id);

    // 把 pending_disc_entries_ 按「元数据区头 + 定长记录」编码后写入
    // meta/pending_disc_meta；先写 .tmp 再 rename，避免中断后留下半截元数据。
    volumemanager::ErrorCode PersistPendingDiscMeta();

    // 把当前待打包集合封印为一张光盘：分配 disk_id、定稿该盘元数据（按布局回填
    // 偏移）并改名为 meta/disc_<disk_id>_meta，随后提交光盘级刻录任务（DISC_BURN）；
    // 成功后清空 pending_disc_entries_。
    // 注意：光盘文件（vdisc）此时**不**生成——镜像数据在刻录完成回调
    // OnCDBurnComplete 中逐个写入 vdisc 并逐个释放，见 WriteVdiscAndReleaseImages。
    // 仅 ZipTaskProcessor 调用（单线程）。
    volumemanager::ErrorCode SealPendingDiscAndSubmitBurn();
    // #endregion

    // #region 10. 刻录与物化

    // 把 WRTask 包装为 cd_manager 的 BurnRequest 并提交（含真实文件大小）。
    bool SubmitCDBurnTaskToCDManager(const WR_task::WRTask& task);

    // cd_manager 刻录完成回调：释放对应写镜像。
    void OnCDBurnComplete(const cd_manager_sim::BurnCompleteEvent& event);

    // 把 [超级块][元数据区][镜像数据区] 拼接为一个光盘文件，边写边释放：
    // 每写入一个镜像后立即调用 RemoveWriteImage 删除 image_dir_ 内的 vimg 副本。
    // 镜像按 entries 顺序从 image_dir_ 逐个读取；先写 .tmp 再 rename。
    // 由 OnCDBurnComplete（刻录完成）调用。
    bool WriteVdiscAndReleaseImages(const std::string& vdisc_path,
                                    const std::vector<DiscImageEntry>& entries,
                                    uint64_t disc_id);

    // 第二次上报（镜像 → 光盘）：把本盘包含的全部镜像上报给 MDS。
    // 集成模式同步上报 MDS；独立模式只输出日志
    // （格式与 proto 字段对齐：disc_id + image_ids）。
    bool ReportImagesBurnedToDisc(const std::string& disc_id,
                                  const std::vector<DiscImageEntry>& entries);
    // #endregion

    // #region 11. 归档下载与背压

    // 采集一次归档下载背压判定快照：写镜像占用（SpaceManager，内部加读锁）+
    // input/ 未压缩原始文件总量（opendir + stat 粗略估算，不加锁）。
    // 纯查询、无副作用；由归档下载批次在开始前调用，决定是否暂停。
    ArchiveBackpressureState GetArchiveBackpressureState() const;

    // 估算 input_file_dir_ 下未压缩原始文件的总字节数。
    // 粗略估算：并发写入期间 readdir 可能漏项，用于背压判断足够；目录不可读时返回 0。
    uint64_t EstimateInputPendingBytes() const;

    // 归档下载节流：若「本轮配额用尽」或「负载过载」则阻塞，直到被 Zip 压缩完成信号 /
    // Stop 唤醒；唤醒后开启新一轮（配额清零）并从断点继续。
    // 返回 false 表示应当停止（stop_requested_ 或归档队列已关闭）。
    // 仅 ArchiveTaskProcessor 单线程调用。
    bool WaitIfArchiveDownloadThrottled();

    // Zip 每次压缩完成（原始文件已被消化）后递增并唤醒归档线程，作为「流水线前进一步」的信号；
    // 由 ZipTaskProcessor 写入、ArchiveTaskProcessor 读取，访问需持有 archive_backpressure_mutex_。
    void NotifyArchiveCompressionProgress();

    // 向 scheduler 拉取全量节点视图（GetClusterView, min_generation=0）并建立
    // node_id -> node_address 临时映射；仅保留 NODE_REAL 且健康/启用的节点。
    // 成功返回 true；失败返回 false 并写 last_failure_reason_buf_。
    bool BuildNodeAddressMap(std::unordered_map<std::string, std::string>* out);

    // 从 target_node_address 指向的 real_node 下载 file 的全部分片，按绝对偏移直接写入
    // input_file_dir_/<inode_id>.archive 形成完整文件；成功后把相对文件名写入 *out_relative_path。
    // 任一步失败都会清理半成品并返回 false。
    bool DownloadArchiveFile(const ArchiveFileInfo& file,
                             const std::string& target_node_address,
                             std::string* out_relative_path);

    // 为已落盘的归档文件建 WRITE 任务并入 zip_task_queue_；
    // 队列已关闭 / 正在停止时返回 false（调用方负责清理已下载文件）。
    bool SubmitWriteTaskForArchive(uint64_t inode_id, const std::string& relative_path);
    // #endregion

private:

    // 状态查询在 Run 前和 Shutdown 后也需要卷容量。
    const volumemanager::VolumeManagerOptions volume_options_;
    // 等待提交 cd_manager 的光盘库读（镜像加载）任务队列，仅承载 CD_READ。
    WR_task::WRTaskQueue* cd_read_task_queue_;
    // 等待压缩 / 缓存查询的任务队列。
    WR_task::WRTaskQueue* zip_task_queue_;
    // 等待归档消费线程处理的任务队列（MDS 下发的批次）。
    ArchiveRequestQueue* archive_task_queue_;
    // scheduler 服务地址，构造注入；供归档线程查询节点视图。
    std::string scheduler_addr_;
    // 出站 scheduler channel：仅归档线程访问，懒初始化；RPC 失败时 reset 以便下批重建。
    std::unique_ptr<brpc::Channel> scheduler_channel_;
    // real_node 出站 channel 缓存（key = node_address）：仅归档线程访问，懒初始化。
    std::unordered_map<std::string, std::unique_ptr<brpc::Channel>> data_node_channels_;
    // 等待提交 cd_manager 的刻录任务队列，仅承载 CD_BURN。
    WR_task::WRTaskQueue* cd_burn_task_queue_;
    // 任务元数据索引（按 task_id）。
    WR_task::WRTaskMap* task_map_;

    // 准备完成回调；仅 Run() 之前的 SetPreparedFileReadyCallback 写入，之后只读。
    PreparedFileReadyCallback prepared_file_ready_callback_;

    // 读会话表：read_handle -> 会话，并跟踪每个任务的读取引用数。
    ReadSessionTable read_sessions_;

    // 可用 volume_id 的 FIFO 池；容量为 available_id_count_，取用时按需向 MDS 补齐。
    std::queue<uint64_t> available_volume_ids;
    // 可用 disk_id 的 FIFO 池；容量同为 available_id_count_，取用/消费语义与 volume 池一致：
    // 封印时窥视队首，元数据定稿成功后才 pop（见 SealPendingDiscAndSubmitBurn）。
    std::queue<uint64_t> available_disk_ids;
    // 两个可用 ID 池共用的容量上限（OPTICAL_ARCHIVE_AVAILABLE_ID_COUNT）。
    uint8_t available_id_count_{0};

    // 按 volume_id 索引的挂起读任务映射（线程安全）；
    // 用于"卷镜像就绪时批量推进"以及"新读请求搭便车"判定。
    VolumeTaskMap volume_read_index_{};

    // 负责缓存未命中的底层光盘读 / 刻录调度。
    std::unique_ptr<cd_manager_sim::CDManager> cd_manager_;

    // 卷镜像目录的容量管理 + LRU 淘汰；InitializeDir 阶段构造。
    std::unique_ptr<space_manager::SpaceManager> space_manager_;

    // 在启动节点线程前配置好 input/、temp/、read/，在线程退出后释放。
    std::unique_ptr<volumemanager::VolumeManager> volume_manager_;

    // 后台工作线程：光盘库读 / 压缩 / 刻录 / 归档。
    std::thread cd_read_task_thread_;
    std::thread zip_task_thread_;
    std::thread cd_burn_task_thread_;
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

    // 待打包 inode_id 集合：ZipTaskProcessor 在每次 AddFileToCollect 前登记本次 inode，
    // 封装触发后扫描 temp_dir_ 剩余 temp_*.compressed，diff 出本次被打包的 inode_id 并移除。
    // 仅 ZipTaskProcessor 单线程访问，仍加锁以满足线程安全要求。
    std::unordered_set<uint64_t> pending_pack_inode_ids_;
    std::mutex pending_pack_inode_ids_mutex_;

    // 待打包光盘的镜像元数据：按登记顺序积攒，达到光盘容量后由
    // SealPendingDiscAndSubmitBurn 封印为一张光盘。
    // 仅 ZipTaskProcessor 单线程访问，仍加锁以满足线程安全要求。
    std::vector<DiscImageEntry> pending_disc_entries_;
    std::mutex pending_disc_mutex_;

    // node_discs_meta 的内存索引：volume_id → 镜像在已刻录光盘中的位置。
    // 读回时据此定位 vdisc 文件与复制区间；由 OnCDBurnComplete 在追加元数据后同步。
    std::unordered_map<uint64_t, DiscImageLocation> disc_image_index_;
    std::mutex disc_image_index_mutex_;

    // InitializeDir 派生的七个子目录路径。
    std::string root_dir_;
    std::string input_file_dir_;
    std::string temp_dir_;
    std::string image_dir_;
    std::string read_dir_;
    std::string disc_sim_dir_;
    std::string meta_dir_;
    std::string log_dir_;

    // 构造函数给出的 image_dir 镜像数上限，InitializeDir 时下发给 space_manager_。
    uint64_t capacity_in_images_{0};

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

    // 下载侧背压阈值：image_dir 中允许同时存在的写镜像数上限（含「已封印、等刻录释放」的）。
    // 由归档下载批次在开始前检查，超过即暂停下载，等 Zip 压缩 / 刻录释放降低占用。
    uint32_t max_write_images_{1};

    // 归档下载背压：Archive 线程在「本轮下载量达 volume_size」或「负载过载」时在此 CV 等待，
    // 由 Zip 每次压缩完成唤醒、Stop 时唤醒全部。
    std::mutex archive_backpressure_mutex_;
    std::condition_variable archive_backpressure_cv_;
    // 「流水线前进一步」的信号计数：Zip 每完成一次压缩递增。
    // Zip 写、Archive 读，均在 archive_backpressure_mutex_ 保护下访问。
    uint64_t zip_compress_completed_seq_{0};

    // 以下五项仅 ArchiveTaskProcessor 单线程访问，无需加锁：
    // 本轮（自上次唤醒以来）已下载的原始字节数（跨 MDS 批次累计，达 volume_size 即阻塞）。
    uint64_t archive_round_downloaded_bytes_{0};
    // 本轮已成功提交到压缩队列的文件数 + 本轮起点时的压缩进度；
    // 两者配合用于配额判定：等本轮提交的文件都被压缩完即放行（已满足则不空睡）。
    uint64_t archive_round_submitted_tasks_{0};
    uint64_t archive_round_start_seq_{0};
    // 下载断点：当前未下完的 MDS 请求与其下一个待下载文件下标；阻塞时不丢请求。
    std::optional<SendArchiveMetadataRequest> pending_archive_request_;
    size_t pending_archive_file_index_{0};


    // 当前运行状态字符串（manager_status::k*）。
    mutable std::atomic<const char*> status_{manager_status::kUninitialized};
    // 进入当前状态的最近原因。
    mutable std::atomic<const char*> last_status_reason_{""};

    // 持有 SetStatus 写入的字符串，确保发布的指针不会悬空。
    mutable std::string last_failure_reason_buf_;
    mutable std::string status_buf_;

    // 副作用失败（清理残留 unlink 失败等），与主错分流。
    mutable std::string last_sidecar_failure_reason_buf_;

    // 单任务重试上限；超限后由 ShouldGiveUpRetry 强制置 FAILED。
    static constexpr uint32_t attempt_count_max_ = 32;

    // AcquireReadSession 返回给客户端的单次读取上限；须 > 0，会话期间固定。
    static constexpr uint32_t kMaxReadBytes = 4 * 1024 * 1024;

    // 读产物有效期：READY 后保留 2 小时；到期且无读取引用时由清理线程回收产物。
    static constexpr uint64_t kReadTaskTtlMs = 2ull * 60ull * 60ull * 1000ull;

    // 清理线程扫描间隔：每 10 分钟移除一次 task_map_ 中的 FINISH 任务。
    static constexpr std::chrono::seconds cleanup_interval_ = std::chrono::seconds(600);

};

}  // namespace optical_node_manager
