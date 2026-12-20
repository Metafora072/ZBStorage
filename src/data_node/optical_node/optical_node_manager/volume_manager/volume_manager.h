#pragma once

#include "volume_metadata.h"
#include "read_image_usage.h"
#include "error_codes.h"
#include "async_file_io.h"
#include "thread_pool.h"
#include "staging_sync.h"
#include "slice_volume_planner.h"
#include <chrono>
#include <ctime>
#include <list>
#include <set>
#include <memory>
#include "prepared_file.h"
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <atomic>
#include <deque>
#include <optional>
#include <mutex>
#include <condition_variable>
#include <thread>
#include <vector>

/**
 * @file volume_manager.h
 * @brief 卷镜像管理器主接口
 */

namespace volumemanager {

enum class PackTrigger {
    Manual,          // 手动封卷（旧接口保留）
    AutoThreshold,   // 旧阈值触发（保留兼容）
    AutoOverflow,    // 旧溢出触发（保留兼容）
    PoolHighWater,   // 池超过高水位，由后台线程触发
    ForceSeal,       // 强制封卷
    BudgetPressure   // 等待候选额度的切片文件请求释放池占用
};

struct PackReport {
    PackTrigger trigger;
    ErrorCode result;
    uint64_t volume_id;
    std::string volume_path; // 已发布的卷目录，包含 volume.meta、manifest 和只读硬链接
    uint32_t file_count; // 卷内记录数，包含跨卷前卷的记录
    uint32_t handoff_crc = 0;
    uint64_t user_data_size;
    uint64_t image_size = 0;  // 逻辑 V4 镜像长度，不含 manifest
    // 仅含可作为读入口的 inode，按卷内顺序排列。独占前卷或写卷失败时为空。
    std::vector<uint64_t> inode_ids;
    // 写卷时用实际序列化字节、数据区间数和上报名单计算，接收方可直接核对。
    uint32_t ComputeHandoffCrc(uint32_t metadata_crc, uint64_t extent_count) const;
};

class IPackReporter {
public:
    virtual ~IPackReporter() = default;
    // 同步分配唯一的非零卷号。回调期间可查询管理器状态，并发封卷等待当前卷完成。
    virtual ErrorCode RequestVolumeId(uint64_t& volume_id) = 0;
    // report.result 是写卷结果。对成功报告返回 SUCCESS 即接管卷目录及清理责任；
    // 确认丢失时可能收到相同报告，应先按卷号核实已接管的目录。
    virtual ErrorCode OnPackFinished(const PackReport& report) = 0;
};

struct ReadReport {
    uint64_t task_id = 0;
    uint64_t volume_id = 0; // 入口卷，跨卷文件为尾卷
    uint64_t inode_id = 0;
    uint64_t file_size = 0; // 成功时为完整文件的原始字节数
    ErrorCode result = ErrorCode::READ_FAILED;
    std::string prepared_path; // 仅成功时有效，指向单帧文件或分片目录
};

class IReadReporter {
public:
    virtual ~IReadReporter() = default;
    // 不同任务可并发回调，参数只在调用期间有效。回调中不可销毁管理器。
    // 多个任务共享同一轮调卷。受理整批后立即返回，加载完成时逐卷通知落盘或失败。
    virtual ErrorCode OnVolumesRequired(const std::vector<uint64_t>& volume_ids) = 0;
    // 仅对成功报告返回 SUCCESS 才接管产物，其他情况由管理器清理。
    virtual ErrorCode OnReadFinished(const ReadReport& report) = 0;
};

struct PackEntry;

// 超出缓存的本地批次逐组等待暂存，整批成功后才允许打包。
struct StagingBatch {
    size_t remaining = 0;
    ErrorCode result = ErrorCode::SUCCESS;
};

struct RawEntry {
    FileMetadata metadata;
    std::vector<uint8_t> data;
    uint64_t admission = 0;
    std::chrono::steady_clock::time_point queued_at{};
    ErrorCode error = ErrorCode::SUCCESS;
    uint64_t quota_needed = 0;
    StagingBatch* batch = nullptr;
    PackEntry* staged = nullptr;
};

struct StagedSlice {
    std::string path;
    uint64_t compressed_bytes;
    StagingRef file;
};

// 小文件暂存段写完后只读。存活条目数与尚未释放的已消费字节由 state_mutex_ 保护。
struct StagingSegment {
    std::string path;
    uint64_t size = 0;
    size_t live = 0;
    uint64_t retired = 0;
};

/**
 * @brief 已压缩条目：打包池与 in-flight 的统一表示
 */
struct PackEntry {
    FileMetadata metadata;
    std::string staging_path;   // 压缩结果临时文件
    uint64_t cost = 0;          // compressed_size + 序列化元数据大小
    uint64_t admission = 0;
    uint32_t first_round = 0;   // 入池时的打包轮次
    std::vector<StagedSlice> frames; // slice 范围内的临时帧，按全文件序号排列
    uint64_t seq = 0;           // 入池序号，保证同轮内顺序稳定
    std::shared_ptr<StagingSegment> segment;
    uint64_t segment_offset = 0;
    StagingRef file; // 普通文件或共享段的同步结果
};

struct CollectFileInfo {
    std::string file_path;
    uint64_t inode_id;
    std::string global_metadata{}; // 上层传入的可选二进制归档数据
};

struct SliceOptions {
    uint64_t slice_bytes = 64ULL << 20;
    uint64_t flight_bytes = 0;  // 0 按窗口和单卷容量选择
    size_t window = 0;          // 0 取写线程池的一半，限于 1～4
    uint64_t threshold_bytes = 256ULL << 20;
};

struct VolumeManagerOptions {
    uint64_t volume_size = 1ULL << 30;
    uint64_t pack_factor = 3;
    SliceOptions slices{};
    uint64_t processing_bytes = 0;       // 0 按普通文件和压缩上界计算
    uint64_t max_raw_cache_bytes = 256ULL << 20;  // 写缓存常开，0 使用默认上限
    // 两个线程池独立配置，显式设为 0 时由对应线程池按硬件并发数选择。
    size_t write_worker_thread_count = 16;
    size_t read_worker_thread_count = 16;
    size_t read_slice_window = 4;        // 单文件并行解码帧数，0 使用默认值，最多占满读线程池
    uint64_t read_processing_bytes = 0;  // 读侧帧头及流式输入、输出缓冲总额，0 按读池大小选择
    uint64_t read_index_cache_bytes = 256ULL << 20; // 读镜像文件索引总预算，0 仅扫描磁盘元数据
};

class VolumeManager;
class SliceCollectHandle;
struct ReadImageRegistry;

// 一个压缩帧的下载缓冲区。网络请求使用文件绝对偏移，可并发、乱序写入。
class RawSliceHandle {
public:
    RawSliceHandle() = default;
    RawSliceHandle(const RawSliceHandle&) = delete;
    RawSliceHandle& operator=(const RawSliceHandle&) = delete;
    RawSliceHandle(RawSliceHandle&&) noexcept = default;
    RawSliceHandle& operator=(RawSliceHandle&&) noexcept = default;

    uint32_t Index() const;
    uint64_t Offset() const;
    uint64_t Size() const;
    ErrorCode Write(uint64_t offset, std::string_view bytes);

private:
    friend class VolumeManager;
    struct State;
    std::weak_ptr<State> state_;
};

// 一次整文件内存接收。不同句柄可并行，同一句柄由调用方串行操作。
// 析构时自动取消尚未提交的接收，管理器销毁后句柄失效。
class CollectHandle {
public:
    CollectHandle() = default;
    ~CollectHandle();
    CollectHandle(const CollectHandle&) = delete;
    CollectHandle& operator=(const CollectHandle&) = delete;
    CollectHandle(CollectHandle&&) noexcept = default;
    CollectHandle& operator=(CollectHandle&&) noexcept;

    // 按文件绝对偏移写入 RPC 返回的二进制数据，允许乱序，拒绝越界和重叠。
    ErrorCode Write(uint64_t offset, std::string_view bytes);

private:
    friend class VolumeManager;
    struct State;
    std::weak_ptr<State> state_;
};

// 分批登记镜像时由调用方保留，同一任务串行推进。析构会释放剩余需求并清理未交付的数据。
class FileReadTask {
public:
    FileReadTask();
    // 可选的任务号只用于多帧清单，不参与路径命名或任务互斥。
    explicit FileReadTask(uint64_t task_id);
    ~FileReadTask();
    FileReadTask(const FileReadTask&) = delete;
    FileReadTask& operator=(const FileReadTask&) = delete;
private:
    friend class VolumeManager;
    struct State;
    uint64_t task_id_ = 0;
    std::unique_ptr<State> state_;
    void Reset(bool handed_off);
};

struct StagedSliceRange {
    SliceVolumeRange range;
    std::vector<StagedSlice> frames;
    uint64_t inode = 0;
    uint64_t raw_bytes = 0;
    uint64_t cost = 0;
    StagedSliceRange() = default;
    ~StagedSliceRange();
    StagedSliceRange(const StagedSliceRange&) = delete;
    StagedSliceRange& operator=(const StagedSliceRange&) = delete;
private:
    friend class VolumeManager;
    VolumeManager* owner_ = nullptr; // 拥有尾部时管理器必须仍然存活
};

struct SliceBudgetStats {
    size_t candidates;
    size_t waiting;
    uint64_t candidate_bytes;
    uint64_t flight_reserved;
    uint64_t flight_used;
};

// 本实例处理任务的缓冲区预留，不含驻留的写缓存、Zstd 工作区和临时盘额度。
struct ProcessingMemoryStats {
    uint64_t limit_bytes;
    uint64_t reserved_bytes;
    uint64_t peak_bytes;
};

/**
 * @brief 卷镜像管理器类
 */
class VolumeManager {
public:
    explicit VolumeManager(const VolumeManagerOptions& options);

    /**
     * @brief 构造函数
     * @param volume_size 卷镜像大小限制（字节），默认1GB
     * @param pack_factor 临时盘预算倍率 Z，默认3（temp_budget_ = Z * volume_size）
     * @param processing_bytes 普通文件与分片共用的处理内存上限。0 按一个 256 MiB
     *        普通文件及其压缩上界计算。
     */
    explicit VolumeManager(uint64_t volume_size = 1024 * 1024 * 1024,
                           uint64_t pack_factor = 3, SliceOptions slices = {},
                           uint64_t processing_bytes = 0);

    /**
     * @brief 析构函数
     */
    ~VolumeManager();

    // 调用方停止提交后，在保存节点快照前收齐读取、压缩和打包回调。仅用于停机。
    void Shutdown();

    // 禁止拷贝构造和拷贝赋值
    VolumeManager(const VolumeManager&) = delete;
    VolumeManager& operator=(const VolumeManager&) = delete;

    // 工作目录由上层指定，均无默认值。操作缺少所需目录时返回 INVALID_PATH。
    // 文件采集前设置原始文件目录和临时目录。内存接收仅需临时目录。
    ErrorCode SetInputFileDir(std::string directory);
    // 创建缺失的临时目录，供压缩、封卷及导出卷内索引使用。有待处理写任务时切换目录返回 INVALID_PARAMETER。
    ErrorCode SetTempDir(std::string directory);
    // 解压前设置输出目录。已开始的读取任务继续使用原目录。
    ErrorCode SetReadDir(const std::string& directory);

    /**
     * @brief 将文件纳入待封装文件集
     * @param file_path 文件相对路径
     * @param inode_id 上层指定的 inode；在当前待打包集合内必须唯一
     * @param global_metadata 原样归档的字节串，允许为空或包含零字节
     * @return ErrorCode 操作结果
     */
    ErrorCode AddFileToCollect(const std::string& file_path, uint64_t inode_id,
                               const std::string& global_metadata = {});

    // 每条记录独立携带归档字节。大批次可用 std::move(files) 转移所有权。
    ErrorCode AddFilesToCollect(std::vector<CollectFileInfo> files);

    /**
     * @brief 批量将文件纳入待封装文件集（并行处理，利用线程池加速）
     * 连续普通文件合计超过原始缓存容量时，按字节分组读取并压缩落盘，
     * 整段成功后统一入池，不要求调用方自行拆批。
     * @param file_paths 文件相对路径列表
     * @param inode_ids 上层指定的 inode，与 file_paths 一一对应
     * @return 普通文件读入后自动调度压缩，超限批次等待暂存完成
     */
    ErrorCode AddFilesToCollect(const std::vector<std::string>& file_paths,
                                const std::vector<uint64_t>& inode_ids);

    // 下载前按完整文件大小预留写缓存。与文件采集共享 inode、缓存额度和封卷顺序。
    // RAW_CACHE_FULL 时会唤醒压缩调度，等待额度释放后重试。
    // SLICE_REQUIRED 时使用 BeginSliceCollect 分片接收。此接口不等额度，也不触发压缩。
    ErrorCode BeginCollect(uint64_t inode_id, uint64_t file_size,
                           const std::string& global_metadata, CollectHandle& handle);
    // 覆盖整个文件后移交给后台压缩调度，成功只表示已受理，ForceSeal 等待交付。
    // 数据不完整返回 INVALID_PARAMETER，仍可补写或取消。
    ErrorCode FinishCollect(CollectHandle& handle);
    // 放弃本次接收并释放 inode 和额度。已在等待本次接收的封卷调用返回 READ_FAILED。
    ErrorCode AbortCollect(CollectHandle& handle);

    // 每个实例同时接收一个网络分片文件。重复受理中断文件时校验版本、长度和归档数据。
    // source_version 为热节点文件版本，省略时调用方须保证源文件不变。
    ErrorCode BeginSliceCollect(uint64_t inode_id, uint64_t file_size,
                                const std::string& global_metadata, SliceCollectHandle& handle,
                                uint64_t source_version = 0);
    // 按顺序申请一个帧，可能等待已提交的队首压缩或前卷交接。未提交的帧占满窗口
    // 或其他输入占用缓存时返回 RAW_CACHE_FULL，已全部分配返回 TASK_ALREADY_FINISH。
    ErrorCode AcquireSlice(SliceCollectHandle& handle, RawSliceHandle& slice);
    // 收齐本帧的网络回调后提交。允许帧间乱序，成功后原句柄失效，后台异步压缩。
    ErrorCode SubmitSlice(RawSliceHandle& slice);
    // 收齐已提交任务并将尾部入池。压缩或暂存失败可再次推进，取消会释放未交接的帧。
    ErrorCode FinishSliceCollect(SliceCollectHandle& handle);
    ErrorCode AbortSliceCollect(SliceCollectHandle& handle);

    // 回调在管理器锁外执行。任务绑定受理时的接收方，接收方须存活至最终回调返回。
    // 传入 nullptr 停止受理新任务，已受理的任务仍向原接收方上报。
    void SetReadReporter(IReadReporter* reporter);
    // 先设置读目录并注册回调。任务号非零且在途唯一，SUCCESS 仅表示已受理。
    ErrorCode SubmitRead(uint64_t task_id, uint64_t volume_id, uint64_t inode_id);
    // 异步取消，已开始交接的结果不可撤回。取消完成后上报 TASK_CANCELLED。
    ErrorCode CancelRead(uint64_t task_id);
    // 将加载失败反馈给仍在等待该卷的任务。error 须为失败码。
    ErrorCode NotifyVolumeLoadFailed(uint64_t volume_id, ErrorCode error);
    // 停止异步受理，取消未交接任务并等到回调返回。可重复调用，不能在读回调中调用。
    ErrorCode StopAsyncReads();

    /**
     * @brief 从单卷或尾卷入口还原数据，校验成功后原子发布文件或目录
     * @param volume_id 所属卷，必须为有效卷 ID
     * @param inode_id 卷内 inode
     * @param output_path 单帧返回 v<卷号>_i<inode>.raw，其他文件返回同名目录和 manifest。
     *        仅成功时写入。同一卷号和 inode 有在途或已发布产物时拒绝覆盖。调用方可用 PreparedFile 复用并负责清理。
     * @return ErrorCode 操作结果；volume_id 为 0（未打包）时返回 INVALID_VOLUME_ID
     */
    ErrorCode ReadFile(uint64_t volume_id, uint64_t inode_id, std::string& output_path);

    // 缺卷返回 VOLUME_NOT_FOUND；登记后用同一任务重试，可复用已验证的帧。
    ErrorCode ReadFile(uint64_t volume_id, uint64_t inode_id, std::string& output_path,
                       FileReadTask& task);

    /** @brief 查询指定分片的元数据。全局元数据从已登记镜像按需读取。 */
    ErrorCode GetFileMetadata(uint64_t volume_id, uint64_t inode_id,
                              FileMetadata& metadata) const;

    /**
     * @brief 读取卷镜像的所有inode和目录文件数据
     * @param volume_id 卷镜像ID
     * @param output_path 输出中间文件的相对路径
     * @return ErrorCode 操作结果
     */
    ErrorCode ReadAllInodesAndDirectories(uint64_t volume_id,
                                           std::string& output_path);

    // 外部通知完整读镜像已落盘。登记驻留，对仍有需求的新镜像建立首次读取保护后唤醒等待者，首次读取才校验并挂载索引。
    ErrorCode RegisterReadImage(uint64_t volume_id, const std::string& image_path);
    // 仅查询上层通知的磁盘驻留记录，不访问文件系统或索引。
    bool IsReadImageOnDisk(uint64_t volume_id) const;
    ReadIndexCacheStats GetReadIndexCacheStats() const;
    ReadImageUsageSnapshot SnapshotReadImageUsage() const;
    // 在驻留表锁外通知，最后一个使用引用释放时传卷号，首次保护因需求归零而解除时传 0。
    void SetReadImageReleaseCallback(std::function<void(uint64_t)> callback);
    // 逐出前复核 BUSY、首次读取保护并阻止新读。删除失败时用原路径重新通知驻留。
    ErrorCode BeginReadImageRemoval(uint64_t volume_id);
    // 外部通知镜像已移出磁盘。先自动卸载索引，再撤销驻留记录。空闲的有效卷号允许重复通知。
    ErrorCode UnregisterReadImage(uint64_t volume_id);

    // ========================================================================
    // 写入侧缓存 API
    // ========================================================================

    /**
     * @brief 设置原始数据内存上限，缩容等待在途接收结束并催促后台压缩
     * @param max_size 最大字节数，0 恢复默认上限 256 MiB
     */
    void SetMaxCacheSize(uint64_t max_size);

    /**
     * @brief 获取普通文件待压缩、压缩中和失败待重试的原始数据字节数
     * @return 字节数
     */
    uint64_t GetCacheSize() const;

    // 尚未计入 GetCacheSize 的在途读取及下载预留字节数，含等待压缩或重试的网络分片。
    uint64_t GetCacheReservedBytes() const;

    // 网络接收遇到额度不足时可限时等待。成功仅表示当前空间足够，仍须重新申请。
    // 超时返回 RAW_CACHE_FULL，后台写入失败时返回对应错误。
    ErrorCode WaitForCacheSpace(uint64_t bytes, std::chrono::milliseconds timeout);

    /**
     * @brief 获取仍占用原始缓存的普通文件数量
     * @return 条目数
     */
    size_t GetCacheFileCount() const;

    std::unordered_map<uint64_t, RawEntry> raw_pending_files_;   // 未压缩条目
    std::unordered_map<uint64_t, PackEntry> pack_pool_;          // 已压缩、待打包条目
    size_t inflight_count_ = 0;                      // 已选批的条目由 BoundWrite 独占
    uint64_t raw_cache_size_;                        // 未压缩条目原始字节数
    uint64_t pool_bytes_ = 0;                        // 池内 Σcost
    uint64_t inflight_bytes_ = 0;                    // in-flight Σcost
    uint64_t staging_bytes_ = 0;                     // 待入池普通条目预留及独占前卷的 staging
    uint64_t residual_bytes_ = 0;                    // 删除失败、尚未结清的文件
    uint64_t volume_size_;                           // 卷镜像大小限制
    uint64_t pack_factor_ = 3;                       // 临时盘预算倍率 Z
    uint64_t temp_budget_ = 0;                       // 临时盘硬预算 = Z * volume_size_
    uint64_t next_seq_ = 0;                          // 入池序号
    uint32_t round_ = 0;                             // 打包轮次

    std::atomic<IPackReporter*> pack_reporter_{nullptr};

    ErrorCode FlushPendingFiles(std::string& output_path);

    /**
     * @brief 生成唯一的卷镜像ID
     * @return volume_id
     */
    uint64_t GenerateVolumeId();

    /**
     * @brief 手动封卷，目录经 PackReport 交付。
     * @param output_path 保留旧接口，调用时清空
     * @return ErrorCode 操作结果
     */
    ErrorCode PackVolume(std::string& output_path);

    /**
     * @brief 强制封卷：等待调用前已受理文件（含 BeginCollect）结束输入并完成全部卷的交接，允许末卷不满
     * @return ErrorCode 操作结果；预算不足且无法继续时返回 TEMP_QUOTA_EXCEEDED
     */
    ErrorCode ForceSeal();

    // ========================================================================
    // 计量与水位数
    // ========================================================================

    /** @brief 条目的卷内占用：压缩后大小 + 序列化元数据大小 */
    uint64_t CostOf(const FileMetadata& metadata) const;

    /** @brief 临时盘当前占用包括暂存、池、在写、残留和分片预留，已发布目录不计入 */
    uint64_t TempBytes() const;

    /** @brief 池高水位由临时盘预算扣除池外占用得到 */
    uint64_t HighWater() const;

    /** @brief 池低水位：高水位的 80% */
    uint64_t LowWater() const;

    /** @brief 池是否高于低水位（内部持 state_mutex_） */
    bool OverLowWater() const;

    /** @brief 通知后台打包线程 */
    void NotifyPacker();

    /** @brief 设置临时盘预算倍率 Z */
    void SetPoolFactor(uint64_t factor);

    /** @brief 池内 Σcost */
    uint64_t GetPoolBytes() const;

    /** @brief 模块临时盘总占用 */
    uint64_t GetTempBytes() const;

    /** @brief 磁盘驻留的读镜像数（含未挂载索引的卷） */
    size_t GetRegisteredReadImageCount() const;

    /** @brief 磁盘驻留的读镜像 ID 列表 */
    std::vector<uint64_t> GetRegisteredReadImageIds() const;

    /** @brief in-flight 条目数 */
    size_t GetInflightCount() const;

    /** @brief 兼容旧调用，目录交付不再预留整卷 */
    uint64_t GetReservedImageBytes() const;

    /**
     * @brief 设置打包回调。无回调时，调用方接管临时目录下以卷号命名的目录。
     * @param reporter 回调实现；其生命周期必须长于 VolumeManager（后台线程会在锁外回调）
     */
    void SetPackReporter(IPackReporter* reporter);

    // 内部切片入口。前卷回调同步消费借用的完整帧；成功返回的尾部拥有 staging 额度。
    using SliceFrontConsumer = std::function<ErrorCode(const StagedSliceRange&)>;
    ErrorCode StageSliceFile(const std::string& path, const FileMetadata& metadata,
                             const SliceFrontConsumer& seal_front, StagedSliceRange& tail);
    void ReleaseSliceRange(StagedSliceRange& tail);
    SliceBudgetStats GetSliceBudgetStats() const;
    ProcessingMemoryStats GetProcessingMemoryStats() const;
    // 同步和异步读取共用的帧头、输入和输出缓冲预留量。Zstd 工作区与索引另计。
    ProcessingMemoryStats GetReadProcessingMemoryStats() const;

private:
    friend class SliceCollectHandle;
    // 受理和所有状态迁移由 state_mutex_ 保护。封卷调用保留状态引用，
    // 即使 inode 已复用，也能读取原任务的最终结果。
    struct Admission {
        uint64_t id = 0;
        std::shared_ptr<CollectHandle::State> receiving; // 收齐前不进入压缩队列
        bool input_done = false;
        bool final_acked = false;
        uint64_t failures = 0;
        ErrorCode last_error = ErrorCode::SUCCESS;
    };
    uint64_t last_admission_ = 0;
    std::unordered_map<uint64_t, std::shared_ptr<Admission>> admissions_;
    std::multiset<uint64_t> seal_cutoffs_;
    uint64_t SealLimitLocked() const;
    bool HasPoolThroughLocked(uint64_t cutoff) const;
    void FailAdmissionLocked(uint64_t inode, uint64_t id, ErrorCode ret);
    void FinishInputLocked(uint64_t inode, uint64_t id, ErrorCode ret, bool retryable);
    class SealScope;
    class SliceSession;
    struct SlicedFile {
        std::string path;
        FileMetadata metadata;
        std::optional<uint64_t> network_version;
        uint64_t network_slice_bytes = 0;
        struct timespec source_mtime{}; // 本地源文件校验，仅保留于中断重试期间
        bool MatchesSource(const struct timespec& mtime) const {
            return source_mtime.tv_sec == mtime.tv_sec && source_mtime.tv_nsec == mtime.tv_nsec;
        }
        std::vector<uint64_t> front_ids;
        uint32_t next_slice = 0; // 已交接前缀的排他上界
        bool running = true;
        bool queued_front = false;
        uint64_t admission = 0;
    };
    std::unordered_map<uint64_t, std::shared_ptr<SlicedFile>> sliced_files_;
    std::shared_ptr<SliceSession> network_session_;
    ErrorCode DrainQueuedFront(const SlicedFile& file);
    ErrorCode AdvanceSliceCollect(SliceCollectHandle& handle, RawSliceHandle* output);
    void EndSliceCollect(std::shared_ptr<SliceSession>& session, ErrorCode result);
    static ErrorCode PrepareCollectMetadata(FileMetadata& metadata, uint64_t inode, uint64_t size,
                                            std::string global_metadata, uint64_t volume_size);
    bool NeedsSlicesLocked(const FileMetadata& metadata) const;
    bool CanReserveRawLocked(uint64_t bytes);
    ErrorCode CacheWaitErrorLocked() const;
    bool InodeBusyLocked(uint64_t inode) const;
    void CacheRawLocked(FileMetadata& metadata, std::vector<uint8_t>& data, uint64_t admission,
                        StagingBatch* batch = nullptr, PackEntry* staged = nullptr);
    ErrorCode ProcessSliced(const std::shared_ptr<SlicedFile>& file);
    void CompleteRecordLocked(uint64_t inode, uint64_t admission, uint64_t volume_id, uint32_t next_slice);
    SliceOptions slices_;
    // 在派发前预留，worker 不持有线程池名额等待内存。计数由 state_mutex_ 保护。
    const uint64_t processing_limit_;
    uint64_t processing_reserved_ = 0;
    uint64_t processing_peak_ = 0;
    static uint64_t ProcessingCost(uint64_t raw_bytes);
    void ReserveProcessingLocked(uint64_t bytes);
    void ReleaseProcessingLocked(uint64_t bytes);
    template<class Cost, class Task>
    ErrorCode RunProcessingTasks(size_t count, Cost cost, Task task);
    std::list<SliceSession*> slice_sessions_; // 已准入的文件，最早的文件享有优先份额
    std::list<SliceSession*> slice_waiters_;
    uint64_t candidate_bytes_ = 0;
    uint64_t flight_reserved_ = 0;
    uint64_t flight_used_ = 0;
    uint64_t general_flight_used_ = 0;
    std::condition_variable budget_cv_;
    size_t pending_ordinary_stages_ = 0; // 已占额度，正在写入或等待批次发布
    bool pack_in_progress_ = false;
    uint64_t pack_failure_epoch_ = 0;
    ErrorCode last_pack_failure_ = ErrorCode::SUCCESS;
    std::atomic<bool> pressure_requested_{false};
    bool CanAdmitSliceLocked() const;
    bool PressurePackLocked() const;
    ErrorCode AdvancePack(PackTrigger trigger);
    /** @brief 写卷结果（仅模块内部使用） */
    struct WriteResult {
        ErrorCode code = ErrorCode::SUCCESS;
        std::string directory;
        uint64_t image_size = 0;
        uint64_t user_data_size = 0;
        uint32_t metadata_crc = 0;
    };

    std::string input_file_dir_;
    std::string temp_dir_;
    std::string read_dir_;
    // 跨卷任务持有弱引用，可在管理器销毁后安全放弃。
    std::shared_ptr<ReadImageRegistry> read_images_;
    mutable std::mutex state_mutex_;   // 保护共享元数据和待打包集合
    // 每次只有一个执行者推进写卷/交接。占用期间没有互斥锁跨越回调。
    class PackTurn {
    public:
        explicit PackTurn(VolumeManager& manager);
        PackTurn(VolumeManager& manager, std::unique_lock<std::mutex>& held);
        ~PackTurn();
        PackTurn(const PackTurn&) = delete;
        PackTurn& operator=(const PackTurn&) = delete;
    private:
        VolumeManager& manager_;
    };
    bool pack_active_ = false;

    struct BoundWrite {
        uint64_t id;
        PackTrigger trigger;
        IPackReporter* receiver;
        std::vector<PackEntry> entries;
    };
    struct Delivery {
        PackReport report;
        IPackReporter* receiver;
        // 受理编号只在本次进程内用于确认和重投。普通卷复用上报名单，前卷独占一卷。
        std::vector<uint64_t> admission_ids;
        uint64_t front_inode = 0;
        uint32_t next_slice = 0;

        uint64_t InodeAt(size_t i) const {
            return front_inode ? front_inode : report.inode_ids[i];
        }
    };
    std::deque<BoundWrite> writes_; // 仅由当前打包执行者推进
    std::optional<Delivery> delivery_; // 已发布目录，按 report.volume_id 确认
    std::unordered_set<uint64_t> writing_ids_; // 阻止外部登记冲突
    std::unordered_set<uint64_t> issued_ids_;  // 已绑定的卷号不能再次分配
    StagingSync staging_sync_;
    ThreadPool write_thread_pool_;     // 归档源文件采集、普通文件及分片压缩
    ThreadPool read_thread_pool_;      // 从已登记的卷镜像读取并解压各帧
    const size_t read_slice_window_;
    static constexpr size_t read_header_bytes = FrameDecodeOptions::header_bytes;
    static constexpr size_t read_frame_bytes = read_header_bytes + FrameDecodeOptions::buffer_limit;
    const uint64_t read_processing_limit_;
    const size_t read_slot_bytes_;
    uint64_t read_reserved_ = 0;
    uint64_t read_peak_ = 0;
    size_t ReserveReadLocked(size_t slots);
    void ReleaseReadLocked(size_t slots);

    using VolumeWaiters = std::list<uint64_t>; // 按开始等卷的顺序保存任务号
    struct AsyncRead {
        AsyncRead(uint64_t task_id, uint64_t volume_id, uint64_t inode_id, IReadReporter* receiver)
            : progress(task_id), report{task_id, volume_id, inode_id, 0, ErrorCode::READ_FAILED, {}},
              reporter(receiver) {}

        FileReadTask progress;
        ReadReport report;
        IReadReporter* reporter;
        std::atomic<ErrorCode> failure{ErrorCode::SUCCESS};
        enum class Phase { Runnable, Reading, WaitingVolume, Delivering };
        Phase phase = Phase::Runnable;
        size_t slots = 0; // 派发前预留，回调或等待前归还
        std::unordered_map<uint64_t, VolumeWaiters::iterator> waiting_on; // 反向索引，取消时直接摘除
    };
    // 任务在受理时分配一次节点。两个链表之间用 splice 转移，索引和工作线程引用保持有效。
    using ReadIterator = std::list<AsyncRead>::iterator;
    mutable std::mutex read_mutex_;
    std::condition_variable read_cv_;
    std::condition_variable read_space_cv_;
    std::list<AsyncRead> read_dispatch_queue_; // 正常读取按 FIFO，取消及失败收尾优先
    std::list<AsyncRead> read_inflight_;       // 读取、等卷或交接中
    std::unordered_map<uint64_t, ReadIterator> read_tasks_;
    // 每个缺卷要么等待合批，要么已发起加载。通知只访问对应卷的等待者。
    std::unordered_map<uint64_t, VolumeWaiters> volume_waiters_;
    std::set<uint64_t> pending_read_volumes_;
    std::unordered_map<uint64_t, uint64_t> loading_volumes_; // 卷号 -> 发起该批回调的任务号
    size_t read_jobs_ = 0; // 已取得执行名额的文件数，不含等卷任务
    IReadReporter* read_reporter_ = nullptr;
    bool read_stop_ = false;
    std::thread read_thread_;
    std::thread::id read_thread_id_;
    std::once_flag read_join_once_;
    ErrorCode StartRead(FileReadTask& task, uint64_t volume_id, uint64_t inode_id);
    ErrorCode AdvanceRead(FileReadTask& task, std::string& output);
    void QueueReadLocked(ReadIterator task);
    void FailReadLocked(ReadIterator task, ErrorCode error);
    void ReadLoop();
    void DispatchRead(AsyncRead& task);
    ErrorCode ReadOneVolume(AsyncRead& task);
    void YieldReadLocked(AsyncRead& task, bool waiting);
    void RunRead(AsyncRead& task);
    void FinishRead(AsyncRead& task, ErrorCode result);
    bool IndexReadWaitersLocked(AsyncRead& task);
    void AddReadWaiterLocked(AsyncRead& task, uint64_t volume_id, bool missing);
    void RemoveReadWaitersLocked(AsyncRead& task);
    std::vector<uint64_t> ClaimReadVolumesLocked(const AsyncRead& task);
    void RequestReadVolumes(AsyncRead& task);
    ErrorCode ResolveReadVolumeLocked(uint64_t volume_id, ErrorCode result);

    // 调度线程只负责合批和预留处理额度，压缩工作线程不等待其他线程池任务。
    struct CompressionGroup;
    void CompressionLoop();
    void QueueRawLocked(RawEntry& raw);
    void RetryCompressionLocked(uint64_t cutoff, bool include_errors);
    ErrorCode CompressGroup(const CompressionGroup& group, std::vector<PackEntry>& entries);
    void CompleteCompression(const CompressionGroup& group, std::vector<PackEntry>& entries,
                             ErrorCode result);
    std::deque<RawEntry*> ordinary_ready_, small_ready_;
    uint64_t small_bound_ = 0;
    bool expedite_small_ = false;
    size_t quota_waiters_ = 0;
    size_t compression_jobs_ = 0;
    bool compression_stop_ = false;
    std::thread compression_thread_;

    std::mutex packer_mutex_;          // 仅用于 packer_cv_ 等待
    std::condition_variable packer_cv_;
    std::once_flag packer_start_once_;
    std::thread packer_thread_;
    bool packer_stop_ = false;
    bool packer_wake_ = false;

    std::unordered_set<uint64_t> collecting_inode_ids_; // StageSliceFile 独立暂存期间占用的 inode
    std::unordered_set<uint64_t> pending_inode_ids_;    // raw/pool/in-flight 内的 inode，用于 O(1) 去重
    uint64_t max_raw_cache_size_;    // 未压缩暂存上限，始终大于 0
    uint64_t raw_reading_bytes_ = 0; // 本地读取和网络接收已预留、尚未转入缓存或释放的字节

    std::mutex cleanup_mutex_; // 串行重试，防止重复删除已复用的路径
    uint64_t retired_segment_bytes_ = 0; // 已消费但仍由同段其他条目占用的磁盘字节
    struct Residual { uint64_t bytes = 0, admission = 0; };
    std::unordered_map<std::string, Residual> residual_files_;
    static std::optional<uint64_t> RemoveOrMeasure(const std::string& path, uint64_t file_size);
    void RetryResidualCleanup(uint64_t cutoff = UINT64_MAX);
    void RecordResidualLocked(const std::string& path, std::optional<uint64_t> bytes, uint64_t admission = 0);
    void DiscardStaging(const std::string& path, uint64_t charge, uint64_t file_size,
                        uint64_t admission = 0, size_t entries = 1);
    void ReleaseOrdinary(const PackEntry& entry, bool inflight);
    ErrorCode WriteStaging(const std::string& path, const std::vector<uint8_t>& data, uint64_t charge,
                           uint64_t admission, size_t entries, StagingRef& file);
    ErrorCode CommitStagedLocked(PackEntry& entry, bool ordinary = true);

    /** @brief 后台打包循环：高于高水位才启动，低于低水位才停 */
    void PackerLoop();

    /** @brief 强制封卷编排，trigger 仅用于上报区分 */
    ErrorCode ForceSealInternal(PackTrigger trigger);

    // 以下操作由本次 PackTurn 串行推进。
    ErrorCode PackOne(PackTrigger trigger);
    ErrorCode SelectAndBind(PackTrigger trigger);
    ErrorCode BindVolumeId(IPackReporter* receiver, uint64_t& id);
    ErrorCode WriteBoundVolume();
    ErrorCode DeliverVolume();

    // 生成 V4 前缀和字节区间清单，硬链接暂存数据，等待同步后原子发布。
    ErrorCode PublishBundle(const std::string& directory, const VolumeMetadata& volume,
                            const std::vector<PackEntry>& batch, uint32_t& metadata_crc);
    WriteResult WriteVolume(uint64_t volume_id, std::vector<PackEntry>& batch);

    struct CollectJob {
        std::string path;
        FileMetadata metadata;
        std::shared_ptr<SlicedFile> sliced;
        std::shared_ptr<Admission> admission;
        std::vector<uint8_t> raw;
        PackEntry staged;
    };
    ErrorCode ReadOrdinary(std::vector<CollectJob>& jobs, size_t begin, size_t end, bool& stage_groups);
    ErrorCode CollectOrdinary(std::vector<CollectJob>& jobs, size_t begin, size_t end);
};

// 调用方串行推进同一会话，只有各帧的 Write 可并发。销毁会话会取消未完成的接收。
class SliceCollectHandle {
public:
    SliceCollectHandle() = default;
    ~SliceCollectHandle();
    SliceCollectHandle(const SliceCollectHandle&) = delete;
    SliceCollectHandle& operator=(const SliceCollectHandle&) = delete;
    SliceCollectHandle(SliceCollectHandle&&) noexcept = default;
    SliceCollectHandle& operator=(SliceCollectHandle&&) noexcept;
    // 暂存失败后仍有效时可重试原调用，已结束时用相同源版本重新 BeginSliceCollect。
    bool Active() const noexcept { return !state_.expired(); }
private:
    friend class VolumeManager;
    std::weak_ptr<VolumeManager::SliceSession> state_;
};

} // namespace volumemanager
