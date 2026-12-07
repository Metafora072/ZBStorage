#pragma once

#include "volume_metadata.h"
#include "error_codes.h"
#include "async_file_io.h"
#include "thread_pool.h"
#include "read_cache_manager.h"
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <atomic>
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
    ForceSeal        // 强制封卷
};

struct PackReport {
    PackTrigger trigger;
    ErrorCode result;
    uint64_t volume_id;
    std::string volume_path;
    uint32_t file_count;
    uint64_t user_data_size;
    std::vector<uint64_t> inode_ids;  // 本次打包包含的所有文件 inode（顺序与卷内元数据顺序一致）
    std::vector<FileMetadata> fragments; // 本卷文件/分片元数据，含下一片位置
};

class IPackReporter {
public:
    virtual ~IPackReporter() = default;
    virtual void OnPackFinished(const PackReport& report) = 0;
};

/**
 * @brief 未压缩条目：原始数据与元数据同存，Flush 后整体转入 pack_pool_
 */
struct RawEntry {
    FileMetadata metadata;
    std::vector<uint8_t> data;
};

/**
 * @brief 已压缩条目：打包池与 in-flight 的统一表示
 */
struct PackEntry {
    FileMetadata metadata;
    std::string staging_path;   // 压缩结果临时文件
    uint64_t cost = 0;          // compressed_size + 序列化元数据大小
    uint32_t first_round = 0;   // 入池时的打包轮次
    uint64_t seq = 0;           // 入池序号，保证同轮内顺序稳定
};

/**
 * @brief 卷镜像管理器类
 */
class VolumeManager {
public:
    /**
     * @brief 构造函数
     * @param volume_size 卷镜像大小限制（字节），默认1GB
     * @param pack_factor 临时盘预算倍率 Z，默认3（temp_budget_ = Z * volume_size）
     */
    explicit VolumeManager(uint64_t volume_size = 1024 * 1024 * 1024,
                           uint64_t pack_factor = 3);

    /**
     * @brief 析构函数
     */
    ~VolumeManager();

    // 禁止拷贝构造和拷贝赋值
    VolumeManager(const VolumeManager&) = delete;
    VolumeManager& operator=(const VolumeManager&) = delete;

    /**
     * @brief 将文件纳入待封装文件集
     * @param file_path 文件相对路径
     * @param inode_id 上层指定的 inode；在当前待打包集合内必须唯一
     * @return ErrorCode 操作结果
     */
    ErrorCode AddFileToCollect(const std::string& file_path, uint64_t inode_id);

    /**
     * @brief 批量将文件纳入待封装文件集（并行处理，利用线程池加速）
     * @param file_paths 文件相对路径列表
     * @param inode_ids 上层指定的 inode，与 file_paths 一一对应
     * @return ErrorCode 操作结果（首个失败即中止）
     */
    ErrorCode AddFilesToCollect(const std::vector<std::string>& file_paths,
                                const std::vector<uint64_t>& inode_ids);

    /**
     * @brief 读取指定卷中的一个文件分片（仅限已打包并挂载的卷）
     * @param volume_id 所属卷，必须为有效卷 ID
     * @param inode_id 卷内 inode
     * @param output_path 输出中间文件的相对路径
     * @return ErrorCode 操作结果；volume_id 为 0（未打包）时返回 INVALID_VOLUME_ID
     */
    ErrorCode ReadFile(uint64_t volume_id, uint64_t inode_id, std::string& output_path);

    /** @brief 查询指定分片的元数据，用于获取下一片的位置。 */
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

    /**
     * @brief 卸载卷镜像，释放映射与额度
     *
     * 若该卷由本模块写入，卸载时归还其 `image_bytes_` 额度；镜像文件本身不删除，
     * 由调用方处置。归档后需要删除临时镜像时请使用 ReleaseVolumeImage。
     *
     * @param volume_id 卷镜像ID
     * @return ErrorCode 操作结果
     */
    ErrorCode UnmountVolume(uint64_t volume_id);

    /**
     * @brief 挂载卷镜像，重建管理资源
     * @param volume_path 卷镜像文件路径
     * @return ErrorCode 操作结果
     */
    ErrorCode MountVolume(const std::string& volume_path);

    /**
     * @brief 设置基础路径
     * @param base_path 基础路径
     * @return ErrorCode 操作结果
     */
    ErrorCode SetBasePath(const std::string& base_path);

    // ========================================================================
    // 缓存层 API
    // ========================================================================

    /**
     * @brief 设置未 Flush 原始数据的内存上限
     * @param max_size 最大字节数；0 表示禁用缓存（若缓存非空会先 Flush 落盘），回退到即时压缩模式
     */
    void SetMaxCacheSize(uint64_t max_size);

    /**
     * @brief 获取当前暂存的未压缩数据字节数（Flush 后归零）
     * @return 字节数
     */
    uint64_t GetCacheSize() const;

    /**
     * @brief 获取当前待 Flush 的文件数量（Flush 后归零）
     * @return 条目数
     */
    size_t GetCacheFileCount() const;

    /**
     * @brief 强制刷新缓存：串行执行，批量并行压缩暂存条目并写入 temp_<inode>.zst
     * @return ErrorCode 操作结果；成功后条目移出缓存，失败时全部保留
     */
    ErrorCode FlushCache();

    /**
     * @brief 设置读取缓存容量
     * @param raw_bytes 解压后原始数据缓存容量
     * @param compressed_bytes 压缩块缓存容量
     * @param volume_bytes 卷镜像路径缓存开关/预留容量（0 表示禁用）
     */
    void SetReadCacheCapacity(uint64_t raw_bytes,
                              uint64_t compressed_bytes,
                              uint64_t volume_bytes);

    /**
     * @brief 清空读取缓存
     */
    void ClearReadCache();

    /**
     * @brief 获取读取缓存统计信息
     */
    ReadCacheStats GetReadCacheStats() const;

public:
    std::string base_path_;                          // 基础路径
    std::string temp_dir_;                           // 临时目录
    std::unordered_map<uint64_t, VolumeMetadata> mounted_volumes_;  // 已挂载的卷镜像
    std::unordered_map<VolumeInodeKey, FileMetadata, VolumeInodeKeyHash> file_metadata_cache_;
    std::unordered_map<uint64_t, std::string> mounted_volume_paths_;
    std::unordered_map<uint64_t, RawEntry> raw_pending_files_;   // 未压缩条目
    std::unordered_map<uint64_t, PackEntry> pack_pool_;          // 已压缩、待打包条目
    std::unordered_map<uint64_t, PackEntry> inflight_;           // 已选批、写卷中的条目
    uint64_t raw_cache_size_;                        // 未压缩条目原始字节数
    uint64_t pool_bytes_ = 0;                        // 池内 Σcost
    uint64_t inflight_bytes_ = 0;                    // in-flight Σcost
    uint64_t image_bytes_ = 0;                       // 已封未归档镜像字节数
    uint64_t reserved_image_ = 0;                    // 选批预留的目标镜像额度
    uint64_t staging_bytes_ = 0;                     // 大文件分片 staging 占用
    uint64_t volume_size_;                           // 卷镜像大小限制
    uint64_t pack_factor_ = 3;                       // 临时盘预算倍率 Z
    uint64_t temp_budget_ = 0;                       // 临时盘硬预算 = Z * volume_size_
    uint64_t next_seq_ = 0;                          // 入池序号
    uint32_t round_ = 0;                             // 打包轮次

    std::atomic<IPackReporter*> pack_reporter_{nullptr};

    ErrorCode FlushPendingFiles(std::string& output_path);

    /**
     * @brief 初始化临时目录
     * @return ErrorCode 操作结果
     */
    ErrorCode InitializeTempDir();

    /**
     * @brief 生成唯一的卷镜像ID
     * @return volume_id
     */
    uint64_t GenerateVolumeId();

    /**
     * @brief 封装卷镜像
     * @param output_path 输出卷镜像文件路径
     * @return ErrorCode 操作结果
     */
    ErrorCode PackVolume(std::string& output_path);

    /**
     * @brief 强制封卷：先 Flush 再排空池，允许末卷不满
     * @return ErrorCode 操作结果；预算不足且无法继续时返回 TEMP_QUOTA_EXCEEDED
     */
    ErrorCode ForceSeal();

    /**
     * @brief 上层刻录或移走镜像后归还临时盘额度并删除镜像
     *
     * 内部先 `UnmountVolume`（归还本模块写入镜像的额度），再删除镜像文件。
     * 外部 `MountVolume` 挂载的镜像不计账，卸载时不会归还额度。
     *
     * @param volume_id 已挂载卷的 ID
     * @return ErrorCode 操作结果
     */
    ErrorCode ReleaseVolumeImage(uint64_t volume_id);

    // ========================================================================
    // 计量与水位数
    // ========================================================================

    /** @brief 条目的卷内占用：压缩后大小 + 序列化元数据大小 */
    uint64_t CostOf(const FileMetadata& metadata) const;

    /** @brief 临时盘当前占用：pool + inflight + 已封镜像 + 预留 + read_cache 卷副本 */
    uint64_t TempBytes() const;

    /** @brief 池高水位：预算减去已封镜像、inflight、预留、read_cache 与一个卷容量 */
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

    /** @brief 已挂载镜像数 */
    size_t GetMountedVolumeCount() const;

    /** @brief 已挂载镜像 ID 列表 */
    std::vector<uint64_t> GetMountedVolumeIds() const;

    /** @brief in-flight 条目数 */
    size_t GetInflightCount() const;

    /** @brief 当前预留的镜像额度 */
    uint64_t GetReservedImageBytes() const;

    /**
     * @brief 设置打包回调
     * @param reporter 回调实现；其生命周期必须长于 VolumeManager（后台线程会在锁外回调）
     */
    void SetPackReporter(IPackReporter* reporter);

private:
    /** @brief 写卷结果（仅模块内部使用） */
    struct WriteResult {
        ErrorCode code = ErrorCode::SUCCESS;
        uint64_t volume_id = INVALID_VOLUME_ID;
        std::string image_path;
        uint64_t image_size = 0;          // user_data_offset + user_data_size
        uint64_t user_data_size = 0;
        VolumeMetadata volume;            // 已填好的卷头
        std::vector<FileMetadata> files;  // 已填好 volume_id / offset_in_volume
    };

    mutable std::mutex state_mutex_;   // 保护共享元数据和待打包集合
    mutable std::mutex pack_mutex_;    // 保护打包流程，避免并发封装同一个池
    // 串行化 FlushCache：避免并发压缩同一批数据、并发写同一临时文件或互相 erase 造成指针失效
    // 锁序：pack_mutex_ → flush_mutex_ → state_mutex_
    std::mutex flush_mutex_;
    ThreadPool thread_pool_;           // 线程池，用于压缩/I/O 并行化
    ReadCacheManager read_cache_;      // 已封装卷读取路径的分层缓存

    std::mutex packer_mutex_;          // 仅用于 packer_cv_ 等待
    std::condition_variable packer_cv_;
    std::once_flag packer_start_once_;
    std::thread packer_thread_;
    bool packer_stop_ = false;

    std::unordered_set<uint64_t> collecting_inode_ids_; // 尚未进入 raw 的并发添加
    std::unordered_set<uint64_t> pending_inode_ids_;    // raw/pool/in-flight 内的 inode，用于 O(1) 去重
    std::unordered_set<uint64_t> accounted_volume_ids_; // 由本模块写入并计入 image_bytes_ 的卷
    uint64_t max_raw_cache_size_;    // 未压缩暂存上限（0 = 禁用缓存）
    bool cache_enabled_;             // 缓存是否启用

    /** @brief 释放大文件 staging 占用 */
    void ReleaseStaging(uint64_t bytes);

    /** @brief 后台打包循环：高于高水位才启动，低于低水位才停 */
    void PackerLoop();

    /** @brief 强制封卷编排，trigger 仅用于上报区分 */
    ErrorCode ForceSealInternal(PackTrigger trigger);

    /** @brief 选批 → 写卷 → 提交；调用方必须已持有 pack_mutex_，回调由调用方在锁外执行 */
    ErrorCode PackOne(PackTrigger trigger, PackReport& report);

    /** @brief 写一卷：卷头 + 元数据区 + 逐文件拷贝 + fsync，不访问共享状态 */
    WriteResult WriteVolume(uint64_t volume_id, const std::vector<PackEntry>& batch);

    ErrorCode AddLargeFile(const std::string& full_path, FileMetadata metadata);
};

} // namespace volumemanager
