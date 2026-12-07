#pragma once

#include "volume_metadata.h"
#include "error_codes.h"
#include "async_file_io.h"
#include "thread_pool.h"
#include "read_cache_manager.h"
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <mutex>
#include <vector>

/**
 * @file volume_manager.h
 * @brief 卷镜像管理器主接口
 */

namespace volumemanager {

enum class PackTrigger {
    Manual,
    AutoThreshold,
    AutoOverflow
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
 * @brief 卷镜像管理器类
 */
class VolumeManager {
public:
    /**
     * @brief 构造函数
     * @param volume_size 卷镜像大小限制（字节），默认1GB
     * @param size_threshold 触发镜像封装的大小阈值（百分比0.0-1.0），默认0.9（90%）
     */
    explicit VolumeManager(uint64_t volume_size = 1024 * 1024 * 1024,
                           double size_threshold = 0.9);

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
     * @brief 卸载卷镜像，释放相关资源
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
    std::vector<FileMetadata> pending_files_;        // 待封装文件集
    uint64_t pending_size_;                          // 待封装文件总大小
    uint64_t volume_size_;                          // 卷镜像大小限制
    double size_threshold_;                         // 触发镜像封装的大小阈值（百分比）

    IPackReporter* pack_reporter_ = nullptr;

    ErrorCode PackVolumeInternal(PackTrigger trigger, std::string& output_path);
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
     * @brief 检查是否需要封装卷镜像
     * @return true 如果需要封装
     */
    bool ShouldPackVolume() const;

    void SetPackReporter(IPackReporter* reporter);

private:
    mutable std::mutex state_mutex_;   // 保护共享元数据和待打包集合
    mutable std::mutex pack_mutex_;    // 保护打包流程，避免并发封装同一个 pending 集合
    // 串行化 FlushCache：避免并发压缩同一批数据、并发写同一临时文件或互相 erase 造成指针失效
    // 锁序：pack_mutex_ → flush_mutex_ → state_mutex_
    std::mutex flush_mutex_;
    ThreadPool thread_pool_;           // 线程池，用于压缩/I/O 并行化
    ReadCacheManager read_cache_;      // 已封装卷读取路径的分层缓存

    // 缓存层：仅暂存"已采集、尚未 Flush"的未压缩数据，Flush 后条目出表
    std::unordered_map<uint64_t, std::vector<uint8_t>> raw_file_cache_;  // inode_id → 未压缩原始数据
    std::unordered_set<uint64_t> collecting_inode_ids_; // 尚未进入 pending 的并发添加
    std::unordered_set<uint64_t> pending_inode_ids_;    // 当前 pending 集合内的 inode，用于 O(1) 去重
    uint64_t raw_cache_size_;        // 当前暂存的未压缩数据字节数
    uint64_t max_raw_cache_size_;    // 未压缩暂存上限（0 = 禁用缓存）
    bool cache_enabled_;             // 缓存是否启用
    ErrorCode AddLargeFile(const std::string& full_path, FileMetadata metadata);
};

} // namespace volumemanager
