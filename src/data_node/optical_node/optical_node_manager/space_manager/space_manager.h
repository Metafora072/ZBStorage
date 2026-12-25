#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <list>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <volume_manager/error_codes.h>
#include <volume_manager/read_image_usage.h>

/**
 * @file space_manager.h
 * @brief image_dir 空间管理器
 *
 * 该模块负责管理 image_dir_ 目录下卷镜像的元信息与容量约束。
 * 按需求、实际回收量和 LRU 逐卷替换；写镜像不可被替换，只能由上层刻录完毕后显式删除。
 */

namespace space_manager {

/**
 * @brief 镜像类别
 *
 * READ  : 读缓存镜像（可被 LRU 换出）
 * WRITE : 待刻录镜像（不可换出，由刻录流程显式释放）
 */
enum class ImageCategory {
    READ,
    WRITE,
};

// 仅用于本次运行的身份校验与硬链接去重。重启后重新扫描，不写进快照。
struct FileIdentity {
    uint64_t device;
    uint64_t inode;

    bool operator==(const FileIdentity& other) const noexcept {
        return device == other.device && inode == other.inode;
    }
};

struct FileIdentityHash {
    size_t operator()(const FileIdentity& file) const noexcept {
        const size_t device = std::hash<uint64_t>{}(file.device);
        return std::hash<uint64_t>{}(file.inode) ^ (device + (device << 6) + (device >> 2));
    }
};

struct ImageEntry {
    uint64_t volume_id;
    ImageCategory category;
    std::string filename;  // image_dir_ 下的 basename
    std::chrono::steady_clock::time_point last_access;
    std::optional<FileIdentity> bundle;  // 仅 volume_<id>.bundle 目录有值
    std::vector<FileIdentity> files;    // 含目录本身，同卷内每个 inode 只登记一次
};

/**
 * @brief 管理表快照的一条记录（跨重启持久化用）
 *
 * 只需 volume_id + category：LRU 顺序由「记录在快照中的先后」承载
 * （快照按 LRU 由旧到新排列），不落盘 steady_clock 时间点——该时钟的 epoch
 * 在进程间 / 重启后没有可比性。
 */
struct ImageSnapshotEntry {
    uint64_t volume_id{0};
    ImageCategory category{ImageCategory::READ};
};

/**
 * @brief 重建管理表的一致性报告：快照与目录文件的两侧差集
 *
 * 供上层记录 sidecar 与做幂等补齐（例如把快照里已消失的 WRITE 镜像对应的
 * 任务补判为失败、把目录独有镜像纳入待打包光盘）。
 */
struct RebuildReport {
    // 快照中有记录、但 image_dir_ 中没有对应文件（物理镜像已被换出 / 删除，不再登记）。
    std::vector<uint64_t> snapshot_only;
    // image_dir_ 中有文件、但快照未记录（崩溃未落快照，或快照后有新增）；
    // .bundle 目录按 WRITE 登记，.vimg 文件默认按 READ 登记。
    std::vector<uint64_t> disk_only;
};

/**
 * @brief 镜像目录统计信息
 */
struct ImageDirStats {
    uint64_t capacity_bytes{0};
    uint64_t used_bytes{0};
    uint64_t free_bytes{0};
    uint64_t read_bytes{0};
    uint64_t write_bytes{0};
    uint64_t read_reserved_bytes{0}; // 已承诺给在途调卷的额度，从 free_bytes 中扣除
    uint64_t used_images{0};  // 数量仅用于诊断和判空
    uint64_t read_images{0};
    uint64_t write_images{0};
};

class SpaceManager;

// 句柄只属于一次调卷，由接收上下文持有。管理器必须存活至所有句柄提交或回滚。
class ReadImageHandle {
public:
    ReadImageHandle() = default;
    ~ReadImageHandle();
    ReadImageHandle(const ReadImageHandle&) = delete;
    ReadImageHandle& operator=(const ReadImageHandle&) = delete;
    int fd() const { return fd_; }

private:
    friend class SpaceManager;
    SpaceManager* owner_ = nullptr;
    int fd_ = -1;
    int directory_ = -1;
    std::string name_;
    uint64_t volume_id_ = 0;
    uint64_t expected_ = 0;
    uint64_t reserved_ = 0;
};

/**
 * @brief image_dir 目录管理器
 *
 * volume_<id>.vimg 文件与 volume_<id>.bundle 目录共享容量和卷号空间。
 * 按已分配的磁盘块计费，硬链接只计一次。只有 READ 文件可被 LRU 换出。
 * 除 HasImage、Touch 需调用方持读锁外，管理表操作均在内部加锁。
 */
class SpaceManager {
public:
    // 在目录独占锁内调用。回调仅访问卷管理器的内存状态，禁止回调本管理器。
    // 先禁止新读，unlink 成功后通知移除，失败则重新通知原路径仍驻留。
    struct ReadImageCallbacks {
        std::function<volumemanager::ReadImageUsageSnapshot()> snapshot;
        std::function<volumemanager::ErrorCode(uint64_t)> begin_remove;
        std::function<volumemanager::ErrorCode(uint64_t, const std::string&)> register_image;
        std::function<volumemanager::ErrorCode(uint64_t)> unregister_image;
    };

    /**
     * @brief 构造函数
     * @param image_dir_path image_dir 目录绝对路径
     */
    SpaceManager(std::string image_dir_path, ReadImageCallbacks callbacks);

    /**
     * @brief 析构函数
     */
    ~SpaceManager();

    SpaceManager(const SpaceManager&) = delete;
    SpaceManager& operator=(const SpaceManager&) = delete;

    /**
     * @brief 设置镜像目录容量上限
     *
     * 每次重建管理表后设置一次，运行期间保持不变。
     *
     * @param capacity_bytes 容量（字节），必须 > 0
     * @return volumemanager::ErrorCode
     *         SUCCESS                - 设置成功
     *         INVALID_PARAMETER      - 容量为 0 或已设置过（重复调用）
     */
    volumemanager::ErrorCode SetCapacityInBytes(uint64_t capacity_bytes);

    // 扫描 image_dir_ 的直接子项，忽略符号链接。成功后需重新设置容量。
    volumemanager::ErrorCode RebuildManagementTable();

    /**
     * 按快照恢复 LRU 及 .vimg 类别，磁盘独有项放在最新端。
     * .bundle 目录始终以 WRITE 登记，即使快照缺失或过时。
     * 同一卷号对应多个磁盘项时返回 VOLUME_ALREADY_EXISTS，保留原表。
     */
    volumemanager::ErrorCode RebuildManagementTable(
        const std::vector<ImageSnapshotEntry>& snapshot,
        RebuildReport* out_report = nullptr);

    // 每次只尝试一次，不在目录锁内等待。单卷过大返回 VOLUME_FULL。
    volumemanager::ErrorCode BeginReadImage(uint64_t task_id, uint64_t volume_id,
                                           uint64_t expected_size, ReadImageHandle& handle);
    // 调用方完成实际字节数、摘要校验及文件同步后提交。提交失败也会回滚并归还额度。
    volumemanager::ErrorCode CommitReadImage(ReadImageHandle& handle);
    volumemanager::ErrorCode AbortReadImage(ReadImageHandle& handle);

    // 可回收的卷暂时在使用中时返回 VOLUME_BUSY，调用方等待后重试。
    // 移入 volume_<id>.vimg 文件。与接管卷目录共用容量检查及 READ 淘汰策略。
    volumemanager::ErrorCode MoveFrom(const std::string& abs_path, ImageCategory category);

    // 写交接意图前检查不可淘汰的占用。此处不淘汰、不预留，接管时在独占锁内复核。
    // 单卷独占仍超出容量返回 VOLUME_FULL，不能靠释放其他卷解决。
    volumemanager::ErrorCode CheckWriteBundleCapacity(const std::string& volume_path) const;

    /**
     * 接管已发布的 <temp_dir>/<id>，以不覆盖的方式移入 image_dir_ 并同步两个父目录。
     * 调用方负责校验暂存根目录及报告内容。此处检查目录身份、文件类型和实际占用。
     * 单卷超过总容量返回 VOLUME_FULL，暂时没有足够空间返回 VOLUME_FULL_NO_READABLE，源目录保持不变。
     * 移动后同步失败仍保留 WRITE 登记，同一报告重投时核实已移入的目录并重试同步。
     * 同号源、目标同时存在时返回 VOLUME_ALREADY_EXISTS。
     */
    volumemanager::ErrorCode AdoptWriteBundle(uint64_t volume_id, const std::string& volume_path);

    // 两个查询均在内部加读锁。Has 只检查登记，Get 还核实目录身份和必需文件。
    bool HasWriteBundle(uint64_t volume_id) const;
    volumemanager::ErrorCode GetWriteBundlePath(uint64_t volume_id, std::string& out_path) const;

    // 仅在光盘及索引持久化后调用。删除卷自己的链接，清理或同步失败时保留登记供重试。
    volumemanager::ErrorCode ReleaseWriteBundle(uint64_t volume_id);

    /**
     * @brief 优先换出无需求的读镜像，同级按 LRU 选择一卷
     *
     * 写镜像不会被换出。若当前没有任何读镜像，返回 VOLUME_NOT_FOUND。
     *
     * **光盘打包改造（2026-09-26）**：镜像数据已随刻录持久化到 disc_sim_dir_
     * 下的 vdisc 光盘文件中，image_dir_ 内的 vimg 只是缓存副本，换出即直接
     * 删除（unlink），不再搬移到 disc_sim_dir_——需要再次读取时，上层按
     * node_discs_meta 记录的偏移从 vdisc 中复制回 image_dir_。
     *
     * @return volumemanager::ErrorCode
     *         SUCCESS             - 成功换出一个读镜像
     *         VOLUME_NOT_FOUND    - 当前没有读镜像可换出
     *         VOLUME_BUSY         - 所有候选均在使用中
     *         IO_ERROR            - unlink 镜像文件失败
     */
    volumemanager::ErrorCode RemoveSingleReadImage();

    // 仅处理 WRITE 类型的 .vimg 文件，卷目录须通过 ReleaseWriteBundle 释放。
    volumemanager::ErrorCode RemoveWriteImage(uint64_t volume_id);

    /**
     * @brief 获取目录统计信息
     *
     * @param out_stats 输出统计信息
     * @return volumemanager::ErrorCode
     *         SUCCESS - 始终成功
     */
    volumemanager::ErrorCode GetStats(ImageDirStats& out_stats) const;

    /**
     * @brief 导出管理表快照（关机落盘专用）
     *
     * 与 RebuildManagementTable(snapshot, ...) 配对：关机时把整张管理表落盘，
     * 重启时结合 image_dir_ 的实际内容恢复类别和 LRU 顺序。
     *
     * **返回顺序按 LRU 由旧到新**（即 lru_list_ 从 back 到 front），可直接作为
     * RebuildManagementTable 的 snapshot 入参：被插入方按同样顺序 push_front，
     * 恰好还原原顺序。
     *
     * 锁语义：内部加读锁，可与其它读操作并发。
     */
    std::vector<ImageSnapshotEntry> SnapshotImageEntries() const;

    // 从接管到显式释放期间均计入下载背压，包括已封盘、正在刻录的卷。
    uint64_t GetWriteBytes() const;
    uint64_t GetWriteImageCount() const;

    /**
     * @brief 获取 image_dir_ 路径
     */
    const std::string& image_dir_path() const { return image_dir_path_; }

    uint64_t capacity_bytes() const;

    /**
     * @brief 获取读锁（共享锁）
     *
     * 调用此方法获取读锁，允许多个线程同时持有读锁。
     * 若当前有线程持有写锁（独占锁），此方法将阻塞直到写锁释放。
     * 必须与 ReadUnlock() 成对使用。
     */
    void ReadLock();

    /**
     * @brief 释放读锁（共享锁）
     *
     * 释放一次读锁引用。若有多个线程同时持有读锁，
     * 调用一次仅释放当前线程的锁引用，其他读锁持有者不受影响。
     * 必须与 ReadLock() 成对使用。
     */
    void ReadUnlock();

    // 调用方持有 ReadLock。HasImage 只查询登记，Touch 更新 LRU。
    bool HasImage(uint64_t volume_id) const;
    void Touch(uint64_t volume_id);

    /**
     * @brief 从绝对路径解析出 volume_id 和文件名（basename）
     *
     * 仅接受文件名形如 volume_<uint64_t>.vimg 的路径。
     */
    volumemanager::ErrorCode ParseVolumeFile(const std::string& abs_path,
                                             uint64_t& volume_id,
                                             std::string& basename) const;

private:
    struct FileAllocation {
        uint64_t bytes;
        uint64_t read_refs{0};
        uint64_t write_refs{0};
    };
    using MeasuredFiles = std::unordered_map<FileIdentity, uint64_t, FileIdentityHash>;
    static volumemanager::ErrorCode MeasureBundle(int parent, const std::string& name,
                                                  const FileIdentity& identity, bool recovering,
                                                  MeasuredFiles& files);
    volumemanager::ErrorCode CheckCapacityLocked(const MeasuredFiles& files, bool bundle) const;
    // incoming 为空指针时仅逐出一卷，否则按实际容量缺口逐卷腾出空间。
    volumemanager::ErrorCode EvictReadImagesLocked(const MeasuredFiles* incoming);

    // 由持有独占锁的调用方统一维护管理表和 LRU。
    void InsertEntryLocked(ImageEntry entry, const MeasuredFiles& files);
    void EraseEntryLocked(uint64_t volume_id);
    volumemanager::ErrorCode MoveEntryLocked(int source_dir, const std::string& source_name,
                                             int image_dir, const ImageEntry& entry);
    volumemanager::ErrorCode DeleteFileAndEntry(uint64_t volume_id);

    const ReadImageCallbacks read_callbacks_;
    std::string image_dir_path_;                             // image_dir 绝对路径
    uint64_t capacity_bytes_{0};  // 0 表示尚未设置
    uint64_t read_bytes_{0};
    uint64_t write_bytes_{0};
    uint64_t read_reserved_bytes_{0};
    std::unordered_set<uint64_t> receiving_;
    volumemanager::ErrorCode FinishReadImageLocked(ReadImageHandle& handle, bool commit);
    std::unordered_map<FileIdentity, FileAllocation, FileIdentityHash> allocations_;

    // 管理表：volume_id -> ImageEntry
    std::unordered_map<uint64_t, ImageEntry> entries_;
    uint64_t write_images_{0};

    // 存卷号，避免 entries_ 扩容导致已保存的 unordered_map 迭代器失效。
    std::list<uint64_t> lru_list_;  // front 最近访问，back 最久未访问
    std::unordered_map<uint64_t, std::list<uint64_t>::iterator> lru_index_;

    mutable std::shared_mutex mutex_;
    mutable std::mutex lru_mutex_;  // 持共享锁期间串行化 Touch 和快照遍历

    std::string FullPathForEntry(const ImageEntry& entry) const {
        std::string full = image_dir_path_;
        if (!full.empty() && full.back() != '/') {
            full.push_back('/');
        }
        full += entry.filename;
        return full;
    }
};

}  // namespace space_manager
