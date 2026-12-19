#include "optical_node_manager.h"
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <ctime>
#include <dirent.h>
#include <fstream>
#include <iostream>
#include <memory>
#include <new>
#include <queue>
#include <string>
#include <system_error>
#include <utility>
#include <vector>
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <optical_node_manager_classes.h>
#include <utils/sha256.h>
#include <volume_manager/serializer.h>
#include <zlib.h>

#include <brpc/channel.h>
#include "common/metrics/NodeMetricsCollector.h"
#include "real_node.pb.h"
#include "mds.pb.h"
#include "scheduler.pb.h"

namespace optical_node_manager {

namespace {
template<class Request, class Reply, class Method>
bool CallArchiveMds(const std::string& address, const Request& request, Reply* reply, Method method,
                    const std::function<void(brpc::CallId)>& wait_for_call = {}) {
    brpc::Channel channel; brpc::ChannelOptions options;
    options.timeout_ms = 60000; options.connect_timeout_ms = 2000; options.max_retry = 0;
    if (channel.Init(address.c_str(), &options) != 0) return false;
    zb::rpc::MdsService_Stub stub(&channel); brpc::Controller controller;
    if (wait_for_call) {
        (stub.*method)(&controller, &request, reply, brpc::DoNothing());
        wait_for_call(controller.call_id());
    } else {
        (stub.*method)(&controller, &request, reply, nullptr);
    }
    return !controller.Failed() && reply->has_status() && reply->status().code() == zb::rpc::MDS_OK;
}

// 每个后台线程持有独立的 RPC 槽位。注册和停机共用一把锁，取消和等待均在锁外。
void WaitArchiveRpc(brpc::CallId id, std::mutex& mutex, const std::atomic<bool>& stop, uint64_t& slot) {
    std::unique_lock<std::mutex> lock(mutex);
    const bool stopping = stop.load(std::memory_order_relaxed);
    if (!stopping) slot = id.value;
    lock.unlock();
    if (stopping) brpc::StartCancel(id);
    brpc::Join(id);
    lock.lock();
    slot = 0;
}
}
void OpticalNodeManager::ConfigureArchiveMds(const std::string& address, const std::string& node,
                                            const std::string& node_address) {
    archive_mds_address_ = address; archive_node_id_ = node; archive_node_address_ = node_address;
}
uint64_t OpticalNodeManager::AllocateArchiveId(bool image) {
    std::string key;
    if (image) {
        zb::rpc::AllocateAvailableImageIdRequest r; zb::rpc::AllocateAvailableImageIdReply out;
        r.set_node_id(archive_node_id_); r.set_node_address(archive_node_address_);
        r.set_allocate_ts_ms(WR_task::NowMs());
        auto wait_for_id = [this](brpc::CallId id) {
            WaitArchiveRpc(id, volume_id_mutex_, stop_requested_, volume_id_rpc_id_);
        };
        if (!CallArchiveMds(archive_mds_address_, r, &out,
                            &zb::rpc::MdsService_Stub::AllocateAvailableImageId, wait_for_id)) return 0;
        key = out.image_id();
    } else {
        zb::rpc::AllocateAvailableDiscIdRequest r; zb::rpc::AllocateAvailableDiscIdReply out;
        r.set_node_id(archive_node_id_); r.set_node_address(archive_node_address_);
        r.set_allocate_ts_ms(WR_task::NowMs());
        auto wait_for_id = [this](brpc::CallId id) {
            WaitArchiveRpc(id, volume_id_mutex_, stop_requested_, disk_id_rpc_id_);
        };
        if (!CallArchiveMds(archive_mds_address_, r, &out,
                            &zb::rpc::MdsService_Stub::AllocateAvailableDiscId, wait_for_id)) return 0;
        key = out.disc_id();
    }
    const std::string prefix = image ? "img-" : "disc-";
    if (key.rfind(prefix, 0) != 0) return 0;
    const auto number = key.substr(prefix.size());
    if (number.empty() || number.find_first_not_of("0123456789") != std::string::npos) return 0;
    try { return std::stoull(number); } catch (...) { return 0; }
}

// #region 0. 文件级内部工具（static 辅助函数）

    volumemanager::ErrorCode ReadFileToStringMmap(const std::string& file_path,
                                                  std::string* out,
                                                  uint64_t offset,
                                                  uint64_t read_size,
                                                  bool* out_is_last);

    // 循环写直到写满 len 字节；处理短写与 EINTR。失败返回 false。
    static bool WriteAll(int fd, const char* data, size_t len) {
        size_t written = 0;
        while (written < len) {
            const ssize_t n = ::write(fd, data + written, len - written);
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                return false;
            }
            if (n == 0) {
                return false;
            }
            written += static_cast<size_t>(n);
        }
        return true;
    }

    // 路径是否为「存在的普通文件」；空路径 / 目录 / 不存在都返回 false。
    static bool IsRegularFile(const std::string& path) {
        struct stat st {};
        return !path.empty() && ::stat(path.c_str(), &st) == 0 && S_ISREG(st.st_mode);
    }

    // 读取元数据区编码的镜像清单：DiscMetaHeader + entry_count 条定长记录。
    // 文件不可读、大小与头部声明不一致、任一条记录不合法时返回 false 并清空输出。
    static bool ReadDiscMetaFile(const std::string& path,
                                 std::vector<DiscImageEntry>& out_entries,
                                 std::vector<uint8_t>* raw = nullptr) {
        out_entries.clear();

        struct stat st {};
        if (::lstat(path.c_str(), &st) != 0 || !S_ISREG(st.st_mode) || st.st_size <= 0) {
            return false;
        }
        std::vector<uint8_t> buffer(static_cast<size_t>(st.st_size));
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) {
            return false;
        }
        size_t read_total = 0;
        bool read_ok = true;
        while (read_total < buffer.size()) {
            const ssize_t n = ::read(fd, buffer.data() + read_total, buffer.size() - read_total);
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                read_ok = false;
                break;
            }
            if (n == 0) {
                break;
            }
            read_total += static_cast<size_t>(n);
        }
        ::close(fd);
        if (!read_ok || read_total != buffer.size()) {
            return false;
        }

        DiscMetaHeader header;
        if (!DiscMetaHeader::Parse(buffer.data(), buffer.size(), header)) {
            return false;
        }
        if (DiscMetaAreaSize(header.entry_count) != buffer.size()) {
            return false;
        }

        out_entries.reserve(header.entry_count);
        for (uint32_t i = 0; i < header.entry_count; ++i) {
            DiscImageEntry entry;
            const size_t record_offset =
                DISC_META_HEADER_SIZE + static_cast<size_t>(i) * DISC_IMAGE_RECORD_SIZE;
            if (!DiscImageEntry::Parse(buffer.data() + record_offset, DISC_IMAGE_RECORD_SIZE,
                                       entry)) {
                out_entries.clear();
                return false;
            }
            out_entries.push_back(entry);
        }
        if (raw) *raw = std::move(buffer);
        return true;
    }

    // 解析十进制无符号整数串（要求非空且全为数字）；失败返回 false。
    static bool ParseUint64Decimal(const std::string& text, uint64_t& out) {
        if (text.empty()) {
            return false;
        }
        for (char c : text) {
            if (c < '0' || c > '9') {
                return false;
            }
        }
        try {
            size_t consumed = 0;
            const unsigned long long value = std::stoull(text, &consumed);
            if (consumed != text.size()) {
                return false;
            }
            out = static_cast<uint64_t>(value);
            return true;
        } catch (const std::exception&) {
            return false;
        }
    }

    // 从 disc_<id>_meta 和 disc_<id>_burned 收集待刻录、待收尾光盘。
    // 定义在这里而非文件头部：它依赖 ParseUint64Decimal。
    static bool CollectSealedDiscIds(const std::string& meta_dir,
                                     std::unordered_set<uint64_t>* out_ids) {
        if (!out_ids || meta_dir.empty()) return false;
        const auto close_dir = [](DIR* dir) { ::closedir(dir); };
        std::unique_ptr<DIR, decltype(close_dir)> dir(opendir(meta_dir.c_str()), close_dir);
        if (!dir) return false;
        for (;;) {
            errno = 0;
            const auto* entry = ::readdir(dir.get());
            if (!entry) return errno == 0;
            const std::string name(entry->d_name);
            const auto end = name.rfind('_');
            if (name.compare(0, 5, "disc_") || end <= 5 ||
                (name.substr(end) != "_meta" && name.substr(end) != "_burned")) continue;
            uint64_t id = 0;
            if (name[5] == '0' || !ParseUint64Decimal(name.substr(5, end - 5), id) || id == UINT64_MAX)
                return false;
            struct stat st {};
            if (::fstatat(::dirfd(dir.get()), entry->d_name, &st, AT_SYMLINK_NOFOLLOW) ||
                !S_ISREG(st.st_mode)) return false;
            out_ids->insert(id);
        }
    }

    // 从光盘文件中复制出 [offset, offset+size) 区间，写入 dst_path（O_TRUNC 新建）。
    // 光盘文件缺失、越界或读写失败时返回 false 并清理半成品。
    static bool ExtractRangeFromDisc(const std::string& disc_path,
                                     const std::string& dst_path,
                                     uint64_t offset,
                                     uint64_t size) {
        if (size == 0) {
            return false;
        }
        const int src_fd = ::open(disc_path.c_str(), O_RDONLY);
        if (src_fd < 0) {
            return false;
        }
        struct stat st {};
        if (::fstat(src_fd, &st) != 0 || st.st_size <= 0 ||
            offset + size > static_cast<uint64_t>(st.st_size)) {
            // 元数据记录的区间超出光盘文件范围：不读、不写半成品。
            ::close(src_fd);
            return false;
        }

        const int dst_fd = ::open(dst_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (dst_fd < 0) {
            ::close(src_fd);
            return false;
        }

        std::vector<char> buffer(1u << 20);
        uint64_t remaining = size;
        bool ok = true;
        while (remaining > 0) {
            const size_t want =
                (remaining < buffer.size()) ? static_cast<size_t>(remaining) : buffer.size();
            const ssize_t n = ::pread(src_fd, buffer.data(), want,
                                      static_cast<off_t>(offset + (size - remaining)));
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                ok = false;
                break;
            }
            if (n == 0) {
                ok = false;
                break;
            }
            if (!WriteAll(dst_fd, buffer.data(), static_cast<size_t>(n))) {
                ok = false;
                break;
            }
            remaining -= static_cast<uint64_t>(n);
        }
        ::close(src_fd);
        if (::close(dst_fd) != 0) {
            ok = false;
        }
        if (!ok) {
            ::unlink(dst_path.c_str());
            return false;
        }
        return true;
    }

    // 把 value 向上对齐到 alignment 的整数倍；alignment 为 0 时原样返回。
    static uint64_t AlignUp(uint64_t value, uint64_t alignment) {
        if (alignment == 0) {
            return value;
        }
        const uint64_t remainder = value % alignment;
        return (remainder == 0) ? value : value + (alignment - remainder);
    }

    // 元数据区占用的字节数：按标准镜像数预留（实际条数超过基线时按实际条数），
    // 并对齐到光盘数据块。
    static uint64_t MetadataAreaBytes(uint64_t entry_count,
                                      uint32_t standard_images_per_disc,
                                      uint64_t block_size_bytes) {
        const uint64_t reserved =
            std::max<uint64_t>(entry_count, static_cast<uint64_t>(standard_images_per_disc));
        return AlignUp(DiscMetaAreaSize(reserved), block_size_bytes);
    }

    // 只计算单卷在数据区的占用。加卷尾或对齐溢出时返回 0。
    static uint64_t AlignedVolumeBytes(uint64_t size, uint64_t block_size) {
        if (!size || !block_size || block_size > UINT32_MAX || size > UINT64_MAX - DISC_VOLUME_TRAILER_BYTES)
            return 0;
        const auto bytes = size + DISC_VOLUME_TRAILER_BYTES;
        const auto aligned = AlignUp(bytes, block_size);
        return aligned < bytes ? 0 : aligned;
    }

    // 元数据区按最终条目数预留，积累时只需要知道还能容纳多少数据。
    uint64_t OpticalNodeManager::DiscDataCapacity(uint64_t count) const {
        if (!count || count > UINT32_MAX || !disc_block_size_bytes_ || disc_block_size_bytes_ > UINT32_MAX)
            return 0;
        const auto start = AlignUp(DISC_SUPERBLOCK_SIZE, disc_block_size_bytes_) +
                           MetadataAreaBytes(count, standard_images_per_disc_, disc_block_size_bytes_);
        return start < disc_capacity_bytes_ ? disc_capacity_bytes_ - start : 0;
    }

    bool OpticalNodeManager::CanAppendToDiscLocked(uint64_t aligned_bytes) const {
        const auto capacity = DiscDataCapacity(pending_disc_entries_.size() + 1);
        return aligned_bytes && pending_disc_data_bytes_ <= capacity &&
               aligned_bytes <= capacity - pending_disc_data_bytes_;
    }

    static bool SyncDiscDirectory(const std::string& dir) {
        const int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (fd < 0) return false;
        const bool ok = ::fsync(fd) == 0;
        return ::close(fd) == 0 && ok;
    }

    static bool WriteDiscFile(const std::string& path, const std::vector<uint8_t>& bytes,
                              unsigned rename_flags = 0) {
        const auto tmp = path + ".tmp";
        const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW | O_CLOEXEC, 0644);
        if (fd < 0) return false;
        const bool written = WriteAll(fd, reinterpret_cast<const char*>(bytes.data()), bytes.size()) &&
                             ::fsync(fd) == 0;
        if (::close(fd) != 0 || !written ||
            ::renameat2(AT_FDCWD, tmp.c_str(), AT_FDCWD, path.c_str(), rename_flags)) {
            ::unlink(tmp.c_str());
            return false;
        }
        return true;
    }

    static std::vector<uint8_t> SerializeDiscMeta(const std::vector<DiscImageEntry>& entries) {
        DiscMetaHeader header;
        header.entry_count = static_cast<uint32_t>(entries.size());
        std::vector<uint8_t> bytes, record;
        bytes.reserve(DiscMetaAreaSize(entries.size()));
        header.Serialize(bytes);
        for (const auto& entry : entries) {
            entry.Serialize(record);
            bytes.insert(bytes.end(), record.begin(), record.end());
        }
        return bytes;
    }

    // 冻结后的布局只依赖盘头与盘元数据，重启后配置变更也不能重新计算该盘的偏移。
    struct SealedDisc {
        DiscSuperblock header;
        std::vector<uint8_t> header_bytes, meta_bytes;
        std::vector<DiscImageEntry> entries;
        uint64_t size = 0;
    };

    static bool ReadSealedDisc(const std::string& dir, uint64_t id, SealedDisc& disc) {
        const auto stem = dir + "disc_" + std::to_string(id);
        auto& h = disc.header;
        disc.header_bytes.resize(DISC_SUPERBLOCK_SIZE);
        struct stat st {};
        if (::lstat((stem + "_header").c_str(), &st) || !S_ISREG(st.st_mode)) return false;
        std::ifstream in(stem + "_header", std::ios::binary);
        if (!in.read(reinterpret_cast<char*>(disc.header_bytes.data()), disc.header_bytes.size()) ||
            in.peek() != std::char_traits<char>::eof() ||
            !DiscSuperblock::Parse(disc.header_bytes, h) || !id || h.disc_id != id ||
            !h.image_count || h.image_count > UINT32_MAX || !h.block_size_bytes ||
            h.checksum_algo != DISC_CHECKSUM_SHA256 ||
            h.metadata_offset != AlignUp(DISC_SUPERBLOCK_SIZE, h.block_size_bytes) ||
            h.metadata_size % h.block_size_bytes || h.metadata_size < DiscMetaAreaSize(h.image_count) ||
            h.data_offset > h.capacity_bytes || h.data_offset < h.metadata_offset ||
            h.data_offset - h.metadata_offset != h.metadata_size ||
            !ReadDiscMetaFile(stem + "_meta", disc.entries, &disc.meta_bytes) ||
            h.image_count != disc.entries.size() ||
            ::crc32_z(0, disc.meta_bytes.data(), disc.meta_bytes.size()) != h.metadata_crc) return false;

        std::unordered_set<uint64_t> ids;
        uint64_t pos = h.data_offset;
        for (const auto& e : disc.entries) {
            if (!e.volume_id || !ids.insert(e.volume_id).second || !e.sha256_hex.empty() ||
                e.offset_in_disc != pos || e.aligned_size_bytes > h.capacity_bytes - pos ||
                e.aligned_size_bytes % h.block_size_bytes || !e.image_size_bytes ||
                e.image_size_bytes > e.aligned_size_bytes) return false;
            const auto tail = e.aligned_size_bytes - e.image_size_bytes;
            if (tail < DISC_VOLUME_TRAILER_BYTES || tail - DISC_VOLUME_TRAILER_BYTES >= h.block_size_bytes)
                return false;
            pos += e.aligned_size_bytes;
        }
        disc.size = pos;
        return true;
    }

    // 把 epoch 毫秒时间戳格式化为本地时间字符串；localtime_r / strftime 失败时返回空串。
    static std::string FormatLocalTimeMs(uint64_t epoch_ms, const char* fmt) {
        const std::time_t t = static_cast<std::time_t>(epoch_ms / 1000);
        std::tm tm_buf{};
        if (::localtime_r(&t, &tm_buf) == nullptr) {
            return std::string();
        }
        char buf[32] = {0};
        if (std::strftime(buf, sizeof(buf), fmt, &tm_buf) == 0) {
            return std::string();
        }
        return std::string(buf);
    }

    // 统一的排障详情串："phase=<phase> subphase=<subphase>"，extra 非空时追加 " <extra>"。
    // 约定 extra 由调用方拼成 "k=v k2=v2" 形式，避免各处自行拼 "phase= ... subphase= ..."
    // 造成格式漂移（last_failure_reason_buf_ / last_sidecar_failure_reason_buf_ /
    // MarkTaskFailed 的 detail 都走这里）。
    static std::string FormatFailureDetail(const char* phase,
                                  const std::string& subphase,
                                  const std::string& extra = std::string()) {
        std::string detail;
        detail.reserve(64 + extra.size());
        detail.append("phase=").append(phase);
        detail.append(" subphase=").append(subphase);
        if (!extra.empty()) {
            detail.push_back(' ');
            detail.append(extra);
        }
        return detail;
    }

    // mmap 文件的 [offset, offset+read_size) 区间，追加到 *out 末尾；
    // 越界时 clamp 到文件剩余；out_is_last 非空时写入 offset+read_size>=file_size；
    // 不 unlink；产物释放由调用方（ReadPreparedFile / 清理线程）自行处理。
    volumemanager::ErrorCode ReadFileToStringMmap(const std::string& file_path,
                                                  std::string* out,
                                                  uint64_t offset,
                                                  uint64_t read_size,
                                                  bool* out_is_last) {
        if (!out) {
            return volumemanager::ErrorCode::INVALID_PARAMETER;
        }

        int fd = open(file_path.c_str(), O_RDONLY);
        if (fd < 0) return volumemanager::ErrorCode::FILE_NOT_FOUND;

        struct stat st;
        if (fstat(fd, &st) < 0) {
            close(fd);
            return volumemanager::ErrorCode::IO_ERROR;
        }

        const uint64_t file_size = static_cast<uint64_t>(st.st_size);

        // 末片判定：用原始 (offset, read_size)，不能用 effective_size（clamp 后会丢失"原意读到末片"的信号）。
        // offset >= file_size 也算末片（早返回路径下也能正确标识）。
        if (out_is_last) {
            *out_is_last = (offset + read_size >= file_size);
        }

        // offset 已在文件末尾或之后：空区间。
        if (offset >= file_size) {
            close(fd);
            return volumemanager::ErrorCode::SUCCESS;
        }

        // read_size=0 不再有"读到末尾"语义：直接返回 SUCCESS（mmap(0) 无效）。
        if (read_size == 0) {
            close(fd);
            return volumemanager::ErrorCode::SUCCESS;
        }

        // 实际可读字节数：clamp 到文件剩余。
        const uint64_t file_remaining = file_size - offset;
        const uint64_t effective_size = (read_size > file_remaining)
            ? file_remaining
            : read_size;

        void* addr = mmap(nullptr, effective_size, PROT_READ, MAP_PRIVATE, fd,
                          static_cast<off_t>(offset));
        if (addr == MAP_FAILED) {
            close(fd);
            return volumemanager::ErrorCode::IO_ERROR;
        }

        out->append(static_cast<const char*>(addr), effective_size);
        munmap(addr, effective_size);
        close(fd);
        return volumemanager::ErrorCode::SUCCESS;
    }
// #endregion

// #region 1. 构造 / 析构 / 状态查询

    OpticalNodeManager::OpticalNodeManager(volumemanager::VolumeManagerOptions volume_options,
                                           const std::string& root_dir,
                                           uint64_t capacity_in_images,
                                           uint8_t available_id_count,
                                           uint64_t disc_capacity_bytes,
                                           uint32_t standard_images_per_disc,
                                           uint64_t disc_block_size_bytes,
                                           uint32_t max_write_images,
                                           const std::string& scheduler_addr,
                                           cd_manager_sim::CDManagerConfig cd_manager_config)
        : volume_options_(volume_options),
          cd_read_task_queue_(new WR_task::WRTaskQueue()),
          zip_task_queue_(new WR_task::WRTaskQueue()),
          archive_task_queue_(new ArchiveRequestQueue()),
          scheduler_addr_(scheduler_addr),
          cd_burn_task_queue_(new WR_task::WRTaskQueue()),
          task_map_(new WR_task::WRTaskMap()),
          available_volume_ids(),
          available_disk_ids() {
        root_dir_ = root_dir;
        capacity_bytes_ = ImageCapacityBytes(capacity_in_images, volume_options_.volume_size);
        available_id_count_ = available_id_count;
        disc_capacity_bytes_ = disc_capacity_bytes;
        standard_images_per_disc_ = standard_images_per_disc;
        disc_block_size_bytes_ = disc_block_size_bytes;
        cd_manager_config_ = std::move(cd_manager_config);
        max_write_bytes_ = ImageCapacityBytes(std::max<uint32_t>(1, max_write_images),
                                              volume_options_.volume_size);
    }

    OpticalNodeManager::~OpticalNodeManager() {
        StopBackgroundWorkers();
        // 未显式 Shutdown 时也要等待卷管理器内部线程退出，再释放节点资源。
        volume_manager_.reset();
        cd_manager_.reset();

        // 清理 volume_read_index_ 残留 mapping，避免外部观察到指向已 Stop task 的引用。
        volume_read_index_.Clear();

        delete cd_read_task_queue_;
        delete zip_task_queue_;
        delete archive_task_queue_;
        delete cd_burn_task_queue_;
        delete task_map_;
    }

    // 把字符串先拷到成员变量再发布指针，避免栈上临时 string 析构导致悬空。
    void OpticalNodeManager::SetStatus(const std::string& new_status, const std::string& reason) {
        status_buf_ = new_status;
        status_.store(status_buf_.c_str(), std::memory_order_release);

        if (reason.empty()) {
            last_status_reason_.store("", std::memory_order_release);
        } else {
            last_failure_reason_buf_ = reason;
            last_status_reason_.store(last_failure_reason_buf_.c_str(), std::memory_order_release);
        }
    }

    std::string OpticalNodeManager::GetStatus() const {
        const char* current = status_.load(std::memory_order_acquire);
        return current != nullptr ? std::string(current) : std::string(manager_status::kUninitialized);
    }

    bool OpticalNodeManager::IsReady() const {
        const char* current = status_.load(std::memory_order_acquire);
        return current != nullptr && std::string(current) == manager_status::kRunning;
    }

    std::string OpticalNodeManager::GetStatusDetail() const {
        const char* current = status_.load(std::memory_order_acquire);
        const char* reason  = last_status_reason_.load(std::memory_order_acquire);

        std::string detail = (current != nullptr) ? current : manager_status::kUninitialized;
        if (reason != nullptr && reason[0] != '\0') {
            detail += " (";
            detail += reason;
            detail += ")";
        }
        // 追加副作用失败上下文（清理残留失败等），与主错分流。
        if (!last_sidecar_failure_reason_buf_.empty()) {
            detail += " sidecar=(";
            detail += last_sidecar_failure_reason_buf_;
            detail += ")";
        }
        {
            std::lock_guard<std::mutex> lock(archive_backpressure_mutex_);
            if (!archive_failure_.empty()) detail += " last_archive_error=(" + archive_failure_ + ")";
        }
        {
            std::lock_guard<std::mutex> lock(burn_result_mutex_);
            if (!burn_result_error_.empty()) detail += " last_burn_error=(" + burn_result_error_ + ")";
        }
        const auto pack_failure = pack_handoff_.LastFailure();
        if (!pack_failure.empty()) detail += " last_pack_error=(" + pack_failure + ")";
        const ArchiveBackpressureState backpressure = GetArchiveBackpressureState();
        detail += " backpressure=(throttled=";
        detail += backpressure.throttled ? "true" : "false";
        detail += " write_bytes=" + std::to_string(backpressure.write_bytes) + "/" +
                  std::to_string(backpressure.write_byte_limit);
        detail += " input_pending=" + std::to_string(backpressure.input_pending_bytes) + "/" +
                  std::to_string(backpressure.input_pending_limit);
        detail += ")";
        return detail;
    }

    OpticalLibraryInventory OpticalNodeManager::GetInventory() const {
        OpticalLibraryInventory inv;
        inv.observed_at_ms = WR_task::NowMs();
        inv.metadata_ready = telemetry_metadata_ready_.load();
        if (!IsReady()) {
            inv.collection_error = "archive engine is not running";
            return inv;
        }
        // 静态硬件属性（光驱总数、盘片槽位）以配置为准——与注册使用同一来源，
        // 避免组件侧归一导致“注册值 ≠ 库存值”的双真源。
        inv.drive_total = static_cast<uint32_t>(std::max(1, cd_manager_config_.num_drives));
        inv.disc_count = cd_manager_config_.total_disc_count;
        inv.slot_count = cd_manager_config_.slot_count;
        // 运行时属性以 cd_manager 为准：忙光驱、已用盘数、正在执行的刻录任务数。
        if (cd_manager_ != nullptr) {
            inv.disc_count = cd_manager_->TotalDiscCount();
            inv.drive_busy = static_cast<uint32_t>(cd_manager_->BusyDriveCount());
            inv.disc_used = cd_manager_->UsedDiscCount();
            inv.disc_burning = static_cast<uint64_t>(cd_manager_->ActiveBurnTaskCount());
            inv.inventory_valid = inv.disc_used <= inv.disc_count &&
                                  inv.disc_burning <= inv.disc_count - inv.disc_used &&
                                  inv.disc_count <= inv.slot_count;
        }
        if (!inv.inventory_valid) inv.collection_error += "disc model inventory unavailable or inconsistent; ";
        // 尚未就绪时仅提供配置容量。就绪后从同一次快照获取容量及实际已分配的字节数。
        inv.staging_capacity_bytes = capacity_bytes_;
        if (space_manager_ != nullptr) {
            space_manager::ImageDirStats stats{};
            if (space_manager_->GetStats(stats) == volumemanager::ErrorCode::SUCCESS) {
                inv.staging_capacity_bytes = stats.capacity_bytes;
                inv.staging_used_bytes = stats.used_bytes;
                inv.staging_used_images = stats.used_images;
                inv.staging_write_bytes = stats.write_bytes;
                inv.staging_read_bytes = stats.read_bytes;
                inv.staging_valid = stats.capacity_bytes && stats.used_bytes <= stats.capacity_bytes &&
                                    stats.read_bytes <= stats.used_bytes &&
                                    stats.write_bytes == stats.used_bytes - stats.read_bytes;
                inv.cache_healthy = inv.staging_valid;
            }
        }
        if (!inv.staging_valid) inv.collection_error += "staging allocation statistics unavailable or over quota; ";
        // 后台任务：按类型统计非终态读/写任务（刻录任务数已由 cd_manager 提供）。
        if (task_map_ != nullptr) {
            inv.background_valid = archive_task_queue_ != nullptr && cd_manager_ != nullptr;
            inv.pending_archive_batches = telemetry_archive_batches_.load();
            const auto packed = pack_handoff_.PendingCount(/*include_processing=*/true);
            inv.background_tasks += packed;
            inv.pending_write_tasks += packed;
            for (const WR_task::WRTask& task : task_map_->SnapshotAll()) {
                if (task.isTaskTerminal()) {
                    continue;
                }
                ++inv.background_tasks;
                switch (task.type) {
                    case WR_task::WRTaskType::READ:
                    case WR_task::WRTaskType::CD_READ:
                        ++inv.pending_read_tasks;
                        break;
                    case WR_task::WRTaskType::WRITE:
                    case WR_task::WRTaskType::CD_BURN:
                    case WR_task::WRTaskType::DISC_BURN:
                    case WR_task::WRTaskType::ARCHIVE_FLUSH:
                        ++inv.pending_write_tasks;
                        break;
                    default:
                        break;
                }
            }
        }
        if (!inv.background_valid) inv.collection_error += "background task statistics unavailable; ";
        if (!inv.metadata_ready) inv.collection_error += "runtime metadata recovery incomplete; ";
        return inv;
    }

    void OpticalNodeManager::SetMetricsCollectors(zb::metrics::NodeMetricsCollector* cache_hit,
                                                  zb::metrics::NodeMetricsCollector* disc) {
        metrics_cache_hit_ = cache_hit;
        metrics_disc_ = disc;
    }
// #endregion

// #region 2. 生命周期（启动 / 关机）

    // StopBackgroundWorkers 已关闭队列并收回消费者。重试启动不能把上次
    // 未完成的恢复结果再叠加到快照上，也不能沿用已关闭的队列。
    void OpticalNodeManager::ResetForRestart() {
        volume_manager_.reset();
        cd_read_task_queue_->Reset();
        zip_task_queue_->Reset();
        cd_burn_task_queue_->Reset();
        archive_task_queue_->Reset();
        task_map_->Clear();
        volume_read_index_.Clear();
        available_volume_ids = {};
        available_disk_ids = {};
        pending_archive_request_.reset();
        pending_archive_file_index_ = 0;
        published_pack_.reset();
        resume_archive_flush_ = false;
        archive_failure_.clear();
        burn_result_error_.clear();
        last_sidecar_failure_reason_buf_.clear();
        stop_requested_.store(false);
    }

    bool OpticalNodeManager::Run() {
        // 状态机守卫：RUNNING 幂等成功；INITIALIZING / STOPPING 重入拒绝。
        const std::string current_status = GetStatus();
        if (current_status == manager_status::kRunning) {
            // 经 SetStatus 发布原因指针；直接改 last_failure_reason_buf_ 会让
            // 已发布的 last_status_reason_ 指向重新分配前的旧缓冲。
            SetStatus(manager_status::kRunning,
                      FormatFailureDetail(start_failure_phase::kRunGuard, "idempotent_already_running",
                          "status=" + current_status));
            return true;
        }
        if (current_status == manager_status::kInitializing ||
            current_status == manager_status::kStopping) {
            std::string status_lower = current_status;
            for (auto& c : status_lower) c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
            // 同上：重入拒绝的原因也要经 SetStatus 发布。
            SetStatus(current_status,
                      FormatFailureDetail(start_failure_phase::kRunGuard, "reentry_during_" + status_lower,
                          "status=" + current_status));
            return false;
        }
        SetStatus(manager_status::kInitializing, "Run() entered");
        telemetry_metadata_ready_.store(false);
        if (current_status == manager_status::kStopped || current_status == manager_status::kStartFailed)
            ResetForRestart();

        if (!InitializeDir()) {
            // InitializeDir 已写子阶段到 last_failure_reason_buf_，这里拼顶层 phase。
            const std::string detailed = FormatFailureDetail(start_failure_phase::kInitializeDir, last_failure_reason_buf_);
            SetStatus(manager_status::kStartFailed, detailed);
            // 收尾：StopBackgroundWorkers 负责 joinable / cd_manager_ 守门，
            // 并保持 kStartFailed 与本次失败原因不被覆盖。
            StopBackgroundWorkers();
            return false;
        }

        // 重启后从 node_discs_meta 恢复「镜像 → 光盘」定位索引，
        // 否则已刻录光盘的读回请求无法定位 vdisc 与偏移。
        RebuildDiscImageIndex();

        // 重启恢复：读回关机快照（任务表 / 队列 / ID 计数器与可用 ID 池 / 归档断点 /
        // 镜像管理表），让关机前未完成的任务继续推进。
        // 必须在 StartBackgroundWorkers() 之前完成——否则线程启动时队列为空、
        // task_map_ 缺项会被消费者当作未知任务跳过。
        // 快照缺失或损坏仍可由磁盘记录恢复。归属冲突则保留现场，拒绝启动。
        // 封盘前的集合没有独立快照。按交接序号重放 .state，由 .result 确认上报进度。
        {
            std::lock_guard<std::mutex> lock(pending_disc_mutex_);
            ClearPendingDiscLocked();
            sealed_volume_sizes_.clear();
        }
        RecoveryIds reserved;
        if (!DiscoverRecoveryFiles(reserved)) {
            SetStatus(manager_status::kStartFailed, last_sidecar_failure_reason_buf_);
            StopBackgroundWorkers();
            return false;
        }
        const RuntimeStateLoadResult load_result = LoadRuntimeState(std::move(reserved));
        // 所有磁盘归属校验成功后才消费快照，失败时下次启动仍可恢复下载断点。
        if (!ReconcileAndReplay() ||
            (load_result == RuntimeStateLoadResult::kLoaded && !ConsumeRuntimeSnapshot())) {
            SetStatus(manager_status::kStartFailed, last_sidecar_failure_reason_buf_);
            StopBackgroundWorkers();
            return false;
        }
        // 清理 read/ 中无任务认领的孤儿读产物（单线程重建阶段，与恢复结果一致）。
        CleanupOrphanReadArtifacts();

        telemetry_archive_batches_.store(
            (archive_task_queue_ ? archive_task_queue_->Size() : 0) +
            (pending_archive_request_.has_value() ? 1 : 0));
        if (!StartBackgroundWorkers()) {
            // StartBackgroundWorkers 已写完整结构化 KV，直接转发给 SetStatus。
            SetStatus(manager_status::kStartFailed, last_failure_reason_buf_);
            StopBackgroundWorkers();
            volume_manager_.reset();
            if (load_result == RuntimeStateLoadResult::kLoaded &&
                (::rename((log_dir_ + "runtime_state_snapshot.loaded").c_str(),
                          (log_dir_ + "runtime_state_snapshot").c_str()) || !SyncDiscDirectory(log_dir_)))
                last_sidecar_failure_reason_buf_ = "restore runtime snapshot after worker startup failed";
            return false;
        }
        telemetry_metadata_ready_.store(load_result != RuntimeStateLoadResult::kLoadFailed);
        // 保留 LoadRuntimeState 的结果：区分「无快照的正常退化」与「有快照但加载失败」。
        // 后者只落在单槽 sidecar 里，运行期很快会被其它失败覆盖，因此在状态原因里显式带出。
        switch (load_result) {
            case RuntimeStateLoadResult::kLoaded:
                SetStatus(manager_status::kRunning, "Run() succeeded, runtime state restored");
                break;
            case RuntimeStateLoadResult::kLoadFailed:
                SetStatus(manager_status::kRunning, "Run() succeeded, runtime snapshot load FAILED");
                break;
            case RuntimeStateLoadResult::kNoSnapshot:
                SetStatus(manager_status::kRunning, "Run() succeeded, no runtime snapshot");
                break;
        }
        return true;
    }

    bool OpticalNodeManager::Shutdown() {
        const std::string current_status = GetStatus();

        // 幂等：已停止、或从未 Run 过（无内存态可收尾）时直接成功。
        if (current_status == manager_status::kStopped ||
            current_status == manager_status::kUninitialized) {
            return true;
        }

        // 启动失败：Run() 已把失败根因发布到 kStartFailed，保持该状态与原因不被覆盖
        // （与 StopBackgroundWorkers 的 keep_start_failure 约定一致）。
        // 且**不落盘**——此时 runtime_state_snapshot 可能仍是上次未消费的快照，
        // 用当前空状态覆盖会让下次启动丢失可恢复状态。
        if (current_status == manager_status::kStartFailed) {
            StopBackgroundWorkers();
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kPersistRuntimeState, "skipped_after_start_failure",
                "status=" + current_status);
            return true;
        }

        SetStatus(manager_status::kStopping, "Shutdown entered");
        // 先停线程再落盘：join 之后没有任何线程会再改 task_map_ / 队列 / 中间态，
        // 这是唯一的全局静止点（cd_manager 的活跃任务被 abandon，不触发回调）。
        StopBackgroundWorkers();

        // 线程已 join，无并发访问：清空读会话表，避免下次 Run() 残留旧 read_handle。
        read_sessions_.CloseAll();

        // 内部打包线程也可能停在发布目录与交接回调之间，先等其完全退出。
        std::unique_ptr<volumemanager::VolumeManager> stopping_manager;
        {
            std::lock_guard<std::mutex> lock(archive_backpressure_mutex_);
            stopping_manager = std::move(volume_manager_);
        }
        stopping_manager.reset();
        const bool persisted = PersistRuntimeState();
        SetStatus(manager_status::kStopped,
                  persisted ? "Shutdown completed, runtime state persisted"
                            : "Shutdown completed, runtime state NOT persisted (see sidecar)");
        return true;
    }

    bool OpticalNodeManager::StartBackgroundWorkers() {
        if (!volume_manager_) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kStartWorkers, "volume_manager_null");
            return false;
        }
        if (cd_manager_ == nullptr) {
            // 防御性兜底：InitializeDir 实际未成功但 Run() 仍走到这里。
            // 收尾由 Run() 统一调 StopBackgroundWorkers() 完成。
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kStartWorkers, "cd_manager_null");
            return false;
        }

        stop_requested_.store(false, std::memory_order_relaxed);

        cd_manager_->SetReadCompleteCallback(
            [this](const cd_manager_sim::ReadCompleteEvent& event) {
                OnCDReadComplete(event);
            });

        cd_manager_->SetBurnCompleteCallback(
            [this](const cd_manager_sim::BurnCompleteEvent& event) {
                OnCDBurnComplete(event);
            });

        // cd_manager_->Start() 在所有 thread 创建之前调用；失败路径收尾由 Run() 统一 Stop。
        try {
            cd_manager_->Start();
        } catch (const std::system_error& e) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kStartWorkers, "cd_manager_start_failed",
                std::string("what=") + e.what());
            return false;
        }

        // 快照和计数器已恢复，先启动补号线程，再允许归档和封卷任务取号。
        if (!volume_id_thread_.joinable()) {
            try {
                std::lock_guard<std::mutex> lock(volume_id_mutex_);
                volume_id_thread_ = std::thread(&OpticalNodeManager::EnsureAvailableVolumeIds, this);
                volume_id_status_ = volumemanager::ErrorCode::SUCCESS;
            } catch (const std::system_error& e) {
                last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kStartWorkers,
                    "StartBackgroundWorkers.thread=volume_id", std::string("what=") + e.what());
                return false;
            }
        }

        if (!pack_result_thread_.joinable()) {
            try {
                pack_result_thread_ = std::thread(&OpticalNodeManager::ProcessPackResults, this);
            } catch (const std::system_error& e) {
                last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kStartWorkers,
                    "StartBackgroundWorkers.thread=pack_result", std::string("what=") + e.what());
                return false;
            }
        }

        if (!cd_read_task_thread_.joinable()) {
            try {
                cd_read_task_thread_ = std::thread(&OpticalNodeManager::CDReadTaskProcessor, this);
            } catch (const std::system_error& e) {
                last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kStartWorkers, start_failure_phase::kThreadRead,
                    std::string("what=") + e.what());
                return false;
            }
        }

        if (!zip_task_thread_.joinable()) {
            try {
                zip_task_thread_ = std::thread(&OpticalNodeManager::ZipTaskProcessor, this);
            } catch (const std::system_error& e) {
                last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kStartWorkers, start_failure_phase::kThreadZip,
                    std::string("what=") + e.what());
                return false;
            }
        }

        if (!cd_burn_task_thread_.joinable()) {
            try {
                burn_result_thread_ = std::thread(&OpticalNodeManager::BurnResultProcessor, this);
                cd_burn_task_thread_ = std::thread(&OpticalNodeManager::CDBurnTaskProcessor, this);
            } catch (const std::system_error& e) {
                last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kStartWorkers, start_failure_phase::kThreadBurn,
                    std::string("what=") + e.what());
                return false;
            }
        }

        if (!cleanup_thread_.joinable()) {
            try {
                cleanup_thread_ = std::thread(&OpticalNodeManager::CleanupTaskProcessor, this);
            } catch (const std::system_error& e) {
                last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kStartWorkers, "StartBackgroundWorkers.thread=cleanup",
                    std::string("what=") + e.what());
                return false;
            }
        }

        // 最后启动归档线程，保证重放交接时刻录和释放线程都能推进。
        if (!archive_task_thread_.joinable()) {
            try {
                archive_task_thread_ = std::thread(&OpticalNodeManager::ArchiveTaskProcessor, this);
            } catch (const std::system_error& e) {
                last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kStartWorkers, start_failure_phase::kThreadArchive,
                    std::string("what=") + e.what());
                return false;
            }
        }

        last_failure_reason_buf_.clear();
        return true;
    }

    void OpticalNodeManager::StopBackgroundWorkers() {
        brpc::CallId pending_id_call{};
        brpc::CallId pending_report_call{};
        brpc::CallId pending_disk_call{}, pending_burn_call{};
        {
            std::lock_guard<std::mutex> lock(volume_id_mutex_);
            stop_requested_.store(true, std::memory_order_relaxed);
            volume_id_status_ = volumemanager::ErrorCode::MANAGER_NOT_READY;
            pending_id_call.value = volume_id_rpc_id_;
            pending_report_call.value = pack_report_rpc_id_;
            pending_disk_call.value = disk_id_rpc_id_;
            pending_burn_call.value = burn_report_rpc_id_;
        }
        // 打包回调也可能在等待卷号，必须先唤醒它再 join 节点线程。
        volume_id_cv_.notify_all();
        if (pending_id_call.value) brpc::StartCancel(pending_id_call);
        if (pending_report_call.value) brpc::StartCancel(pending_report_call);
        if (pending_disk_call.value) brpc::StartCancel(pending_disk_call);
        if (pending_burn_call.value) brpc::StartCancel(pending_burn_call);
        {
            std::lock_guard<std::mutex> lock(burn_result_mutex_);
            burn_result_cv_.notify_all();
        }
        // 在 join 之前同时唤醒等卷的处理线程和等待打包结果的批尾线程。
        pack_handoff_.Close();

        const std::string current_status = GetStatus();
        // 启动失败已通过 SetStatus(kStartFailed, 详细原因) 发布；收尾时保持该状态与原因，
        // 否则会被 kStopping / kStopped 覆盖，导致上层拿不到失败根因。
        const bool keep_start_failure = (current_status == manager_status::kStartFailed);
        if (!keep_start_failure && current_status != manager_status::kStopped) {
            SetStatus(manager_status::kStopping, "StopBackgroundWorkers entered");
        }

        // 先停止下载和批尾交接，关机快照保留未处理的请求。
        if (archive_task_queue_ != nullptr) {
            archive_task_queue_->Close();
        }
        // 唤醒可能阻塞在背压等待上的归档线程：让它看到 stop / 队列已关闭后退出。
        // 需持背压锁 notify，避免通知落在等待方「判定谓词 → 进入睡眠」窗口内而丢失（会导致 join 卡死）。
        {
            std::lock_guard<std::mutex> lock(archive_backpressure_mutex_);
            archive_backpressure_cv_.notify_all();
        }

        if (archive_task_thread_.joinable()) {
            archive_task_thread_.join();
        }

        if (cd_read_task_queue_ != nullptr) {
            cd_read_task_queue_->Close();
        }

        if (cd_read_task_thread_.joinable()) {
            cd_read_task_thread_.join();
        }

        // 必须在 cd_manager_->Stop() 之前关闭 zip_task_queue_，OnCDReadComplete 仍在写入。
        if (zip_task_queue_ != nullptr) {
            zip_task_queue_->Close();
        }

        if (zip_task_thread_.joinable()) {
            zip_task_thread_.join();
        }

        if (pack_result_thread_.joinable()) {
            pack_result_thread_.join();
        }

        if (volume_id_thread_.joinable()) {
            volume_id_thread_.join();
        }

        if (cd_burn_task_queue_ != nullptr) {
            cd_burn_task_queue_->Close();
        }

        if (cd_burn_task_thread_.joinable()) {
            cd_burn_task_thread_.join();
        }

        // 清理线程仅依赖 stop_requested_ 退出，不访问队列 / cd_manager。
        if (cleanup_thread_.joinable()) {
            cleanup_thread_.join();
        }

        if (cd_manager_ != nullptr) {
            cd_manager_->Stop();
        }

        if (burn_result_thread_.joinable()) burn_result_thread_.join();
        streamed_discs_.clear();
        // 停机与成功回调可能并发。未能首次落盘的结果在最后一次快照前再试一次。
        for (const auto& item : burn_results_) {
            if (!item.second.persisted && !SaveBurnResult(item.second)) {
                std::lock_guard<std::mutex> lock(burn_result_mutex_);
                burn_result_error_ = "disk_id=" + std::to_string(item.second.disc_id) + " step=shutdown_persist";
            }
        }
        burn_results_.clear();

        if (!keep_start_failure) {
            SetStatus(manager_status::kStopped, "StopBackgroundWorkers completed");
        }
    }
// #endregion

// #region 3. 初始化与目录

    bool OpticalNodeManager::InitializeDir() {
        if (!disc_capacity_bytes_ || !disc_block_size_bytes_ || disc_block_size_bytes_ > UINT32_MAX) {
            last_failure_reason_buf_ = "invalid_disc_capacity_or_block_size";
            return false;
        }
        if (!capacity_bytes_ || !max_write_bytes_) {
            last_failure_reason_buf_ = "image_capacity_or_write_limit_zero_or_overflow";
            return false;
        }
        if (root_dir_.empty()) {
            last_failure_reason_buf_ = "root_dir_empty";
            return false;
        }
        if (root_dir_.find('\0') != std::string::npos) {
            last_failure_reason_buf_ = "root_dir_invalid";
            return false;
        }

        // 规范化 root_dir_ 并派生七个子目录。
        if (root_dir_.back() != '/') {
            root_dir_ += '/';
        }

        input_file_dir_   = root_dir_ + "input/";
        temp_dir_         = root_dir_ + "temp/";
        image_dir_        = root_dir_ + "image/";
        read_dir_         = root_dir_ + "read/";
        disc_sim_dir_     = root_dir_ + "disc_sim/";
        meta_dir_         = root_dir_ + "meta/";
        log_dir_          = root_dir_ + "log/";

        const std::string dirs[] = {
            root_dir_,
            input_file_dir_,
            temp_dir_,
            image_dir_,
            read_dir_,
            disc_sim_dir_,
            meta_dir_,
            log_dir_,
        };

        // 记录本次新创建的目录，失败回滚时只删这些。
        std::vector<std::string> created_dirs;
        created_dirs.reserve(sizeof(dirs) / sizeof(dirs[0]));

        for (const auto& dir : dirs) {
            if (::mkdir(dir.c_str(), 0755) == 0) {
                created_dirs.push_back(dir);
                continue;
            }
            const int error = errno;
            if (error == EEXIST) {
                struct stat dir_stat{};
                if (::stat(dir.c_str(), &dir_stat) == 0 && S_ISDIR(dir_stat.st_mode)) {
                    continue;
                }
                last_failure_reason_buf_ = "dir_not_directory path=" + dir;
            } else {
                last_failure_reason_buf_ = std::string("mkdir_failed path=")
                    + dir + " errno=" + std::to_string(error);
            }
            RollbackCreatedDirs(created_dirs);
            return false;
        }

        if (!InitializeManagers()) {
            RollbackCreatedDirs(created_dirs);
            return false;
        }
        last_failure_reason_buf_.clear();
        return true;
    }

    bool OpticalNodeManager::InitializeManagers() {
        // 先用局部对象完成配置，任何一步失败都会在回滚目录前释放本轮资源。
        const char* stage = "CDManager_ctor";
        try {
            auto config = cd_manager_config_;
            config.workspace_root = disc_sim_dir_;
            auto cd_manager = std::make_unique<cd_manager_sim::CDManager>(std::move(config));

            stage = "SpaceManager_init";
            auto space_manager = std::make_unique<space_manager::SpaceManager>(image_dir_);
            const auto rebuild_ret = space_manager->RebuildManagementTable();
            if (rebuild_ret != volumemanager::ErrorCode::SUCCESS) {
                last_failure_reason_buf_ = std::string("SpaceManager_Rebuild_failed code=")
                    + std::to_string(static_cast<int>(rebuild_ret));
                return false;
            }
            const auto cap_ret = space_manager->SetCapacityInBytes(capacity_bytes_);
            if (cap_ret != volumemanager::ErrorCode::SUCCESS) {
                last_failure_reason_buf_ = std::string("SpaceManager_SetCapacity_failed code=")
                    + std::to_string(static_cast<int>(cap_ret))
                    + " capacity_bytes=" + std::to_string(capacity_bytes_);
                return false;
            }

            stage = "VolumeManager_init";
            auto volume_manager = std::make_unique<volumemanager::VolumeManager>(volume_options_);
            auto check_dir = [this](const char* operation, const std::string& path,
                                    volumemanager::ErrorCode result) {
                if (result == volumemanager::ErrorCode::SUCCESS) {
                    return true;
                }
                last_failure_reason_buf_ = std::string(operation) + "_failed path=" + path
                    + " code=" + std::to_string(static_cast<int>(result));
                return false;
            };
            if (!check_dir("SetInputFileDir", input_file_dir_, volume_manager->SetInputFileDir(input_file_dir_)) ||
                !check_dir("SetTempDir", temp_dir_, volume_manager->SetTempDir(temp_dir_)) ||
                !check_dir("SetReadDir", read_dir_, volume_manager->SetReadDir(read_dir_))) {
                return false;
            }
            // 此时 SpaceManager 已重建。先补齐移动中断的卷，供后续 ID 池去重。
            stage = "PackHandoff_init";
            const auto handoff = OpenPackHandoff(*space_manager);
            if (handoff != volumemanager::ErrorCode::SUCCESS) {
                last_failure_reason_buf_ = std::string(stage) + "_failed code=" +
                    std::to_string(static_cast<int>(handoff)) + " " + pack_handoff_.LastFailure();
                return false;
            }
            volume_manager->SetPackReporter(this);

            cd_manager_ = std::move(cd_manager);
            std::lock_guard<std::mutex> lock(archive_backpressure_mutex_);
            space_manager_ = std::move(space_manager);
            volume_manager_ = std::move(volume_manager);
            return true;
        } catch (const std::exception& e) {
            last_failure_reason_buf_ = std::string(stage) + "_failed what=" + e.what();
        } catch (...) {
            last_failure_reason_buf_ = std::string(stage) + "_failed what=<unknown>";
        }
        return false;
    }

    // 倒序删除本次 InitializeDir 新建的目录；非空 / 无权限时静默跳过。
    void OpticalNodeManager::RollbackCreatedDirs(const std::vector<std::string>& created_dirs) {
        for (auto it = created_dirs.rbegin(); it != created_dirs.rend(); ++it) {
            if (it->empty()) {
                continue;
            }
            if (::rmdir(it->c_str()) != 0) {
                // 非空 / 权限不足 / 被占用：留给上层或下次 Run() 复用。
            }
        }
    }

    void OpticalNodeManager::RebuildDiscImageIndex() {
        telemetry_archive_index_ready_.store(false);
        {
            std::lock_guard<std::mutex> lock(disc_image_index_mutex_);
            disc_image_index_.clear();
            disc_index_tail_.reset();
        }

        const std::string path = meta_dir_ + "node_discs_meta";
        struct stat st {};
        if (::lstat(path.c_str(), &st) != 0) {
            // 首次启动尚无该文件：空索引即为正确状态。
            telemetry_archive_index_ready_.store(errno == ENOENT);
            return;
        }
        if (!S_ISREG(st.st_mode)) return;
        if (st.st_size <= 0) {
            telemetry_archive_index_ready_.store(st.st_size == 0);
            return;
        }

        // 全量读入后顺序扫描：文件为「32B 块头 + entry_count×128B 记录」的追加序列，
        // 规模与镜像总数成正比（每镜像 128B），一次读入可接受。
        std::vector<uint8_t> buffer(static_cast<size_t>(st.st_size));
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd < 0) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kRebuildDiscImageIndex, "open_failed",
                "path=" + path + " errno=" + std::to_string(errno));
            return;
        }
        size_t read_total = 0;
        bool read_ok = true;
        while (read_total < buffer.size()) {
            const ssize_t n = ::read(fd, buffer.data() + read_total, buffer.size() - read_total);
            if (n < 0) {
                if (errno == EINTR) {
                    continue;
                }
                read_ok = false;
                break;
            }
            if (n == 0) {
                break;
            }
            read_total += static_cast<size_t>(n);
        }
        ::close(fd);
        if (!read_ok || read_total != buffer.size()) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kRebuildDiscImageIndex, "read_failed",
                "path=" + path + " read=" + std::to_string(read_total) +
                " size=" + std::to_string(buffer.size()));
            return;
        }

        std::unordered_map<uint64_t, DiscImageLocation> rebuilt;
        std::unordered_set<uint64_t> discs;
        size_t cursor = 0;
        size_t parsed_blocks = 0;
        bool complete = true;
        while (cursor < buffer.size()) {
            DiscIndexHeader header;
            if (!DiscIndexHeader::Parse(buffer.data() + cursor, buffer.size() - cursor, header) ||
                !header.disc_id || !header.entry_count || !discs.insert(header.disc_id).second) {
                complete = false;
                break;
            }
            const uint64_t block_bytes =
                DISC_INDEX_HEADER_SIZE +
                static_cast<uint64_t>(header.entry_count) * DISC_IMAGE_RECORD_SIZE;
            // 块不完整（进程中断留下的残块）→ 停止扫描，保留此前已解析的块。
            if (block_bytes > buffer.size() - cursor) {
                complete = false;
                break;
            }

            const std::string disk_id = std::to_string(header.disc_id);
            // 整盘验证成功才发布。不能让残块中的第一条记录覆盖更早的有效索引。
            std::unordered_map<uint64_t, DiscImageLocation> block;
            uint64_t next_offset = 0;
            for (uint32_t i = 0; i < header.entry_count; ++i) {
                DiscImageEntry entry;
                const size_t record_offset =
                    cursor + DISC_INDEX_HEADER_SIZE + static_cast<size_t>(i) * DISC_IMAGE_RECORD_SIZE;
                if (!DiscImageEntry::Parse(buffer.data() + record_offset, DISC_IMAGE_RECORD_SIZE, entry) ||
                    !entry.volume_id || !entry.image_size_bytes || entry.image_size_bytes > entry.aligned_size_bytes ||
                    !entry.offset_in_disc || (i && entry.offset_in_disc != next_offset) ||
                    entry.offset_in_disc > UINT64_MAX - entry.aligned_size_bytes ||
                    (!entry.sha256_hex.empty() && (entry.sha256_hex.size() != DISC_SHA256_HEX_LENGTH ||
                     entry.sha256_hex.find_first_not_of("0123456789abcdef") != std::string::npos)) ||
                    rebuilt.count(entry.volume_id) || block.count(entry.volume_id)) break;
                next_offset = entry.offset_in_disc + entry.aligned_size_bytes;
                block.emplace(entry.volume_id, DiscImageLocation{disk_id, entry.offset_in_disc,
                              entry.image_size_bytes, std::move(entry.sha256_hex)});
            }
            if (block.size() != header.entry_count) {
                complete = false;
                break;
            }
            rebuilt.merge(block);
            cursor += block_bytes;
            ++parsed_blocks;
        }

        if (!complete) {
            // 保留有效前缀。启动时必须找到可逐字节补全残块的成功回执。
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kRebuildDiscImageIndex, "node_discs_meta_truncated",
                "path=" + path +
                " parsed_blocks=" + std::to_string(parsed_blocks) +
                " parsed_bytes=" + std::to_string(cursor) +
                " size=" + std::to_string(buffer.size()));
        }

        std::lock_guard<std::mutex> lock(disc_image_index_mutex_);
        disc_image_index_ = std::move(rebuilt);
        if (!complete) disc_index_tail_ = cursor;
        telemetry_archive_index_ready_.store(complete);
    }
// #endregion

// #region 4. 运行期状态持久化与恢复（含已刻录光盘索引）

    std::vector<WR_task::WRTask> OpticalNodeManager::ListArchiveTasks() {
        std::vector<WR_task::WRTask> result;
        if (task_map_) for (const auto& task : task_map_->SnapshotAll()) {
            if (task.type == WR_task::WRTaskType::WRITE || task.type == WR_task::WRTaskType::CD_BURN ||
                task.type == WR_task::WRTaskType::DISC_BURN || task.type == WR_task::WRTaskType::ARCHIVE_FLUSH)
                result.push_back(task);
        }
        std::sort(result.begin(), result.end(), [](const auto& a, const auto& b) { return a.task_id < b.task_id; });
        return result;
    }

    std::vector<OpticalNodeManager::ArchivedImage> OpticalNodeManager::ListArchivedImages() {
        std::lock_guard<std::mutex> lock(disc_image_index_mutex_);
        std::vector<ArchivedImage> result;
        result.reserve(disc_image_index_.size());
        for (const auto& item : disc_image_index_) result.push_back({item.first, item.second});
        std::sort(result.begin(), result.end(), [](const auto& a, const auto& b) {
            return a.volume_id < b.volume_id;
        });
        return result;
    }

    bool OpticalNodeManager::ReadArchivedImageFiles(
        const ArchivedImage& image, std::vector<volumemanager::FileMetadata>* files,
        std::string* error) {
        files->clear();
        const auto fail = [files, error](const char* message) {
            files->clear();
            if (error) *error = message;
            return false;
        };
        // 路径只来自重建后的内部索引，不接受调用方提供文件路径。
        const std::string path = disc_sim_dir_ + "disc_" + image.location.disk_id + ".vdisc";
        const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
        if (fd < 0) return fail("indexed disc file unavailable");
        const auto close_fd = [](int* value) { ::close(*value); delete value; };
        std::unique_ptr<int, decltype(close_fd)> guard(new int(fd), close_fd);
        struct stat st {};
        const auto& location = image.location;
        if (::fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0 ||
            location.offset_in_disc > static_cast<uint64_t>(st.st_size) ||
            location.image_size_bytes > static_cast<uint64_t>(st.st_size) - location.offset_in_disc)
            return fail("indexed image exceeds disc file bounds");
        const auto read_at = [fd, &location](uint64_t offset, uint8_t* bytes, size_t size) {
            if (offset > location.image_size_bytes || size > location.image_size_bytes - offset)
                return false;
            size_t done = 0;
            while (done < size) {
                const ssize_t n = ::pread(fd, bytes + done, size - done,
                                         location.offset_in_disc + offset + done);
                if (n < 0 && errno == EINTR) continue;
                if (n <= 0) return false;
                done += static_cast<size_t>(n);
            }
            return true;
        };
        std::vector<uint8_t> header(volumemanager::VOLUME_METADATA_SIZE);
        volumemanager::VolumeMetadata volume;
        if (!read_at(0, header.data(), header.size()) ||
            volumemanager::Serializer::DeserializeVolumeMetadata(header, volume) !=
                volumemanager::ErrorCode::SUCCESS ||
            volume.magic_number != volumemanager::MAGIC_NUMBER ||
            volume.version != volumemanager::CURRENT_VERSION || volume.volume_id != image.volume_id)
            return fail("invalid or unsupported archived volume header");
        const auto within = [&location](uint64_t offset, uint64_t size) {
            return offset <= location.image_size_bytes && size <= location.image_size_bytes - offset;
        };
        // 只读取元数据，单次最多 64MiB；不读取、解压或校验业务载荷。
        if (volume.metadata_offset < header.size() || volume.metadata_size > 64ULL * 1024 * 1024 ||
            !within(volume.metadata_offset, volume.metadata_size) ||
            !within(volume.directory_offset, volume.directory_size) ||
            !within(volume.user_data_offset, volume.user_data_size) ||
            volume.directory_offset < volume.metadata_offset + volume.metadata_size ||
            volume.user_data_offset < volume.directory_offset + volume.directory_size ||
            volume.file_count > volume.metadata_size / (volumemanager::FILE_METADATA_FIXED_SIZE + 8))
            return fail("archived metadata exceeds query bounds or has invalid layout");
        std::vector<uint8_t> metadata(static_cast<size_t>(volume.metadata_size));
        if (!read_at(volume.metadata_offset, metadata.data(), metadata.size()))
            return fail("archived metadata read failed");
        size_t cursor = 0;
        std::unordered_set<uint64_t> inodes;
        for (uint32_t i = 0; i < volume.file_count; ++i) {
            const size_t start = cursor;
            if (cursor > metadata.size() ||
                volumemanager::FILE_METADATA_FIXED_SIZE > metadata.size() - cursor)
                return fail("truncated archived file metadata");
            cursor += volumemanager::FILE_METADATA_FIXED_SIZE;
            for (unsigned field = 0; field != 2; ++field) {
                if (metadata.size() - cursor < sizeof(uint32_t))
                    return fail("truncated archived metadata string");
                uint32_t length = 0;
                std::memcpy(&length, metadata.data() + cursor, sizeof(length));
                cursor += sizeof(length);
                if (length > 65536 || length > metadata.size() - cursor)
                    return fail("invalid archived metadata string length");
                cursor += length;
            }
            std::vector<uint8_t> record(metadata.begin() + start, metadata.begin() + cursor);
            volumemanager::FileMetadata file;
            if (volumemanager::Serializer::DeserializeFileMetadata(record, file) !=
                    volumemanager::ErrorCode::SUCCESS || file.inode_id == 0 ||
                file.volume_id != image.volume_id || !inodes.insert(file.inode_id).second ||
                file.offset_in_volume < volume.user_data_offset ||
                file.offset_in_volume - volume.user_data_offset > volume.user_data_size ||
                file.compressed_size > volume.user_data_size - (file.offset_in_volume - volume.user_data_offset))
                return fail("inconsistent archived file metadata");
            files->push_back(std::move(file));
        }
        if (cursor != metadata.size()) return fail("unparsed archived metadata bytes");
        std::sort(files->begin(), files->end(), [](const auto& a, const auto& b) {
            return a.inode_id < b.inode_id;
        });
        if (error) error->clear();
        return true;
    }

    // 流式核验实际文件载荷，不创建读缓存，不用卷索引摘要冒充文件摘要。
    bool OpticalNodeManager::HashArchivedFile(const ArchivedImage& image,
        const volumemanager::FileMetadata& file, std::string* sha, std::string* error) {
        const auto fail = [&](const char* msg) { if (error) *error = msg; return false; };
        if (!sha) return fail("missing archived payload digest output");
        sha->clear();
        if (file.volume_id != image.volume_id || file.offset_in_volume > image.location.image_size_bytes ||
            file.compressed_size > image.location.image_size_bytes - file.offset_in_volume)
            return fail("archived payload range invalid");
        Sha256 hash;
        if (!hash.IsValid()) return fail("archived payload digest initialization failed");
        const int fd = ::open((disc_sim_dir_ + "disc_" + image.location.disk_id + ".vdisc").c_str(), O_RDONLY | O_NOFOLLOW);
        if (fd < 0) return fail("cannot open archived payload");
        z_stream stream{};
        bool ok = !file.is_compressed || inflateInit(&stream) == Z_OK;
        const bool initialized = file.is_compressed && ok;
        uint64_t consumed = 0, produced = 0; int code = Z_OK;
        unsigned char input[65536], output[65536];
        while (ok && hash.IsValid() && consumed < file.compressed_size) {
            const size_t count = std::min<uint64_t>(sizeof(input), file.compressed_size - consumed);
            const auto n = ::pread(fd, input, count, image.location.offset_in_disc + file.offset_in_volume + consumed);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) { ok = false; break; }
            consumed += n;
            if (!file.is_compressed) {
                hash.Update(input, static_cast<size_t>(n));
                produced += n;
                continue;
            }
            stream.next_in = input; stream.avail_in = n;
            do {
                stream.next_out = output; stream.avail_out = sizeof(output);
                code = inflate(&stream, Z_NO_FLUSH);
                const size_t size = sizeof(output) - stream.avail_out;
                if (size > file.file_size - std::min(produced, file.file_size)) { ok = false; break; }
                hash.Update(output, size);
                if (!hash.IsValid()) break;
                produced += size;
                if (code == Z_STREAM_END) { ok = stream.avail_in == 0 && consumed == file.compressed_size; break; }
                if (code != Z_OK || (size == 0 && stream.avail_in != 0 && stream.avail_out != 0)) { ok = false; break; }
            } while (stream.avail_in || stream.avail_out == 0);
        }
        if (initialized) inflateEnd(&stream);
        ::close(fd);
        if (!hash.IsValid()) return fail("archived payload digest update failed");
        if (!ok || produced != file.file_size || (file.is_compressed && file.file_size && code != Z_STREAM_END))
            return fail("archived payload decompression/length validation failed");
        *sha = hash.FinalHex();
        if (sha->empty()) return fail("archived payload digest finalization failed");
        return true;
    }

    // 把运行期内存态写入 log/runtime_state_snapshot：
    //   [RuntimeStateMetaHeader][kCounters][kAvailableIds][kTasks][kQueues]
    //   [kArchiveQueue][kVolumeReadIndex][kImages][kDiscUsage]
    // 不落盘的状态（重启后由任务 + 磁盘产物重放恢复）：
    //   待排盘卷（由交接记录和上报结果恢复）、cd_manager 活跃任务与总光盘数。
    bool OpticalNodeManager::PersistRuntimeState() {
        if (log_dir_.empty()) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kPersistRuntimeState, "log_dir_empty");
            return false;
        }

        std::vector<uint8_t> body;
        uint32_t section_count = 0;
        auto append_section = [&](RuntimeStateSectionTag tag, const std::vector<uint8_t>& payload) {
            AppendSection(body, tag, payload);
            ++section_count;
        };

        // ① ID 计数器：三个单调递增序列，重启后必须续用（复用会导致文件名互相覆盖）。
        {
            std::vector<uint8_t> payload;
            AppendU64(payload, next_task_id_.load(std::memory_order_relaxed));
            AppendU64(payload, next_volume_id_.load(std::memory_order_relaxed));
            AppendU64(payload, next_disk_id_.load(std::memory_order_relaxed));
            append_section(RuntimeStateSectionTag::kCounters, payload);
        }

        // ② 可用 ID 池：volume / disk 各一份 FIFO 内容，保持顺序。
        {
            std::vector<uint8_t> payload;
            AppendU32(payload, static_cast<uint32_t>(available_volume_ids.size()));
            std::queue<uint64_t> volume_copy = available_volume_ids;
            while (!volume_copy.empty()) {
                AppendU64(payload, volume_copy.front());
                volume_copy.pop();
            }
            AppendU32(payload, static_cast<uint32_t>(available_disk_ids.size()));
            std::queue<uint64_t> disk_copy = available_disk_ids;
            while (!disk_copy.empty()) {
                AppendU64(payload, disk_copy.front());
                disk_copy.pop();
            }
            append_section(RuntimeStateSectionTag::kAvailableIds, payload);
        }

        // ③ 任务表：只留非终态任务。FINISH / FAILED 重放会把已完成的工作再做一遍，
        //    必须排除（FINISH 任务本就会被清理线程移除）。
        std::vector<WR_task::WRTask> tasks;
        if (task_map_ != nullptr) {
            for (const WR_task::WRTask& task : task_map_->SnapshotAll()) {
                if (!task.isTaskTerminal()) {
                    tasks.push_back(task);
                }
            }
        }
        std::unordered_set<uint64_t> persisted_task_ids;
        persisted_task_ids.reserve(tasks.size());
        {
            std::vector<uint8_t> payload;
            AppendU32(payload, static_cast<uint32_t>(tasks.size()));
            for (const WR_task::WRTask& task : tasks) {
                persisted_task_ids.insert(task.task_id);
                const std::vector<uint8_t> blob = SerializeWRTaskBlob(task);
                AppendU32(payload, static_cast<uint32_t>(blob.size()));
                payload.insert(payload.end(), blob.begin(), blob.end());
            }
            append_section(RuntimeStateSectionTag::kTasks, payload);
        }

        // ④ 三个任务队列的 FIFO 顺序。只落 (task_id, type)：任务详情在 kTasks 段，
        //    队列只需保留「谁、什么类型、什么顺序」。
        //    指向未落盘任务（终态 / 已被清理）的队列项直接丢弃——恢复后它们只会被
        //    消费者跳过，落盘也没有意义。
        auto append_task_queue = [&](const WR_task::WRTaskQueue* queue,
                                     std::vector<uint8_t>& payload) {
            std::vector<std::pair<uint64_t, uint32_t>> kept;
            if (queue != nullptr) {
                for (const WR_task::WRTaskShort& short_task : queue->SnapshotAll()) {
                    if (persisted_task_ids.find(short_task.task_id) == persisted_task_ids.end()) {
                        continue;
                    }
                    kept.emplace_back(short_task.task_id, static_cast<uint32_t>(short_task.type));
                }
            }
            AppendU32(payload, static_cast<uint32_t>(kept.size()));
            for (const auto& item : kept) {
                AppendU64(payload, item.first);
                AppendU32(payload, item.second);
            }
        };
        {
            std::vector<uint8_t> payload;
            append_task_queue(zip_task_queue_, payload);
            append_task_queue(cd_read_task_queue_, payload);
            append_task_queue(cd_burn_task_queue_, payload);
            append_section(RuntimeStateSectionTag::kQueues, payload);
        }

        // ⑤ 归档批次队列 + 下载断点（未下完的请求与其下一个待下载文件下标）。
        //    断点必须落盘，否则重启后已下载的分片会从批次头部重新下载。
        {
            std::vector<uint8_t> payload;
            std::vector<SendArchiveMetadataRequest> batches;
            if (archive_task_queue_ != nullptr) {
                batches = archive_task_queue_->SnapshotAll();
            }
            AppendU32(payload, static_cast<uint32_t>(batches.size()));
            for (const SendArchiveMetadataRequest& batch : batches) {
                const std::vector<uint8_t> blob = SerializeArchiveRequestBlob(batch);
                AppendU32(payload, static_cast<uint32_t>(blob.size()));
                payload.insert(payload.end(), blob.begin(), blob.end());
            }
            AppendU8(payload, pending_archive_request_.has_value() ? 1 : 0);
            if (pending_archive_request_.has_value()) {
                const std::vector<uint8_t> blob =
                    SerializeArchiveRequestBlob(*pending_archive_request_);
                AppendU32(payload, static_cast<uint32_t>(blob.size()));
                payload.insert(payload.end(), blob.begin(), blob.end());
            }
            AppendU64(payload, static_cast<uint64_t>(pending_archive_file_index_));
            append_section(RuntimeStateSectionTag::kArchiveQueue, payload);
        }

        // ⑥ 卷 → 挂起读任务索引（决定镜像就绪后批量推进哪些读任务）。
        {
            std::vector<uint8_t> payload;
            const std::vector<std::pair<std::string, std::vector<uint64_t>>> index =
                volume_read_index_.SnapshotAll();
            AppendU32(payload, static_cast<uint32_t>(index.size()));
            for (const auto& kv : index) {
                AppendString(payload, kv.first);
                AppendU32(payload, static_cast<uint32_t>(kv.second.size()));
                for (uint64_t task_id : kv.second) {
                    AppendU64(payload, task_id);
                }
            }
            append_section(RuntimeStateSectionTag::kVolumeReadIndex, payload);
        }

        // 段 7 保留给旧快照。新卷由 VolumeManager 管理，已交接的卷由 pack_*.state 恢复。
        // ⑧ 镜像管理表全量快照：volume_id + category，按 LRU 由旧到新。
        //    重启时与 image/ 的实际文件合并重建（category 与 LRU 都无法从文件名反推）。
        {
            std::vector<uint8_t> payload;
            std::vector<space_manager::ImageSnapshotEntry> images;
            if (space_manager_ != nullptr) {
                images = space_manager_->SnapshotImageEntries();
            }
            AppendU32(payload, static_cast<uint32_t>(images.size()));
            for (const space_manager::ImageSnapshotEntry& image : images) {
                AppendU64(payload, image.volume_id);
                AppendU32(payload, static_cast<uint32_t>(image.category));
            }
            append_section(RuntimeStateSectionTag::kImages, payload);
        }

        // ⑨ 光盘使用计数：只落已使用光盘数（每完成一张盘刻录 +1）。
        //    总光盘数由启动配置决定、运行期不变，不落盘。
        {
            std::vector<uint8_t> payload;
            const uint64_t used_disc_count =
                (cd_manager_ != nullptr) ? cd_manager_->UsedDiscCount() : 0;
            AppendU64(payload, used_disc_count);
            append_section(RuntimeStateSectionTag::kDiscUsage, payload);
        }

        RuntimeStateMetaHeader header;
        header.section_count = section_count;
        header.reserved = ::crc32_z(0, body.data(), body.size());
        header.created_at_ms = WR_task::NowMs();
        std::vector<uint8_t> file;
        header.Serialize(file);
        file.insert(file.end(), body.begin(), body.end());

        const std::string final_path = log_dir_ + "runtime_state_snapshot";
        const std::string tmp_path = final_path + ".tmp";
        const int fd = ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kPersistRuntimeState, "open_failed",
                "path=" + tmp_path + " errno=" + std::to_string(errno));
            return false;
        }
        if (!WriteAll(fd, reinterpret_cast<const char*>(file.data()), file.size())) {
            ::close(fd);
            ::unlink(tmp_path.c_str());
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kPersistRuntimeState, "write_failed",
                "path=" + tmp_path + " bytes=" + std::to_string(file.size()));
            return false;
        }
        // 先落盘再 rename：中断只会留下 .tmp，不会把半截快照当成有效状态读回。
        if (::fsync(fd) != 0) {
            ::close(fd);
            ::unlink(tmp_path.c_str());
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kPersistRuntimeState, "fsync_failed",
                "path=" + tmp_path + " errno=" + std::to_string(errno));
            return false;
        }
        if (::close(fd) != 0) {
            ::unlink(tmp_path.c_str());
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kPersistRuntimeState, "close_failed",
                "path=" + tmp_path + " errno=" + std::to_string(errno));
            return false;
        }
        if (::rename(tmp_path.c_str(), final_path.c_str()) != 0) {
            ::unlink(tmp_path.c_str());
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kPersistRuntimeState, "rename_failed",
                "from=" + tmp_path + " to=" + final_path + " errno=" + std::to_string(errno));
            return false;
        }
        if (!SyncDiscDirectory(log_dir_)) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kPersistRuntimeState, "directory_sync_failed", "path=" + log_dir_);
            return false;
        }
        return true;
    }

    // 读回 log/runtime_state_snapshot 并恢复内存态。
    //
    // 分两步：① 先校验快照 CRC 和分段边界；
    //         ② 再按固定顺序应用各段 —— 应用顺序与文件中的书写顺序无关，
    //            例如 kImages 必须在 计数对齐之前生效。
    RuntimeStateLoadResult OpticalNodeManager::LoadRuntimeState(RecoveryIds reserved) {
        // 快照文件存在但读 / 解析失败时置为 kLoadFailed；文件根本不存在则保持 kNoSnapshot。
        RuntimeStateLoadResult load_result = RuntimeStateLoadResult::kNoSnapshot;
        // 各 section 只借用快照字节，恢复计数器和 ID 池等内容时缓冲区必须仍然有效。
        std::vector<uint8_t> buffer;
        std::unordered_map<uint32_t, RuntimeStateReader> sections;

        // ① 读文件并切段。不存在 / 损坏都不阻塞启动，退化为「无快照」。
        if (!log_dir_.empty()) {
            const std::string path = log_dir_ + "runtime_state_snapshot";
            struct stat st {};
            const bool exists = ::lstat(path.c_str(), &st) == 0;
            if ((!exists && errno != ENOENT) || (exists && (!S_ISREG(st.st_mode) || st.st_size <= 0))) {
                load_result = RuntimeStateLoadResult::kLoadFailed;
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kLoadRuntimeState, "invalid_snapshot", "path=" + path);
            } else if (exists) {
                buffer.resize(static_cast<size_t>(st.st_size));
                const int fd = ::open(path.c_str(), O_RDONLY);
                size_t read_total = 0;
                bool read_ok = (fd >= 0);
                while (read_ok && read_total < buffer.size()) {
                    const ssize_t n = ::read(fd, buffer.data() + read_total,
                                             buffer.size() - read_total);
                    if (n < 0) {
                        if (errno == EINTR) {
                            continue;
                        }
                        read_ok = false;
                        break;
                    }
                    if (n == 0) {
                        break;
                    }
                    read_total += static_cast<size_t>(n);
                }
                if (fd >= 0) {
                    ::close(fd);
                }

                RuntimeStateMetaHeader header;
                if (!read_ok || read_total != buffer.size()) {
                    load_result = RuntimeStateLoadResult::kLoadFailed;
                    last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                        start_failure_phase::kLoadRuntimeState, "read_failed",
                        "path=" + path + " read=" + std::to_string(read_total) +
                        " size=" + std::to_string(buffer.size()));
                } else if (!RuntimeStateMetaHeader::Parse(buffer.data(), buffer.size(), header)) {
                    load_result = RuntimeStateLoadResult::kLoadFailed;
                    last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                        start_failure_phase::kLoadRuntimeState, "bad_header", "path=" + path);
                } else if (header.format_version >= 2 &&
                           header.reserved != ::crc32_z(0, buffer.data() + RUNTIME_STATE_HEADER_SIZE,
                                                         buffer.size() - RUNTIME_STATE_HEADER_SIZE)) {
                    load_result = RuntimeStateLoadResult::kLoadFailed;
                    last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                        start_failure_phase::kLoadRuntimeState, "snapshot_crc_mismatch", "path=" + path);
                } else {
                    RuntimeStateReader reader(buffer.data() + RUNTIME_STATE_HEADER_SIZE,
                                              buffer.size() - RUNTIME_STATE_HEADER_SIZE);
                    load_result = RuntimeStateLoadResult::kLoaded;
                    for (uint32_t i = 0; i < header.section_count; ++i) {
                        uint32_t tag = 0;
                        uint64_t payload_len = 0;
                        RuntimeStateReader payload;
                        if (!reader.ReadU32(&tag) || !reader.ReadU64(&payload_len) ||
                            !reader.SubReader(payload_len, &payload) ||
                            !sections.emplace(tag, payload).second) break;
                    }
                    if (reader.remaining() || sections.size() != header.section_count || sections.empty()) {
                        sections.clear();
                        load_result = RuntimeStateLoadResult::kLoadFailed;
                        last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                            start_failure_phase::kLoadRuntimeState, "invalid_sections", "path=" + path);
                    }
                }
            }
        }

        auto find_section = [&sections](RuntimeStateSectionTag tag) {
            return sections.find(static_cast<uint32_t>(tag));
        };

        // ② ID 计数器：先按快照值恢复，稍后再与磁盘证据取较大者（见步骤 ⑨）。
        if (auto it = find_section(RuntimeStateSectionTag::kCounters); it != sections.end()) {
            uint64_t task_id = 0;
            uint64_t volume_id = 0;
            uint64_t disk_id = 0;
            if (it->second.ReadU64(&task_id) && it->second.ReadU64(&volume_id) &&
                it->second.ReadU64(&disk_id)) {
                // 计数器从 1 起用；快照出现 0 说明数据异常，退回 1 而不是复用 0。
                next_task_id_.store(task_id == 0 ? 1 : task_id, std::memory_order_relaxed);
                next_volume_id_.store(volume_id == 0 ? 1 : volume_id, std::memory_order_relaxed);
                next_disk_id_.store(disk_id == 0 ? 1 : disk_id, std::memory_order_relaxed);
            } else {
                load_result = RuntimeStateLoadResult::kLoadFailed;
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kLoadRuntimeState, "counters_truncated");
            }
        }

        // ③ 可用 ID 池：先原样恢复，去重过滤在步骤 ⑨ 统一做（那时才知道哪些 ID 已落盘）。
        if (auto it = find_section(RuntimeStateSectionTag::kAvailableIds); it != sections.end()) {
            RuntimeStateReader& payload = it->second;
            std::queue<uint64_t> volumes, disks;
            uint32_t volume_count = 0;
            bool ok = payload.ReadU32(&volume_count) &&
                      volume_count <= payload.remaining() / sizeof(uint64_t);
            for (uint32_t i = 0; ok && i < volume_count; ++i) {
                uint64_t id = 0;
                if (!payload.ReadU64(&id)) {
                    ok = false;
                    break;
                }
                volumes.push(id);
            }
            uint32_t disk_count = 0;
            ok = ok && payload.ReadU32(&disk_count) &&
                 disk_count <= payload.remaining() / sizeof(uint64_t);
            for (uint32_t i = 0; ok && i < disk_count; ++i) {
                uint64_t id = 0;
                if (!payload.ReadU64(&id)) {
                    ok = false;
                    break;
                }
                disks.push(id);
            }
            if (ok && !payload.remaining()) {
                available_volume_ids = std::move(volumes);
                available_disk_ids = std::move(disks);
            } else {
                load_result = RuntimeStateLoadResult::kLoadFailed;
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kLoadRuntimeState, "available_ids_truncated");
            }
        }

        // ④ 任务表：只恢复非终态任务（落盘时已过滤，这里再兜一次以防快照被改写）。
        //    存在性校验放在队列入队阶段（步骤 ⑤），校验失败的会被置 FAILED 且不入队。
        if (auto it = find_section(RuntimeStateSectionTag::kTasks); it != sections.end()) {
            RuntimeStateReader& payload = it->second;
            uint32_t count = 0;
            if (!payload.ReadU32(&count)) {
                load_result = RuntimeStateLoadResult::kLoadFailed;
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kLoadRuntimeState, "tasks_truncated");
            } else {
                for (uint32_t i = 0; i < count; ++i) {
                    uint32_t blob_len = 0;
                    RuntimeStateReader blob;
                    WR_task::WRTask task;
                    if (!payload.ReadU32(&blob_len) || !payload.SubReader(blob_len, &blob) ||
                        !ParseWRTaskBlob(blob.remaining_data(), blob.remaining(), task)) {
                        // 只保留此前已成功解析的部分：坏记录之后的内容不可信。
                        load_result = RuntimeStateLoadResult::kLoadFailed;
                        last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                            start_failure_phase::kLoadRuntimeState, "tasks_record_corrupted",
                            "index=" + std::to_string(i) + " of=" + std::to_string(count));
                        break;
                    }
                    if (task.isTaskTerminal()) {
                        continue;
                    }
                    // 重建时刷新读产物有效期（不检查是否超时）：重启后重新计时。
                    if (task.type == WR_task::WRTaskType::READ &&
                        task.state == WR_task::WRTaskState::READY) {
                        task.read_expire_at_ms = WR_task::NowMs() + kReadTaskTtlMs;
                    }
                    task_map_->Insert(task);
                }
            }
        }

        // ⑤ 队列内容：只把「任务表里确实存在」的项重新入队，并按类型路由到对应队列。
        //    同时做存在性校验：所需磁盘产物已消失的任务置 FAILED 而不是重新入队
        //    （否则会反复失败重试，直到 attempt 超限）。
        auto enqueue_by_type = [&](const WR_task::WRTask& task) {
            WR_task::WRTaskShort short_task(task.task_id, task.type);
            switch (task.type) {
                case WR_task::WRTaskType::CD_READ:
                    cd_read_task_queue_->Push(short_task);
                    break;
                case WR_task::WRTaskType::DISC_BURN:
                    // 由 ReconcileAndReplay 按刻录回执分流，不能直接重提给光驱。
                    break;
                case WR_task::WRTaskType::CD_BURN:
                    cd_burn_task_queue_->Push(short_task);
                    break;
                default:
                    zip_task_queue_->Push(short_task);
                    break;
            }
        };

        if (auto it = find_section(RuntimeStateSectionTag::kQueues); it != sections.end()) {
            RuntimeStateReader& payload = it->second;
            std::unordered_set<uint64_t> enqueued;
            bool ok = true;
            // 三个队列（zip / cd_read / cd_burn）顺序与落盘一致；路由以任务类型为准，
            // 避免将来队列划分变化时恢复串台。
            for (int group = 0; ok && group < 3; ++group) {
                uint32_t count = 0;
                if (!payload.ReadU32(&count) ||
                    count > payload.remaining() / (sizeof(uint64_t) + sizeof(uint32_t))) {
                    ok = false;
                    break;
                }
                for (uint32_t i = 0; i < count; ++i) {
                    uint64_t task_id = 0;
                    uint32_t type = 0;
                    if (!payload.ReadU64(&task_id) || !payload.ReadU32(&type)) {
                        ok = false;
                        break;
                    }
                    if (enqueued.count(task_id) != 0) {
                        continue;
                    }
                    const auto task_opt = task_map_->Get(task_id);
                    if (!task_opt.has_value()) {
                        // 落盘时已过滤；仍出现说明快照被改写，丢弃该队列项。
                        continue;
                    }
                    WR_task::WRTask task = *task_opt;
                    if (task.isTaskTerminal()) {
                        continue;
                    }

                    bool usable = true;
                    switch (task.type) {
                        case WR_task::WRTaskType::READ:
                            // READY：读产物必须还在（末片读成功后会被 unlink，但那时已 FINISH）。
                            if (task.state == WR_task::WRTaskState::READY) {
                                usable = IsRegularFile(task.file_path);
                            }
                            break;
                        case WR_task::WRTaskType::WRITE:
                            // 原始文件（待压缩）或压缩产物至少要有其一。
                            usable = IsRegularFile(input_file_dir_ + task.file_path) ||
                                     (task.inode_id_num != WR_task::WRTask::INVALID_INODE_ID &&
                                      IsRegularFile(temp_dir_ + "temp_" +
                                                    std::to_string(task.inode_id_num) +
                                                    ".compressed"));
                            break;
                        case WR_task::WRTaskType::CD_READ:
                            // cd_manager 侧状态已丢：LOADING 一律降级为 START 重新提交。
                            if (task.state == WR_task::WRTaskState::LOADING) {
                                MarkTaskState(task_id, WR_task::WRTaskState::START);
                            }
                            break;
                        default:
                            // CD_BURN / DISC_BURN / READ_BATCH_BY_VOLUME：直接重演。
                            break;
                    }

                    if (!usable) {
                        MarkTaskFailed(task_id,
                                       volumemanager::ErrorCode::WRITE_FAILED,
                                       FormatFailureDetail(start_failure_phase::kLoadRuntimeState,
                                                           "artifact_missing",
                                                           "task_id=" + std::to_string(task_id) +
                                                           " type=" +
                                                           std::string(WR_task::WRTaskTypeToString(
                                                               task.type)) +
                                                           " file_path=" + task.file_path));
                        continue;
                    }
                    enqueued.insert(task_id);
                    enqueue_by_type(task);
                }
            }
            if (!ok) {
                load_result = RuntimeStateLoadResult::kLoadFailed;
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kLoadRuntimeState, "queues_truncated");
            }
        }

        // ⑥ 归档批次队列 + 下载断点。断点（未下完的请求 + 下一个待下载下标）保证
        //    重启后从断点续传，而不是把已下载的分片重下一遍。
        if (auto it = find_section(RuntimeStateSectionTag::kArchiveQueue); it != sections.end()) {
            RuntimeStateReader& payload = it->second;
            std::vector<SendArchiveMetadataRequest> batches;
            bool ok = true;
            uint32_t count = 0;
            if (!payload.ReadU32(&count) || count > payload.remaining() / sizeof(uint32_t)) {
                ok = false;
            }
            for (uint32_t i = 0; ok && i < count; ++i) {
                uint32_t blob_len = 0;
                RuntimeStateReader blob;
                SendArchiveMetadataRequest batch;
                if (!payload.ReadU32(&blob_len) || !payload.SubReader(blob_len, &blob) ||
                    !ParseArchiveRequestBlob(blob.remaining_data(), blob.remaining(), batch)) {
                    ok = false;
                    break;
                }
                batches.push_back(std::move(batch));
            }

            uint8_t has_pending = 0;
            std::optional<SendArchiveMetadataRequest> pending;
            uint64_t pending_index = 0;
            if (ok) {
                ok = payload.ReadU8(&has_pending) && has_pending <= 1;
                if (ok && has_pending != 0) {
                    uint32_t blob_len = 0;
                    RuntimeStateReader blob;
                    SendArchiveMetadataRequest request;
                    if (payload.ReadU32(&blob_len) && payload.SubReader(blob_len, &blob) &&
                        ParseArchiveRequestBlob(blob.remaining_data(), blob.remaining(), request)) {
                        pending = std::move(request);
                    } else {
                        ok = false;
                    }
                }
            }
            if (ok) {
                ok = payload.ReadU64(&pending_index) && !payload.remaining() &&
                     pending_index <= (pending ? pending->files.size() : 0);
            }

            if (!ok) {
                load_result = RuntimeStateLoadResult::kLoadFailed;
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kLoadRuntimeState, "archive_queue_truncated");
            } else {
                if (archive_task_queue_ != nullptr && !batches.empty()) {
                    archive_task_queue_->PushAll(batches);
                }
                pending_archive_request_ = std::move(pending);
                pending_archive_file_index_ = static_cast<size_t>(pending_index);
            }
        }

        // ⑦ 卷 → 挂起读任务索引（整体覆盖）。
        if (auto it = find_section(RuntimeStateSectionTag::kVolumeReadIndex);
            it != sections.end()) {
            RuntimeStateReader& payload = it->second;
            std::vector<std::pair<std::string, std::vector<uint64_t>>> index;
            bool ok = true;
            uint32_t volume_count = 0;
            if (!payload.ReadU32(&volume_count) ||
                volume_count > payload.remaining() / sizeof(uint32_t)) {
                ok = false;
            }
            for (uint32_t i = 0; ok && i < volume_count; ++i) {
                std::string volume_id;
                uint32_t task_count = 0;
                if (!payload.ReadString(&volume_id) || !payload.ReadU32(&task_count) ||
                    task_count > payload.remaining() / sizeof(uint64_t)) {
                    ok = false;
                    break;
                }
                std::vector<uint64_t> task_ids;
                task_ids.reserve(task_count);
                for (uint32_t j = 0; j < task_count; ++j) {
                    uint64_t task_id = 0;
                    if (!payload.ReadU64(&task_id)) {
                        ok = false;
                        break;
                    }
                    task_ids.push_back(task_id);
                }
                if (!ok) {
                    break;
                }
                index.emplace_back(std::move(volume_id), std::move(task_ids));
            }
            if (!ok) {
                load_result = RuntimeStateLoadResult::kLoadFailed;
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kLoadRuntimeState, "volume_read_index_truncated");
            } else {
                volume_read_index_.RestoreAll(index);
            }
        }

        // 挂起（WAITING）的读任务必须登记在卷读索引里，否则镜像就绪后的批量推进
        // 找不到它们（kVolumeReadIndex 段损坏 / 缺失时会让这些读任务永久挂起）。
        // AddTask 对已存在的 task_id 返回 false，可安全重复调用。
        for (const WR_task::WRTask& task : task_map_->SnapshotAll()) {
            if (task.type == WR_task::WRTaskType::READ &&
                task.state == WR_task::WRTaskState::WAITING && !task.volume_id.empty()) {
                volume_read_index_.AddTask(task.volume_id, task.task_id);
            }
        }

        // 不向新版卷管理器注入旧 WRITE 的未封卷文件集。
        // ⑨ 镜像管理表：与 image/ 的实际文件合并重建（快照提供 category 与 LRU 顺序，
        //    目录提供存在性）。InitializeDir 已按「空快照」重建过一次，这里用真快照覆盖。
        if (auto it = find_section(RuntimeStateSectionTag::kImages); it != sections.end()) {
            RuntimeStateReader& payload = it->second;
            uint32_t count = 0;
            bool ok = payload.ReadU32(&count) &&
                      count <= payload.remaining() / (sizeof(uint64_t) + sizeof(uint32_t));
            std::vector<space_manager::ImageSnapshotEntry> images;
            if (ok) {
                images.reserve(count);
                for (uint32_t i = 0; i < count; ++i) {
                    uint64_t volume_id = 0;
                    uint32_t category = 0;
                    if (!payload.ReadU64(&volume_id) || !payload.ReadU32(&category) ||
                        category > static_cast<uint32_t>(space_manager::ImageCategory::WRITE)) {
                        ok = false;
                        break;
                    }
                    space_manager::ImageSnapshotEntry entry;
                    entry.volume_id = volume_id;
                    entry.category = static_cast<space_manager::ImageCategory>(category);
                    images.push_back(entry);
                }
            }
            if (!ok) {
                load_result = RuntimeStateLoadResult::kLoadFailed;
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kLoadRuntimeState, "images_truncated");
            } else if (space_manager_ != nullptr) {
                space_manager::RebuildReport report;
                const volumemanager::ErrorCode ret =
                    space_manager_->RebuildManagementTable(images, &report);
                if (ret != volumemanager::ErrorCode::SUCCESS) {
                    load_result = RuntimeStateLoadResult::kLoadFailed;
                    last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                        start_failure_phase::kLoadRuntimeState, "images_rebuild_failed",
                        std::string("code=") + volumemanager::GetErrorMessage(ret) +
                        " code_int=" + std::to_string(static_cast<int>(ret)));
                } else {
                    // 重建会复位容量，恢复同一启动配置下的字节上限。
                    (void)space_manager_->SetCapacityInBytes(capacity_bytes_);
                    if (!report.snapshot_only.empty() || !report.disk_only.empty()) {
                        // 两侧差集交由 ReconcileAndReplay 处理，此处只留排障信号。
                        last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                            start_failure_phase::kLoadRuntimeState, "images_mismatch",
                            "snapshot_only=" + std::to_string(report.snapshot_only.size()) +
                            " disk_only=" + std::to_string(report.disk_only.size()));
                    }
                }
            }
        }

        // ⑩ 光盘使用计数：把快照里的已使用光盘数注入 cd_manager。
        //    总光盘数由启动配置决定、不落盘；段缺失（旧快照 / 首次启动）时保持 0。
        if (auto it = find_section(RuntimeStateSectionTag::kDiscUsage); it != sections.end()) {
            uint64_t used_disc_count = 0;
            if (!it->second.ReadU64(&used_disc_count)) {
                load_result = RuntimeStateLoadResult::kLoadFailed;
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kLoadRuntimeState, "disc_usage_truncated");
            } else if (cd_manager_ != nullptr) {
                cd_manager_->SetUsedDiscCount(used_disc_count);
            }
        }

        // ⑪ ID 计数对齐与可用 ID 池去重。
        //    即使快照缺失也要做：计数器若从 1 重来，MoveFrom 的 rename 会覆盖 image/
        //    中的 volume_<id>.vimg（文件被替换），disc_<id>_meta / vdisc 同理。
        {
            // 未封盘卷已由 SpaceManager 接管，和已刻录索引、发布中的卷一起保留编号。
            auto& used_volume_ids = reserved.volumes;
            if (space_manager_ != nullptr) {
                for (const space_manager::ImageSnapshotEntry& image :
                     space_manager_->SnapshotImageEntries()) {
                    used_volume_ids.insert(image.volume_id);
                }
            }
            // 已占用的 disk_id：meta/disc_<id>_meta 文件名 + 已刻录光盘索引中的 disk_id。
            auto& used_disk_ids = reserved.discs;
            {
                std::lock_guard<std::mutex> lock(disc_image_index_mutex_);
                for (const auto& kv : disc_image_index_) {
                    used_volume_ids.insert(kv.first);
                    uint64_t disc_id = 0;
                    if (ParseUint64Decimal(kv.second.disk_id, disc_id)) {
                        used_disk_ids.insert(disc_id);
                    }
                }
            }

            uint64_t next_task = next_task_id_.load(std::memory_order_relaxed);
            uint64_t next_disk = next_disk_id_.load(std::memory_order_relaxed);
            const std::vector<WR_task::WRTask> all_tasks = task_map_->SnapshotAll();
            for (const WR_task::WRTask& task : all_tasks) {
                next_task = std::max(next_task, task.task_id + 1);
                // 刻录任务携带的 disk_id 同样是证据
                //（封印后未刻完、disc_<id>_meta 尚未生成时只能靠它）。
                if (task.type == WR_task::WRTaskType::DISC_BURN ||
                    task.type == WR_task::WRTaskType::CD_BURN) {
                    uint64_t disc_id = 0;
                    if (ParseUint64Decimal(task.disk_id, disc_id)) {
                        used_disk_ids.insert(disc_id);
                    }
                }
            }
            uint64_t next_volume = next_volume_id_.load(std::memory_order_relaxed);
            for (uint64_t volume_id : used_volume_ids) {
                next_volume = std::max(next_volume, volume_id + 1);
            }
            for (uint64_t disk_id : used_disk_ids) {
                next_disk = std::max(next_disk, disk_id + 1);
            }
            next_task_id_.store(next_task == 0 ? 1 : next_task, std::memory_order_relaxed);
            next_disk_id_.store(next_disk == 0 ? 1 : next_disk, std::memory_order_relaxed);

            // 保持预取顺序，排除零值、已占用和重复卷号。后台补号不能再次生成池内卷号。
            std::queue<uint64_t> filtered_volumes;
            while (!available_volume_ids.empty()) {
                const uint64_t id = available_volume_ids.front();
                available_volume_ids.pop();
                if (id != volumemanager::INVALID_VOLUME_ID && used_volume_ids.insert(id).second) {
                    filtered_volumes.push(id);
                    next_volume = std::max(next_volume, id + 1);
                }
            }
            available_volume_ids = std::move(filtered_volumes);
            next_volume_id_.store(next_volume, std::memory_order_relaxed);
            std::queue<uint64_t> filtered_disks;
            while (!available_disk_ids.empty()) {
                const uint64_t id = available_disk_ids.front();
                available_disk_ids.pop();
                if (id && used_disk_ids.insert(id).second) {
                    filtered_disks.push(id);
                    next_disk = std::max(next_disk, id + 1);
                }
            }
            available_disk_ids = std::move(filtered_disks);
            next_disk_id_.store(next_disk, std::memory_order_relaxed);
        }

        return load_result;
    }

    bool OpticalNodeManager::ConsumeRuntimeSnapshot() {
        const auto from = log_dir_ + "runtime_state_snapshot";
        const auto to = from + ".loaded";
        if (::rename(from.c_str(), to.c_str()) != 0) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kLoadRuntimeState, "consume_rename_failed", "path=" + from);
            return false;
        }
        if (SyncDiscDirectory(log_dir_)) return true;
        ::rename(to.c_str(), from.c_str());
        last_sidecar_failure_reason_buf_ = FormatFailureDetail(
            start_failure_phase::kLoadRuntimeState, "consume_sync_failed", "path=" + log_dir_);
        return false;
    }

    static std::vector<uint8_t> SerializeDiscIndex(uint64_t disc_id,
                                                    const std::vector<DiscImageEntry>& entries) {
        DiscIndexHeader header;
        header.entry_count = static_cast<uint32_t>(entries.size());
        header.disc_id = disc_id;
        std::vector<uint8_t> block, record;
        block.reserve(DISC_INDEX_HEADER_SIZE + entries.size() * DISC_IMAGE_RECORD_SIZE);
        header.Serialize(block);
        for (const auto& entry : entries) {
            entry.Serialize(record);
            block.insert(block.end(), record.begin(), record.end());
        }
        return block;
    }

    static bool MatchesIndexPrefix(int fd, off_t end, off_t offset, const std::vector<uint8_t>& block) {
        if (end <= offset || static_cast<uint64_t>(end - offset) >= block.size()) return false;
        std::vector<uint8_t> tail(static_cast<size_t>(end - offset));
        return ::pread(fd, tail.data(), tail.size(), offset) == static_cast<ssize_t>(tail.size()) &&
               std::equal(tail.begin(), tail.end(), block.begin());
    }

    static const std::vector<uint8_t> kArchiveFlushMarker{'Z', 'B', 'A', 'F', 1};

    // 校验卷头和区间清单，压缩帧只检查文件属性。已确认上报的盘可能处于释放中，
    // 此时允许卷文件不全，由交接记录核对剩余目录的身份。
    static bool MatchesWriteBundle(const space_manager::SpaceManager& space, const DiscImageEntry& entry) {
        std::string path;
        volumemanager::VolumeBundleInfo info;
        return space.GetWriteBundlePath(entry.volume_id, path) == volumemanager::ErrorCode::SUCCESS &&
               volumemanager::InspectVolumeBundle(path, entry.volume_id, info) == volumemanager::ErrorCode::SUCCESS &&
               info.image_size == entry.image_size_bytes && info.metadata_crc == entry.metadata_crc &&
               info.plan_crc == entry.plan_crc;
    }

    bool OpticalNodeManager::DiscoverRecoveryFiles(RecoveryIds& reserved) {
        auto fail = [&](const std::string& reason) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReconcileAndReplay, reason);
            return false;
        };
        const auto marker = meta_dir_ + "archive_flush";
        struct stat st {};
        if (::lstat(marker.c_str(), &st) == 0) {
            if (!S_ISREG(st.st_mode) || st.st_size != static_cast<off_t>(kArchiveFlushMarker.size()))
                return fail("invalid_archive_flush");
            std::vector<uint8_t> bytes(kArchiveFlushMarker.size());
            std::ifstream input(marker, std::ios::binary);
            if (!input.read(reinterpret_cast<char*>(bytes.data()), bytes.size()) || bytes != kArchiveFlushMarker)
                return fail("invalid_archive_flush");
            resume_archive_flush_ = true;
        } else if (errno != ENOENT) return fail("archive_flush_stat_failed");

        if (!CollectSealedDiscIds(meta_dir_, &reserved.discs)) return fail("sealed_disc_scan_failed");
        bool index_recoverable = ArchiveIndexReady();
        for (const auto id : reserved.discs) {
            BurnResult result;
            if (!LoadBurnResult(id, result)) return fail("invalid_burn_result disk_id=" + std::to_string(id));
            // 已经释放的卷也可能仅剩回执，补写索引之前不能再分配这些卷号。
            for (const auto& entry : result.entries) reserved.volumes.insert(entry.volume_id);
            if (!index_recoverable && disc_index_tail_ && result.persisted &&
                !disc_image_index_.count(result.entries.front().volume_id)) {
                const int fd = ::open((meta_dir_ + "node_discs_meta").c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
                if (fd < 0) return fail("index_open_failed");
                index_recoverable = MatchesIndexPrefix(fd, ::lseek(fd, 0, SEEK_END), *disc_index_tail_,
                                                      SerializeDiscIndex(id, result.entries));
                ::close(fd);
            }
        }
        if (!index_recoverable) return fail("unrecoverable_disc_index");

        const auto queued = pack_handoff_.RestoredVolumeIds();
        for (const auto id : queued) {
            if (disc_image_index_.count(id) || reserved.volumes.count(id))
                return fail("already_burned volume_id=" + std::to_string(id));
        }

        try {
            // 只有已原子发布的数字目录可重放，不推断 .building 或散落压缩帧的顺序。
            for (const auto& file : std::filesystem::directory_iterator(temp_dir_)) {
                const auto name = file.path().filename().string();
                if (name.find_first_not_of("0123456789") != std::string::npos) continue;
                uint64_t id = 0;
                if (!ParseUint64Decimal(name, id) || !id || id == UINT64_MAX || name.front() == '0' ||
                    !std::filesystem::is_directory(file.symlink_status()) || published_pack_ ||
                    disc_image_index_.count(id) || !reserved.volumes.insert(id).second)
                    return fail("invalid_published_volume name=" + name);
                space_manager_->ReadLock();
                const bool occupied = space_manager_->HasImage(id);
                space_manager_->ReadUnlock();
                if (occupied) return fail("published_volume_conflict volume_id=" + name);
                PackResultProcessor processor(pack_handoff_, *space_manager_, stop_requested_);
                volumemanager::PackReport report{};
                if (processor.RestorePublished(file.path().string(), id, report) != volumemanager::ErrorCode::SUCCESS)
                    return fail("published_volume_corrupt volume_id=" + name);
                published_pack_ = std::move(report);
            }
            // 仿真文件可能在预测完成时刻之前就绪。只保护盘号，不能据此确认成功。
            for (const auto& file : std::filesystem::directory_iterator(disc_sim_dir_)) {
                const auto stem = file.path().stem().string();
                if (file.path().extension() != ".vdisc" || stem.compare(0, 5, "disc_")) continue;
                uint64_t id = 0;
                if (ParseUint64Decimal(stem.substr(5), id) && id) reserved.discs.insert(id);
            }
        } catch (const std::exception& e) {
            return fail(std::string("recovery_scan_failed what=") + e.what());
        }
        return true;
    }

    // 启动时先区分封盘卷与尚未排盘的交接。封盘后由刻录结果负责释放，
    // 特别是重启时 .state 可能还在，而对应目录已经被部分或全部删除。
    volumemanager::ErrorCode OpticalNodeManager::OpenPackHandoff(space_manager::SpaceManager& space) {
        std::unordered_set<uint64_t> ids, sealed;
        if (!CollectSealedDiscIds(meta_dir_, &ids)) return volumemanager::ErrorCode::IO_ERROR;
        for (uint64_t id : ids) {
            std::vector<DiscImageEntry> entries;
            const auto path = meta_dir_ + "disc_" + std::to_string(id) + "_meta";
            struct stat st {};
            if (::lstat(path.c_str(), &st) && errno == ENOENT) continue;  // 仅剩清理回执
            if (!ReadDiscMetaFile(path, entries)) return volumemanager::ErrorCode::INVALID_VOLUME_FORMAT;
            BurnResult result;
            if (!LoadBurnResult(id, result)) return volumemanager::ErrorCode::INVALID_VOLUME_FORMAT;
            for (const auto& e : entries) {
                if (!sealed.insert(e.volume_id).second || (!result.reported && !MatchesWriteBundle(space, e)))
                    return volumemanager::ErrorCode::INVALID_VOLUME_FORMAT;
            }
        }
        return pack_handoff_.Open(space, temp_dir_, meta_dir_, volume_options_.volume_size, sealed);
    }

    static bool MatchesBurnTask(const WR_task::WRTask& task, const std::vector<DiscImageEntry>& entries) {
        if (entries.empty() || task.volume_ids.size() != entries.size() ||
            task.expected_image_size_bytes != entries.back().offset_in_disc + entries.back().aligned_size_bytes)
            return false;
        for (size_t i = 0; i < entries.size(); ++i)
            if (task.volume_ids[i] != std::to_string(entries[i].volume_id)) return false;
        return true;
    }

    static bool MatchesLocation(const DiscImageLocation& loc, const std::string& disk_id,
                                const DiscImageEntry& entry) {
        return loc.disk_id == disk_id && loc.offset_in_disc == entry.offset_in_disc &&
               loc.image_size_bytes == entry.image_size_bytes;
    }

    // 有成功回执的盘只重放索引、上报和释放。仿真文件可能早于预测时刻出现，
    // 文件存在本身不能确认刻录成功。快照中已经出队的在途任务也需要恢复。
    bool OpticalNodeManager::ReconcileAndReplay() {
        if (meta_dir_.empty() || disc_sim_dir_.empty()) return true;
        std::unordered_set<uint64_t> ids;
        if (!CollectSealedDiscIds(meta_dir_, &ids)) {
            last_sidecar_failure_reason_buf_ = "sealed disc scan failed";
            return false;
        }
        std::unordered_map<std::string, WR_task::WRTask> live;
        for (const auto& task : task_map_->SnapshotAll()) {
            if (task.type == WR_task::WRTaskType::DISC_BURN && !task.isTaskTerminal() &&
                !live.emplace(task.disk_id, task).second) {
                last_sidecar_failure_reason_buf_ = "duplicate burn task disk_id=" + task.disk_id;
                return false;
            }
        }

        std::unordered_map<std::string, size_t> indexed_discs;
        for (const auto& location : disc_image_index_) ++indexed_discs[location.second.disk_id];
        uint64_t confirmed_count = indexed_discs.size();
        std::vector<BurnResult> finalizing;
        std::vector<uint64_t> ordered(ids.begin(), ids.end());
        std::sort(ordered.begin(), ordered.end());
        for (uint64_t id : ordered) {
            const auto disk_id = std::to_string(id);
            auto fail = [&](const std::string& reason) {
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kReconcileAndReplay, reason, "disk_id=" + disk_id);
                return false;
            };
            BurnResult result;
            if (!LoadBurnResult(id, result)) return fail("invalid_burn_result");
            SealedDisc disc;
            const auto path = meta_dir_ + "disc_" + disk_id + "_meta";
            struct stat st {};
            const bool has_meta = ::lstat(path.c_str(), &st) == 0;
            if (has_meta) {
                if (!ReadSealedDisc(meta_dir_, id, disc)) return fail("invalid_sealed_disc");
                if (result.persisted) {
                    auto layout = result.entries;
                    for (auto& e : layout) e.sha256_hex.clear();
                    if (SerializeDiscMeta(layout) != disc.meta_bytes) return fail("burn_layout_mismatch");
                } else {
                    result.entries = std::move(disc.entries);
                }
            } else if (errno != ENOENT || !result.reported) {
                return fail("missing_sealed_disc");
            }

            size_t indexed = 0;
            for (auto& entry : result.entries) {
                if (!sealed_volume_sizes_.emplace(entry.volume_id, entry.image_size_bytes).second)
                    return fail("duplicate_disc_membership");
                const bool exists = space_manager_->HasWriteBundle(entry.volume_id);
                if ((!exists && !result.reported) || (exists && !has_meta)) return fail("invalid_write_bundle");
                const auto it = disc_image_index_.find(entry.volume_id);
                if (it == disc_image_index_.end()) continue;
                if (!MatchesLocation(it->second, disk_id, entry) ||
                    (result.persisted && it->second.sha256_hex != entry.sha256_hex))
                    return fail("conflicting_disc_index");
                entry.sha256_hex = it->second.sha256_hex;
                ++indexed;
            }
            if (indexed_discs[disk_id] != indexed || (indexed && indexed != result.entries.size()))
                return fail("conflicting_disc_membership");

            // 第七阶段已登记索引的盘没有独立回执。保留原摘要，补齐幂等上报和释放。
            const bool confirmed = result.persisted || indexed;
            if (confirmed && !indexed) ++confirmed_count;
            auto it = live.find(disk_id);
            if (it != live.end()) {
                if (!MatchesBurnTask(it->second, result.entries) ||
                    (!confirmed && it->second.state == WR_task::WRTaskState::BURN_FINALIZING))
                    return fail("burn_task_mismatch");
                result.task_id = it->second.task_id;
                it->second.file_path = disc_sim_dir_ + "disc_" + disk_id + ".vdisc";
                task_map_->Update(it->second);
                live.erase(it);
            } else {
                const auto& last = result.entries.back();
                result.task_id = CreateDiscBurnTask(id, result.entries, last.offset_in_disc + last.aligned_size_bytes);
            }
            if (confirmed) {
                MarkTaskState(result.task_id, WR_task::WRTaskState::BURN_FINALIZING);
                finalizing.push_back(std::move(result));
            } else {
                MarkTaskState(result.task_id, WR_task::WRTaskState::START);
                cd_burn_task_queue_->Push(WR_task::WRTaskShort(result.task_id, WR_task::WRTaskType::DISC_BURN));
            }
        }
        // 最后一次目录同步失败时，快照可能还记着收尾任务，但所有临时文件已删除。
        // 仅当整盘索引和释放状态均可验证时才允许结束任务。
        for (const auto& item : live) {
            const auto& task = item.second;
            std::unordered_set<uint64_t> seen;
            const bool finished = task.state == WR_task::WRTaskState::BURN_FINALIZING &&
                indexed_discs[task.disk_id] == task.volume_ids.size() && !task.volume_ids.empty() &&
                std::all_of(task.volume_ids.begin(), task.volume_ids.end(),
                    [&](const auto& value) {
                        uint64_t volume_id = 0;
                        if (!ParseUint64Decimal(value, volume_id) || !seen.insert(volume_id).second ||
                            space_manager_->HasWriteBundle(volume_id))
                            return false;
                        const auto location = disc_image_index_.find(volume_id);
                        return location != disc_image_index_.end() && location->second.disk_id == task.disk_id;
                    });
            if (!finished) {
                last_sidecar_failure_reason_buf_ = "missing sealed disc disk_id=" + task.disk_id;
                return false;
            }
            MarkTaskState(task.task_id, WR_task::WRTaskState::FINISH);
        }
        // 快照可能缺失或早于成功回执。按盘号去重，避免一盘多卷或回执与索引重复计数。
        if (cd_manager_) cd_manager_->SetUsedDiscCount(std::max(cd_manager_->UsedDiscCount(), confirmed_count));
        for (auto& result : finalizing) QueueBurnResult(std::move(result));
        return true;
    }

    // 已有条目必须整盘一致，不能以同卷号覆盖其他盘，也不能追加半张盘。
    bool OpticalNodeManager::IndexBurnedDisc(uint64_t disc_id, const std::string& disk_id,
                                             const std::vector<DiscImageEntry>& entries) {
        if (entries.empty()) return false;
        std::lock_guard<std::mutex> lock(disc_image_index_mutex_);
        size_t indexed = 0;
        for (const auto& entry : entries) {
            const auto it = disc_image_index_.find(entry.volume_id);
            if (it == disc_image_index_.end()) continue;
            if (!MatchesLocation(it->second, disk_id, entry) || it->second.sha256_hex != entry.sha256_hex)
                return false;
            ++indexed;
        }
        if (indexed) return indexed == entries.size();
        if (!AppendToNodeDiscsMeta(disc_id, entries)) return false;
        for (const auto& e : entries)
            disc_image_index_[e.volume_id] = {disk_id, e.offset_in_disc, e.image_size_bytes, e.sha256_hex};
        return true;
    }

    bool OpticalNodeManager::AppendToNodeDiscsMeta(uint64_t disc_id,
                                                   const std::vector<DiscImageEntry>& entries) {
        const auto block = SerializeDiscIndex(disc_id, entries);
        const auto path = meta_dir_ + "node_discs_meta";
        if (!telemetry_archive_index_ready_.load() && !disc_index_tail_) return false;
        const int fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC | O_NOFOLLOW, 0644);
        if (fd < 0) return false;
        const auto start = ::lseek(fd, 0, SEEK_END);
        size_t prefix = 0;
        if (disc_index_tail_) {
            // 进程可能中断在追加中间。只续写与本盘回执逐字节相符的残块，绝不越过损坏块追加。
            const auto offset = static_cast<off_t>(*disc_index_tail_);
            if (!MatchesIndexPrefix(fd, start, offset, block)) {
                ::close(fd);
                return false;
            }
            prefix = static_cast<size_t>(start - offset);
        }
        const bool ok = start >= 0 &&
            WriteAll(fd, reinterpret_cast<const char*>(block.data() + prefix), block.size() - prefix) &&
            ::fsync(fd) == 0 && SyncDiscDirectory(meta_dir_);
        // 单写者在锁内回滚失败的追加，避免重试时把完整块追加到残块之后。
        if (!ok && start >= 0 && (::ftruncate(fd, start) || ::fsync(fd))) {
            disc_index_tail_.reset();
            telemetry_archive_index_ready_.store(false);
        }
        if (ok) {
            disc_index_tail_.reset();
            telemetry_archive_index_ready_.store(true);
        }
        ::close(fd);
        return ok;
    }
// #endregion

// #region 5. 对外接口（归档下发 / 数据面读写）

    // 接收 MDS 下发的归档批次：仅校验并入队 archive_task_queue_，由 archive_task_thread_
    // 异步消费（下载 → raw 缓存）。本函数不等待消费结果，入队成功即返回 SUCCESS。
    volumemanager::ErrorCode OpticalNodeManager::SendArchiveMetadata(
        const SendArchiveMetadataRequest& request) {
        if (archive_task_queue_ == nullptr) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kSendArchiveMetadata, "queue_null");
            return volumemanager::ErrorCode::INVALID_PARAMETER;
        }

        // 仅 RUNNING 接受归档请求；其它状态下消费线程未运行，入队会无人消费。
        if (GetStatus() != manager_status::kRunning) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kSendArchiveMetadata, "not_ready",
                "status=" + GetStatus());
            return volumemanager::ErrorCode::MANAGER_NOT_READY;
        }

        if (request.files.empty() && !request.end_of_batch) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kSendArchiveMetadata, "empty_files",
                "batch_id=" + std::to_string(request.batch_id));
            return volumemanager::ErrorCode::INVALID_PARAMETER;
        }

        // 先记账再发布，避免消费者抢先完成。关闭和发布共用队列锁。
        telemetry_archive_batches_.fetch_add(1);
        if (!archive_task_queue_->Push(request)) {
            telemetry_archive_batches_.fetch_sub(1);
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kSendArchiveMetadata, "queue_closed",
                "batch_id=" + std::to_string(request.batch_id));
            return volumemanager::ErrorCode::MANAGER_NOT_READY;
        }

        last_failure_reason_buf_.clear();
        return volumemanager::ErrorCode::SUCCESS;
    }

    volumemanager::ErrorCode OpticalNodeManager::SubmitPrepareTask(const PrepareReadParams& params,
                                                                   uint64_t* task_id) {
        if (!task_id) {
            return volumemanager::ErrorCode::INVALID_PARAMETER;
        }

        // 仅 RUNNING 接受准备任务；其它状态返回 NOT_READY。
        if (GetStatus() != manager_status::kRunning) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kPrepareRead, "not_ready",
                "status=" + GetStatus());
            return volumemanager::ErrorCode::MANAGER_NOT_READY;
        }

        *task_id = 0;
        const uint64_t generated_task_id = GenerateTaskId();

        WR_task::WRTask task(generated_task_id, WR_task::WRTaskType::READ);
        task.SetReadTask(params.disk_id, params.volume_id, params.inode_id);
        task.SetPrepareContext(params.request_id, params.session_id, params.expected_file_size,
                               params.has_file_version, params.file_version);

        // 先登记（含 session_id / request_id 关联），再入队：
        // 保证后台线程开始执行前，通知关系已经就绪。
        task_map_->Insert(std::move(task));
        zip_task_queue_->Push(WR_task::WRTaskShort(generated_task_id, WR_task::WRTaskType::READ));

        *task_id = generated_task_id;
        return volumemanager::ErrorCode::READ_DELAY;
    }

    void OpticalNodeManager::SetPreparedFileReadyCallback(PreparedFileReadyCallback cb) {
        prepared_file_ready_callback_ = std::move(cb);
    }

    void OpticalNodeManager::NotifyPreparedFileReady(uint64_t task_id) {
        if (!prepared_file_ready_callback_) {
            return;
        }
        // 用 task_id 重新取任务：调用点的本地副本可能已被 task_map_->Update(std::move(...)) 移空。
        auto task_opt = task_map_->Get(task_id);
        if (!task_opt.has_value()) {
            return;
        }
        const WR_task::WRTask& task = *task_opt;
        // session_id==0：快照恢复任务等无通知目标，跳过发送。
        if (task.session_id == 0) {
            return;
        }

        PreparedFileReadyEvent ev;
        ev.task_id = task.task_id;
        ev.session_id = task.session_id;
        ev.request_id = task.request_id;
        ev.inode_id = task.inode_id_num;
        // 实际产物大小：优先 stat 产物文件，失败回退提交时给出的期望值。
        ev.file_size = task.expected_file_size;
        struct stat st;
        if (!task.file_path.empty() && ::stat(task.file_path.c_str(), &st) == 0 &&
            S_ISREG(st.st_mode)) {
            ev.file_size = static_cast<uint64_t>(st.st_size);
        }
        ev.has_file_version = task.has_file_version;
        ev.file_version = task.file_version;
        prepared_file_ready_callback_(ev);
    }

    volumemanager::ErrorCode OpticalNodeManager::AcquireReadSession(uint64_t task_id,
                                                                   AcquireReadSessionResult* out) {
        if (out == nullptr) {
            return volumemanager::ErrorCode::INVALID_PARAMETER;
        }
        if (GetStatus() != manager_status::kRunning) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kAcquireReadSession, "not_ready",
                "status=" + GetStatus());
            return volumemanager::ErrorCode::MANAGER_NOT_READY;
        }

        auto task_opt = task_map_->Get(task_id);
        if (!task_opt.has_value()) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kAcquireReadSession, "task_not_found",
                "task_id=" + std::to_string(task_id));
            return volumemanager::ErrorCode::TASK_NOT_FOUND;
        }
        const WR_task::WRTask& task = *task_opt;
        if (task.type != WR_task::WRTaskType::READ) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kAcquireReadSession, "invalid_type",
                "task_id=" + std::to_string(task_id) +
                " type=" + std::to_string(static_cast<int>(task.type)));
            return volumemanager::ErrorCode::INVALID_PARAMETER;
        }
        if (task.state == WR_task::WRTaskState::FAILED) {
            // FAILED 返回细分失败码；未记录具体码时回 READ_FAILED。
            return task.last_error_code == volumemanager::ErrorCode::SUCCESS
                ? volumemanager::ErrorCode::READ_FAILED
                : task.last_error_code;
        }
        if (task.state == WR_task::WRTaskState::FINISH) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kAcquireReadSession,
                "task_already_finish", "task_id=" + std::to_string(task_id));
            return volumemanager::ErrorCode::TASK_ALREADY_FINISH;
        }
        // READY 之前（START/WAITING/LOADING）：不等待未完成任务，快速返回未就绪。
        if (!task.isReadTaskReady()) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kAcquireReadSession, "task_not_finish",
                "task_id=" + std::to_string(task_id) +
                " state=" + std::to_string(static_cast<int>(task.state)));
            return volumemanager::ErrorCode::TASK_NOT_FINISH;
        }

        // READY：产物大小优先取实际值，失败回退提交时的期望值。
        uint64_t file_size = task.expected_file_size;
        struct stat st;
        if (!task.file_path.empty() && ::stat(task.file_path.c_str(), &st) == 0 &&
            S_ISREG(st.st_mode)) {
            file_size = static_cast<uint64_t>(st.st_size);
        }

        uint64_t read_handle = 0;
        const ReadSessionTable::AcquireOutcome outcome =
            read_sessions_.Acquire(task_id, task.file_path, file_size, kMaxReadBytes, &read_handle);
        if (outcome == ReadSessionTable::AcquireOutcome::kPrepareReleased) {
            // 准备引用已释放：不再允许为该任务创建新读会话。
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kAcquireReadSession,
                "prepare_released", "task_id=" + std::to_string(task_id));
            return volumemanager::ErrorCode::TASK_NOT_FOUND;
        }
        if (outcome != ReadSessionTable::AcquireOutcome::kAcquired) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kAcquireReadSession,
                "acquire_session_failed",
                "task_id=" + std::to_string(task_id) + " file_path=" + task.file_path);
            return volumemanager::ErrorCode::IO_ERROR;
        }

        out->read_handle = read_handle;
        out->file_size = file_size;
        out->max_read_bytes = kMaxReadBytes;
        last_failure_reason_buf_.clear();
        return volumemanager::ErrorCode::SUCCESS;
    }

    volumemanager::ErrorCode OpticalNodeManager::ReadPreparedFile(uint64_t read_handle,
                                                                 uint64_t offset,
                                                                 uint64_t size,
                                                                 std::string* out,
                                                                 ReadPreparedFileResult* result) {
        if (out == nullptr || result == nullptr) {
            return volumemanager::ErrorCode::INVALID_PARAMETER;
        }
        if (GetStatus() != manager_status::kRunning) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReadPreparedFile, "not_ready",
                "status=" + GetStatus());
            return volumemanager::ErrorCode::MANAGER_NOT_READY;
        }

        ReadSession session;
        if (!read_sessions_.Get(read_handle, &session)) {
            // 会话不存在：已关闭 / read_handle 传错。
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReadPreparedFile, "session_not_found",
                "read_handle=" + std::to_string(read_handle));
            return volumemanager::ErrorCode::TASK_NOT_FOUND;
        }
        // 单次读取不得超过会话建立时固定的上限。
        if (size > session.max_read_bytes) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReadPreparedFile, "size_exceeds_max",
                "read_handle=" + std::to_string(read_handle) +
                " size=" + std::to_string(size) +
                " max_read_bytes=" + std::to_string(session.max_read_bytes));
            return volumemanager::ErrorCode::INVALID_PARAMETER;
        }

        // 复用 mmap 区间读取：内部一次性映射目标区间，不产生短读，也不 unlink 产物。
        const std::size_t before = out->size();
        bool eof = false;
        const volumemanager::ErrorCode ret =
            ReadFileToStringMmap(session.artifact_path, out, offset, size, &eof);
        if (ret != volumemanager::ErrorCode::SUCCESS) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReadPreparedFile, "read_failed",
                std::string("code=") + volumemanager::GetErrorMessage(ret) +
                " code_int=" + std::to_string(static_cast<int>(ret)) +
                " read_handle=" + std::to_string(read_handle) +
                " artifact_path=" + session.artifact_path);
            return ret;
        }

        result->bytes_read = static_cast<uint64_t>(out->size() - before);
        result->eof = eof;
        last_failure_reason_buf_.clear();
        return volumemanager::ErrorCode::SUCCESS;
    }

    volumemanager::ErrorCode OpticalNodeManager::ReleaseReadSession(uint64_t read_handle) {
        if (GetStatus() != manager_status::kRunning) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReleaseReadSession, "not_ready",
                "status=" + GetStatus());
            return volumemanager::ErrorCode::MANAGER_NOT_READY;
        }
        bool cleanable = false;
        const uint64_t task_id = read_sessions_.Release(read_handle, &cleanable);
        if (task_id == 0) {
            // 会话不存在：已关闭 / read_handle 传错。
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReleaseReadSession,
                "session_not_found", "read_handle=" + std::to_string(read_handle));
            return volumemanager::ErrorCode::TASK_NOT_FOUND;
        }
        // 只释放本次打开的读取引用，不释放准备引用；
        // 若准备引用已释放且这是最后一个读会话，则此刻清理产物。
        if (cleanable) {
            CleanupPreparedArtifact(task_id);
        }
        last_failure_reason_buf_.clear();
        return volumemanager::ErrorCode::SUCCESS;
    }

    volumemanager::ErrorCode OpticalNodeManager::ReleasePreparedRead(uint64_t task_id) {
        if (GetStatus() != manager_status::kRunning) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReleasePreparedRead, "not_ready",
                "status=" + GetStatus());
            return volumemanager::ErrorCode::MANAGER_NOT_READY;
        }

        auto task_opt = task_map_->Get(task_id);
        if (!task_opt.has_value()) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReleasePreparedRead, "task_not_found",
                "task_id=" + std::to_string(task_id));
            return volumemanager::ErrorCode::TASK_NOT_FOUND;
        }
        const WR_task::WRTask& task = *task_opt;
        if (task.type != WR_task::WRTaskType::READ) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReleasePreparedRead, "invalid_type",
                "task_id=" + std::to_string(task_id) +
                " type=" + std::to_string(static_cast<int>(task.type)));
            return volumemanager::ErrorCode::INVALID_PARAMETER;
        }
        if (task.state == WR_task::WRTaskState::FINISH) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReleasePreparedRead,
                "task_already_finish", "task_id=" + std::to_string(task_id));
            return volumemanager::ErrorCode::TASK_ALREADY_FINISH;
        }
        // 本阶段不定义准备中的取消：要求任务已 READY。
        if (!task.isReadTaskReady()) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReleasePreparedRead, "task_not_ready",
                "task_id=" + std::to_string(task_id) +
                " state=" + std::to_string(static_cast<int>(task.state)));
            return volumemanager::ErrorCode::TASK_NOT_FINISH;
        }

        // 撤销准备引用：停止接受新读会话。若此刻已无读会话，则立即清理产物。
        if (read_sessions_.ReleasePrepare(task_id)) {
            CleanupPreparedArtifact(task_id);
        }
        last_failure_reason_buf_.clear();
        return volumemanager::ErrorCode::SUCCESS;
    }

    void OpticalNodeManager::CleanupPreparedArtifact(uint64_t task_id) {
        auto task_opt = task_map_->Get(task_id);
        if (!task_opt.has_value()) {
            return;
        }
        const std::string artifact_path = task_opt->file_path;
        if (!artifact_path.empty() && artifact_path != "none") {
            if (::unlink(artifact_path.c_str()) != 0 && errno != ENOENT) {
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kReleasePreparedRead,
                    "artifact_unlink_failed",
                    std::string("code=") + volumemanager::GetErrorMessage(volumemanager::ErrorCode::IO_ERROR) +
                    " code_int=" + std::to_string(static_cast<int>(volumemanager::ErrorCode::IO_ERROR)) +
                    " task_id=" + std::to_string(task_id) +
                    " file_path=" + artifact_path +
                    " errno=" + std::to_string(errno));
            }
        }
        // 引用已归零且产物已清理 → 置 FINISH 终态，交由清理线程移除任务记录。
        MarkTaskState(task_id, WR_task::WRTaskState::FINISH);
    }

    void OpticalNodeManager::CleanupOrphanReadArtifacts() {
        if (read_dir_.empty()) {
            return;
        }
        // 重建阶段单线程执行：先收集仍被 READ 任务认领的产物路径。
        std::unordered_set<std::string> referenced;
        for (const WR_task::WRTask& task : task_map_->SnapshotAll()) {
            if (task.type == WR_task::WRTaskType::READ &&
                !task.file_path.empty() && task.file_path != "none") {
                referenced.insert(task.file_path);
            }
        }

        DIR* dir = ::opendir(read_dir_.c_str());
        if (dir == nullptr) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                start_failure_phase::kCleanupOrphanReadArtifacts, "opendir_failed",
                "read_dir=" + read_dir_ + " errno=" + std::to_string(errno));
            return;
        }
        for (;;) {
            errno = 0;
            struct dirent* entry = ::readdir(dir);
            if (entry == nullptr) {
                break;
            }
            const std::string name = entry->d_name;
            if (name == "." || name == "..") {
                continue;
            }
            const std::string path = read_dir_ + name;
            // 只处理普通文件；目录或非常规文件跳过。
            if (!IsRegularFile(path)) {
                continue;
            }
            if (referenced.find(path) != referenced.end()) {
                continue;  // 仍被任务认领，保留。
            }
            if (::unlink(path.c_str()) != 0 && errno != ENOENT) {
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(
                    start_failure_phase::kCleanupOrphanReadArtifacts, "orphan_unlink_failed",
                    "path=" + path + " errno=" + std::to_string(errno));
            }
        }
        ::closedir(dir);
    }

// #endregion

// #region 6. ID / 任务状态 / 通用工具

    uint64_t OpticalNodeManager::GenerateTaskId() {
        return next_task_id_.fetch_add(1, std::memory_order_relaxed);
    }

    // 集成模式向 MDS 申请；独立光盘测试保留本地编号。
    uint64_t OpticalNodeManager::GenerateVolumeId() {
        if (!archive_mds_address_.empty()) return AllocateArchiveId(true);
        return next_volume_id_.fetch_add(1, std::memory_order_relaxed);
    }

    // 光盘 ID：集成模式由 MDS 分配，独立模式本地递增。
    // 返回数值形式；落任务 / 拼文件名时取其十进制字符串。
    // 集成模式向 MDS 申请 disc_id。
    uint64_t OpticalNodeManager::GenerateDiskId() {
        if (!archive_mds_address_.empty()) return AllocateArchiveId(false);
        return next_disk_id_.fetch_add(1, std::memory_order_relaxed);
    }

    // 单生产者逐个发布卷号。即使后续 MDS 请求较慢，已入池的卷号也可立即取用。
    void OpticalNodeManager::EnsureAvailableVolumeIds() {
        using volumemanager::ErrorCode;
        const size_t capacity = std::max<size_t>(1, available_id_count_);
        std::unique_lock<std::mutex> lock(volume_id_mutex_);
        for (;;) {
            volume_id_cv_.wait(lock, [&] {
                return volume_id_status_ == ErrorCode::MANAGER_NOT_READY ||
                       (volume_id_status_ == ErrorCode::SUCCESS && available_volume_ids.size() < capacity);
            });
            if (volume_id_status_ == ErrorCode::MANAGER_NOT_READY) return;

            lock.unlock();
            uint64_t id = volumemanager::INVALID_VOLUME_ID;
            ErrorCode failure = ErrorCode::IO_ERROR;
            try {
                id = GenerateVolumeId();
            } catch (const std::bad_alloc&) {
                failure = ErrorCode::OUT_OF_MEMORY;
            } catch (const std::exception&) {
                // 与 MDS 返回无效卷号一样，通知等待者本次分配失败。
            }
            lock.lock();
            if (volume_id_status_ == ErrorCode::MANAGER_NOT_READY) return;
            if (id == volumemanager::INVALID_VOLUME_ID) {
                volume_id_status_ = failure;
            } else {
                try {
                    available_volume_ids.push(id);
                } catch (const std::bad_alloc&) {
                    volume_id_status_ = ErrorCode::OUT_OF_MEMORY;
                }
            }
            volume_id_cv_.notify_all();
        }
    }

    // 本地盘号按池预取，MDS 盘号按需申请。
    // 运行期间由 pending_disc_mutex_ 串行化。
    void OpticalNodeManager::EnsureAvailableDiskIds() {
        // 远端按需取一个盘号，避免封盘锁内串行发出整池 RPC。
        const size_t target = archive_mds_address_.empty() ? std::max<size_t>(1, available_id_count_) : 1;
        while (available_disk_ids.size() < target && !stop_requested_.load()) {
            const auto id = GenerateDiskId();
            if (!id) break;
            available_disk_ids.push(id);
        }
    }

    bool OpticalNodeManager::MarkTaskState(uint64_t task_id, WR_task::WRTaskState new_state) {
        if (task_map_ == nullptr) {
            return false;
        }

        auto current = task_map_->Get(task_id);
        if (!current.has_value()) {
            return false;
        }

        if (current->state == new_state) {
            return true;
        }

        // 终态保护：FINISH / FAILED 不再回退中间态。
        if (current->isTaskTerminal()) {
            return false;
        }

        current->state = new_state;
        current->state_changed_at_ms = WR_task::NowMs();
        // READ 任务进入 READY 时刷新读产物有效期（当前时间 + TTL）。
        if (new_state == WR_task::WRTaskState::READY &&
            current->type == WR_task::WRTaskType::READ) {
            current->read_expire_at_ms = current->state_changed_at_ms + kReadTaskTtlMs;
        }
        if (!task_map_->Update(std::move(*current))) {
            return false;
        }
        return true;
    }

    // 置 FAILED 终态 + 写细分错误码 + 写 last_failure_reason_buf_；终态保护。
    // 副作用（删残留等）由调用方负责。
    bool OpticalNodeManager::MarkTaskFailed(uint64_t task_id,
                                              volumemanager::ErrorCode code,
                                              const std::string& detail) {
        if (task_map_ == nullptr) {
            return false;
        }

        auto current = task_map_->Get(task_id);
        if (!current.has_value()) {
            return false;
        }

        if (current->isTaskTerminal()) {
            return false;
        }

        current->SetFailed(code, detail);
        if (!task_map_->Update(std::move(*current))) {
            return false;
        }

        // 重新读 attempt_count，与 task_map_ 保持一致。
        const auto updated = task_map_->Get(task_id);
        const uint32_t attempt_for_detail = updated.has_value() ? updated->attempt_count : 0;
        std::string detail_buf;
        detail_buf.reserve(detail.size() + 96);
        detail_buf.append("task_id=").append(std::to_string(task_id)).append(" code=");
        detail_buf.append(volumemanager::GetErrorMessage(code));
        detail_buf.append(" code_int=").append(std::to_string(static_cast<int>(code)));
        detail_buf.append(" attempt=").append(std::to_string(attempt_for_detail))
                   .append("/").append(std::to_string(attempt_count_max_));
        if (!detail.empty()) {
            detail_buf.append(" detail=").append(detail);
        }
        last_failure_reason_buf_ = std::move(detail_buf);
        // 失败不会释放目录，等待方仍需醒来确认是否还有其他刻录可以推进。
        if (updated && updated->type == WR_task::WRTaskType::DISC_BURN)
            NotifyArchiveCompressionProgress();
        return true;
    }

    bool OpticalNodeManager::ShouldGiveUpRetry(uint64_t task_id) const {
        if (task_map_ == nullptr) {
            return true;
        }
        auto current = task_map_->Get(task_id);
        if (!current.has_value()) {
            return true;
        }
        return current->attempt_count >= attempt_count_max_;
    }

    std::string OpticalNodeManager::VolumeImagePath(const std::string& volume_id) const {
        return image_dir_ + "volume_" + volume_id + ".vimg";
    }

    void OpticalNodeManager::TouchVolume(const std::string& volume_id) {
        if (space_manager_ == nullptr) {
            return;
        }
        uint64_t parsed_volume_id = 0;
        std::string parsed_basename;
        if (space_manager_->ParseVolumeFile(VolumeImagePath(volume_id),
                                                parsed_volume_id,
                                                parsed_basename)
                == volumemanager::ErrorCode::SUCCESS) {
            space_manager_->Touch(parsed_volume_id);
        }
    }

    void OpticalNodeManager::AppendTaskDoneLog(const WR_task::WRTask& task) {
        if (log_dir_.empty()) {
            return;
        }

        const uint64_t now_ms = WR_task::NowMs();
        const std::string date_str = FormatLocalTimeMs(now_ms, "%Y%m%d");
        const std::string now_str = FormatLocalTimeMs(now_ms, "%Y-%m-%d %H:%M:%S");
        if (date_str.empty() || now_str.empty()) {
            return;
        }

        const std::string log_path = log_dir_ + "task_done_" + date_str + ".log";
        // ios::app：文件不存在时自动新建，已存在则追加到末尾。
        std::ofstream log(log_path, std::ios::app);
        if (!log.is_open()) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kCleanupTaskProcessor, "open_failed",
                "path=" + log_path + " errno=" + std::to_string(errno));
            return;
        }

        log << now_str
            << " task_id=" << task.task_id
            << " type=" << WR_task::WRTaskTypeToString(task.type)
            << " state=" << WR_task::WRTaskStateToString(task.state)
            << " state_changed_at="
            << FormatLocalTimeMs(task.state_changed_at_ms, "%Y-%m-%d %H:%M:%S")
            << " disk_id=" << task.disk_id
            << " volume_id=" << task.volume_id
            << " inode_id=" << task.inode_id
            << " file_path=" << task.file_path
            << " attempt_count=" << task.attempt_count
            << " error_code=" << volumemanager::GetErrorMessage(task.last_error_code)
            << '\n';
        log.flush();

        if (!log.good()) {
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kCleanupTaskProcessor, "write_failed",
                "path=" + log_path + " task_id=" + std::to_string(task.task_id));
        }
    }
// #endregion

// #region 7. 线程主体（进程循环）

    void OpticalNodeManager::CDReadTaskProcessor(){
        do{
            auto opt_task = cd_read_task_queue_->Pop();
            if (!opt_task.has_value()) {
                break;
            }
            WR_task::WRTaskShort task = *opt_task;

            if (!MarkTaskState(task.task_id, WR_task::WRTaskState::LOADING)) {
                continue;
            }

            auto full_task = task_map_->Get(task.task_id);
            if (!full_task.has_value()) {
                continue;
            }

            if (!SubmitCDReadTaskToCDManager(*full_task)) {
                // 失败根因：cd_manager 已停 / cd_manager 内部拒绝。
                if (cd_manager_ == nullptr) {
                    MarkTaskFailed(task.task_id,
                                   volumemanager::ErrorCode::READ_FAILED,
                                   FormatFailureDetail(start_failure_phase::kCDReadTaskProcessor,
                                              "SubmitCDReadTaskToCDManager_failed",
                                              "cd_manager_null"));
                } else if (ShouldGiveUpRetry(task.task_id)) {
                    MarkTaskFailed(task.task_id,
                                   volumemanager::ErrorCode::READ_FAILED,
                                   FormatFailureDetail(start_failure_phase::kCDReadTaskProcessor,
                                              "attempt_exceeded",
                                              "limit=" + std::to_string(attempt_count_max_) +
                                              " reason=SubmitReadTask_rejected_by_cd_manager"));
                } else {
                    // 未超限：保留 WAITING 重试，写失败痕迹但不切终态。
                    // 先提交其它字段，状态单独走 MarkTaskState（终态保护生效）。
                    auto current = task_map_->Get(task.task_id);
                    if (current.has_value()) {
                        current->IncrementAttemptCount();
                        current->last_error_code = volumemanager::ErrorCode::READ_FAILED;
                        current->last_error_detail = "SubmitReadTask_rejected_by_cd_manager";
                        task_map_->Update(std::move(*current));
                        MarkTaskState(task.task_id, WR_task::WRTaskState::WAITING);
                    }
                    cd_read_task_queue_->Push(
                        WR_task::WRTaskShort(task.task_id, WR_task::WRTaskType::CD_READ));
                }
            }
        } while(true);
    }

    void OpticalNodeManager::ZipTaskProcessor() {
        do {
            auto opt_task = zip_task_queue_->Pop();
            if (!opt_task.has_value()) {
                break;
            }
            WR_task::WRTaskShort task = *opt_task;

            auto full_task = task_map_->Get(task.task_id);
            if (!full_task.has_value()) {
                continue;
            }

            if (full_task->type == WR_task::WRTaskType::ARCHIVE_FLUSH) {
                // 兼容旧快照里尚未消费的任务，新批尾由归档线程按顺序处理。
                ProcessArchiveFlush(task.task_id);
                continue;
            }
            if (full_task->type == WR_task::WRTaskType::READ) {
                // 终态保护：避免在失败任务上继续推进状态机。
                if (full_task->isTaskTerminal()) {
                    continue;
                }
                if (full_task->inode_id_num == WR_task::WRTask::INVALID_INODE_ID) {
                    MarkTaskFailed(full_task->task_id,
                                   volumemanager::ErrorCode::READ_FAILED,
                                   FormatFailureDetail(start_failure_phase::kZipTaskProcessor,
                                              "inode_id_invalid",
                                              "inode_id=" + full_task->inode_id));
                    continue;
                }
                const uint64_t inode_id_num = full_task->inode_id_num;
                uint64_t volume_id = 0;
                if (!ParseUint64Decimal(full_task->volume_id, volume_id) || !volume_id) {
                    MarkTaskFailed(task.task_id, volumemanager::ErrorCode::INVALID_VOLUME_ID);
                    continue;
                }

                // 搭便车预查询：volume_read_index_ 中已挂起的同卷读任务，
                // 当前任务登记后置 WAITING，等待批量唤醒。
                if (volume_read_index_.ContainsVolume(full_task->volume_id)) {
                    volume_read_index_.AddTask(full_task->volume_id, full_task->task_id);
                    full_task->IncrementAttemptCount();
                    task_map_->Update(std::move(*full_task));
                    MarkTaskState(task.task_id, WR_task::WRTaskState::WAITING);
                    continue;
                }

                // 读互斥区间：与 SpaceManager 的写路径（LRU 换出 / MoveFrom）互斥。
                struct ReadLockGuard {
                    space_manager::SpaceManager* mgr;
                    ~ReadLockGuard() { if (mgr) mgr->ReadUnlock(); }
                };
                ReadLockGuard read_lock_guard{space_manager_.get()};
                if (space_manager_ != nullptr) {
                    space_manager_->ReadLock();
                }

                std::string output_path;
                volumemanager::ErrorCode ret = volume_manager_->ReadFile(volume_id, inode_id_num, output_path);

                if (ret == volumemanager::ErrorCode::SUCCESS) {
                    TouchVolume(full_task->volume_id);
                    full_task->file_path = std::move(output_path);
                    task_map_->Update(std::move(*full_task));
                    MarkTaskState(task.task_id, WR_task::WRTaskState::READY);
                    NotifyPreparedFileReady(task.task_id);
                    continue;
                }

                // INODE_NOT_FOUND / VOLUME_NOT_FOUND：尝试 MountVolume。
                if (ret == volumemanager::ErrorCode::INODE_NOT_FOUND || ret == volumemanager::ErrorCode::VOLUME_NOT_FOUND) {
                    volumemanager::ErrorCode mount_ret = volume_manager_->MountVolume(VolumeImagePath(full_task->volume_id));
                    if (mount_ret == volumemanager::ErrorCode::FILE_NOT_FOUND) {
                        // 卷尚未就绪 → 转异步等待；超限后强制 FAILED 防重试风暴。
                        if (ShouldGiveUpRetry(full_task->task_id)) {
                            MarkTaskFailed(full_task->task_id,
                                           volumemanager::ErrorCode::READ_FAILED,
                                           FormatFailureDetail(start_failure_phase::kZipTaskProcessor,
                                                      "attempt_exceeded",
                                                      "limit=" + std::to_string(attempt_count_max_) +
                                                      " volume_id=" + full_task->volume_id));
                            continue;
                        }
                        volume_read_index_.AddTask(full_task->volume_id, full_task->task_id);
                        // 委托光盘库把该卷镜像加载回 image_dir_；本 READ 任务留在 WAITING，
                        // 由加载完成后的批量读任务唤醒。
                        // 注意：必须在 Update(std::move(...)) 之前取用 disk_id / volume_id。
                        EnqueueCDReadTask(full_task->disk_id, full_task->volume_id);
                        full_task->IncrementAttemptCount();
                        task_map_->Update(std::move(*full_task));
                        MarkTaskState(task.task_id, WR_task::WRTaskState::WAITING);
                        continue;
                    } else if (mount_ret == volumemanager::ErrorCode::SUCCESS) {
                        output_path.clear();
                        ret = volume_manager_->ReadFile(volume_id, inode_id_num, output_path);
                        if (ret == volumemanager::ErrorCode::SUCCESS) {
                            TouchVolume(full_task->volume_id);
                            full_task->file_path = std::move(output_path);
                            task_map_->Update(std::move(*full_task));
                            MarkTaskState(task.task_id, WR_task::WRTaskState::READY);
                            NotifyPreparedFileReady(task.task_id);
                            continue;
                        }
                        // Mount 成功但 inode 缺席：真实业务错误，重试不会变 SUCCESS。
                        MarkTaskFailed(full_task->task_id,
                                       volumemanager::ErrorCode::READ_FAILED,
                                       FormatFailureDetail(start_failure_phase::kZipTaskProcessor,
                                                  "read_after_mount_failed",
                                                  "ret=" + std::to_string(static_cast<int>(ret)) +
                                                  " ret_code=" + volumemanager::GetErrorMessage(ret) +
                                                  " volume_id=" + full_task->volume_id +
                                                  " inode_id_num=" + std::to_string(inode_id_num)));
                        continue;
                    } else {
                        // 不可恢复的 Mount 错误（IO_ERROR / INVALID_VOLUME_FORMAT / INVALID_VOLUME_ID）。
                        const std::string detail = FormatFailureDetail(
                            start_failure_phase::kZipTaskProcessor, "mount_volume_failed",
                            std::string("type=") + volumemanager::GetErrorMessage(mount_ret) +
                            " code=" + std::to_string(static_cast<int>(mount_ret)) +
                            " volume_id=" + full_task->volume_id);
                        MarkTaskFailed(full_task->task_id, volumemanager::ErrorCode::READ_FAILED, detail);
                        continue;
                    }
                }

                // IO_ERROR 特判：镜像被 LRU 换出（可恢复瞬态）。
                // UnmountVolume 清残留挂载态后回 WAITING 重新挂载。
                if (ret == volumemanager::ErrorCode::IO_ERROR) {
                    if (full_task->isTaskTerminal()) {
                        continue;
                    }
                    uint64_t parsed_volume_id = 0;
                    std::string parsed_basename;
                    const std::string volume_image_path = VolumeImagePath(full_task->volume_id);
                    const volumemanager::ErrorCode parse_ret =
                        space_manager_ != nullptr
                            ? space_manager_->ParseVolumeFile(volume_image_path,
                                                                  parsed_volume_id,
                                                                  parsed_basename)
                            : volumemanager::ErrorCode::INVALID_PATH;
                    if (parse_ret != volumemanager::ErrorCode::SUCCESS) {
                        MarkTaskFailed(full_task->task_id,
                                       volumemanager::ErrorCode::READ_FAILED,
                                       FormatFailureDetail(start_failure_phase::kZipTaskProcessor,
                                                  "io_error_parse_failed",
                                                  "volume_id=" + full_task->volume_id));
                        continue;
                    }
                    if (ShouldGiveUpRetry(full_task->task_id)) {
                        MarkTaskFailed(full_task->task_id,
                                       volumemanager::ErrorCode::READ_FAILED,
                                       FormatFailureDetail(start_failure_phase::kZipTaskProcessor,
                                                  "io_error_evicted",
                                                  "attempt_exceeded limit=" +
                                                      std::to_string(attempt_count_max_) +
                                                      " volume_id=" + full_task->volume_id));
                        continue;
                    }
                    // UnmountVolume 对未挂载卷返回 VOLUME_NOT_FOUND，视为幂等 no-op。
                    (void)volume_manager_->UnmountVolume(parsed_volume_id);
                    volume_read_index_.AddTask(full_task->volume_id, full_task->task_id);
                    // 镜像被换出：同样委托光盘库重新加载，本 READ 任务留在 WAITING 等唤醒。
                    // 注意：必须在 Update(std::move(...)) 之前取用 disk_id / volume_id。
                    EnqueueCDReadTask(full_task->disk_id, full_task->volume_id);
                    full_task->IncrementAttemptCount();
                    task_map_->Update(std::move(*full_task));
                    MarkTaskState(task.task_id, WR_task::WRTaskState::WAITING);
                    continue;
                }

                // 兜底：未知读失败。
                MarkTaskFailed(full_task->task_id,
                               volumemanager::ErrorCode::READ_FAILED,
                               FormatFailureDetail(start_failure_phase::kZipTaskProcessor,
                                          "read_failed",
                                          "ret=" + std::to_string(static_cast<int>(ret)) +
                                          " ret_code=" + volumemanager::GetErrorMessage(ret) +
                                          " inode_id_num=" + std::to_string(inode_id_num)));
                continue;
            } else if (full_task->type == WR_task::WRTaskType::READ_BATCH_BY_VOLUME) {
                // 按镜像批量读：镜像就绪后集中处理该卷下所有挂起读任务。
                if (full_task->isTaskTerminal()) {
                    continue;
                }
                uint64_t volume_id = 0;
                if (!ParseUint64Decimal(full_task->volume_id, volume_id) || !volume_id) {
                    MarkTaskFailed(full_task->task_id,
                                   volumemanager::ErrorCode::READ_FAILED,
                                   FormatFailureDetail(start_failure_phase::kZipTaskProcessor,
                                              "batch_volume_id_invalid"));
                    continue;
                }

                struct ReadLockGuard {
                    space_manager::SpaceManager* mgr;
                    ~ReadLockGuard() { if (mgr) mgr->ReadUnlock(); }
                };
                ReadLockGuard read_lock_guard{space_manager_.get()};
                if (space_manager_ != nullptr) {
                    space_manager_->ReadLock();
                }

                const volumemanager::ErrorCode mount_ret =
                    volume_manager_->MountVolume(VolumeImagePath(full_task->volume_id));
                if (mount_ret == volumemanager::ErrorCode::FILE_NOT_FOUND) {
                    // 镜像被 LRU 换出：派发 CD_READ 重新加载；本 batch 一次性 FINISH。
                    // 加载完成后 OnCDReadComplete 会再派发一批 batch 唤醒仍挂起的读任务。
                    EnqueueCDReadTask(std::string(), full_task->volume_id);
                    MarkTaskState(full_task->task_id, WR_task::WRTaskState::FINISH);
                    continue;
                }
                if (mount_ret != volumemanager::ErrorCode::SUCCESS &&
                    mount_ret != volumemanager::ErrorCode::INVALID_VOLUME_ID) {
                    // 不可恢复的 Mount 错误：整批 FAILED。
                    MarkTaskFailed(full_task->task_id,
                                   volumemanager::ErrorCode::READ_FAILED,
                                   FormatFailureDetail(start_failure_phase::kZipTaskProcessor,
                                              "batch_mount_failed",
                                              std::string("type=") + volumemanager::GetErrorMessage(mount_ret) +
                                              " code_int=" +
                                              std::to_string(static_cast<int>(mount_ret)) +
                                              " volume_id=" + full_task->volume_id));
                    continue;
                }
                // SUCCESS / INVALID_VOLUME_ID：复用挂载态处理子任务。

                // 整卷 LRU 推前：推迟该卷的淘汰窗口。
                TouchVolume(full_task->volume_id);

                // 逐个处理挂起子任务：完成即从 read_index 移除。
                const std::vector<uint64_t> sub_task_ids =
                    volume_read_index_.GetTasks(full_task->volume_id);
                for (uint64_t sub_tid : sub_task_ids) {
                    volume_read_index_.RemoveTask(full_task->volume_id, sub_tid);
                    auto sub = task_map_->Get(sub_tid);
                    if (!sub.has_value()) {
                        continue;
                    }
                    if (sub->isTaskTerminal()) {
                        continue;
                    }
                    if (sub->inode_id_num == WR_task::WRTask::INVALID_INODE_ID) {
                        MarkTaskFailed(sub_tid,
                                       volumemanager::ErrorCode::READ_FAILED,
                                       FormatFailureDetail(start_failure_phase::kZipTaskProcessor,
                                                  "batch_sub_inode_id_invalid",
                                                  std::string("inode_id=") + sub->inode_id));
                        continue;
                    }
                    std::string output_path;
                    const volumemanager::ErrorCode sub_ret =
                        volume_manager_->ReadFile(volume_id, sub->inode_id_num, output_path);
                    if (sub_ret == volumemanager::ErrorCode::SUCCESS) {
                        sub->file_path = std::move(output_path);
                        task_map_->Update(std::move(*sub));
                        MarkTaskState(sub_tid, WR_task::WRTaskState::READY);
                        NotifyPreparedFileReady(sub_tid);
                    } else {
                        MarkTaskFailed(sub_tid,
                                       volumemanager::ErrorCode::READ_FAILED,
                                       FormatFailureDetail(start_failure_phase::kZipTaskProcessor,
                                                  "batch_sub_read_failed",
                                                  "ret=" + std::to_string(static_cast<int>(sub_ret)) +
                                                  " ret_code=" +
                                                  volumemanager::GetErrorMessage(sub_ret) +
                                                  " inode_id_num=" +
                                                  std::to_string(sub->inode_id_num)));
                    }
                }

                // batch 任务自身一次性 FINISH。
                MarkTaskState(full_task->task_id, WR_task::WRTaskState::FINISH);
                continue;
            } else if (full_task->type == WR_task::WRTaskType::WRITE && !full_task->isTaskTerminal()) {
                // 旧快照中残留的 WRITE 不再进入卷管理器。
                MarkTaskFailed(full_task->task_id, volumemanager::ErrorCode::WRITE_FAILED,
                               "legacy WRITE unsupported");
            }
        } while (!stop_requested_.load(std::memory_order_relaxed));
    }

    void OpticalNodeManager::CDBurnTaskProcessor() {
        do {
            auto opt_task = cd_burn_task_queue_->Pop();
            if (!opt_task.has_value()) {
                break;
            }
            WR_task::WRTaskShort task = *opt_task;

            const auto queued = task_map_->Get(task.task_id);
            if (!queued || queued->state == WR_task::WRTaskState::BURN_FINALIZING ||
                queued->state == WR_task::WRTaskState::CD_BURNING ||
                !MarkTaskState(task.task_id, WR_task::WRTaskState::CD_BURNING)) {
                continue;
            }

            auto full_task = task_map_->Get(task.task_id);
            if (!full_task.has_value()) {
                continue;
            }

            if (!SubmitCDBurnTaskToCDManager(*full_task)) {
                // 提交失败：超限 → 强制 FAILED；未超限 → 保留 WAITING 重试。
                if (ShouldGiveUpRetry(task.task_id)) {
                    MarkTaskFailed(task.task_id,
                                   volumemanager::ErrorCode::BURN_FAILED,
                                   FormatFailureDetail(start_failure_phase::kCDBurnTaskProcessor,
                                              "attempt_exceeded",
                                              "limit=" + std::to_string(attempt_count_max_) +
                                              " disk_id=" + full_task->disk_id +
                                              " image_path=" + full_task->file_path));
                } else {
                    // 先提交其它字段，状态单独走 MarkTaskState（终态保护生效）。
                    auto current = task_map_->Get(task.task_id);
                    if (current.has_value()) {
                        current->IncrementAttemptCount();
                        current->last_error_code = volumemanager::ErrorCode::BURN_FAILED;
                        current->last_error_detail = "SubmitBurnTask_rejected_by_cd_manager disk_id=" +
                                                     full_task->disk_id +
                                                     " image_path=" + full_task->file_path;
                        task_map_->Update(std::move(*current));
                        MarkTaskState(task.task_id, WR_task::WRTaskState::WAITING);
                    }
                    // 保留原任务类型（CD_BURN / DISC_BURN）重新入队。
                    cd_burn_task_queue_->Push(WR_task::WRTaskShort(task.task_id, task.type));
                }
            }
        } while (!stop_requested_.load(std::memory_order_relaxed));
    }

    // 按批次调度网络下载，完整文件或帧独立移交给卷管理器。
    void OpticalNodeManager::ArchiveTaskProcessor() {
        // 先接管中断在发布与回调之间的卷。此时已有刻录任务可以并行释放空间。
        if (published_pack_) {
            const auto ret = OnPackFinished(*published_pack_);
            if (ret != volumemanager::ErrorCode::SUCCESS) {
                if (!stop_requested_.load()) {
                    ArchiveFailure("recover_published_pack", "volume_id=" + std::to_string(published_pack_->volume_id) +
                                   " code=" + volumemanager::GetErrorMessage(ret));
                    archive_task_queue_->Close();
                }
                return;
            }
            published_pack_.reset();
        }
        auto flush = [this] {
            const auto id = GenerateTaskId();
            task_map_->Insert(WR_task::WRTask(id, WR_task::WRTaskType::ARCHIVE_FLUSH));
            if (ProcessArchiveFlush(id)) return true;
            // 保留当前批次和批尾标记，防止下一批越过失败的封盘边界。
            archive_task_queue_->Close();
            return false;
        };
        // 正常关机时当前批次的下载断点也会指向同一个批尾，只执行一次。
        if (resume_archive_flush_ &&
            !(pending_archive_request_ && pending_archive_request_->end_of_batch &&
              pending_archive_file_index_ == pending_archive_request_->files.size()) && !flush()) return;
        resume_archive_flush_ = false;
        while (!stop_requested_.load(std::memory_order_relaxed)) {
            if (!pending_archive_request_) {
                pending_archive_request_ = archive_task_queue_->Pop();
                if (!pending_archive_request_) break;
                pending_archive_file_index_ = 0;
            }
            const auto& batch = *pending_archive_request_;
            std::unordered_map<std::string, std::string> addresses;
            if (pending_archive_file_index_ < batch.files.size() && !BuildNodeAddressMap(&addresses)) {
                if (stop_requested_.load(std::memory_order_relaxed)) break;
                pending_archive_request_.reset();
                pending_archive_file_index_ = 0;
                telemetry_archive_batches_.fetch_sub(1);
                continue;
            }

            if (pending_archive_file_index_ < batch.files.size() && !DownloadArchiveBatch(addresses)) {
                // 断点保留到关机快照。永久空间错误时拒绝向已退出的消费者继续投递。
                if (!stop_requested_.load()) archive_task_queue_->Close();
                return;
            }

            // 新卷管理器直接接收 raw。若将批尾排入另一个线程，下一批可能先进入 ForceSeal 范围。
            // 在此完成封卷、上报排盘和提交尾盘，光驱刻录仍由后台异步推进。
            if (batch.end_of_batch && (stop_requested_.load() || !flush())) break;
            pending_archive_request_.reset();
            pending_archive_file_index_ = 0;
            telemetry_archive_batches_.fetch_sub(1);
        }
    }

    void OpticalNodeManager::CleanupTaskProcessor() {
        // 每 cleanup_interval_ (10 分钟) 触发一次；用 1 秒粒度睡眠以响应 stop_requested_。
        constexpr auto kTick = std::chrono::milliseconds(1000);
        auto elapsed = std::chrono::milliseconds(0);
        while (!stop_requested_.load(std::memory_order_relaxed)) {
            std::this_thread::sleep_for(kTick);
            elapsed += kTick;
            if (elapsed < cleanup_interval_) {
                continue;
            }
            elapsed = std::chrono::milliseconds(0);

            // 本轮只取一次当前时间，供所有任务的有效期判定复用（避免逐个取时间）。
            const uint64_t now_ms = WR_task::NowMs();

            // 一次遍历同时做两件事：
            //   1) 回收过期的读任务（仅 READ、已 READY、有有效期、已超时、且无读取引用）：
            //      释放产物并置 FINISH；
            //   2) 清理 FINISH 终态任务：落审计日志后 Erase（含本轮刚被回收的）。
            for (const WR_task::WRTask& task : task_map_->SnapshotAll()) {
                const uint64_t task_id = task.task_id;

                // 过期的读任务：释放产物并置 FINISH。
                if (task.type == WR_task::WRTaskType::READ &&
                    task.state == WR_task::WRTaskState::READY &&
                    task.read_expire_at_ms != 0 &&
                    now_ms >= task.read_expire_at_ms &&
                    read_sessions_.ExpireIfIdle(task_id)) {
                    CleanupPreparedArtifact(task_id);
                    // 刚被置为 FINISH：只有这一种情况需要取当前态落日志。
                    auto current = task_map_->Get(task_id);
                    if (current.has_value() && current->isTaskFinish()) {
                        AppendTaskDoneLog(*current);
                        task_map_->Erase(task_id);
                    }
                    continue;
                }

                // 其余任务直接用快照副本判断，无需再查一次 task_map_。
                if (task.isTaskFinish()) {
                    AppendTaskDoneLog(task);
                    task_map_->Erase(task_id);
                }
            }
        }
    }
// #endregion

// #region 8. cd_read 线程辅助与回调

    // 构造 CD_READ 任务并登记入 task_map_ / cd_read_task_queue_。
    // 仅 ZipTaskProcessor 调用（单线程），无需额外加锁。
    void OpticalNodeManager::EnqueueCDReadTask(const std::string& disk_id,
                                               const std::string& volume_id) {
        const uint64_t cd_task_id = GenerateTaskId();
        WR_task::WRTask cd_task(cd_task_id, WR_task::WRTaskType::CD_READ);
        cd_task.SetCDReadTask(disk_id, volume_id);
        task_map_->Insert(std::move(cd_task));
        cd_read_task_queue_->Push(WR_task::WRTaskShort(cd_task_id, WR_task::WRTaskType::CD_READ));
    }

    bool OpticalNodeManager::SubmitCDReadTaskToCDManager(const WR_task::WRTask& task) {
        if (cd_manager_ == nullptr) {
            return false;
        }

        cd_manager_sim::ReadRequest request{
            task.task_id,
            task.disk_id,
            task.volume_id,
            task.inode_id,
            volume_options_.volume_size
        };

        return cd_manager_->SubmitReadTask(request);
    }

    void OpticalNodeManager::OnCDReadComplete(const cd_manager_sim::ReadCompleteEvent& event) {
        // event.task_id 对应 CD_READ 任务（光盘库读请求）。
        // cd_manager_sim 当前未提供 success 字段，默认视为成功（TODO-08 留口）。
        auto cd_task = task_map_->Get(event.task_id);
        if (!cd_task.has_value()) {
            // 任务已被 Erase（异常清理）：只记录排查信号。
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kOnCDReadComplete, "unknown_task_id",
                "task_id=" + std::to_string(event.task_id));
            return;
        }
        if (cd_task->type != WR_task::WRTaskType::CD_READ) {
            last_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kOnCDReadComplete, "invalid_type",
                "task_id=" + std::to_string(event.task_id) + " type=" + WR_task::WRTaskTypeToString(cd_task->type));
            return;
        }

        // 从 vdisc 中按元数据记录的偏移与大小提取该卷镜像，落到 disc_sim_dir_ 下作为
        // MoveFrom 的跳板，再 rename 进 image_dir_ 并登记（vdisc 持久保留，只读不搬移）。
        // 失败走 sidecar，不阻塞 CD_READ 收尾。
        if (space_manager_ != nullptr) {
            // 1. 按 volume_id 在 node_discs_meta 的内存索引中定位所在光盘与区间。
            uint64_t read_volume_id = 0;
            DiscImageLocation location;
            bool located = false;
            if (ParseUint64Decimal(event.volume_id, read_volume_id)) {
                std::lock_guard<std::mutex> lock(disc_image_index_mutex_);
                const auto it = disc_image_index_.find(read_volume_id);
                if (it != disc_image_index_.end()) {
                    location = it->second;
                    located = true;
                }
            }
            if (!located) {
                last_sidecar_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kOnCDReadComplete, "image_location_not_found",
                    "volume_id=" + event.volume_id +
                    " task_id=" + std::to_string(event.task_id));
            } else {
                const std::string disc_path = disc_sim_dir_ + "disc_" + location.disk_id + ".vdisc";
                const std::string extracted_path =
                    disc_sim_dir_ + "volume_" + std::to_string(read_volume_id) + ".vimg";

                // 2. 从 vdisc 复制出该镜像区间（vdisc 本身不再被搬移/删除）。
                auto disc_op = metrics_disc_
                    ? metrics_disc_->Start(zb::metrics::OperationKind::kRead)
                    : zb::metrics::NodeMetricsCollector::ScopedOperation{};
                if (!ExtractRangeFromDisc(disc_path, extracted_path, location.offset_in_disc,
                                          location.image_size_bytes)) {
                    (void)::unlink(extracted_path.c_str());
                    last_sidecar_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kOnCDReadComplete, "ExtractRangeFromDisc_failed",
                        "disc_path=" + disc_path +
                        " offset=" + std::to_string(location.offset_in_disc) +
                        " size=" + std::to_string(location.image_size_bytes) +
                        " volume_id=" + std::to_string(read_volume_id) +
                        " task_id=" + std::to_string(event.task_id));
                } else {
                    // 光盘读记账（I/O）：一次 DISC miss 的镜像回读，字节为从光盘读出的镜像大小，
                    // 计入 optical-disc 访问路径，与缓存命中的区间读分开统计。
                    disc_op.SetBytes(location.image_size_bytes);
                    // 3. 校验提取内容与元数据记录的 SHA-256 一致（镜像级完整性校验）。
                    std::string extracted_sha256;
                    if (!Sha256FileHex(extracted_path, &extracted_sha256) ||
                        extracted_sha256 != location.sha256_hex) {
                        (void)::unlink(extracted_path.c_str());
                        last_sidecar_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kOnCDReadComplete, "sha256_mismatch",
                            "volume_id=" + std::to_string(read_volume_id) +
                            " expected=" + location.sha256_hex +
                            " actual=" + extracted_sha256 +
                            " disc_path=" + disc_path +
                            " task_id=" + std::to_string(event.task_id));
                    } else {
                        // 4. 跳板 rename 进 image_dir_ 并登记（复用容量 / LRU / 回滚逻辑）。
                        const volumemanager::ErrorCode move_ret =
                            space_manager_->MoveFrom(extracted_path,
                                                     space_manager::ImageCategory::READ);
                        if (move_ret != volumemanager::ErrorCode::SUCCESS) {
                            (void)::unlink(extracted_path.c_str());
                            last_sidecar_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kOnCDReadComplete, "MoveFrom_failed",
                                std::string("code=") +
                                volumemanager::GetErrorMessage(move_ret) +
                                " code_int=" +
                                std::to_string(static_cast<int>(move_ret)) +
                                " src=" +
                                extracted_path +
                                " volume_id=" +
                                std::to_string(read_volume_id) +
                                " task_id=" +
                                std::to_string(event.task_id));
                        }
                    }
                }
            }
        } else {
            // space_manager_ 未就绪：后续 MountVolume 大概率 FILE_NOT_FOUND；仅 sidecar。
            last_sidecar_failure_reason_buf_ = FormatFailureDetail(start_failure_phase::kOnCDReadComplete, "space_manager_null",
                "task_id=" + std::to_string(event.task_id));
        }

        // 触发"按镜像批量读"批次：处理 volume_read_index_ 中所有等待该卷的挂起读任务。
        const uint64_t batch_task_id = GenerateTaskId();
        WR_task::WRTask batch_task;
        batch_task.task_id = batch_task_id;
        batch_task.SetReadBatchByVolumeTask(event.volume_id);
        if (task_map_ != nullptr) {
            task_map_->Insert(batch_task);
        }
        zip_task_queue_->Push(
            WR_task::WRTaskShort(batch_task_id, WR_task::WRTaskType::READ_BATCH_BY_VOLUME));

        // CD_READ 一次性完成：镜像已加载回 image_dir_ 且批量读已派发，置 FINISH 等清理线程落审计日志。
        MarkTaskState(event.task_id, WR_task::WRTaskState::FINISH);
    }
// #endregion

// #region 9. 压缩 / 打包与封盘

    volumemanager::ErrorCode OpticalNodeManager::RequestVolumeId(uint64_t& volume_id) {
        using volumemanager::ErrorCode;
        volume_id = volumemanager::INVALID_VOLUME_ID;
        std::unique_lock<std::mutex> lock(volume_id_mutex_);
        if (volume_id_status_ == ErrorCode::MANAGER_NOT_READY) return volume_id_status_;

        // 上次补号失败后只在新请求到达时重试，避免 MDS 不可用时空转。
        if (volume_id_status_ != ErrorCode::SUCCESS) {
            volume_id_status_ = ErrorCode::SUCCESS;
            volume_id_cv_.notify_all();
        }
        volume_id_cv_.wait(lock, [this] {
            return !available_volume_ids.empty() || volume_id_status_ != ErrorCode::SUCCESS;
        });
        if (volume_id_status_ == ErrorCode::MANAGER_NOT_READY || available_volume_ids.empty()) {
            return volume_id_status_;
        }

        // 交给卷管理器后立即消费。建卷或交付失败时由卷管理器复用已绑定的卷号。
        volume_id = available_volume_ids.front();
        available_volume_ids.pop();
        lock.unlock();
        volume_id_cv_.notify_one();
        return ErrorCode::SUCCESS;
    }

    volumemanager::ErrorCode OpticalNodeManager::OnPackFinished(const volumemanager::PackReport& report) {
        using volumemanager::ErrorCode;
        for (;;) {
            const auto result = pack_handoff_.Accept(report);
            if (result != ErrorCode::VOLUME_FULL_NO_READABLE || report.result != ErrorCode::SUCCESS)
                return result;

            // 卷管理器串行交付，在该回调返回前保留同一目录、卷号与报告。
            // 等到实际可接管再重试，避免把临时背压作为打包失败传给 ForceSeal 和跨卷文件。
            const auto ready = WaitForWriteSpace(report.volume_path);
            if (ready != ErrorCode::SUCCESS) {
                if (!stop_requested_.load())
                    ArchiveFailure("write_bundle_blocked", "volume_id=" + std::to_string(report.volume_id) +
                                   " code=" + volumemanager::GetErrorMessage(ready));
                return ready;
            }
        }
    }

    void OpticalNodeManager::ProcessPackResults() {
        PackResultProcessor processor(pack_handoff_, *space_manager_, stop_requested_);
        PackResultProcessor::Reporter report;
        if (!archive_mds_address_.empty()) {
            report = [this](uint64_t volume_id, const std::vector<uint64_t>& inodes) {
                return ReportPackedInodes(volume_id, inodes);
            };
        }
        processor.Run(report, [this](ReadyVolume&& ready, const std::vector<uint64_t>& inodes) {
            if (!inodes.empty()) {
                std::cout << "[ReportFilesPackedToImage] image_id=" << ready.image.volume_id
                          << " count=" << inodes.size() << " inode_ids=";
                for (size_t i = 0; i < inodes.size(); ++i) {
                    if (i) std::cout << ',';
                    std::cout << inodes[i];
                }
                std::cout << std::endl;
            }
            return AccumulatePackedImage(ready);
        });
    }

    PackReportOutcome OpticalNodeManager::ReportPackedInodes(
            uint64_t volume_id, const std::vector<uint64_t>& inodes) {
        zb::rpc::ReportFilesPackedToImageRequest request;
        zb::rpc::SimpleArchiveReportReply reply;
        request.set_node_id(archive_node_id_);
        request.set_image_id("img-" + std::to_string(volume_id));
        for (const auto inode : inodes) request.add_inode_ids(inode);
        auto wait_for_report = [this](brpc::CallId id) {
            WaitArchiveRpc(id, volume_id_mutex_, stop_requested_, pack_report_rpc_id_);
        };
        const bool ok = CallArchiveMds(archive_mds_address_, request, &reply,
                                      &zb::rpc::MdsService_Stub::ReportFilesPackedToImage,
                                      wait_for_report);
        return {ok, reply.updated_files()};
    }

    bool OpticalNodeManager::ProcessArchiveFlush(uint64_t task_id) {
        const auto result = FlushArchiveTail();
        if (result == volumemanager::ErrorCode::SUCCESS) {
            MarkTaskState(task_id, WR_task::WRTaskState::FINISH);
        } else {
            MarkTaskFailed(task_id, result, "archive tail flush/report failed");
            if (!stop_requested_.load())
                ArchiveFailure("flush_failed", "task_id=" + std::to_string(task_id) +
                               " code=" + volumemanager::GetErrorMessage(result));
        }
        return result == volumemanager::ErrorCode::SUCCESS;
    }

    volumemanager::ErrorCode OpticalNodeManager::FlushArchiveTail() {
        // 批尾先落盘。即便没有关机快照，重启后也会把已交接的尾卷封盘。
        const auto marker = meta_dir_ + "archive_flush";
        if (!WriteDiscFile(marker, kArchiveFlushMarker) || !SyncDiscDirectory(meta_dir_))
            return volumemanager::ErrorCode::IO_ERROR;
        const auto ret = volume_manager_->ForceSeal();
        if (ret != volumemanager::ErrorCode::SUCCESS) return ret;
        const auto processed = pack_handoff_.WaitProcessed();
        if (processed != volumemanager::ErrorCode::SUCCESS) return processed;
        const auto sealed = SealPendingDiscAndSubmitBurn();
        if (sealed != volumemanager::ErrorCode::SUCCESS) return sealed;
        if (::unlink(marker.c_str()) || !SyncDiscDirectory(meta_dir_)) return volumemanager::ErrorCode::IO_ERROR;
        return volumemanager::ErrorCode::SUCCESS;
    }

    volumemanager::ErrorCode OpticalNodeManager::AccumulatePackedImage(const ReadyVolume& ready) {
        using volumemanager::ErrorCode;
        const auto& image = ready.image;
        if (!image.volume_id || !image.image_size_bytes) return ErrorCode::INVALID_VOLUME_FORMAT;
        std::lock_guard<std::mutex> lock(pending_disc_mutex_);
        if (const auto it = sealed_volume_sizes_.find(image.volume_id); it != sealed_volume_sizes_.end())
            return it->second == image.image_size_bytes ? ErrorCode::SUCCESS : ErrorCode::INVALID_VOLUME_FORMAT;
        const auto it = pending_disc_index_.find(image.volume_id);
        if (it != pending_disc_index_.end()) {
            const auto& entry = pending_disc_entries_[it->second];
            if (entry.image_size_bytes != image.image_size_bytes || entry.metadata_crc != image.metadata_crc ||
                entry.plan_crc != image.plan_crc) return ErrorCode::INVALID_VOLUME_FORMAT;
            return CheckPendingDiscLocked();
        }

        // 单卷装不下空盘时保留当前盘。换盘前先检查这一点，避免异常卷触发封盘。
        const auto aligned = AlignedVolumeBytes(image.image_size_bytes, disc_block_size_bytes_);
        if (!aligned || aligned > DiscDataCapacity(1)) return ErrorCode::VOLUME_FULL;
        if (!CanAppendToDiscLocked(aligned)) {
            const auto ret = SealPendingDiscLocked();
            if (ret != ErrorCode::SUCCESS) return ret;
        }

        // .state 和 .result 已持久化。只追加内存条目，不改写先前卷的偏移或元数据。
        pending_disc_entries_.push_back({image.volume_id, image.image_size_bytes, image.metadata_crc, image.plan_crc});
        try {
            pending_disc_index_.emplace(image.volume_id, pending_disc_entries_.size() - 1);
        } catch (...) {
            pending_disc_entries_.pop_back();
            throw;
        }
        pending_disc_data_bytes_ += aligned;
        return CheckPendingDiscLocked();
    }

    void OpticalNodeManager::ClearPendingDiscLocked() {
        pending_disc_entries_.clear();
        pending_disc_index_.clear();
        pending_disc_data_bytes_ = 0;
    }

    volumemanager::ErrorCode OpticalNodeManager::CheckPendingDiscLocked() {
        using volumemanager::ErrorCode;
        // 增加一条记录可能使盘元数据区扩展一个块，最小卷也要考虑这部分增量。
        const auto min_volume = AlignedVolumeBytes(volumemanager::VOLUME_METADATA_SIZE +
            volumemanager::FILE_METADATA_BASE_SIZE, disc_block_size_bytes_);
        if (!CanAppendToDiscLocked(min_volume)) return SealPendingDiscLocked();
        // 构造下一卷之前，先消化已经交接、等待上报排盘的卷。
        if (pack_handoff_.PendingCount() != 0) return ErrorCode::SUCCESS;
        return SealUnderPressureLocked();
    }

    volumemanager::ErrorCode OpticalNodeManager::SealPendingDiscAndSubmitBurn() {
        std::lock_guard<std::mutex> lock(pending_disc_mutex_);
        return SealPendingDiscLocked();
    }

    volumemanager::ErrorCode OpticalNodeManager::SealUnderPressureLocked(const std::string& blocked) {
        using volumemanager::ErrorCode;
        if (pending_disc_entries_.empty() || task_map_->HasActiveDiscBurn()) return ErrorCode::SUCCESS;
        // 刻录可能已经完成，释放尚未结束。所有封盘卷都释放后才允许压力封盘。
        for (const auto& item : sealed_volume_sizes_)
            if (space_manager_->HasWriteBundle(item.first)) return ErrorCode::SUCCESS;
        if (blocked.empty()) {
            // READ 全部可换出。下载水位只用于节流，不代表 image/ 已耗尽。
            if (space_manager_->GetWriteBytes() < space_manager_->capacity_bytes()) return ErrorCode::SUCCESS;
        } else {
            // 计入硬链接去重后的实际增量，排除仅因 READ 占用造成的空间不足。
            const auto ret = space_manager_->CheckWriteBundleCapacity(blocked);
            if (ret != ErrorCode::VOLUME_FULL_NO_READABLE) return ret;
        }
        return SealPendingDiscLocked();
    }

    volumemanager::ErrorCode OpticalNodeManager::SealPendingDiscLocked() {
        using volumemanager::ErrorCode;
        if (pending_disc_entries_.empty()) return ErrorCode::SUCCESS;
        if (stop_requested_.load()) return ErrorCode::MANAGER_NOT_READY;
        // 直到封盘才确定数据区起点。只遍历一次有序集合，失败时保留原集合供重试。
        const auto capacity = DiscDataCapacity(pending_disc_entries_.size());
        if (pending_disc_data_bytes_ > capacity) return ErrorCode::VOLUME_FULL;
        const auto start = disc_capacity_bytes_ - capacity;
        uint64_t total = start;
        std::vector<DiscImageEntry> entries;
        entries.reserve(pending_disc_entries_.size());
        for (const auto& pending : pending_disc_entries_) {
            const auto aligned = AlignedVolumeBytes(pending.image_size_bytes, disc_block_size_bytes_);
            if (!aligned || aligned > disc_capacity_bytes_ - total) return ErrorCode::VOLUME_FULL;
            entries.push_back({pending.volume_id, pending.image_size_bytes, aligned, total, {},
                               pending.metadata_crc, pending.plan_crc});
            total += aligned;
        }
        if (total - start != pending_disc_data_bytes_) return ErrorCode::INVALID_VOLUME_FORMAT;
        const auto metadata = SerializeDiscMeta(entries);

        EnsureAvailableDiskIds();
        if (available_disk_ids.empty() || !available_disk_ids.front()) return ErrorCode::IO_ERROR;
        const uint64_t id = available_disk_ids.front();
        const auto stem = meta_dir_ + "disc_" + std::to_string(id);
        const auto header_path = stem + "_header";
        const auto meta_path = stem + "_meta";

        DiscSuperblock header;
        header.disc_id = id;
        header.capacity_bytes = disc_capacity_bytes_;
        header.created_at_ms = WR_task::NowMs();
        header.block_size_bytes = static_cast<uint32_t>(disc_block_size_bytes_);
        header.image_count = entries.size();
        header.metadata_offset = AlignUp(DISC_SUPERBLOCK_SIZE, disc_block_size_bytes_);
        header.data_offset = entries.front().offset_in_disc;
        header.metadata_size = header.data_offset - header.metadata_offset;
        header.metadata_crc = ::crc32_z(0, metadata.data(), metadata.size());
        header.path_prefix = image_dir_;
        std::vector<uint8_t> bytes;
        header.Serialize(bytes);

        // 先持久化盘头，再以 disc_<id>_meta 的排他发布作为封盘提交点。
        // 只有盘头没有 _meta 时属于未提交状态，允许同号重试安全地重建盘头。
        struct stat st {};
        const auto sim_path = disc_sim_dir_ + "disc_" + std::to_string(id) + ".vdisc";
        if (::lstat(sim_path.c_str(), &st) == 0 || errno != ENOENT ||
            ::lstat(meta_path.c_str(), &st) == 0 || errno != ENOENT ||
            ::lstat((stem + "_burned").c_str(), &st) == 0 || errno != ENOENT ||
            !WriteDiscFile(header_path, bytes) || !SyncDiscDirectory(meta_dir_) ||
            !WriteDiscFile(meta_path, metadata, RENAME_NOREPLACE))
            return ErrorCode::IO_ERROR;
        available_disk_ids.pop();
        ClearPendingDiscLocked();
        for (const auto& entry : entries)
            sealed_volume_sizes_[entry.volume_id] = entry.image_size_bytes;
        if (!SyncDiscDirectory(meta_dir_)) return ErrorCode::IO_ERROR;
        const auto task_id = CreateDiscBurnTask(id, entries, total);
        cd_burn_task_queue_->Push(WR_task::WRTaskShort(task_id, WR_task::WRTaskType::DISC_BURN));
        return ErrorCode::SUCCESS;
    }

    uint64_t OpticalNodeManager::CreateDiscBurnTask(uint64_t disc_id,
                                                      const std::vector<DiscImageEntry>& entries, uint64_t bytes) {
        const auto id = std::to_string(disc_id);
        std::vector<std::string> ids;
        ids.reserve(entries.size());
        for (const auto& entry : entries) ids.push_back(std::to_string(entry.volume_id));
        const auto task_id = GenerateTaskId();
        WR_task::WRTask task(task_id, WR_task::WRTaskType::DISC_BURN);
        task.SetDiscBurnTask(id, disc_sim_dir_ + "disc_" + id + ".vdisc", ids, bytes);
        task_map_->Insert(std::move(task));
        return task_id;
    }
// #endregion

// #region 10. 刻录与物化

    // 一次请求从盘头开始顺序输出。sink 成功返回前不会读下一块，也不持有排盘锁或空间锁。
    static bool StreamSealedDisc(SealedDisc& disc, const space_manager::SpaceManager& space,
                                 const std::atomic<bool>& stopping, const cd_manager_sim::BurnSink& sink) {
        using volumemanager::ErrorCode;
        uint64_t pos = 0;
        auto write = [&](const uint8_t* bytes, size_t count) {
            if (count > disc.size - pos) return false;
            while (count) {
                const size_t chunk = std::min<size_t>(count, 1 << 20);
                if (stopping.load(std::memory_order_relaxed) || !sink(bytes, chunk)) return false;
                pos += chunk;
                bytes += chunk;
                count -= chunk;
            }
            return true;
        };
        auto pad_to = [&](uint64_t offset) {
            static constexpr uint8_t zeros[16384] = {};
            if (offset > disc.size || offset < pos) return false;
            while (pos < offset) {
                if (!write(zeros, std::min<uint64_t>(offset - pos, sizeof(zeros)))) return false;
            }
            return true;
        };
        if (!write(disc.header_bytes.data(), disc.header_bytes.size()) ||
            !pad_to(disc.header.metadata_offset) ||
            !write(disc.meta_bytes.data(), disc.meta_bytes.size()) || !pad_to(disc.header.data_offset))
            return false;

        for (auto& entry : disc.entries) {
            if (pos != entry.offset_in_disc || stopping.load(std::memory_order_relaxed)) return false;
            std::string path;
            if (space.GetWriteBundlePath(entry.volume_id, path) != ErrorCode::SUCCESS) return false;
            const volumemanager::VolumeBundleInfo expected{
                entry.image_size_bytes, entry.metadata_crc, entry.plan_crc};
            Sha256 sha;
            if (!sha.IsValid()) return false;
            const auto ret = volumemanager::StreamVolumeBundle(path, entry.volume_id,
                [&](const uint8_t* bytes, size_t len) {
                    if (len > entry.image_size_bytes - (pos - entry.offset_in_disc))
                        return ErrorCode::INVALID_VOLUME_FORMAT;
                    sha.Update(bytes, len);
                    return sha.IsValid() && write(bytes, len) ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
                }, &expected);
            if (ret != ErrorCode::SUCCESS || pos - entry.offset_in_disc != entry.image_size_bytes)
                return false;

            // 只覆盖逻辑卷数据（volume.meta + manifest 指定的区间），摘要与填充本身不参与。
            entry.sha256_hex = sha.FinalHex();
            const auto& hex = entry.sha256_hex;
            if (hex.size() != DISC_VOLUME_TRAILER_BYTES ||
                !write(reinterpret_cast<const uint8_t*>(hex.data()), hex.size()) ||
                !pad_to(entry.offset_in_disc + entry.aligned_size_bytes)) return false;
        }
        return pos == disc.size;
    }

    cd_manager_sim::BurnRequest OpticalNodeManager::MakeBurnRequest(const WR_task::WRTask& task) {
        uint64_t id = 0;
        if (task.type != WR_task::WRTaskType::DISC_BURN || !task.expected_image_size_bytes ||
            !ParseUint64Decimal(task.disk_id, id) || !id || task.volume_ids.empty()) return {};
        cd_manager_sim::BurnRequest request{task.task_id, task.disk_id, task.volume_id,
                                            task.file_path, task.expected_image_size_bytes, {}};
        request.stream = [this, id, task_id = task.task_id, size = task.expected_image_size_bytes, ids = task.volume_ids]
                         (const cd_manager_sim::BurnSink& sink) {
            try {
                {
                    // 重试从盘头开始，不能让上次拉流的摘要替代本次完整输出。
                    std::lock_guard<std::mutex> lock(burn_result_mutex_);
                    streamed_discs_.erase(task_id);
                }
                if (!sink || stop_requested_.load() || !space_manager_) return false;
                SealedDisc disc;
                if (!ReadSealedDisc(meta_dir_, id, disc) || size != disc.size || ids.size() != disc.entries.size())
                    return false;
                for (size_t i = 0; i < ids.size(); ++i) {
                    if (ids[i] != std::to_string(disc.entries[i].volume_id)) return false;
                }
                if (!StreamSealedDisc(disc, *space_manager_, stop_requested_, sink)) return false;
                // 保留卷尾摘要到光盘库回调，不回读临时帧或仿真盘文件。
                std::lock_guard<std::mutex> lock(burn_result_mutex_);
                streamed_discs_[task_id] = BurnResult{task_id, id, std::move(disc.entries)};
                return true;
            } catch (...) {
                // 接收端异常与短写一样中止本次输出，重试从盘头开始。
                return false;
            }
        };
        return request;
    }

    bool OpticalNodeManager::SubmitCDBurnTaskToCDManager(const WR_task::WRTask& task) {
        if (!cd_manager_) return false;
        auto request = MakeBurnRequest(task);
        return request.stream && cd_manager_->SubmitBurnTask(request);
    }

    void OpticalNodeManager::OnCDBurnComplete(const cd_manager_sim::BurnCompleteEvent& event) {
        BurnResult result;
        {
            std::lock_guard<std::mutex> lock(burn_result_mutex_);
            const auto task = task_map_->Get(event.task_id);
            if (!task || task->state != WR_task::WRTaskState::CD_BURNING ||
                task->type != WR_task::WRTaskType::DISC_BURN || task->disk_id != event.disk_id ||
                task->volume_id != event.volume_id || task->file_path != event.image_path) return;
            if (!event.stream_written) {
                streamed_discs_.erase(event.task_id);
                // 停机中断保留原任务，真实写入失败保留封盘文件和源卷，供重试。
                if (!stop_requested_.load())
                    MarkTaskFailed(event.task_id, volumemanager::ErrorCode::BURN_FAILED,
                                   "burn stream not confirmed disk_id=" + event.disk_id);
                return;
            }
            const auto it = streamed_discs_.find(event.task_id);
            if (it == streamed_discs_.end() || std::to_string(it->second.disc_id) != event.disk_id ||
                !MatchesBurnTask(*task, it->second.entries)) return;
            if (!MarkTaskState(event.task_id, WR_task::WRTaskState::BURN_FINALIZING)) return;
            result = std::move(it->second);
            streamed_discs_.erase(it);
        }

        // 成功回调先落盘。索引、MDS RPC 和目录清理由后台处理，避免阻塞其他光驱事件。
        result.persisted = SaveBurnResult(result);
        QueueBurnResult(std::move(result));
    }

    // 复用整盘索引编码，后接回执版本、上报模式、节点、是否已确认和全记录 CRC。
    // 回执独立于封盘文件，清理在任意一次 unlink 后中断也可继续。
    static constexpr uint32_t kBurnReceiptV1 = 0x5a424301u;
    bool OpticalNodeManager::SaveBurnResult(const BurnResult& result) const {
        auto bytes = SerializeDiscIndex(result.disc_id, result.entries);
        AppendU32(bytes, kBurnReceiptV1);
        AppendU8(bytes, !archive_mds_address_.empty());
        AppendString(bytes, archive_node_id_);
        AppendU8(bytes, result.reported);
        AppendU32(bytes, ::crc32_z(0, bytes.data(), bytes.size()));
        return WriteDiscFile(meta_dir_ + "disc_" + std::to_string(result.disc_id) + "_burned", bytes) &&
               SyncDiscDirectory(meta_dir_);
    }

    bool OpticalNodeManager::LoadBurnResult(uint64_t id, BurnResult& result) const {
        result = {};
        result.disc_id = id;
        const auto path = meta_dir_ + "disc_" + std::to_string(id) + "_burned";
        struct stat st {};
        if (::lstat(path.c_str(), &st)) return errno == ENOENT;
        if (!S_ISREG(st.st_mode) || st.st_size < DISC_INDEX_HEADER_SIZE) return false;
        std::ifstream input(path, std::ios::binary);
        std::vector<uint8_t> bytes(static_cast<size_t>(st.st_size));
        DiscIndexHeader header;
        if (!input.read(reinterpret_cast<char*>(bytes.data()), bytes.size()) ||
            !DiscIndexHeader::Parse(bytes.data(), bytes.size(), header) ||
            header.format_version != DISC_FORMAT_VERSION || !id || header.disc_id != id ||
            !header.entry_count) return false;
        const size_t end = DISC_INDEX_HEADER_SIZE + static_cast<size_t>(header.entry_count) * DISC_IMAGE_RECORD_SIZE;
        if (end >= bytes.size()) return false;
        RuntimeStateReader reader(bytes.data() + end, bytes.size() - end);
        uint32_t version, crc;
        uint8_t remote, reported;
        std::string node;
        if (!reader.ReadU32(&version) || version != kBurnReceiptV1 ||
            !reader.ReadU8(&remote) || remote != !archive_mds_address_.empty() ||
            !reader.ReadString(&node) || node != archive_node_id_ ||
            !reader.ReadU8(&reported) || reported > 1 || !reader.ReadU32(&crc) ||
            reader.remaining() || crc != ::crc32_z(0, bytes.data(), bytes.size() - sizeof(crc))) return false;

        for (size_t pos = DISC_INDEX_HEADER_SIZE; pos < end; pos += DISC_IMAGE_RECORD_SIZE) {
            DiscImageEntry entry;
            if (!DiscImageEntry::Parse(bytes.data() + pos, DISC_IMAGE_RECORD_SIZE, entry) ||
                !entry.volume_id || !entry.image_size_bytes || entry.image_size_bytes > entry.aligned_size_bytes ||
                entry.offset_in_disc > UINT64_MAX - entry.aligned_size_bytes ||
                (!entry.sha256_hex.empty() && (entry.sha256_hex.size() != DISC_SHA256_HEX_LENGTH ||
                 entry.sha256_hex.find_first_not_of("0123456789abcdef") != std::string::npos))) return false;
            result.entries.push_back(std::move(entry));
        }
        result.reported = reported;
        result.persisted = true;
        return true;
    }

    void OpticalNodeManager::QueueBurnResult(BurnResult result, unsigned delay_seconds) {
        {
            std::lock_guard<std::mutex> lock(burn_result_mutex_);
            burn_results_.emplace(std::chrono::steady_clock::now() + std::chrono::seconds(delay_seconds),
                                  std::move(result));
        }
        burn_result_cv_.notify_one();
    }

    void OpticalNodeManager::BurnResultProcessor() {
        const BurnReporter report = [this](const auto& id, const auto& entries) {
            return ReportImagesBurnedToDisc(id, entries);
        };
        std::unique_lock<std::mutex> lock(burn_result_mutex_);
        while (!stop_requested_.load()) {
            if (burn_results_.empty()) {
                burn_result_cv_.wait(lock);
                continue;
            }
            const auto due = burn_results_.begin()->first;
            if (due > std::chrono::steady_clock::now()) {
                burn_result_cv_.wait_until(lock, due);
                continue;
            }
            auto result = std::move(burn_results_.begin()->second);
            burn_results_.erase(burn_results_.begin());
            lock.unlock();
            if (!FinalizeBurn(result, report)) QueueBurnResult(std::move(result), 5);
            lock.lock();
        }
    }

    static bool RemoveDiscFile(const std::string& path) {
        return ::unlink(path.c_str()) == 0 || errno == ENOENT;
    }

    bool OpticalNodeManager::FinalizeBurn(BurnResult& result, const BurnReporter& report) {
        using volumemanager::ErrorCode;
        const auto id = std::to_string(result.disc_id);
        const auto stem = meta_dir_ + "disc_" + id;
        auto fail = [&](const std::string& step) {
            std::lock_guard<std::mutex> lock(burn_result_mutex_);
            burn_result_error_ = "disk_id=" + id + " step=" + step;
            return false;
        };
        if (!result.persisted) {
            if (!SaveBurnResult(result)) return fail("persist_burn_result");
            result.persisted = true;
        }
        if (!IndexBurnedDisc(result.disc_id, id, result.entries)) return fail("index");
        if (!result.reported) {
            // 此 RPC 按同一组 image_id 设置同一个 disc_id，可在应答丢失后重放。
            // updated_files 是文件数，跨卷前卷可能没有入口，不能与卷数比较。
            if (!report(id, result.entries)) return fail("report");
            result.reported = true;
            result.persisted = SaveBurnResult(result);
            if (!result.persisted) return fail("persist_report");
        }

        for (const auto& entry : result.entries) {
            const auto ret = space_manager_->ReleaseWriteBundle(entry.volume_id);
            if (ret != ErrorCode::SUCCESS && ret != ErrorCode::VOLUME_NOT_FOUND)
                return fail("release volume_id=" + std::to_string(entry.volume_id));
            if (ret == ErrorCode::SUCCESS) NotifyArchiveCompressionProgress();
            const auto pack = meta_dir_ + "pack_" + std::to_string(entry.volume_id);
            if (!RemoveDiscFile(pack + ".result") || !RemoveDiscFile(pack + ".state"))
                return fail("remove_pack_receipt");
        }
        // 先同步卷回执删除，再撤销封盘标记，最后删除已上报凭据。
        if (!SyncDiscDirectory(meta_dir_) || !RemoveDiscFile(stem + "_meta") || !SyncDiscDirectory(meta_dir_) ||
            !RemoveDiscFile(stem + "_header") || !RemoveDiscFile(stem + "_burned") || !SyncDiscDirectory(meta_dir_))
            return fail("remove_disc_receipt");

        {
            std::lock_guard<std::mutex> lock(pending_disc_mutex_);
            for (const auto& entry : result.entries) sealed_volume_sizes_.erase(entry.volume_id);
            MarkTaskState(result.task_id, WR_task::WRTaskState::FINISH);
            if (!stop_requested_.load() && !pack_handoff_.PendingCount(true) &&
                SealUnderPressureLocked() != ErrorCode::SUCCESS) {
                // 该盘已经完成，不得因下一盘封盘失败重放该盘。
                fail("seal_next_disc");
            }
        }
        // 最后一卷释放时任务仍是 BURN_FINALIZING。终态也要唤醒，重新判断剩余卷能否凑盘。
        NotifyArchiveCompressionProgress();
        return true;
    }

    bool OpticalNodeManager::ReportImagesBurnedToDisc(const std::string& disc_id,
                                                      const std::vector<DiscImageEntry>& entries) {
        if (!archive_mds_address_.empty()) {
            zb::rpc::ReportImagesBurnedToDiscRequest r; zb::rpc::SimpleArchiveReportReply out;
            r.set_node_id(archive_node_id_); r.set_disc_id("disc-" + disc_id);
            for (const auto& entry : entries) r.add_image_ids("img-" + std::to_string(entry.volume_id));
            auto wait = [this](brpc::CallId id) {
                WaitArchiveRpc(id, volume_id_mutex_, stop_requested_, burn_report_rpc_id_);
            };
            if (!CallArchiveMds(archive_mds_address_, r, &out,
                                &zb::rpc::MdsService_Stub::ReportImagesBurnedToDisc, wait)) return false;
        }
        // 同时保留镜像 → 光盘控制台记录，供独立测试和排查使用。
        // 字段名与 ReportImagesBurnedToDiscRequest 对齐（disc_id + image_ids），
        // 额外带上 count 便于测试解析。
        std::cout << "[ReportImagesBurnedToDisc] disc_id=" << disc_id
                  << " count=" << entries.size()
                  << " image_ids=";
        for (size_t i = 0; i < entries.size(); ++i) {
            if (i > 0) {
                std::cout << ',';
            }
            std::cout << entries[i].volume_id;
        }
        std::cout << std::endl;
        return true;
    }
// #endregion

// #region 11. 归档下载与背压

    uint64_t OpticalNodeManager::RawCacheLimit() const {
        return volume_options_.max_raw_cache_bytes ? volume_options_.max_raw_cache_bytes
                                                  : volumemanager::VolumeManagerOptions{}.max_raw_cache_bytes;
    }

    ArchiveBackpressureState OpticalNodeManager::GetArchiveBackpressureState() const {
        std::lock_guard<std::mutex> lock(archive_backpressure_mutex_);
        ArchiveBackpressureState state;
        state.write_byte_limit = max_write_bytes_;
        if (space_manager_) state.write_bytes = space_manager_->GetWriteBytes();
        state.input_pending_limit = RawCacheLimit();
        // 两次采样仅用于状态展示，实际准入由卷管理器申请 raw 时原子判定。
        if (volume_manager_) {
            state.input_pending_bytes = volume_manager_->GetCacheSize() + volume_manager_->GetCacheReservedBytes();
        }
        state.write_overloaded = state.write_bytes >= state.write_byte_limit;
        state.input_overloaded = state.input_pending_bytes >= state.input_pending_limit;
        state.throttled = ArchiveWriteThrottled(state.write_bytes) || state.input_overloaded;
        return state;
    }

    void OpticalNodeManager::NotifyArchiveCompressionProgress() {
        std::lock_guard<std::mutex> lock(archive_backpressure_mutex_);
        archive_backpressure_cv_.notify_all();
    }

    bool OpticalNodeManager::ArchiveWriteThrottled(uint64_t write_bytes) const {
        // 软水位只能等待已经在途的刻录。没有释放来源时，允许继续凑盘直至真实容量不足。
        return write_bytes >= capacity_bytes_ ||
               (write_bytes >= max_write_bytes_ && task_map_->HasActiveDiscBurn());
    }

    bool OpticalNodeManager::WaitIfArchiveDownloadThrottled() {
        // raw 采用 BeginCollect / AcquireSlice 原子预留，这里只处理 image/ 写空间。
        std::unique_lock<std::mutex> lock(archive_backpressure_mutex_);
        archive_backpressure_cv_.wait(lock, [this] {
            return stop_requested_.load() || space_manager_->GetWriteBytes() < max_write_bytes_ ||
                   !task_map_->HasActiveDiscBurn();
        });
        if (stop_requested_.load()) return false;
        if (space_manager_->GetWriteBytes() < capacity_bytes_) return true;
        lock.unlock();
        const auto ret = WaitForWriteSpace({});
        if (ret == volumemanager::ErrorCode::SUCCESS) return true;
        if (!stop_requested_.load()) ArchiveFailure("write_capacity_exhausted", volumemanager::GetErrorMessage(ret));
        return false;
    }

    volumemanager::ErrorCode OpticalNodeManager::WaitForWriteSpace(const std::string& blocked) {
        using volumemanager::ErrorCode;
        // 先让已接管的卷全部排盘。不能在持有排盘锁时等待打包结果或光驱。
        while (!stop_requested_.load()) {
            const auto processed = pack_handoff_.WaitProcessed();
            if (processed != ErrorCode::SUCCESS) return processed;
            const auto before = space_manager_->GetWriteBytes();
            if (blocked.empty()) {
                if (before < capacity_bytes_) return ErrorCode::SUCCESS;
            } else {
                const auto fit = space_manager_->CheckWriteBundleCapacity(blocked);
                if (fit != ErrorCode::VOLUME_FULL_NO_READABLE) return fit;
            }
            {
                std::lock_guard<std::mutex> lock(pending_disc_mutex_);
                // 下载等待期间，后台压缩还可能交接新卷，先消化这些新卷。
                if (space_manager_->GetWriteBytes() != before || pack_handoff_.PendingCount(true)) continue;
                const auto ret = SealUnderPressureLocked(blocked);
                if (ret != ErrorCode::SUCCESS) return ret;
                // 失败的盘仍持有源卷，没有可等待的释放来源，不能永久挂起交接。
                if (!task_map_->HasActiveDiscBurn()) {
                    if (space_manager_->GetWriteBytes() != before) continue;
                    return ErrorCode::VOLUME_FULL_NO_READABLE;
                }
            }

            // 空间可能只释放了部分，或最后一张盘刚退出。重新核对目录的实际增量。
            // 谓词覆盖检查容量到进入等待之间发生的释放，避免丢失通知。
            std::unique_lock<std::mutex> lock(archive_backpressure_mutex_);
            archive_backpressure_cv_.wait(lock, [this, before] {
                return stop_requested_.load() || space_manager_->GetWriteBytes() != before ||
                       !task_map_->HasActiveDiscBurn();
            });
        }
        return ErrorCode::MANAGER_NOT_READY;
    }

    bool OpticalNodeManager::ArchiveFailure(const char* reason, const std::string& detail) {
        std::lock_guard<std::mutex> lock(archive_backpressure_mutex_);
        archive_failure_ = FormatFailureDetail(start_failure_phase::kArchiveTaskProcessor, reason, detail);
        return false;
    }

    // 向 scheduler 拉取全量节点视图并建立 node_id -> node_address 临时映射。
    // 仅保留类型为 NODE_REAL 且健康 / 启用的节点；每批次调用一次，避免地址过期。
    bool OpticalNodeManager::BuildNodeAddressMap(
        std::unordered_map<std::string, std::string>* out) {
        if (out == nullptr) {
            return ArchiveFailure("invalid_parameter",
                "out=null");
        }
        out->clear();

        if (scheduler_addr_.empty()) {
            return ArchiveFailure("scheduler_addr_empty");
        }

        // 懒初始化 channel（仅归档线程访问）；RPC 失败时 reset 供下批重建。
        if (scheduler_channel_ == nullptr) {
            auto channel = std::make_unique<brpc::Channel>();
            brpc::ChannelOptions options;
            options.protocol = "baidu_std";
            options.timeout_ms = 3000;
            options.max_retry = 0;
            if (channel->Init(scheduler_addr_.c_str(), &options) != 0) {
                return ArchiveFailure("scheduler_channel_init_failed",
                    "addr=" + scheduler_addr_);
            }
            scheduler_channel_ = std::move(channel);
        }

        zb::rpc::SchedulerService_Stub stub(scheduler_channel_.get());
        zb::rpc::GetClusterViewRequest request;
        request.set_min_generation(0);  // 0 表示拉取全量节点视图。
        zb::rpc::GetClusterViewReply response;
        brpc::Controller cntl;
        stub.GetClusterView(&cntl, &request, &response, nullptr);
        if (cntl.Failed()) {
            scheduler_channel_.reset();
            return ArchiveFailure("GetClusterView_failed",
                "error=" + cntl.ErrorText());
        }
        if (response.status().code() != zb::rpc::SCHED_OK) {
            return ArchiveFailure("GetClusterView_status",
                "code=" + std::to_string(static_cast<int>(response.status().code())));
        }

        for (const zb::rpc::NodeView& node : response.nodes()) {
            if (node.node_type() != zb::rpc::NODE_REAL) {
                continue;
            }
            if (node.health_state() == zb::rpc::NODE_HEALTH_DEAD) {
                continue;
            }
            if (node.admin_state() == zb::rpc::NODE_ADMIN_DISABLED) {
                continue;
            }
            if (node.address().empty()) {
                continue;
            }
            (*out)[node.node_id()] = node.address();
        }

        return true;
    }

    // 仅在此处引入 brpc、协议及指标类型。调度和 raw 接收由 ArchiveDownloads 统一推进。
    struct OpticalNodeManager::ArchiveRpc : google::protobuf::Closure {
        using Manager = OpticalNodeManager;
        using Layout = zb::rpc::ResolveFileReadReply;
        using Operation = zb::metrics::NodeMetricsCollector::ScopedOperation;
        static constexpr auto kOk = zb::rpc::STATUS_OK;

        brpc::Controller controller;
        zb::rpc::ResolveFileReadRequest resolve;
        zb::rpc::ReadObjectRequest read;
        zb::rpc::ReadObjectReply reply;

        static Operation StartWrite(Manager& node) {
            return node.metrics_disc_ ? node.metrics_disc_->Start(zb::metrics::OperationKind::kWrite) : Operation{};
        }

        static brpc::Channel* Connect(Manager& node, const std::string& address) {
            auto& channel = node.data_node_channels_[address];
            if (!channel) {
                auto connection = std::make_unique<brpc::Channel>();
                brpc::ChannelOptions options;
                options.protocol = "baidu_std";
                options.timeout_ms = 5000;
                options.max_retry = 0;
                if (connection->Init(address.c_str(), &options) != 0) return nullptr;
                channel = std::move(connection);
            }
            return channel.get();
        }

        void Resolve(brpc::Channel* channel, Layout& layout) {
            zb::rpc::RealNodeService_Stub stub(channel);
            stub.ResolveFileRead(&controller, &resolve, &layout, this);
        }
        void Read(brpc::Channel* channel) {
            zb::rpc::RealNodeService_Stub stub(channel);
            stub.ReadObject(&controller, &read, &reply, this);
        }
        void Cancel() { brpc::StartCancel(controller.call_id()); }
        void Join() { brpc::Join(controller.call_id()); }
    };

    bool OpticalNodeManager::DownloadArchiveBatch(const std::unordered_map<std::string, std::string>& addresses) {
        return ArchiveDownloads<ArchiveRpc>(*this).Download(addresses);
    }
// #endregion

}  // namespace optical_node_manager
