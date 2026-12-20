#include "space_manager/space_manager.h"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstdio>
#include <dirent.h>
#include <fcntl.h>
#include <iterator>
#include <deque>
#include <map>
#include <memory>
#include <string_view>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>
#include <utility>

namespace space_manager {

using volumemanager::ErrorCode;

namespace {

constexpr std::string_view kPrefix = "volume_";
constexpr std::string_view kFileSuffix = ".vimg";
constexpr std::string_view kBundleSuffix = ".bundle";

bool TryParseVolumeId(std::string_view name, std::string_view suffix, uint64_t& id) {
    if (name.size() <= kPrefix.size() + suffix.size() ||
        name.substr(0, kPrefix.size()) != kPrefix ||
        name.substr(name.size() - suffix.size()) != suffix) {
        return false;
    }
    name.remove_prefix(kPrefix.size());
    name.remove_suffix(suffix.size());
    const auto end = name.data() + name.size();
    const auto result = std::from_chars(name.data(), end, id);
    return result.ec == std::errc{} && result.ptr == end;
}

bool IsReadImagePart(std::string_view name) {
    constexpr std::string_view prefix = ".volume_";
    if (name.substr(0, prefix.size()) != prefix) return false;
    name.remove_prefix(prefix.size());
    const auto end = name.data() + name.size();
    uint64_t volume = 0, task = 0;
    const auto first = std::from_chars(name.data(), end, volume);
    if (!volume || name.front() == '0' || first.ptr == end || *first.ptr != '_') return false;
    const auto second = std::from_chars(first.ptr + 1, end, task);
    return task && first.ptr[1] != '0' && std::string_view(second.ptr, end - second.ptr) == ".part";
}

std::string WithoutTrailingSlash(std::string path) {
    while (path.size() > 1 && path.back() == '/') path.pop_back();
    return path;
}

struct DirectoryCloser {
    void operator()(DIR* dir) const { ::closedir(dir); }
};
using Directory = std::unique_ptr<DIR, DirectoryCloser>;

Directory OpenDirectory(int parent, const std::string& name) {
    const int fd = ::openat(parent, name.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) return {};
    Directory dir(::fdopendir(fd));
    if (!dir) {
        const int error = errno;
        ::close(fd);
        errno = error;
    }
    return dir;
}

template <typename Visit>
ErrorCode ForEachName(DIR* dir, Visit visit) {
    for (;;) {
        errno = 0;
        const auto* entry = ::readdir(dir);
        if (!entry) return errno == 0 ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
        const std::string_view name(entry->d_name);
        if (name == "." || name == "..") continue;
        const auto ret = visit(entry->d_name);
        if (ret != ErrorCode::SUCCESS) return ret;
    }
}

FileIdentity Identity(const struct stat& st) {
    return {st.st_dev, st.st_ino};
}

bool AllocatedBytes(const struct stat& st, uint64_t& bytes) {
    if (st.st_blocks < 0 || static_cast<uint64_t>(st.st_blocks) > UINT64_MAX / 512) return false;
    bytes = static_cast<uint64_t>(st.st_blocks) * 512;
    return true;
}

bool SameDirectory(const struct stat& st, const FileIdentity& identity) {
    return S_ISDIR(st.st_mode) && st.st_dev == identity.device && st.st_ino == identity.inode;
}

// 只核对接管所需的目录和文件类型。V4 头、清单内容及数据区间由上层校验。
ErrorCode CheckBundle(int parent, const std::string& name, const FileIdentity& identity) {
    auto dir = OpenDirectory(parent, name);
    if (!dir) return ErrorCode::IO_ERROR;
    struct stat st {};
    if (::fstat(::dirfd(dir.get()), &st) != 0) return ErrorCode::IO_ERROR;
    if (!SameDirectory(st, identity)) return ErrorCode::VOLUME_ALREADY_EXISTS;
    for (const char* file : {"volume.meta", "manifest"}) {
        if (::fstatat(::dirfd(dir.get()), file, &st, AT_SYMLINK_NOFOLLOW) != 0) {
            return errno == ENOENT ? ErrorCode::INVALID_VOLUME_FORMAT : ErrorCode::IO_ERROR;
        }
        if (!S_ISREG(st.st_mode) || st.st_size == 0) return ErrorCode::INVALID_VOLUME_FORMAT;
    }
    return ErrorCode::SUCCESS;
}

// 卷只拥有本目录下的这些名字。禁止递归删除、跟随符号链接或截断共享暂存段。
bool IsBundleFile(std::string_view name) {
    if (name == "volume.meta" || name == "manifest") return true;
    constexpr std::string_view suffix = ".zst";
    if (name.size() <= suffix.size() || name.substr(name.size() - suffix.size()) != suffix)
        return false;
    name.remove_suffix(suffix.size());
    return name.find_first_not_of("0123456789") == std::string_view::npos;
}

}  // namespace

SpaceManager::SpaceManager(std::string image_dir_path, ReadImageCallbacks callbacks)
    : read_callbacks_(std::move(callbacks)), image_dir_path_(std::move(image_dir_path)) {
    if (!image_dir_path_.empty()) ::mkdir(image_dir_path_.c_str(), 0755);
}

SpaceManager::~SpaceManager() = default;

void SpaceManager::ReadLock() {
    mutex_.lock_shared();
}

void SpaceManager::ReadUnlock() {
    mutex_.unlock_shared();
}

ErrorCode SpaceManager::SetCapacityInBytes(uint64_t capacity_bytes) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!capacity_bytes || capacity_bytes_) return ErrorCode::INVALID_PARAMETER;
    capacity_bytes_ = capacity_bytes;
    return ErrorCode::SUCCESS;
}

uint64_t SpaceManager::capacity_bytes() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return capacity_bytes_;
}

ErrorCode SpaceManager::MeasureBundle(int parent, const std::string& name,
                                      const FileIdentity& identity, bool recovering,
                                      MeasuredFiles& files) {
    auto dir = OpenDirectory(parent, name);
    if (!dir) return ErrorCode::IO_ERROR;
    const int fd = ::dirfd(dir.get());
    struct stat st {};
    if (::fstat(fd, &st) != 0) return ErrorCode::IO_ERROR;
    if (!SameDirectory(st, identity)) return ErrorCode::VOLUME_ALREADY_EXISTS;
    uint64_t bytes;
    if (!AllocatedBytes(st, bytes)) return ErrorCode::IO_ERROR;
    files.emplace(identity, bytes);
    bool meta = false, manifest = false;
    const auto result = ForEachName(dir.get(), [&](const char* file) {
        if (::fstatat(fd, file, &st, AT_SYMLINK_NOFOLLOW) != 0) return ErrorCode::IO_ERROR;
        if (!S_ISREG(st.st_mode) || (!recovering && !IsBundleFile(file)))
            return ErrorCode::INVALID_VOLUME_FORMAT;
        if (!AllocatedBytes(st, bytes)) return ErrorCode::IO_ERROR;
        files.emplace(Identity(st), bytes);
        if (std::string_view(file) == "volume.meta") meta = st.st_size > 0;
        if (std::string_view(file) == "manifest") manifest = st.st_size > 0;
        return ErrorCode::SUCCESS;
    });
    if (result != ErrorCode::SUCCESS) return result;
    // 中断释放的卷可能只剩部分文件，仍计入 WRITE，留给上层重试。
    return recovering || (meta && manifest) ? ErrorCode::SUCCESS : ErrorCode::INVALID_VOLUME_FORMAT;
}

ErrorCode SpaceManager::CheckCapacityLocked(const MeasuredFiles& files, bool bundle) const {
    if (!capacity_bytes_) return ErrorCode::INVALID_PARAMETER;
    // files 已按设备和 inode 去重。卷内所有文件的合计是其他 WRITE 全释放后的最小占用。
    uint64_t standalone = capacity_bytes_;
    bool blocked = write_bytes_ > capacity_bytes_;
    uint64_t remaining = blocked ? 0 : capacity_bytes_ - write_bytes_;
    if (read_reserved_bytes_ > remaining) blocked = true;
    else remaining -= read_reserved_bytes_;
    for (const auto& [key, bytes] : files) {
        const auto it = allocations_.find(key);
        const auto required = it == allocations_.end() ? bytes : it->second.bytes;
        if (bundle) {
            if (required > standalone) return ErrorCode::VOLUME_FULL;
            standalone -= required;
        }
        // 假定 READ 全部可换出。共享的 WRITE 文件不重复计费。
        if (it != allocations_.end() && it->second.write_refs) continue;
        if (required > remaining) blocked = true;
        else remaining -= required;
    }
    return blocked ? ErrorCode::VOLUME_FULL_NO_READABLE : ErrorCode::SUCCESS;
}

ErrorCode SpaceManager::CheckWriteBundleCapacity(const std::string& volume_path) const {
    if (volume_path.empty() || volume_path.find('\0') != std::string::npos)
        return ErrorCode::INVALID_PATH;
    const auto path = WithoutTrailingSlash(volume_path);
    struct stat st {};
    if (::lstat(path.c_str(), &st) != 0)
        return errno == ENOENT ? ErrorCode::VOLUME_NOT_FOUND : ErrorCode::IO_ERROR;
    if (!S_ISDIR(st.st_mode)) return ErrorCode::INVALID_VOLUME_FORMAT;
    MeasuredFiles files;
    const auto result = MeasureBundle(AT_FDCWD, path, Identity(st), false, files);
    if (result != ErrorCode::SUCCESS) return result;
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return CheckCapacityLocked(files, true);
}

ErrorCode SpaceManager::ParseVolumeFile(const std::string& abs_path,
                                        uint64_t& volume_id,
                                        std::string& basename) const {
    if (abs_path.empty() || abs_path.find('\0') != std::string::npos) {
        return ErrorCode::INVALID_PATH;
    }
    const auto slash = abs_path.find_last_of('/');
    basename = slash == std::string::npos ? abs_path : abs_path.substr(slash + 1);
    if (!TryParseVolumeId(basename, kFileSuffix, volume_id)) {
        return ErrorCode::INVALID_VOLUME_FORMAT;
    }
    return ErrorCode::SUCCESS;
}

bool SpaceManager::HasImage(uint64_t volume_id) const {
    return entries_.find(volume_id) != entries_.end();
}

void SpaceManager::Touch(uint64_t volume_id) {
    std::lock_guard<std::mutex> guard(lru_mutex_);
    auto it = lru_index_.find(volume_id);
    if (it == lru_index_.end()) return;
    lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
    entries_.at(volume_id).last_access = std::chrono::steady_clock::now();
}

void SpaceManager::EraseEntryLocked(uint64_t volume_id) {
    const auto entry = entries_.find(volume_id);
    if (entry == entries_.end()) return;
    const auto index = lru_index_.find(volume_id);
    lru_list_.erase(index->second);
    lru_index_.erase(index);
    const bool write = entry->second.category == ImageCategory::WRITE;
    if (write) --write_images_;
    for (const auto& key : entry->second.files) {
        auto it = allocations_.find(key);
        auto& file = it->second;
        if (write) {
            if (--file.write_refs == 0) {
                write_bytes_ -= file.bytes;
                if (file.read_refs) read_bytes_ += file.bytes;
            }
        } else if (--file.read_refs == 0 && !file.write_refs) {
            read_bytes_ -= file.bytes;
        }
        if (!file.read_refs && !file.write_refs) allocations_.erase(it);
    }
    entries_.erase(entry);
}

ErrorCode SpaceManager::DeleteFileAndEntry(uint64_t volume_id) {
    const auto it = entries_.find(volume_id);
    if (it == entries_.end() || it->second.bundle) return ErrorCode::VOLUME_NOT_FOUND;
    const bool read = it->second.category == ImageCategory::READ;
    const auto path = FullPathForEntry(it->second);
    if (read) {
        const auto ret = read_callbacks_.begin_remove(volume_id);
        if (ret != ErrorCode::SUCCESS) return ret;
    }
    if (::unlink(path.c_str()) != 0 && errno != ENOENT) {
        if (read) {
            const auto restored = read_callbacks_.register_image(volume_id, path);
            if (restored != ErrorCode::SUCCESS) return restored;
        }
        return ErrorCode::IO_ERROR;
    }
    EraseEntryLocked(volume_id);
    return read ? read_callbacks_.unregister_image(volume_id) : ErrorCode::SUCCESS;
}

void SpaceManager::InsertEntryLocked(ImageEntry entry, const MeasuredFiles& files) {
    const auto id = entry.volume_id;
    const bool write = entry.category == ImageCategory::WRITE;
    entry.files.reserve(files.size());
    auto [position, inserted] = entries_.emplace(id, std::move(entry));
    if (!inserted) return;
    try {
        lru_list_.push_front(id);
        lru_index_.emplace(id, lru_list_.begin());
    } catch (...) {
        if (!lru_list_.empty() && lru_list_.front() == id) lru_list_.pop_front();
        entries_.erase(id);
        throw;
    }
    if (write) ++write_images_;
    try {
        for (const auto& [key, bytes] : files) {
            auto& file = allocations_.try_emplace(key, FileAllocation{bytes}).first->second;
            // 跨类别共享时由 WRITE 全额占用，最后一份 WRITE 释放后再转回 READ。
            if (write) {
                if (file.write_refs++ == 0) {
                    if (file.read_refs) read_bytes_ -= file.bytes;
                    write_bytes_ += file.bytes;
                }
            } else if (file.read_refs++ == 0 && !file.write_refs) {
                read_bytes_ += file.bytes;
            }
            position->second.files.push_back(key);
        }
    } catch (...) {
        EraseEntryLocked(id);
        throw;
    }
}

ErrorCode SpaceManager::EvictReadImagesLocked(const MeasuredFiles* incoming) try {
    // 移入前已预检 WRITE 占用并暂登记新卷。主动逐出没有字节目标。
    const uint64_t limit = incoming ? capacity_bytes_ - write_bytes_ - read_reserved_bytes_ : 0;
    if (incoming && read_bytes_ <= limit) return ErrorCode::SUCCESS;
    if (entries_.size() == write_images_) return ErrorCode::VOLUME_NOT_FOUND;
    if (!read_callbacks_.snapshot || !read_callbacks_.begin_remove ||
        !read_callbacks_.register_image || !read_callbacks_.unregister_image)
        return ErrorCode::MANAGER_NOT_READY;
    const auto usage = read_callbacks_.snapshot();

    // 同一物理文件的多个 READ 链接全部解除后才回收空间。只要其中一卷忙，
    // 本轮就保留整组，避免删除其他链接却没有容量收益。
    struct Candidate {
        uint64_t bytes;
        bool required = false;
        bool busy = false;
        std::vector<uint64_t> ids;
    };
    std::vector<Candidate> candidates;
    std::unordered_map<FileIdentity, size_t, FileIdentityHash> shared;
    for (auto it = lru_list_.rbegin(); it != lru_list_.rend(); ++it) {
        const auto& entry = entries_.at(*it);
        if (entry.category != ImageCategory::READ) continue;
        const auto& key = entry.files.front();
        const auto& file = allocations_.at(key);
        if (file.write_refs || (incoming && (incoming->count(key) || !file.bytes))) continue;
        auto index = candidates.size();
        if (incoming && file.read_refs > 1)
            index = shared.emplace(key, index).first->second;
        if (index == candidates.size()) candidates.push_back({file.bytes, false, false, {}});
        auto& group = candidates[index];
        group.required |= usage.required.count(*it) != 0;
        group.busy |= usage.busy.count(*it) || usage.first_read_protected.count(*it);
        group.ids.push_back(*it);
    }

    // 两级候选按可回收量排序，同一大小保持从旧到新的顺序。
    std::map<uint64_t, std::deque<const Candidate*>> tiers[2];
    uint64_t available = 0;
    bool busy = false;
    for (const auto& group : candidates) {
        if (group.busy) {
            busy = true;
            continue;
        }
        tiers[group.required][incoming ? group.bytes : 0].push_back(&group);
        available += group.bytes;
    }
    for (auto& tier : tiers) {
        while (!tier.empty()) {
            const auto deficit = incoming ? read_bytes_ - limit : 0;
            if (available < deficit) break;
            auto selected = tier.lower_bound(deficit);
            if (selected == tier.end()) selected = std::prev(tier.end());
            const auto& group = *selected->second.front();
            selected->second.pop_front();
            if (selected->second.empty()) tier.erase(selected);
            available -= group.bytes;
            for (auto id : group.ids) {
                const auto ret = DeleteFileAndEntry(id);
                if (ret == ErrorCode::VOLUME_BUSY) {
                    busy = true;
                    break;
                }
                if (ret != ErrorCode::SUCCESS) return ret;
                if (!incoming || read_bytes_ <= limit) return ErrorCode::SUCCESS;
            }
        }
    }
    if (busy) return ErrorCode::VOLUME_BUSY;
    return incoming ? ErrorCode::VOLUME_FULL_NO_READABLE : ErrorCode::VOLUME_NOT_FOUND;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
} catch (...) {
    return ErrorCode::IO_ERROR;
}

ErrorCode SpaceManager::MoveEntryLocked(int source_dir, const std::string& source_name,
                                        int image_dir, const ImageEntry& entry) {
    if (!capacity_bytes_) return ErrorCode::INVALID_PARAMETER;
    if (entries_.count(entry.volume_id) || receiving_.count(entry.volume_id))
        return ErrorCode::VOLUME_ALREADY_EXISTS;

    // 先检查未登记的同号文件或目录，避免冲突时白白换出 READ。
    const std::string other = "volume_" + std::to_string(entry.volume_id) +
                              (entry.bundle ? ".vimg" : ".bundle");
    struct stat st {};
    for (const auto* name : {entry.filename.c_str(), other.c_str()}) {
        if (::fstatat(image_dir, name, &st, AT_SYMLINK_NOFOLLOW) == 0)
            return ErrorCode::VOLUME_ALREADY_EXISTS;
        if (errno != ENOENT) return ErrorCode::IO_ERROR;
    }
    if (::fstatat(source_dir, source_name.c_str(), &st, AT_SYMLINK_NOFOLLOW) != 0)
        return ErrorCode::IO_ERROR;
    if (entry.bundle ? !SameDirectory(st, *entry.bundle) : !S_ISREG(st.st_mode))
        return ErrorCode::INVALID_VOLUME_FORMAT;
    struct stat target {};
    if (::fstat(image_dir, &target) != 0 || st.st_dev != target.st_dev) return ErrorCode::IO_ERROR;

    MeasuredFiles files;
    if (entry.bundle) {
        const auto result = MeasureBundle(source_dir, source_name, *entry.bundle, false, files);
        if (result != ErrorCode::SUCCESS) return result;
    } else {
        uint64_t bytes;
        if (!AllocatedBytes(st, bytes)) return ErrorCode::IO_ERROR;
        files.emplace(Identity(st), bytes);
    }
    const auto check = CheckCapacityLocked(files, entry.bundle.has_value());
    if (check != ErrorCode::SUCCESS) return check;

    // 先在独占锁内完成空间记账。只有原子发布成功的 READ 文件才可通知上层。
    const bool notify = entry.category == ImageCategory::READ && read_callbacks_.register_image;
    const auto target_path = notify ? FullPathForEntry(entry) : std::string{};
    InsertEntryLocked(entry, files);
    try {
        const auto result = EvictReadImagesLocked(&files);
        if (result != ErrorCode::SUCCESS) {
            EraseEntryLocked(entry.volume_id);
            return result;
        }
    } catch (...) {
        EraseEntryLocked(entry.volume_id);
        throw;
    }
    if (::renameat2(source_dir, source_name.c_str(), image_dir, entry.filename.c_str(),
                    RENAME_NOREPLACE) != 0) {
        const int error = errno;
        EraseEntryLocked(entry.volume_id);
        return error == EEXIST ? ErrorCode::VOLUME_ALREADY_EXISTS : ErrorCode::IO_ERROR;
    }
    if (notify) {
        ErrorCode ret;
        try {
            ret = read_callbacks_.register_image(entry.volume_id, target_path);
        } catch (...) {
            ret = ErrorCode::IO_ERROR;
        }
        if (ret != ErrorCode::SUCCESS) {
            if (::renameat2(image_dir, entry.filename.c_str(), source_dir, source_name.c_str(),
                            RENAME_NOREPLACE) != 0) return ErrorCode::IO_ERROR;
            EraseEntryLocked(entry.volume_id);
            return ret;
        }
    }
    return ErrorCode::SUCCESS;
}

ReadImageHandle::~ReadImageHandle() {
    if (owner_) owner_->AbortReadImage(*this);
}

ErrorCode SpaceManager::BeginReadImage(uint64_t task_id, uint64_t volume_id,
                                       uint64_t expected_size, ReadImageHandle& handle) try {
    if (!task_id || !volume_id || !expected_size || handle.owner_) return ErrorCode::INVALID_PARAMETER;
    if (!read_callbacks_.register_image) return ErrorCode::MANAGER_NOT_READY;

    auto dir = OpenDirectory(AT_FDCWD, WithoutTrailingSlash(image_dir_path_));
    struct statvfs fs {};
    if (!dir || ::fstatvfs(::dirfd(dir.get()), &fs) != 0 || !fs.f_frsize) return ErrorCode::IO_ERROR;
    const uint64_t unit = fs.f_frsize;
    const auto padding = (unit - expected_size % unit) % unit;
    if (expected_size > UINT64_MAX - padding || expected_size > INT64_MAX) return ErrorCode::VOLUME_FULL;
    const auto reserved = expected_size + padding;
    const auto base = "volume_" + std::to_string(volume_id);
    handle.name_ = "." + base + "_" + std::to_string(task_id) + ".part";

    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!capacity_bytes_) return ErrorCode::INVALID_PARAMETER;
    if (reserved > capacity_bytes_) return ErrorCode::VOLUME_FULL;
    if (entries_.count(volume_id) || receiving_.count(volume_id)) return ErrorCode::VOLUME_ALREADY_EXISTS;
    const int parent = ::dirfd(dir.get());
    struct stat st {};
    for (const auto& name : {base + ".vimg", base + ".bundle", handle.name_}) {
        if (::fstatat(parent, name.c_str(), &st, AT_SYMLINK_NOFOLLOW) == 0)
            return ErrorCode::VOLUME_ALREADY_EXISTS;
        if (errno != ENOENT) return ErrorCode::IO_ERROR;
    }

    // 在同一目录锁下扣除在途预留，随后按剩余 READ 额度逐出。
    const auto available = capacity_bytes_ - reserved;
    if (write_bytes_ > available || read_reserved_bytes_ > available - write_bytes_)
        return ErrorCode::VOLUME_FULL_NO_READABLE;
    const MeasuredFiles incoming;
    receiving_.insert(volume_id);
    read_reserved_bytes_ += reserved;
    auto status = EvictReadImagesLocked(&incoming);
    if (status == ErrorCode::SUCCESS) {
        handle.directory_ = ::fcntl(parent, F_DUPFD_CLOEXEC, 0);
        if (handle.directory_ >= 0) {
            handle.fd_ = ::openat(parent, handle.name_.c_str(),
                                  O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
            if (handle.fd_ >= 0) {
                handle.owner_ = this;
                handle.volume_id_ = volume_id;
                handle.expected_ = expected_size;
                handle.reserved_ = reserved;
                return ErrorCode::SUCCESS;
            }
            ::close(handle.directory_);
            handle.directory_ = -1;
        }
        status = ErrorCode::IO_ERROR;
    }
    read_reserved_bytes_ -= reserved;
    receiving_.erase(volume_id);
    return status;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode SpaceManager::CommitReadImage(ReadImageHandle& handle) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (handle.owner_ != this) return ErrorCode::INVALID_PARAMETER;
    return FinishReadImageLocked(handle, true);
}

ErrorCode SpaceManager::AbortReadImage(ReadImageHandle& handle) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!handle.owner_) return ErrorCode::SUCCESS;
    if (handle.owner_ != this) return ErrorCode::INVALID_PARAMETER;
    return FinishReadImageLocked(handle, false);
}

ErrorCode SpaceManager::FinishReadImageLocked(ReadImageHandle& handle, bool commit) {
    // 从预留转为实际占用的全过程在独占锁内，对其他申请者不可见。
    const auto id = handle.volume_id_;
    receiving_.erase(id);
    read_reserved_bytes_ -= handle.reserved_;
    handle.owner_ = nullptr;
    const int dir = std::exchange(handle.directory_, -1);
    const int fd = std::exchange(handle.fd_, -1);
    struct stat written {}, named {};
    const bool same_file = ::fstat(fd, &written) == 0 &&
        ::fstatat(dir, handle.name_.c_str(), &named, AT_SYMLINK_NOFOLLOW) == 0 &&
        Identity(written) == Identity(named);
    ErrorCode result = ErrorCode::SUCCESS;
    if (::close(fd) != 0 || !same_file) result = ErrorCode::IO_ERROR;
    if (commit && result == ErrorCode::SUCCESS) {
        if (written.st_size < 0 || static_cast<uint64_t>(written.st_size) != handle.expected_) {
            result = ErrorCode::INVALID_VOLUME_FORMAT;
        } else {
            try {
                ImageEntry entry{id, ImageCategory::READ, "volume_" + std::to_string(id) + ".vimg",
                                 std::chrono::steady_clock::now(), std::nullopt, {}};
                // 复核实际分配块、硬链接及容量，以不覆盖方式发布，再登记驻留。
                result = MoveEntryLocked(dir, handle.name_, dir, entry);
            } catch (const std::bad_alloc&) {
                result = ErrorCode::OUT_OF_MEMORY;
            } catch (...) {
                result = ErrorCode::IO_ERROR;
            }
        }
    }
    if (same_file && (!commit || result != ErrorCode::SUCCESS) &&
        ::unlinkat(dir, handle.name_.c_str(), 0) != 0 && errno != ENOENT)
        result = ErrorCode::IO_ERROR;
    ::close(dir);
    return result;
}

ErrorCode SpaceManager::MoveFrom(const std::string& abs_path, ImageCategory category) {
    ImageEntry entry{};
    const auto ret = ParseVolumeFile(abs_path, entry.volume_id, entry.filename);
    if (ret != ErrorCode::SUCCESS) return ret;

    std::unique_lock<std::shared_mutex> lock(mutex_);
    auto image = OpenDirectory(AT_FDCWD, WithoutTrailingSlash(image_dir_path_));
    if (!image) return ErrorCode::IO_ERROR;
    entry.category = category;
    entry.last_access = std::chrono::steady_clock::now();
    return MoveEntryLocked(AT_FDCWD, abs_path, ::dirfd(image.get()), entry);
}

ErrorCode SpaceManager::AdoptWriteBundle(uint64_t volume_id, const std::string& volume_path) {
    if (volume_id == 0) return ErrorCode::INVALID_VOLUME_ID;
    if (volume_path.empty() || volume_path.find('\0') != std::string::npos)
        return ErrorCode::INVALID_PATH;
    const std::string path = WithoutTrailingSlash(volume_path);
    const auto slash = path.find_last_of('/');
    const auto id = std::to_string(volume_id);
    if (slash == std::string::npos || path.substr(slash + 1) != id) return ErrorCode::INVALID_PATH;

    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!capacity_bytes_) return ErrorCode::INVALID_PARAMETER;
    const auto existing = entries_.find(volume_id);
    if (existing != entries_.end() && !existing->second.bundle)
        return ErrorCode::VOLUME_ALREADY_EXISTS;

    auto temp = OpenDirectory(AT_FDCWD, WithoutTrailingSlash(path.substr(0, slash + 1)));
    auto image = OpenDirectory(AT_FDCWD, WithoutTrailingSlash(image_dir_path_));
    if (!temp || !image) return ErrorCode::IO_ERROR;
    const int src = ::dirfd(temp.get());
    const int dst = ::dirfd(image.get());
    struct stat st {};
    if (existing != entries_.end()) {
        // 确认丢失或上轮 fsync 失败。只允许源已消失、目标仍为登记目录的重投。
        if (::fstatat(src, id.c_str(), &st, AT_SYMLINK_NOFOLLOW) == 0)
            return ErrorCode::VOLUME_ALREADY_EXISTS;
        if (errno != ENOENT) return ErrorCode::IO_ERROR;
        const auto& entry = existing->second;
        const auto ret = CheckBundle(dst, entry.filename, *entry.bundle);
        if (ret != ErrorCode::SUCCESS) return ret;
    } else {
        if (::fstatat(src, id.c_str(), &st, AT_SYMLINK_NOFOLLOW) != 0)
            return errno == ENOENT ? ErrorCode::VOLUME_NOT_FOUND : ErrorCode::IO_ERROR;
        if (!S_ISDIR(st.st_mode)) return ErrorCode::INVALID_VOLUME_FORMAT;
        ImageEntry entry{volume_id, ImageCategory::WRITE, "volume_" + id + ".bundle",
                         std::chrono::steady_clock::now(), Identity(st), {}};
        const auto ret = MoveEntryLocked(src, id, dst, entry);
        if (ret != ErrorCode::SUCCESS) return ret;
    }

    // 目标已接管，即使同步失败也必须保留 WRITE 登记，重投时重新同步两个父目录。
    if (::fsync(dst) != 0 || ::fsync(src) != 0) return ErrorCode::IO_ERROR;
    return ErrorCode::SUCCESS;
}

bool SpaceManager::HasWriteBundle(uint64_t volume_id) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto it = entries_.find(volume_id);
    return it != entries_.end() && it->second.bundle.has_value();
}

ErrorCode SpaceManager::GetWriteBundlePath(uint64_t volume_id, std::string& out_path) const {
    out_path.clear();
    std::shared_lock<std::shared_mutex> lock(mutex_);
    const auto it = entries_.find(volume_id);
    if (it == entries_.end() || !it->second.bundle) return ErrorCode::VOLUME_NOT_FOUND;
    const auto path = FullPathForEntry(it->second);
    const auto ret = CheckBundle(AT_FDCWD, path, *it->second.bundle);
    if (ret == ErrorCode::SUCCESS) out_path = path;
    return ret;
}

ErrorCode SpaceManager::ReleaseWriteBundle(uint64_t volume_id) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    const auto it = entries_.find(volume_id);
    if (it == entries_.end() || !it->second.bundle) return ErrorCode::VOLUME_NOT_FOUND;

    auto image = OpenDirectory(AT_FDCWD, WithoutTrailingSlash(image_dir_path_));
    if (!image) return ErrorCode::IO_ERROR;
    const int parent = ::dirfd(image.get());
    const auto& entry = it->second;
    auto dir = OpenDirectory(parent, entry.filename);
    if (dir) {
        const int fd = ::dirfd(dir.get());
        struct stat st {};
        if (::fstat(fd, &st) != 0) return ErrorCode::IO_ERROR;
        if (!SameDirectory(st, *entry.bundle)) return ErrorCode::VOLUME_ALREADY_EXISTS;

        // 先校验整个目录，遇到未知文件、子目录或链接时保留现场。
        const auto check = ForEachName(dir.get(), [&](const char* name) {
            if (!IsBundleFile(name)) return ErrorCode::INVALID_VOLUME_FORMAT;
            if (::fstatat(fd, name, &st, AT_SYMLINK_NOFOLLOW) != 0) return ErrorCode::IO_ERROR;
            return S_ISREG(st.st_mode) ? ErrorCode::SUCCESS : ErrorCode::INVALID_VOLUME_FORMAT;
        });
        if (check != ErrorCode::SUCCESS) return check;

        ::rewinddir(dir.get());
        const auto removed = ForEachName(dir.get(), [fd](const char* name) {
            if (!IsBundleFile(name)) return ErrorCode::INVALID_VOLUME_FORMAT;
            return ::unlinkat(fd, name, 0) == 0 ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
        });
        if (removed != ErrorCode::SUCCESS) return removed;
        if (::fstatat(parent, entry.filename.c_str(), &st, AT_SYMLINK_NOFOLLOW) != 0 ||
            !SameDirectory(st, *entry.bundle) ||
            ::unlinkat(parent, entry.filename.c_str(), AT_REMOVEDIR) != 0)
            return ErrorCode::IO_ERROR;
    } else if (errno != ENOENT) {
        return ErrorCode::IO_ERROR;
    }
    // rmdir 成功后父目录同步仍可能失败。再次释放时允许目录已经消失。
    if (::fsync(parent) != 0) return ErrorCode::IO_ERROR;
    EraseEntryLocked(volume_id);
    return ErrorCode::SUCCESS;
}

ErrorCode SpaceManager::RemoveSingleReadImage() {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    return EvictReadImagesLocked(nullptr);
}

ErrorCode SpaceManager::RemoveWriteImage(uint64_t volume_id) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    const auto it = entries_.find(volume_id);
    if (it == entries_.end() || it->second.category != ImageCategory::WRITE)
        return ErrorCode::VOLUME_NOT_FOUND;
    return DeleteFileAndEntry(volume_id);
}

ErrorCode SpaceManager::GetStats(ImageDirStats& out_stats) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    out_stats.capacity_bytes = capacity_bytes_;
    out_stats.read_bytes = read_bytes_;
    out_stats.write_bytes = write_bytes_;
    out_stats.used_bytes = read_bytes_ + write_bytes_;
    out_stats.read_reserved_bytes = read_reserved_bytes_;
    out_stats.free_bytes = capacity_bytes_ - std::min(capacity_bytes_, out_stats.used_bytes);
    out_stats.free_bytes -= std::min(out_stats.free_bytes, read_reserved_bytes_);
    out_stats.used_images = entries_.size();
    out_stats.read_images = entries_.size() - write_images_;
    out_stats.write_images = write_images_;
    return ErrorCode::SUCCESS;
}

uint64_t SpaceManager::GetWriteBytes() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return write_bytes_;
}

uint64_t SpaceManager::GetWriteImageCount() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return write_images_;
}

std::vector<ImageSnapshotEntry> SpaceManager::SnapshotImageEntries() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    std::lock_guard<std::mutex> guard(lru_mutex_);
    std::vector<ImageSnapshotEntry> out;
    out.reserve(entries_.size());
    // lru_list_：front = 最近访问，back = 最久未访问。
    // 重建时同样按从旧到新依次 Touch，最新的卷回到 front。
    for (auto it = lru_list_.rbegin(); it != lru_list_.rend(); ++it) {
        const ImageEntry& entry = entries_.at(*it);
        ImageSnapshotEntry snapshot_entry;
        snapshot_entry.volume_id = entry.volume_id;
        snapshot_entry.category = entry.category;
        out.push_back(snapshot_entry);
    }
    return out;
}

ErrorCode SpaceManager::RebuildManagementTable() {
    return RebuildManagementTable(std::vector<ImageSnapshotEntry>(), nullptr);
}

ErrorCode SpaceManager::RebuildManagementTable(
    const std::vector<ImageSnapshotEntry>& snapshot,
    RebuildReport* out_report) {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    if (!receiving_.empty()) return ErrorCode::VOLUME_BUSY;

    auto dir = OpenDirectory(AT_FDCWD, WithoutTrailingSlash(image_dir_path_));
    if (!dir) return ErrorCode::IO_ERROR;
    // 在独立表中完成扫描、去重及排序。任何子目录读取失败都保留现有管理表。
    SpaceManager rebuilt("", {});
    std::unordered_map<uint64_t, ImageCategory> categories;
    for (const auto& record : snapshot) categories.emplace(record.volume_id, record.category);
    RebuildReport report;
    const auto restored_at = std::chrono::steady_clock::now();
    const auto scan = ForEachName(dir.get(), [&](const char* name) {
        // 持独占锁且没有在途接收。仅回收 BeginReadImage 创建的普通临时文件。
        if (IsReadImagePart(name)) {
            struct stat part {};
            const int fd = ::dirfd(dir.get());
            if (::fstatat(fd, name, &part, AT_SYMLINK_NOFOLLOW)) return ErrorCode::IO_ERROR;
            if (S_ISREG(part.st_mode) && ::unlinkat(fd, name, 0)) return ErrorCode::IO_ERROR;
            return ErrorCode::SUCCESS;
        }
        uint64_t id = 0;
        const bool bundle = TryParseVolumeId(name, kBundleSuffix, id);
        if (!bundle && !TryParseVolumeId(name, kFileSuffix, id)) return ErrorCode::SUCCESS;
        struct stat st {};
        if (::fstatat(::dirfd(dir.get()), name, &st, AT_SYMLINK_NOFOLLOW) != 0)
            return ErrorCode::IO_ERROR;
        if (bundle ? !S_ISDIR(st.st_mode) : !S_ISREG(st.st_mode)) return ErrorCode::SUCCESS;
        if (rebuilt.entries_.count(id)) return ErrorCode::VOLUME_ALREADY_EXISTS;
        const auto previous = categories.find(id);
        if (previous == categories.end()) report.disk_only.push_back(id);
        ImageEntry entry{id, ImageCategory::READ, name, restored_at, std::nullopt, {}};
        MeasuredFiles files;
        if (bundle) {
            if (!id || entry.filename != "volume_" + std::to_string(id) + ".bundle")
                return ErrorCode::INVALID_VOLUME_FORMAT;
            // 目录可能正在等待恢复或重试释放。即使缺少元文件也不能换出它。
            entry.category = ImageCategory::WRITE;
            entry.bundle = Identity(st);
            const auto result = MeasureBundle(::dirfd(dir.get()), name, *entry.bundle, true, files);
            if (result != ErrorCode::SUCCESS) return result;
        } else {
            if (previous != categories.end()) entry.category = previous->second;
            uint64_t bytes;
            if (!AllocatedBytes(st, bytes)) return ErrorCode::IO_ERROR;
            files.emplace(Identity(st), bytes);
        }
        rebuilt.InsertEntryLocked(std::move(entry), files);
        return ErrorCode::SUCCESS;
    });
    if (scan != ErrorCode::SUCCESS) return scan;

    // 快照由旧到新排列。每个卷只按第一次出现的位置恢复。
    for (const auto& record : snapshot) {
        if (!categories.erase(record.volume_id)) continue;
        if (rebuilt.HasImage(record.volume_id)) rebuilt.Touch(record.volume_id);
        else report.snapshot_only.push_back(record.volume_id);
    }

    // 磁盘独有项按卷号升序放在最新端，保证多次恢复顺序一致。
    std::sort(report.disk_only.begin(), report.disk_only.end());
    for (const auto id : report.disk_only) rebuilt.Touch(id);

    // 启动恢复可能按快照再次分类。先撤销旧 READ，再通知新增项，失败时逆序恢复。
    if (read_callbacks_.register_image || read_callbacks_.unregister_image) {
        if (!read_callbacks_.register_image || !read_callbacks_.unregister_image)
            return ErrorCode::MANAGER_NOT_READY;
        struct Change {
            uint64_t id;
            std::string path;
            bool added;
        };
        std::vector<Change> changes;
        const auto collect = [&](const SpaceManager& from, const SpaceManager& other, bool added) {
            for (const auto& [id, entry] : from.entries_) {
                if (entry.category != ImageCategory::READ) continue;
                const auto it = other.entries_.find(id);
                if (it != other.entries_.end() && it->second.category == ImageCategory::READ &&
                    it->second.filename == entry.filename && it->second.files == entry.files) continue;
                changes.push_back({id, FullPathForEntry(entry), added});
            }
        };
        collect(*this, rebuilt, false);
        collect(rebuilt, *this, true);
        const auto notify = [&](const Change& change, bool restore) {
            return change.added != restore ? read_callbacks_.register_image(change.id, change.path)
                                            : read_callbacks_.unregister_image(change.id);
        };
        for (auto it = changes.begin(); it != changes.end(); ++it) {
            auto ret = notify(*it, false);
            if (ret == ErrorCode::SUCCESS) continue;
            while (it != changes.begin()) {
                const auto undo = notify(*--it, true);
                if (undo != ErrorCode::SUCCESS) ret = undo;
            }
            return ret;
        }
    }
    entries_.swap(rebuilt.entries_);
    allocations_.swap(rebuilt.allocations_);
    lru_list_.swap(rebuilt.lru_list_);
    lru_index_.swap(rebuilt.lru_index_);
    read_bytes_ = rebuilt.read_bytes_;
    write_bytes_ = rebuilt.write_bytes_;
    write_images_ = rebuilt.write_images_;
    capacity_bytes_ = 0;
    if (out_report) *out_report = std::move(report);
    return ErrorCode::SUCCESS;
}

}  // namespace space_manager
