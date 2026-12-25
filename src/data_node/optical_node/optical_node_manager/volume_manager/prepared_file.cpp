#include "slice_output.h"
#include "async_file_io.h"
#include <algorithm>
#include <cerrno>
#include <charconv>
#include <dirent.h>
#include <filesystem>
#include <fcntl.h>
#include <fstream>
#include <locale>
#include <memory>
#include <sys/stat.h>
#include <unistd.h>

namespace volumemanager {
uint64_t GenerateUniqueId();

namespace {
constexpr const char* kMagic = "ZB_SLICES";
constexpr unsigned kVersion = 2;

std::string SliceName(uint32_t index) {
    return "slice_" + std::to_string(index) + ".raw";
}

bool HasSize(const std::string& path, uint64_t bytes) {
    struct stat st{};
    return ::lstat(path.c_str(), &st) == 0 && S_ISREG(st.st_mode) && st.st_size >= 0 &&
           static_cast<uint64_t>(st.st_size) == bytes;
}
} // namespace

SliceOutput::~SliceOutput() {
    single_file_.reset();
    if (staging_.empty()) return;
    try {
        if (published_) {
            // 回调拒收时仍拥有已发布产物。回调期间路径被替换时不能误删新产物。
            struct stat st{};
            PreparedFile file;
            if (::lstat(staging_.c_str(), &st) == 0 && published_->Matches(st) &&
                file.Open(staging_) == ErrorCode::SUCCESS && (file.single_file_ || file.task_id() == task_id_))
                (void)file.Remove();
        } else {
            std::error_code ec;
            std::filesystem::remove_all(staging_, ec);
        }
    } catch (...) {
        // 析构不能让清理异常覆盖原始错误。
    }
}

ErrorCode SliceOutput::Open(const std::string& root, uint64_t task_id, const FileRecord& entry) {
    std::filesystem::create_directories(root);
    const bool single_frame = entry.slice_end == 1;
    task_id_ = task_id;
    while (!single_frame && !task_id_) task_id_ = GenerateUniqueId();
    const std::filesystem::path parent(root);
    const auto id = FileIdName(entry.volume_id, entry.inode_id);
    const auto directory = (parent / id).string();
    const auto raw = directory + ".raw";
    destination_ = single_frame ? raw : directory;
    // 两种输出独占同一个暂存名，不同任务不可覆盖同一份在途或已发布数据。
    auto staged = (parent / (".vm-restore-" + id)).string();
    if (single_frame) {
        const int fd = ::open(staged.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
        if (fd < 0) return errno == EEXIST ? ErrorCode::INVALID_PARAMETER : ErrorCode::IO_ERROR;
        staging_.swap(staged);
        single_file_.reset(::fdopen(fd, "wb"));
        if (!single_file_) {
            ::close(fd);
            return ErrorCode::IO_ERROR;
        }
    } else {
        if (::mkdir(staged.c_str(), 0700) != 0)
            return errno == EEXIST ? ErrorCode::INVALID_PARAMETER : ErrorCode::IO_ERROR;
        staging_.swap(staged);
    }
    struct stat st{};
    for (const auto* path : {&directory, &raw}) {
        if (::lstat(path->c_str(), &st) == 0) return ErrorCode::INVALID_PARAMETER;
        if (errno != ENOENT) return ErrorCode::IO_ERROR;
    }
    return ErrorCode::SUCCESS;
}

std::string SliceOutput::FramePath(uint32_t index) const {
    return staging_ + "/" + SliceName(index);
}

ErrorCode SliceOutput::WriteFrame(uint32_t index, const std::function<ErrorCode(std::FILE*)>& write) const {
    if (single_file_) {
        if (index != 0) return ErrorCode::INVALID_VOLUME_FORMAT;
        return write(single_file_.get());
    }
    // 外层目录在全部校验完成后统一发布，未完成的帧不会暴露给调用方。
    std::unique_ptr<std::FILE, decltype(&std::fclose)> file(
        std::fopen(FramePath(index).c_str(), "wbxe"), std::fclose);
    if (!file) return ErrorCode::IO_ERROR;
    const auto ret = write(file.get());
    if (ret != ErrorCode::SUCCESS) return ret;
    return std::fclose(file.release()) == 0 ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
}

ErrorCode SliceOutput::Accept(uint64_t volume, uint32_t index, uint64_t bytes) {
    if (!bytes || !slices_.emplace(index, PreparedSlice{volume, 0, bytes}).second)
        return ErrorCode::INVALID_VOLUME_FORMAT;
    return ErrorCode::SUCCESS;
}

ErrorCode SliceOutput::Publish(const FileRecord& entry, std::string& output) {
    if (slices_.size() != entry.slice_end) return ErrorCode::INVALID_VOLUME_FORMAT;
    if (single_file_) {
        if (slices_.size() != 1 || slices_.begin()->first != 0 ||
            slices_.begin()->second.size != entry.total_file_size) return ErrorCode::INVALID_VOLUME_FORMAT;
        if (std::fclose(single_file_.release()) != 0 || !HasSize(staging_, entry.total_file_size))
            return ErrorCode::IO_ERROR;
    } else {
        const auto ret = WriteManifest(entry);
        if (ret != ErrorCode::SUCCESS) return ret;
    }
    // 提前分配返回路径。发布后仍由当前任务持有，直到同步返回成功或异步回调确认。
    auto path = destination_;
    if (::renameat2(AT_FDCWD, staging_.c_str(), AT_FDCWD, destination_.c_str(), RENAME_NOREPLACE) != 0)
        return errno == EEXIST ? ErrorCode::INVALID_PARAMETER : ErrorCode::IO_ERROR;
    staging_.swap(destination_);
    published_.emplace(); // 此后即使无法取得身份，也不能对公开路径递归删除。
    struct stat st{};
    if (::lstat(staging_.c_str(), &st) != 0) return ErrorCode::IO_ERROR;
    *published_ = PreparedFile::Stamp(st);
    output.swap(path);
    return ErrorCode::SUCCESS;
}

ErrorCode SliceOutput::WriteManifest(const FileRecord& entry) const {
    std::ofstream manifest(staging_ + "/manifest", std::ios::binary);
    if (!manifest) return ErrorCode::IO_ERROR;
    manifest.imbue(std::locale::classic());
    manifest << kMagic << ' ' << kVersion << ' ' << task_id_ << ' ' << entry.volume_id
             << ' ' << entry.inode_id << ' ' << entry.total_file_size << ' ' << slices_.size() << '\n';
    uint64_t offset = 0;
    uint32_t next = 0;
    for (const auto& [index, slice] : slices_) {
        if (index != next++ || slice.size > entry.total_file_size - offset)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        // 已完成的卷可能在等待其他卷挂载期间被移走，发布前再检查所有产物。
        if (!HasSize(FramePath(index), slice.size)) return ErrorCode::IO_ERROR;
        manifest << index << ' ' << slice.volume_id << ' ' << offset << ' ' << slice.size
                 << ' ' << SliceName(index) << '\n';
        offset += slice.size;
    }
    if (offset != entry.total_file_size) return ErrorCode::INVALID_VOLUME_FORMAT;
    manifest.close();
    return manifest ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
}

ErrorCode PreparedFile::Open(const std::string& path) try {
    if (path.empty() || path.find('\0') != std::string::npos) return ErrorCode::INVALID_PATH;
    struct stat st{};
    if (::lstat(path.c_str(), &st) != 0)
        return errno == ENOENT ? ErrorCode::FILE_NOT_FOUND : ErrorCode::IO_ERROR;
    PreparedFile file;
    file.path_ = path;
    file.root_ = Stamp(st);
    const auto name = std::filesystem::path(path).filename().string();
    if (S_ISREG(st.st_mode)) {
        const auto split = name.find("_i");
        if (st.st_size <= 0 || split == std::string::npos || split <= 1 || name.size() <= split + 6)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        const auto mid = name.data() + split;
        const auto end = name.data() + name.size() - 4;
        const auto volume = std::from_chars(name.data() + 1, mid, file.volume_id_);
        const auto inode = std::from_chars(mid + 2, end, file.inode_id_);
        if (volume.ec != std::errc{} || inode.ec != std::errc{} || !file.volume_id_ || !file.inode_id_ ||
            name != FileIdName(file.volume_id_, file.inode_id_) + ".raw")
            return ErrorCode::INVALID_VOLUME_FORMAT;
        file.single_file_ = true;
        file.total_file_size_ = static_cast<uint64_t>(st.st_size);
        file.slices_.push_back({file.volume_id_, 0, file.total_file_size_});
        *this = std::move(file);
        return ErrorCode::SUCCESS;
    }
    if (!S_ISDIR(st.st_mode)) return ErrorCode::INVALID_PATH;
    if (::lstat((path + "/manifest").c_str(), &st) != 0)
        return errno == ENOENT ? ErrorCode::FILE_NOT_FOUND : ErrorCode::IO_ERROR;
    if (!S_ISREG(st.st_mode)) return ErrorCode::INVALID_VOLUME_FORMAT;
    file.manifest_ = Stamp(st);
    std::ifstream manifest(path + "/manifest", std::ios::binary);
    if (!manifest) return ErrorCode::FILE_NOT_FOUND;
    manifest.imbue(std::locale::classic());
    std::string magic;
    unsigned version;
    uint32_t count;
    if (!(manifest >> magic >> version >> file.task_id_ >> file.volume_id_ >> file.inode_id_
                   >> file.total_file_size_ >> count) ||
        magic != kMagic || version != kVersion || !file.task_id_ || !file.volume_id_ || !file.inode_id_ ||
        count == 1 || name != FileIdName(file.volume_id_, file.inode_id_))
        return ErrorCode::INVALID_VOLUME_FORMAT;

    uint64_t offset = 0;
    for (uint32_t i = 0; i < count; ++i) {
        PreparedSlice slice{};
        std::string name;
        uint32_t index;
        if (!(manifest >> index >> slice.volume_id >> slice.offset >> slice.size >> name) ||
            index != i || !slice.volume_id || name != SliceName(i) || slice.offset != offset ||
            !slice.size || slice.size > file.total_file_size_ - offset)
            return ErrorCode::INVALID_VOLUME_FORMAT;
        if (::lstat((path + "/" + name).c_str(), &st) != 0 || !S_ISREG(st.st_mode) ||
            st.st_size < 0 || static_cast<uint64_t>(st.st_size) != slice.size) return ErrorCode::IO_ERROR;
        file.frames_.emplace_back(st);
        file.slices_.push_back(slice);
        offset += slice.size;
    }
    manifest >> std::ws;
    if (manifest.bad() || !manifest.eof() || offset != file.total_file_size_ ||
        (count && file.slices_.back().volume_id != file.volume_id_))
        return ErrorCode::INVALID_VOLUME_FORMAT;
    *this = std::move(file);
    return ErrorCode::SUCCESS;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode PreparedFile::Remove() try {
    if (path_.empty()) return ErrorCode::SUCCESS;
    struct stat st{};
    if (::lstat(path_.c_str(), &st) != 0) {
        if (errno != ENOENT) return ErrorCode::IO_ERROR;
    } else if (!root_.Matches(st)) {
        return ErrorCode::INVALID_PATH;
    } else if (single_file_) {
        if (!S_ISREG(st.st_mode)) return ErrorCode::INVALID_PATH;
        if (::unlink(path_.c_str()) != 0 && errno != ENOENT) return ErrorCode::IO_ERROR;
    } else {
        if (!S_ISDIR(st.st_mode)) return ErrorCode::INVALID_PATH;
        const int fd = ::open(path_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
        if (fd < 0) return ErrorCode::IO_ERROR;
        auto close = [](DIR* dir) { ::closedir(dir); };
        std::unique_ptr<DIR, decltype(close)> dir(::fdopendir(fd), close);
        if (!dir) {
            ::close(fd);
            return ErrorCode::IO_ERROR;
        }
        if (::fstat(fd, &st) != 0 || !root_.Matches(st)) return ErrorCode::INVALID_PATH;
        // 先完整检查目录再逐项删除。只允许清单和原有分片，不跟随链接或递归删除其他内容。
        for (;;) {
            errno = 0;
            const auto* item = ::readdir(dir.get());
            if (!item) {
                if (errno) return ErrorCode::IO_ERROR;
                break;
            }
            const std::string name(item->d_name);
            if (name == "." || name == "..") continue;
            const Stamp* expected = &manifest_;
            if (name != "manifest") {
                if (name.size() < 11) return ErrorCode::INVALID_PATH;
                uint32_t index{};
                const auto end = name.data() + name.size() - 4;
                const auto parsed = std::from_chars(name.data() + 6, end, index);
                if (parsed.ec != std::errc{} || parsed.ptr != end || index >= frames_.size() ||
                    name != SliceName(index)) return ErrorCode::INVALID_PATH;
                expected = &frames_[index];
            }
            if (::fstatat(fd, name.c_str(), &st, AT_SYMLINK_NOFOLLOW) != 0) return ErrorCode::IO_ERROR;
            if (!S_ISREG(st.st_mode) || !expected->Matches(st)) return ErrorCode::INVALID_PATH;
        }
        // 删除中断时保留索引，重试允许已清理的项目不存在。清单最后删除。
        for (size_t i = 0; i < frames_.size(); ++i)
            if (::unlinkat(fd, SliceName(i).c_str(), 0) != 0 && errno != ENOENT) return ErrorCode::IO_ERROR;
        if (::unlinkat(fd, "manifest", 0) != 0 && errno != ENOENT) return ErrorCode::IO_ERROR;
        if (::lstat(path_.c_str(), &st) != 0 || !root_.Matches(st)) return ErrorCode::INVALID_PATH;
        if (::rmdir(path_.c_str()) != 0 && errno != ENOENT) return ErrorCode::IO_ERROR;
    }
    *this = PreparedFile{};
    return ErrorCode::SUCCESS;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

ErrorCode PreparedFile::ReadRange(uint64_t offset, uint64_t size, std::string& data) const try {
    if (path_.empty() || (total_file_size_ && slices_.empty())) return ErrorCode::INVALID_PARAMETER;
    if (!size || offset >= total_file_size_) {
        data.clear();
        return ErrorCode::SUCCESS;
    }
    size = std::min(size, total_file_size_ - offset);
    if (size > data.max_size()) return ErrorCode::OUT_OF_MEMORY;
    std::string result(static_cast<size_t>(size), '\0');
    auto slice = std::upper_bound(slices_.begin(), slices_.end(), offset,
        [](uint64_t pos, const PreparedSlice& item) { return pos < item.offset; });
    --slice; // 已校验的索引从 0 连续覆盖整个非空文件。
    for (uint64_t done = 0; done < size; ++slice) {
        const uint64_t within = offset + done - slice->offset;
        const uint64_t n = std::min(size - done, slice->size - within);
        const auto path = single_file_ ? path_ : path_ + "/" + SliceName(static_cast<uint32_t>(slice - slices_.begin()));
        std::unique_ptr<std::FILE, decltype(&std::fclose)> file(std::fopen(path.c_str(), "rb"), std::fclose);
        if (!file) return ErrorCode::IO_ERROR;
        const auto ret = ReadExactAt(fileno(file.get()), within,
                                     reinterpret_cast<uint8_t*>(result.data()) + done, n);
        if (ret != ErrorCode::SUCCESS) return ret;
        done += n;
    }
    data.swap(result);
    return ErrorCode::SUCCESS;
} catch (const std::bad_alloc&) {
    return ErrorCode::OUT_OF_MEMORY;
}

} // namespace volumemanager
