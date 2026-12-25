#include "async_file_io.h"

#include <cerrno>
#include <atomic>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstring>
#include <new>
#include <algorithm>

namespace volumemanager {

// 复用 utils.cpp 里的目录创建逻辑，避免把临时目录创建逻辑重复写一遍。
ErrorCode CreateDirectories(const std::string& path);

ErrorCode ReadExactAt(int fd, uint64_t offset, uint8_t* buffer, uint64_t size) {
    uint64_t total = 0;
    while (total < size) {
        ssize_t ret = pread(fd, buffer + total, static_cast<size_t>(size - total),
                            static_cast<off_t>(offset + total));
        if (ret < 0) {
            if (errno == EINTR) {
                continue;
            }
            return ErrorCode::IO_ERROR;
        }
        if (ret == 0) {
            return ErrorCode::IO_ERROR;
        }
        total += static_cast<uint64_t>(ret);
    }
    return ErrorCode::SUCCESS;
}

namespace {

bool EnsureParentDirectory(const std::string& path) {
    size_t pos = path.find_last_of("/\\");
    if (pos == std::string::npos) {
        return true;
    }

    std::string parent = path.substr(0, pos);
    if (parent.empty()) {
        return true;
    }

    return CreateDirectories(parent) == ErrorCode::SUCCESS;
}

} // namespace

ErrorCode WriteExactAt(int fd, uint64_t offset, const uint8_t* buffer, uint64_t size) {
    uint64_t total = 0;
    while (total < size) {
        ssize_t ret = pwrite(fd, buffer + total, static_cast<size_t>(size - total),
                             static_cast<off_t>(offset + total));
        if (ret < 0) {
            if (errno == EINTR) {
                continue;
            }
            return ErrorCode::IO_ERROR;
        }
        if (ret == 0) return ErrorCode::IO_ERROR;
        total += static_cast<uint64_t>(ret);
    }
    return ErrorCode::SUCCESS;
}

namespace {
ErrorCode CopyBytes(int src_fd, int dst_fd, uint64_t dst_offset, uint64_t size) {
    // 小文件只申请实际长度，大文件按 1 MiB 流式拷贝。
    constexpr uint64_t kCopyBlockSize = 1024 * 1024;
    std::vector<uint8_t> buffer;
    try {
        buffer.resize(static_cast<size_t>(std::min(size, kCopyBlockSize)));
    } catch (const std::bad_alloc&) {
        return ErrorCode::OUT_OF_MEMORY;
    }

    ErrorCode ret = ErrorCode::SUCCESS;
    uint64_t done = 0;
    while (done < size) {
        const uint64_t chunk = std::min<uint64_t>(kCopyBlockSize, size - done);
        ret = ReadExactAt(src_fd, done, buffer.data(), chunk);
        if (ret != ErrorCode::SUCCESS) {
            break;
        }
        ret = WriteExactAt(dst_fd, dst_offset + done, buffer.data(), chunk);
        if (ret != ErrorCode::SUCCESS) {
            break;
        }
        done += chunk;
    }

    return ret;
}

} // namespace

ErrorCode AsyncReadAll(const std::string& path, std::vector<uint8_t>& content,
                       std::optional<uint64_t> expected_size) {
    int fd = open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        return ErrorCode::FILE_NOT_FOUND;
    }

    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_size < 0 ||
        (expected_size && static_cast<uint64_t>(st.st_size) != *expected_size)) {
        close(fd);
        return ErrorCode::IO_ERROR;
    }

    uint64_t size = static_cast<uint64_t>(st.st_size);
    content.clear();
    if (size == 0) {
        close(fd);
        return ErrorCode::SUCCESS;
    }

    try {
        content.resize(static_cast<size_t>(size));
    } catch (const std::bad_alloc&) {
        close(fd);
        return ErrorCode::OUT_OF_MEMORY;
    }

    ErrorCode ret = ReadExactAt(fd, 0, content.data(), size);
    close(fd);
    return ret;
}

ErrorCode AsyncReadAt(const std::string& path,
                      uint64_t offset,
                      uint64_t size,
                      std::vector<uint8_t>& content) {
    int fd = open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        return ErrorCode::FILE_NOT_FOUND;
    }

    content.clear();
    if (size == 0) {
        close(fd);
        return ErrorCode::SUCCESS;
    }

    try {
        content.resize(static_cast<size_t>(size));
    } catch (const std::bad_alloc&) {
        close(fd);
        return ErrorCode::OUT_OF_MEMORY;
    }

    ErrorCode ret = ReadExactAt(fd, offset, content.data(), size);
    close(fd);
    return ret;
}

ErrorCode AsyncWriteAll(const std::string& path, const std::vector<uint8_t>& content) {
    if (!EnsureParentDirectory(path)) {
        return ErrorCode::IO_ERROR;
    }

    int fd = open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        return ErrorCode::IO_ERROR;
    }

    ErrorCode ret = ErrorCode::SUCCESS;
    if (!content.empty()) {
        ret = WriteExactAt(fd, 0, content.data(), static_cast<uint64_t>(content.size()));
    }

    close(fd);
    return ret;
}

ErrorCode WriteNewFile(const std::string& path, const std::vector<uint8_t>& data, bool& created,
                       ErrorCode collision_error) {
    return WriteNewFile(path, data.data(), data.size(), created, collision_error);
}

ErrorCode WriteNewFile(const std::string& path, const uint8_t* data, size_t size, bool& created,
                       ErrorCode collision_error) {
    created = false;
    const int fd = open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (fd < 0) return errno == EEXIST ? collision_error : ErrorCode::IO_ERROR;
    created = true;
    ErrorCode ret = WriteExactAt(fd, 0, data, size);
    if (close(fd) != 0) ret = ErrorCode::IO_ERROR;
    return ret;
}

ErrorCode CreateVolumeFile(const std::string& path, const std::vector<uint8_t>& header) {
    bool created;
    const ErrorCode ret = WriteNewFile(path, header, created, ErrorCode::INVALID_VOLUME_ID);
    if (ret != ErrorCode::SUCCESS && created) AsyncDeleteFile(path);
    return ret;
}

ErrorCode WriteFileAtomically(const std::string& path,
                              const std::function<ErrorCode(std::FILE*)>& write_content) {
    if (!EnsureParentDirectory(path)) return ErrorCode::IO_ERROR;
    struct stat existing;
    const mode_t mode = stat(path.c_str(), &existing) == 0 ? existing.st_mode & 0777 : 0644;
    const std::string prefix = path.substr(0, path.rfind('/') + 1) +
        ".vm-read-" + std::to_string(getpid()) + "-";
    static std::atomic<uint64_t> sequence{0};
    std::string temp;
    int fd;
    do {
        temp = prefix + std::to_string(sequence.fetch_add(1, std::memory_order_relaxed));
        fd = open(temp.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, mode);
    } while (fd < 0 && errno == EEXIST);
    if (fd < 0) return ErrorCode::IO_ERROR;
    std::FILE* file = fdopen(fd, "wb");
    if (!file) {
        close(fd);
        unlink(temp.c_str());
        return ErrorCode::IO_ERROR;
    }

    ErrorCode ret;
    try {
        ret = write_content(file);
    } catch (...) {
        std::fclose(file);
        unlink(temp.c_str());
        throw;
    }
    if (std::fclose(file) != 0 && ret == ErrorCode::SUCCESS) ret = ErrorCode::IO_ERROR;
    if (ret == ErrorCode::SUCCESS && std::rename(temp.c_str(), path.c_str()) == 0) return ret;
    unlink(temp.c_str());
    return ret == ErrorCode::SUCCESS ? ErrorCode::IO_ERROR : ret;
}

ErrorCode AsyncWriteAt(const std::string& path,
                       uint64_t offset,
                       const std::vector<uint8_t>& content) {
    if (!EnsureParentDirectory(path)) {
        return ErrorCode::IO_ERROR;
    }

    int fd = open(path.c_str(), O_WRONLY | O_CREAT, 0644);
    if (fd < 0) {
        return ErrorCode::IO_ERROR;
    }

    ErrorCode ret = ErrorCode::SUCCESS;
    if (!content.empty()) {
        ret = WriteExactAt(fd, offset, content.data(), static_cast<uint64_t>(content.size()));
    }

    close(fd);
    return ret;
}

namespace {
// 路径入口在源文件校验成功后才创建非空目标。句柄入口不负责目标的生命周期。
ErrorCode CopyFileImpl(const std::string& src_path, int dst_fd, const std::string* dst_path,
                       uint64_t dst_offset, uint64_t size) {
    int src_fd = open(src_path.c_str(), O_RDONLY | O_CLOEXEC);
    if (src_fd < 0) {
        return ErrorCode::FILE_NOT_FOUND;
    }

    struct stat src_stat;
    if (fstat(src_fd, &src_stat) != 0 ||
        !S_ISREG(src_stat.st_mode) ||
        static_cast<uint64_t>(src_stat.st_size) != size) {
        close(src_fd);
        return ErrorCode::IO_ERROR;
    }

    if (!size) {
        close(src_fd);
        return ErrorCode::SUCCESS;
    }
    if (dst_path) {
        if (EnsureParentDirectory(*dst_path))
            dst_fd = open(dst_path->c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
        if (dst_fd < 0) {
            close(src_fd);
            return ErrorCode::IO_ERROR;
        }
    }
    ErrorCode ret = CopyBytes(src_fd, dst_fd, dst_offset, size);
    if (dst_path && close(dst_fd) != 0) ret = ErrorCode::IO_ERROR;
    close(src_fd);
    return ret;
}
} // namespace

ErrorCode CopyFileAt(const std::string& src_path, int dst_fd, uint64_t dst_offset, uint64_t size) {
    return CopyFileImpl(src_path, dst_fd, nullptr, dst_offset, size);
}

ErrorCode CopyFileAt(const std::string& src_path, const std::string& dst_path,
                     uint64_t dst_offset, uint64_t size) {
    return CopyFileImpl(src_path, -1, &dst_path, dst_offset, size);
}

ErrorCode SyncFile(const std::string& path) {
    int fd = open(path.c_str(), O_RDONLY);
    if (fd < 0) {
        return ErrorCode::IO_ERROR;
    }
    const ErrorCode ret = (fsync(fd) == 0) ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
    close(fd);
    return ret;
}

ErrorCode AsyncDeleteFile(const std::string& path) {
    if (unlink(path.c_str()) != 0) {
        if (errno == ENOENT) {
            return ErrorCode::SUCCESS;
        }
        return ErrorCode::IO_ERROR;
    }
    return ErrorCode::SUCCESS;
}

} // namespace volumemanager
