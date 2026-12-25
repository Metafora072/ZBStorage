#include "staging_sync.h"
#include "async_file_io.h"
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace volumemanager {
namespace {
constexpr uint64_t batchBytes = 256ULL << 20;
constexpr uint64_t maxBytes = 1ULL << 30;
constexpr size_t batchFiles = 64;
constexpr size_t maxFiles = 128;
constexpr auto delay = std::chrono::seconds(2);
}

StagingSync::~StagingSync() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    wake_.notify_one();
    if (worker_.joinable()) worker_.join();
}

ErrorCode StagingSync::Write(const std::string& path, const uint8_t* data, size_t size,
                             bool& created, StagingRef& file) {
    created = false;
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
    if (fd < 0) return ErrorCode::IO_ERROR;
    created = true;
    struct stat st{};
    if (WriteExactAt(fd, 0, data, size) != ErrorCode::SUCCESS || ::fstat(fd, &st)) {
        ::close(fd);
        return ErrorCode::IO_ERROR;
    }
    try {
        // 沿用写入时的描述符，避免重新打开路径漏报回写错误或误同步同名文件。
        Job job{fd, size, {}, {}};
        auto result = std::make_shared<StagingFile>(
            StagingFile{st.st_dev, st.st_ino, size, job.done.get_future().share()});
        std::unique_lock<std::mutex> lock(mutex_);
        if (!worker_.joinable()) worker_ = std::thread(&StagingSync::Run, this);
        // 单个超限文件可独占队列。等待期间不持有管理器状态锁。
        while (!jobs_.empty() && (jobs_.size() >= maxFiles || bytes_ >= maxBytes || size > maxBytes - bytes_)) {
            flush_ = true;
            wake_.notify_one();
            space_.wait(lock);
        }
        job.queued = std::chrono::steady_clock::now();
        jobs_.push_back(std::move(job));
        bytes_ += size;
        file = std::move(result);
        if (jobs_.size() == 1 || jobs_.size() >= batchFiles || bytes_ >= batchBytes)
            wake_.notify_one();
        return ErrorCode::SUCCESS;
    } catch (const std::bad_alloc&) {
        ::close(fd);
        return ErrorCode::OUT_OF_MEMORY;
    } catch (...) {
        ::close(fd);
        return ErrorCode::IO_ERROR;
    }
}

void StagingSync::Flush() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!jobs_.empty()) {
        flush_ = true;
        wake_.notify_one();
    }
}

void StagingSync::Run() {
    std::unique_lock<std::mutex> lock(mutex_);
    for (;;) {
        wake_.wait(lock, [this] { return stopping_ || !jobs_.empty(); });
        if (jobs_.empty()) return;
        // 上一批写回期间到达的任务，等待时间从入队开始计算。
        wake_.wait_until(lock, jobs_.front().queued + delay, [this] {
            return stopping_ || flush_ || jobs_.size() >= batchFiles || bytes_ >= batchBytes;
        });
        flush_ = false;
        for (size_t n = jobs_.size(); n; --n) {
            Job job = std::move(jobs_.front());
            jobs_.pop_front();
            bytes_ -= job.bytes;
            space_.notify_all();
            lock.unlock();
            int ret;
            do { ret = ::fsync(job.fd); } while (ret != 0 && errno == EINTR);
            const int closed = ::close(job.fd);
            job.done.set_value(!ret && !closed ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR);
            lock.lock();
        }
    }
}

} // namespace volumemanager
