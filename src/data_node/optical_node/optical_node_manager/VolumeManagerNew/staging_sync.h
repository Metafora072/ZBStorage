#pragma once

#include "error_codes.h"
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <sys/types.h>
#include <thread>

namespace volumemanager {

// 一次独占创建对应一个结果。同段条目、跨卷硬链接始终共享该结果。
struct StagingFile {
    dev_t device{};
    ino_t inode{};
    uint64_t bytes{};
    std::shared_future<ErrorCode> synced;
};
using StagingRef = std::shared_ptr<const StagingFile>;

class StagingSync {
public:
    ~StagingSync();
    ErrorCode Write(const std::string& path, const uint8_t* data, size_t size,
                    bool& created, StagingRef& file);
    // 封卷时提前唤醒，不等待队列中与本卷无关的后续任务。
    void Flush();
private:
    struct Job {
        int fd;
        uint64_t bytes;
        std::promise<ErrorCode> done;
        std::chrono::steady_clock::time_point queued;
    };
    void Run();
    std::mutex mutex_;
    std::condition_variable wake_, space_;
    std::deque<Job> jobs_;
    uint64_t bytes_ = 0;
    bool flush_ = false;
    bool stopping_ = false;
    std::thread worker_;
};

} // namespace volumemanager
