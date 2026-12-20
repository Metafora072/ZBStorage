// cmake --build build --target cd_manager_sim_test && build/cd_manager_sim_test
#include "cd_manager_sim/cd_manager.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {
using namespace cd_manager_sim;
using namespace std::chrono_literals;
namespace fs = std::filesystem;
#define CHECK(expr) do { if (!(expr)) throw std::runtime_error( \
    "line " + std::to_string(__LINE__) + " " #expr); } while (false)

fs::path NewRoot() {
    auto pattern = (fs::temp_directory_path() / "cd-manager-XXXXXX").string();
    CHECK(::mkdtemp(pattern.data()));
    return pattern;
}

CDManagerConfig Config(const fs::path& root) {
    CDManagerConfig cfg;
    cfg.workspace_root = root.string();
    cfg.num_drives = cfg.num_arms = 1;
    cfg.rack_rows = cfg.rack_cols = cfg.rack_depth = 1;
    cfg.time_drive_load_seconds = cfg.time_drive_eject_seconds = cfg.time_grasp_seconds = 0;
    cfg.time_read_fixed_seconds = 0;
    cfg.time_burn_fixed_seconds = 0.05;
    cfg.burn_image_size = 4;
    return cfg;
}

constexpr uint8_t data[] = {1, 2, 3, 4};

BurnRequest Request(uint64_t id, BurnSource source = [](const BurnSink& sink) {
    return sink(data, sizeof(data));
}) {
    return {id, std::to_string(id), {}, {}, sizeof(data), std::move(source)};
}

struct Fixture {
    fs::path root = NewRoot();
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<BurnCompleteEvent> events;
    std::vector<ReadCompleteEvent> reads;
    CDManager manager;

    explicit Fixture(int drives = 1, double delay = 0,
                     ReadReadyCallback ready = [](uint64_t) { return true; },
                     ReadDataCallback consume = [](uint64_t, const uint8_t*, size_t) { return true; })
        : manager([&] {
            auto cfg = Config(root);
            cfg.num_drives = drives;
            cfg.time_read_fixed_seconds = delay;
            return cfg;
        }()) {
        manager.SetReadReadyCallback(std::move(ready));
        manager.SetReadDataCallback(std::move(consume));
        manager.SetReadCompleteCallback([this](const auto& event) {
            (void)manager.BusyDriveCount(); // 完成回调允许重入
            std::lock_guard<std::mutex> lock(mutex);
            reads.push_back(event);
            changed.notify_all();
        });
        manager.SetBurnCompleteCallback([this](const auto& event) {
            // 完成回调应允许重新进入库存查询。
            (void)manager.UsedDiscCount();
            std::lock_guard<std::mutex> lock(mutex);
            events.push_back(event);
            changed.notify_all();
        });
        manager.Start();
    }

    ~Fixture() {
        manager.Stop();
        std::error_code ec;
        fs::remove_all(root, ec);
    }

    void Wait(size_t burns, size_t read_count = 0) {
        std::unique_lock<std::mutex> lock(mutex);
        CHECK(changed.wait_for(lock, 5s, [&] { return events.size() >= burns && reads.size() >= read_count; }));
        CHECK(events.size() == burns);
    }
};

void SlowWrite(int drives) {
    std::promise<void> started, resume;
    auto gate = resume.get_future().share();
    std::atomic<bool> second_started{false};
    Fixture f(drives);
    auto slow = Request(1, [&](const BurnSink& sink) {
        if (!sink(data, 2)) return false;
        started.set_value();
        return gate.wait_for(5s) == std::future_status::ready && sink(data + 2, 2);
    });
    CHECK(f.manager.SubmitBurnTask(slow));
    CHECK(started.get_future().wait_for(3s) == std::future_status::ready);
    CHECK(!f.manager.SubmitBurnTask(slow));
    slow.task_id = 9;
    CHECK(!f.manager.SubmitBurnTask(slow));  // 同一盘号不能并发写入
    CHECK(f.manager.SubmitBurnTask(Request(2, [&](const auto& sink) {
        second_started = true;
        return sink(data, sizeof(data));
    })));
    std::ofstream(f.root / "disc_3.vdisc") << "data";
    CHECK(f.manager.SubmitReadTask({3, "3", 1, 2}));
    // 单光驱时第二个刻录流排队，读取池仍能完成传输。双光驱时第二个刻录流可先完成。
    f.Wait(drives == 1 ? 0 : 1, 1);
    CHECK(f.manager.BusyDriveCount() <= static_cast<size_t>(drives));
    CHECK(f.manager.HasActiveTask(1) && !fs::exists(f.root / "disc_1.vdisc"));
    CHECK(second_started == (drives > 1));
    CHECK(fs::exists(f.root / "disc_2.vdisc") == (drives > 1));
    resume.set_value();
    f.Wait(2, 1);
    f.manager.Stop();
    CHECK(f.reads.size() == 1 && f.reads.front().status == ReadStatus::Success);
    CHECK(f.reads.front().bytes_delivered == 2);
    CHECK(f.events[0].stream_written && f.events[1].stream_written);
    CHECK(f.events[0].task_id == (drives == 1 ? 1u : 2u));
    CHECK(f.events[1].task_id == (drives == 1 ? 2u : 1u));
    CHECK(f.manager.UsedDiscCount() == 2 && f.manager.ActiveTaskCount() == 0);
    std::ifstream in(f.root / "disc_1.vdisc", std::ios::binary);
    const std::vector<uint8_t> actual((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    CHECK(actual == std::vector<uint8_t>(std::begin(data), std::end(data)));
}

void SaturatePools(size_t drives) {
    std::mutex mutex;
    std::condition_variable changed;
    std::set<std::thread::id> readers, writers;
    std::promise<void> resume;
    auto gate = resume.get_future().share();
    auto enter = [&](auto& workers) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            workers.insert(std::this_thread::get_id());
            changed.notify_all();
        }
        return gate.wait_for(5s) == std::future_status::ready;
    };
    Fixture f(drives, 0, [&](uint64_t) { return enter(readers); });
    std::ofstream(f.root / "disc_91.vdisc") << "data";
    for (size_t i = 0; i <= drives; ++i) {
        CHECK(f.manager.SubmitReadTask({100 + i, "91", 0, 4}));
        CHECK(f.manager.SubmitBurnTask(Request(i + 1, [&](const BurnSink& sink) {
            return enter(writers) && sink(data, sizeof(data));
        })));
    }
    {
        std::unique_lock<std::mutex> lock(mutex);
        CHECK(changed.wait_for(lock, 3s, [&] {
            return readers.size() >= drives && writers.size() >= drives;
        }));
        // 读写各有一个额外任务排队，所有工作线程均停在回调内。
        CHECK(!changed.wait_for(lock, 50ms, [&] {
            return readers.size() > drives || writers.size() > drives;
        }));
        for (auto id : readers) CHECK(!writers.count(id));
    }
    CHECK(f.manager.BusyDriveCount() <= drives);
    resume.set_value();
    f.Wait(drives + 1, drives + 1);
    f.manager.Stop();
    CHECK(readers.size() == drives && writers.size() == drives);
    CHECK(f.reads.size() == drives + 1);
    for (const auto& event : f.reads)
        CHECK(event.status == ReadStatus::Success && event.bytes_delivered == 4);
    for (const auto& event : f.events) CHECK(event.stream_written);
}

void ReadRanges() {
    const std::string payload((1U << 20) + 7, 'v');
    std::string received;
    std::vector<uint64_t> ready;
    Fixture f(1, 0, [&](uint64_t id) {
        ready.push_back(id);
        if (id == 6) throw std::runtime_error("ready");
        return id != 5;
    }, [&](uint64_t id, const uint8_t* bytes, size_t n) {
        if (id == 7) return n == (1U << 20);
        if (id == 8) throw std::runtime_error("consume");
        received.append(reinterpret_cast<const char*>(bytes), n);
        return true;
    });
    std::ofstream(f.root / "disc_1.vdisc") << "abc" << payload << "tail";
    CHECK(!f.manager.SubmitReadTask({9, "1", 0, 0}));
    CHECK(!f.manager.SubmitReadTask({9, "1", UINT64_MAX, 1}));
    CHECK(!f.manager.SubmitReadTask({9, "../bad", 0, 1}));
    CHECK(f.manager.SubmitReadTask({1, "1", 3, payload.size()}));
    CHECK(f.manager.SubmitReadTask({2, "1", 8, payload.size()}));
    CHECK(f.manager.SubmitReadTask({3, "missing", 0, 1}));
    for (uint64_t id : {5, 6, 7, 8})
        CHECK(f.manager.SubmitReadTask({id, "1", 3, payload.size()}));
    f.Wait(0, 7);
    f.manager.Stop();
    CHECK(received == payload);
    CHECK(ready == std::vector<uint64_t>({1, 2, 3, 5, 6, 7, 8}));
    std::sort(f.reads.begin(), f.reads.end(), [](auto& a, auto& b) { return a.task_id < b.task_id; });
    CHECK(f.reads.size() == ready.size());
    for (size_t i = 0; i < ready.size(); ++i) {
        const auto& event = f.reads[i];
        CHECK(event.task_id == ready[i]);
        CHECK(event.status == (i == 0 ? ReadStatus::Success :
                               i <= 2 ? ReadStatus::MediaError : ReadStatus::SinkRejected));
        CHECK(event.bytes_delivered == (i == 0 ? payload.size() : ready[i] == 7 ? 1U << 20 : 0));
    }
}

void ReadPoolAndStop() {
    std::promise<void> blocked;
    std::atomic<int> ready{0};
    std::atomic<bool> left{false};
    // 首个读流传完后等待预测到期。第二个占住唯一读取线程，第三个在队列中。
    Fixture f(1, 30, [&](uint64_t id) {
        ++ready;
        if (id == 2) {
            blocked.set_value();
            const auto end = std::chrono::steady_clock::now() + 3s;
            while (std::chrono::steady_clock::now() < end) {
                std::unique_lock<std::mutex> lock(f.mutex);
                if (f.changed.wait_for(lock, 20ms, [&] { return !f.reads.empty(); })) break;
            }
            left = true;
        }
        return true;
    });
    std::ofstream(f.root / "disc_1.vdisc") << "a";
    for (uint64_t id : {1, 2, 3}) CHECK(f.manager.SubmitReadTask({id, "1", 0, 1}));
    CHECK(blocked.get_future().wait_for(3s) == std::future_status::ready);
    CHECK(!f.manager.SubmitReadTask({1, "1", 0, 1}));
    CHECK(ready == 2);
    {
        std::lock_guard<std::mutex> lock(f.mutex);
        CHECK(f.reads.empty());
    }
    f.manager.Stop();
    CHECK(left && ready == 2 && f.reads.size() == 3 && f.manager.ActiveTaskCount() == 0);
    std::vector<bool> seen(4);
    for (const auto& event : f.reads) {
        CHECK(event.task_id >= 1 && event.task_id <= 3 && !seen[event.task_id]);
        seen[event.task_id] = true;
        CHECK(event.status == ReadStatus::Cancelled);
        CHECK(event.bytes_delivered == (event.task_id == 1 ? 1u : 0u));
    }
    CHECK(!f.manager.SubmitReadTask({4, "1", 0, 1}));
}

void Deadlines() {
    std::promise<void> paused, resume;
    auto gate = resume.get_future().share();
    Fixture f(1, 0.15, [](uint64_t) { return true; },
              [&](uint64_t id, const uint8_t*, size_t) {
                  if (id != 1) return true;
                  paused.set_value();
                  return gate.wait_for(4s) == std::future_status::ready;
              });
    std::ofstream(f.root / "disc_1.vdisc") << "a";
    CHECK(f.manager.SubmitReadTask({1, "1", 0, 1}));
    CHECK(paused.get_future().wait_for(2s) == std::future_status::ready);
    std::this_thread::sleep_for(220ms);
    CHECK(f.manager.SubmitBurnTask(Request(2)));
    f.Wait(1);
    {
        std::lock_guard<std::mutex> lock(f.mutex);
        CHECK(f.reads.empty());
    }
    resume.set_value();
    f.Wait(1, 1);
    const auto start = std::chrono::steady_clock::now();
    CHECK(f.manager.SubmitReadTask({3, "1", 0, 1}));
    f.Wait(1, 2);
    CHECK(std::chrono::steady_clock::now() - start >= 145ms);
    f.manager.Stop();
    CHECK(f.reads.size() == 2);
    CHECK(f.reads[0].task_id == 1 && f.reads[1].task_id == 3);
    for (const auto& event : f.reads) CHECK(event.status == ReadStatus::Success);
}

void Failures() {
    Fixture f;
    CHECK(!f.manager.SubmitBurnTask(Request(1, {})));
    auto invalid = Request(2);
    invalid.image_path = (f.root / "../another.vdisc").string();
    CHECK(!f.manager.SubmitBurnTask(invalid));
    CHECK(f.manager.SubmitBurnTask(Request(10, [](const auto& sink) { return sink(data, 2); })));
    CHECK(f.manager.SubmitBurnTask(Request(11, [](const auto& sink) {
        sink(data, 4);
        sink(data, 1);  // 即使上游忽略超长拒写，也必须报错
        return true;
    })));
    std::ofstream(f.root / "disc_12.vdisc") << "existing";
    CHECK(f.manager.SubmitBurnTask(Request(12, [](const auto& sink) {
        sink(data, 4);
        return false;
    })));
    CHECK(f.manager.SubmitBurnTask(Request(13, [](const auto&) -> bool { throw std::runtime_error("source"); })));
    fs::create_directory(f.root / "disc_14.vdisc"); // 原子发布失败
    CHECK(f.manager.SubmitBurnTask(Request(14)));
    f.Wait(5);
    f.manager.Stop();
    CHECK(f.manager.UsedDiscCount() == 0 && f.events.size() == 5);
    std::vector<bool> seen(5);
    for (const auto& event : f.events) {
        CHECK(!event.stream_written && event.task_id >= 10 && event.task_id <= 14);
        CHECK(!seen[event.task_id - 10]);
        seen[event.task_id - 10] = true;
    }
    CHECK(fs::is_directory(f.root / "disc_14.vdisc"));
    std::string preserved;
    std::ifstream(f.root / "disc_12.vdisc") >> preserved;
    CHECK(preserved == "existing");
    CHECK(std::distance(fs::directory_iterator(f.root), fs::directory_iterator{}) == 2);
}

void StopDuringWrite() {
    std::promise<void> started;
    std::atomic<bool> exited{false};
    Fixture f;
    CHECK(f.manager.SubmitBurnTask(Request(21, [&](const auto& sink) {
        if (!sink(data, 1)) return false;
        started.set_value();
        const auto timeout = std::chrono::steady_clock::now() + 3s;
        while (std::chrono::steady_clock::now() < timeout && sink(data, 0)) std::this_thread::sleep_for(1ms);
        exited.store(true);
        return false;
    })));
    CHECK(started.get_future().wait_for(3s) == std::future_status::ready);
    f.manager.Stop();
    CHECK(exited.load() && f.events.empty() && fs::is_empty(f.root));
    CHECK(!f.manager.SubmitBurnTask(Request(21)));
    f.manager.Start();
    auto retry = Request(21);
    retry.image_size_bytes = 0;  // 预测与校验均回退至配置的 4 字节
    CHECK(f.manager.SubmitBurnTask(retry));
    f.Wait(1);
    f.manager.Stop();
    CHECK(f.events.size() == 1 && f.events.front().stream_written && f.manager.UsedDiscCount() == 1);
}
}  // namespace

int main() try {
    SlowWrite(1);
    SlowWrite(2);
    SaturatePools(1);
    SaturatePools(2);
    ReadRanges();
    ReadPoolAndStop();
    Deadlines();
    Failures();
    StopDuringWrite();
    std::cout << "CD simulator passed (slow stream, scheduling, failures, stop/restart)\n";
    return 0;
} catch (const std::exception& ex) {
    std::cerr << ex.what() << '\n';
    return 1;
}
