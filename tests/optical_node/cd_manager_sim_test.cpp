// cmake --build build --target cd_manager_sim_test && build/cd_manager_sim_test
#include "cd_manager_sim/cd_manager.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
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
    size_t reads = 0;
    CDManager manager{Config(root)};

    Fixture() {
        manager.SetReadCompleteCallback([this](const auto&) {
            std::lock_guard<std::mutex> lock(mutex);
            ++reads;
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
        CHECK(changed.wait_for(lock, 5s, [&] { return events.size() >= burns && reads >= read_count; }));
        CHECK(events.size() == burns);
    }
};

void SlowWrite() {
    std::promise<void> started, resume;
    auto gate = resume.get_future().share();
    Fixture f;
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
    // 只有一台模拟光驱。首个文件的慢写不能阻塞第二个任务和读请求。
    CHECK(f.manager.SubmitBurnTask(Request(2)));
    f.Wait(1);
    CHECK(f.manager.UsedDiscCount() == 1 && f.manager.HasActiveTask(1));
    CHECK(!fs::exists(f.root / "disc_1.vdisc"));
    CHECK(fs::file_size(f.root / "disc_2.vdisc") == 4);
    CHECK(f.manager.SubmitReadTask({3, "3", "1", "4", 1}));
    f.Wait(1, 1);
    resume.set_value();
    f.Wait(2, 1);
    f.manager.Stop();
    CHECK(f.events[0].task_id == 2 && f.events[0].stream_written);
    CHECK(f.events[1].task_id == 1 && f.events[1].stream_written);
    CHECK(f.manager.UsedDiscCount() == 2 && f.manager.ActiveTaskCount() == 0);
    std::ifstream in(f.root / "disc_1.vdisc", std::ios::binary);
    const std::vector<uint8_t> actual((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
    CHECK(actual == std::vector<uint8_t>(std::begin(data), std::end(data)));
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
    SlowWrite();
    Failures();
    StopDuringWrite();
    std::cout << "CD simulator passed (slow stream, scheduling, failures, stop/restart)\n";
    return 0;
} catch (const std::exception& ex) {
    std::cerr << ex.what() << '\n';
    return 1;
}
