// 独立入口，见 tests/optical_node/README.md。节点与读客户端通过回环 brpc 通信。
#include "fake_client.h"
#include "fake_services.h"
#include "client/optical/OpticalReadClient.h"
#include "data_node/optical_node/service/BrpcOpticalNodeService.h"
#include "data_node/optical_node/service/OpticalStorageServiceImpl.h"
#include "utils/sha256.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <spawn.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

void CheckRuntimeStateCodec();

namespace {
using namespace std::chrono_literals;
using namespace zb::optical_node;
using namespace zb::optical_node::test;
namespace client = zb::client::optical;
namespace fs = std::filesystem;
using Image = optical_node_manager::OpticalNodeManager::ArchivedImage;
using Status = zb::rpc::OpticalStatusCode;
constexpr uint64_t MiB = 1ULL << 20;
// 生产单卷 10 GiB，测试卷为其 1/100。1 GiB 除以 10，向下取整到字节。
constexpr uint64_t disc_bytes = 1024 * MiB;
constexpr uint64_t volume = disc_bytes / 10;
constexpr uint64_t frame = 64 * MiB / 100;
constexpr uint64_t budget = 256 * MiB / 100;
constexpr uint64_t large = 2 * volume + volume / 4 + 173;
constexpr uint64_t sliced = 2 * budget + 37;
constexpr uint64_t spanning = 15 * volume + volume / 2 + 73;
static_assert(volume == 107374182 && spanning > disc_bytes);

#define REQUIRE(expr) do { if (!(expr)) throw std::runtime_error( \
    "line " + std::to_string(__LINE__) + " " #expr); } while (false)

template<typename Predicate>
void Wait(const std::string& what, Predicate done, std::chrono::seconds timeout = 60s) {
    const auto limit = std::chrono::steady_clock::now() + timeout;
    while (!done()) {
        if (std::chrono::steady_clock::now() >= limit) throw std::runtime_error("timeout: " + what);
        std::this_thread::sleep_for(5ms);
    }
}

// 只拦截本次临时盘特定区间的一次系统调用，不改变节点、客户端或仿真器的接口。
struct MediaGate {
    struct stat disc{};
    off_t offset;
    bool short_read;
    std::atomic<unsigned> calls{0};
    std::atomic<bool> released{false};
    std::atomic<bool> timed_out{false};
    MediaGate(const fs::path& path, uint64_t start, bool fail)
        : offset(start + MiB), short_read(fail) {
        REQUIRE(::stat(path.c_str(), &disc) == 0);
    }
};
std::shared_ptr<MediaGate> media_gate;
extern "C" ssize_t __real_pread(int, void*, size_t, off_t);
extern "C" ssize_t __wrap_pread(int fd, void* data, size_t size, off_t offset) {
    const auto gate = std::atomic_load(&media_gate);
    struct stat st{};
    if (gate && gate->offset == offset && ::fstat(fd, &st) == 0 &&
        st.st_dev == gate->disc.st_dev && st.st_ino == gate->disc.st_ino) {
        ++gate->calls;
        if (gate->short_read) return 0;
        const auto deadline = std::chrono::steady_clock::now() + 30s;
        while (!gate->released) {
            if (std::chrono::steady_clock::now() >= deadline) {
                gate->timed_out = true;
                return 0;
            }
            std::this_thread::sleep_for(2ms);
        }
    }
    return __real_pread(fd, data, size, offset);
}

// 文件由多个对象组成，对象和压缩帧的边界故意错开。
void Generate(Corpus& corpus) {
    for (const auto& [inode, size] : std::map<uint64_t, uint64_t>{
             {11, 311111}, {12, 811111}, {13, 0}, {14, sliced}, {15, volume + 13 * MiB + 879},
             {16, large}, {17, 4 * volume / 5 + 7}, {18, spanning},
             {19, budget}, {20, budget + 1}, {21, 1}}) {
        corpus.Add(inode, size, MiB);
    }
}

// 进程内的节点与独立 server 共用同一份配置，覆盖正式配置解析路径。
OpticalNodeConfig Config(const fs::path& work, const std::string& scheduler) {
    const auto path = work / "optical.conf";
    std::ofstream out(path);
    out << "OPTICAL_NODE_ID=optical-full\n"
        << "OPTICAL_NODE_ADDRESS=127.0.0.1:0\n"
        << "OPTICAL_NODE_SCHEDULER_ADDRESS=" << scheduler << '\n'
        << "OPTICAL_NODE_HEARTBEAT_INTERVAL_MS=200\n"
        << "OPTICAL_ARCHIVE_ROOT=" << (work / "normal").string() << '\n'
        << "OPTICAL_DISC_CAPACITY_BYTES=" << disc_bytes << '\n'
        << "OPTICAL_VOLUME_SIZE_BYTES=" << volume << '\n'
        << "OPTICAL_LIBRARY_BURN_IMAGE_SIZE_BYTES=" << volume << '\n'
        << "OPTICAL_VOLUME_SLICE_BYTES=" << frame << '\n'
        << "OPTICAL_VOLUME_SLICE_THRESHOLD_BYTES=" << budget << '\n'
        << "OPTICAL_VOLUME_MAX_RAW_CACHE_BYTES=" << budget << '\n'
        << "OPTICAL_VOLUME_READ_INDEX_CACHE_BYTES=" << budget << '\n'
        << "OPTICAL_DISC_STANDARD_IMAGE_COUNT=10\n"
        << "OPTICAL_SPACE_CAPACITY_IN_IMAGES=100\n"
        << "OPTICAL_ARCHIVE_MAX_WRITE_IMAGES=13\n"
        // 固定时间和机械移动时间按卷缩至 1/100，带宽不变，传输耗时随实际字节数变化。
        << "OPTICAL_LIBRARY_BURN_FIXED_SECONDS=0.01\n"
        << "OPTICAL_LIBRARY_READ_FIXED_SECONDS=0.005\n"
        << "OPTICAL_LIBRARY_DRIVE_LOAD_SECONDS=0.12\n"
        << "OPTICAL_LIBRARY_DRIVE_EJECT_SECONDS=0.03\n"
        << "OPTICAL_LIBRARY_GRASP_SECONDS=0.02\n"
        << "OPTICAL_LIBRARY_ARM_SPEED_X=200\n"
        << "OPTICAL_LIBRARY_ARM_SPEED_Y=100\n"
        << "OPTICAL_LIBRARY_ARM_SPEED_Z=100\n";
    out.close();
    REQUIRE(out.good());
    std::string error;
    auto c = OpticalNodeConfig::LoadFromFile(path, &error);
    if (!error.empty()) throw std::runtime_error(error);
    REQUIRE(c.volume_size_bytes == volume && c.burn_image_size_bytes == volume &&
          c.disc_capacity_bytes == disc_bytes && c.standard_images_per_disc == 10 &&
          c.capacity_in_images == 100 && c.max_write_images == 13);
    REQUIRE(c.slice_bytes == frame && c.slice_threshold_bytes == budget &&
          c.max_raw_cache_bytes == budget && c.read_index_cache_bytes == budget);
    return c;
}

struct Node {
    const fs::path root;
    const uint64_t capacity;
    OpticalStorageServiceImpl service;
    BrpcOpticalNodeService api;
    std::unique_ptr<LocalServer> server;
    const std::string address;

    explicit Node(const OpticalNodeConfig& config)
        : root(config.archive_root), capacity(config.capacity_in_images * volume), service(config), api(&service),
          server(std::make_unique<LocalServer>(&api)), address(server->Address()) {
        REQUIRE(config.volume_size_bytes == volume && config.disc_capacity_bytes == disc_bytes);
        service.ConfigureReplication(config.node_id, config.node_id, false, true, "", "",
                                     config.replication_timeout_ms);
        if (!service.IsArchiveEngineReady()) throw std::runtime_error(service.GetArchiveStatusDetail());
    }

    ~Node() {
        if (std::uncaught_exceptions()) std::cerr << service.GetArchiveStatusDetail() << '\n';
        server.reset();
        service.Shutdown();
    }

    fs::path cache(const Image& image) const {
        return root / "image" / ("volume_" + std::to_string(image.volume_id) + ".vimg");
    }
    fs::path disc(const Image& image) const {
        return root / "disc_sim" / ("disc_" + image.location.disk_id + ".vdisc");
    }
    bool HasPartial() const {
        for (const auto& e : fs::directory_iterator(root / "image"))
            if (e.path().extension() == ".part") return true;
        return false;
    }

    void Submit(const Corpus& corpus, uint64_t batch, std::initializer_list<uint64_t> ids, bool end = true) {
        std::vector<zb::rpc::ArchiveFile> files;
        for (auto id : ids) {
            const auto& f = *corpus.Find(id);
            auto& item = files.emplace_back();
            item.set_inode_id(id);
            item.set_size(f.file_size);
            item.set_object_unit_size(f.object_unit_size);
            item.set_target_node_id(f.node_id);
            item.set_target_disk_id(f.disk_id);
        }
        std::string error;
        FakeMdsDriver mds(address);
        if (!mds.SendBatch(batch, files, &error, end)) throw std::runtime_error(error);
    }

    auto Inventory() {
        const auto inv = service.GetLibraryInventory();
        REQUIRE(inv.staging_valid && inv.staging_capacity_bytes == capacity &&
              inv.staging_used_bytes == inv.staging_read_bytes + inv.staging_write_bytes &&
              inv.staging_used_bytes <= capacity && inv.drive_busy <= inv.drive_total);
        return inv;
    }

    void WaitBurn(size_t previous = 0) {
        Wait("archive, burn, report and release", [&] {
            const auto inv = Inventory();
            bool active = false;
            for (const auto& task : service.ListArchiveTasks()) {
                if (task.is_failed_terminal) throw std::runtime_error(task.last_error_detail);
                active |= !task.isTaskTerminal();
            }
            const auto detail = service.GetArchiveStatusDetail();
            if (detail.find("last_archive_error=") != std::string::npos ||
                detail.find("last_pack_error=") != std::string::npos) throw std::runtime_error(detail);
            return !active && !inv.pending_archive_batches && !inv.pending_write_tasks &&
                   !inv.staging_write_bytes && !inv.disc_burning && service.ListArchivedImages().size() > previous;
        }, 240s);
        REQUIRE(fs::file_size(root / "meta/node_discs_meta") > 0);
        for (const auto& item : fs::directory_iterator(root / "meta")) {
            const auto name = item.path().filename().string();
            REQUIRE(name.rfind("disc_", 0) != 0 && name.rfind("pack_", 0) != 0 && name != "archive_flush");
        }
    }

    // 只从已完成刻录的索引和卷内记录取入口，跨卷时逐卷核对分片范围。
    Image Entry(uint64_t id, uint64_t size) {
        Image entry{};
        std::map<uint32_t, volumemanager::FileMetadata> parts;
        for (const auto& image : service.ListArchivedImages()) {
            REQUIRE(image.location.offset_in_disc > 0 && image.location.image_size_bytes <= volume);
            std::vector<volumemanager::FileMetadata> files;
            std::string error;
            if (!service.ReadArchivedImageFiles(image, &files, &error)) throw std::runtime_error(error);
            for (const auto& f : files) {
                if (f.inode_id != id) continue;
                REQUIRE(f.total_file_size == size && parts.emplace(f.slice_start, f).second);
                if (!f.IsFrontFragment()) {
                    REQUIRE(!entry.volume_id);
                    entry = image;
                }
            }
        }
        REQUIRE(entry.volume_id);
        uint64_t bytes = 0;
        uint32_t next = 0;
        std::vector<uint64_t> volumes;
        for (const auto& [start, f] : parts) {
            REQUIRE(start == next);
            bytes += f.file_size;
            next = f.slice_end;
            volumes.push_back(f.volume_id);
        }
        REQUIRE(bytes == size && volumes.back() == entry.volume_id);
        if (parts.size() > 1) REQUIRE(volumes == parts.rbegin()->second.volume_table);
        return entry;
    }

    void CheckCache(const Image& image) {
        const auto& loc = image.location;
        REQUIRE(fs::file_size(cache(image)) == loc.image_size_bytes);
        std::ifstream source(disc(image), std::ios::binary), cached(cache(image), std::ios::binary);
        source.seekg(loc.offset_in_disc);
        std::string a(MiB, 0), b(MiB, 0);
        for (uint64_t i = 0; i < loc.image_size_bytes; i += MiB) {
            auto count = std::min(MiB, loc.image_size_bytes - i);
            REQUIRE(source.read(a.data(), count) && cached.read(b.data(), count));
            REQUIRE(a.compare(0, count, b, 0, count) == 0);
        }
    }

    void CheckIdle(size_t reads, uint64_t bytes) {
        Wait("release and cleanup", [&] {
            const auto inv = service.GetLibraryInventory();
            return !inv.pending_read_tasks && !inv.staging_write_bytes && !HasPartial() && fs::is_empty(root / "read");
        });
        auto* collector = service.metrics_disc();
        const auto io = collector->TakeForReport(WR_task::NowMs());
        collector->AcknowledgeReport(io.report_sequence);
        std::cerr << "disc reads=" << io.read_operations << " bytes=" << io.read_bytes << '\n';
        REQUIRE(io.read_operations == reads && io.read_bytes == bytes && !io.active_requests);
        uint64_t allocated = 0;
        for (const auto& e : fs::directory_iterator(root / "image")) {
            struct stat st{};
            REQUIRE(e.path().extension() == ".vimg" && !::stat(e.path().c_str(), &st));
            allocated += uint64_t(st.st_blocks) * 512;
        }
        const auto inv = service.GetLibraryInventory();
        REQUIRE(inv.staging_valid && inv.staging_used_bytes == allocated && inv.staging_read_bytes == allocated);
    }
};

void TerminalRetention() {
    using namespace WR_task;
    using Code = volumemanager::ErrorCode;
    using Clock = std::chrono::steady_clock;
    WRTaskMap tasks;
    WRTask ready(1, WRTaskType::READ);
    ready.state = WRTaskState::READY;
    ready.read_expire_at_ms = 100;
    tasks.Insert(ready);
    tasks.Insert(WRTask(2, WRTaskType::DISC_BURN));
    const auto before = Clock::now();
    for (auto type : {WRTaskType::READ, WRTaskType::CD_READ, WRTaskType::DISC_BURN,
                      WRTaskType::ARCHIVE_FLUSH, WRTaskType::WRITE, WRTaskType::CD_BURN}) {
        const auto limit = type == WRTaskType::READ ? 10000u : 1000u;
        for (auto state : {WRTaskState::FINISH, WRTaskState::FAILED}) {
            const auto base = 100000u * (1 + static_cast<unsigned>(type)) +
                              (state == WRTaskState::FAILED ? 50000u : 0u);
            // 倒序编号，容量淘汰必须按终态登记顺序，覆盖直接插入和在途转终态。
            for (unsigned i = limit + 1; i > 0; --i) {
                WRTask task(base + i, type);
                if (i % 2) tasks.Insert(task);
                if (state == WRTaskState::FAILED) task.SetFailed(Code::IO_ERROR, "failed");
                else task.state = state;
                if (i % 2) REQUIRE(tasks.Update(std::move(task)));
                else tasks.Insert(std::move(task));
            }
            REQUIRE(!tasks.Contains(base + limit + 1) && tasks.Contains(base + limit));
            REQUIRE(!tasks.Update(WRTask(base + 1, type)));
            REQUIRE(tasks.Get(base + 1)->state == state);
        }
    }
    REQUIRE(tasks.Size() == 30002 && tasks.SnapshotAll(false).size() == 2);
    REQUIRE(tasks.GetActivity().reads == 1 && tasks.GetActivity().writes == 1 && tasks.HasActiveDiscBurn());
    REQUIRE(tasks.ExpiredReadyReads(99).empty() && tasks.ExpiredReadyReads(100) == std::vector<uint64_t>{1});
    const auto after = Clock::now();
    auto drain = [&](auto age) {
        for (int i = 0; i < 40; ++i) tasks.ExpireTerminalTasks(after + age);
    };
    tasks.ExpireTerminalTasks(before + 29s);
    REQUIRE(tasks.Size() == 30002);
    tasks.ExpireTerminalTasks(after + 30s);
    REQUIRE(tasks.Size() == 30002 - 256);
    drain(30s);
    REQUIRE(tasks.Size() == 29002);
    drain(60s);
    REQUIRE(tasks.Size() == 19002);
    drain(10min);
    REQUIRE(tasks.Size() == 15002);
    tasks.ExpireTerminalTasks(after + 30min);
    REQUIRE(tasks.Size() == 15002 - 2 * 256);
    drain(30min);
    REQUIRE(tasks.Size() == 4002);
    drain(24h);
    REQUIRE(tasks.Size() == 2 && tasks.Contains(1) && tasks.Contains(2));

    // 历史全部淘汰后仍有完整统计。提前写明细不会打断高频任务的十分钟计数。
    REQUIRE(tasks.TaskLogsDue(false));
    const auto details = tasks.TakeTaskLogs(false);
    REQUIRE(details.summaries.empty() && details.details.size() == 6 * 1001);
    std::set<uint64_t> logged;
    for (const auto& item : details.details) {
        REQUIRE(logged.insert(item.task_id).second);
        REQUIRE(item.type == WRTaskType::DISC_BURN || item.type == WRTaskType::CD_BURN ||
                item.type == WRTaskType::ARCHIVE_FLUSH);
        if (item.state == WRTaskState::FAILED)
            REQUIRE(item.error == Code::IO_ERROR && item.error_detail == "failed");
        else REQUIRE(item.state == WRTaskState::FINISH);
    }
    REQUIRE(!tasks.TaskLogsDue(false) && tasks.TaskLogsDue(true));
    const auto batch = tasks.TakeTaskLogs();
    REQUIRE(batch.summaries.size() == 6 && batch.details.empty() && !tasks.TaskLogsDue(true));
    for (const auto& item : batch.summaries) {
        REQUIRE(!item.detail_overflow && item.count == (item.type == WRTaskType::READ ? 10001 : 1001));
        REQUIRE((item.state == WRTaskState::FAILED) == (item.last_error == Code::IO_ERROR));
    }
    REQUIRE(tasks.Erase(2) && !tasks.HasActiveDiscBurn() && !tasks.GetActivity().writes);
    for (const auto state : {WRTaskState::FINISH, WRTaskState::FAILED}) {
        WRTask terminal(3, WRTaskType::READ);
        terminal.state = state;
        tasks.Insert(terminal);
        REQUIRE(tasks.Erase(3));
        tasks.Insert(WRTask(3, WRTaskType::READ));
        drain(24h);
        REQUIRE(tasks.Contains(3));
        REQUIRE(tasks.Update(std::move(terminal)));
        tasks.Clear();
        tasks.Insert(WRTask(3, WRTaskType::READ));
        drain(24h);
        REQUIRE(tasks.Size() == 1 && tasks.GetActivity().reads == 1 && !tasks.TaskLogsDue(true));
    }
    // 模拟日志消费者停滞。超出明细预算的记录按类型和终态汇总，任务仍然正常完成。
    for (uint64_t i = 10; i < 15; ++i) {
        WRTask task(i, WRTaskType::DISC_BURN);
        task.file_path.assign(MiB, 'x');
        task.state = WRTaskState::FINISH;
        tasks.Insert(std::move(task));
    }
    const auto overflow = tasks.TakeTaskLogs();
    REQUIRE(overflow.details.size() == 3 && overflow.summaries.size() == 1);
    REQUIRE(overflow.summaries.front().count == 2 && overflow.summaries.front().detail_overflow);
    std::cerr << "PASS independent terminal limits, expiry, activity counts, log batching and bounded overflow\n";
}

std::string TaskLogs(const fs::path& root) {
    std::string logs;
    for (const auto& file : fs::directory_iterator(root / "log")) {
        if (file.path().filename().string().rfind("task_done_", 0) != 0) continue;
        std::ifstream input(file.path());
        logs.append(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
    }
    return logs;
}

void MissingVolumeReads(const fs::path& root) {
    using namespace optical_node_manager;
    using Code = volumemanager::ErrorCode;
    volumemanager::VolumeManagerOptions options;
    options.volume_size = 4 * MiB;
    options.read_worker_thread_count = options.write_worker_thread_count = 2;
    cd_manager_sim::CDManagerConfig drives;
    drives.num_drives = 2;
    drives.total_disc_count = 10;
    {
        OpticalNodeManager invalid(options, "", 16, 2, 16 * MiB, 4, 2048, 8, "", drives);
        REQUIRE(!invalid.Run());
        REQUIRE(invalid.SendArchiveMetadata({}) == Code::MANAGER_NOT_READY);
        REQUIRE(invalid.Shutdown());
        const auto detail = invalid.GetStatusDetail();
        REQUIRE(detail.find("START_FAILED (phase=InitializeDir subphase=root_dir_empty)") == 0);
        REQUIRE(detail.find("last_failure=(phase=SendArchiveMetadata subphase=not_ready status=START_FAILED)") != std::string::npos);
        REQUIRE(detail.find("skipped_after_start_failure") != std::string::npos);
    }
    OpticalNodeManager node(options, root, 16, 2, 16 * MiB, 4, 2048, 8, "", drives);
    REQUIRE(node.Run());
    const auto state = node.GetStatusDetail();
    REQUIRE(state.find("RUNNING (Run() succeeded") == 0);
    auto writer = std::async(std::launch::async, [&] {
        for (int i = 0; i < 2000; ++i) {
            REQUIRE(node.SendArchiveMetadata({}) == Code::INVALID_PARAMETER);
            REQUIRE(node.ReleaseReadSession(i + 1) == Code::TASK_NOT_FOUND);
        }
    });
    auto reader = std::async(std::launch::async, [&] {
        for (int i = 0; i < 2000; ++i) {
            REQUIRE(node.IsReady() && node.GetStatus() == manager_status::kRunning);
            REQUIRE(node.GetStatusDetail().find("RUNNING (Run() succeeded, no runtime snapshot)") == 0);
        }
    });
    PrepareReadParams request;
    request.volume_id = "1";
    std::vector<uint64_t> ids;
    for (int round = 0; round < 4; ++round) {
        for (int i = 0; i < 5000; ++i) {
            request.inode_id = std::to_string(ids.size() + 1);
            uint64_t id = 0;
            REQUIRE(node.SubmitPrepareTask(request, &id) == Code::READ_DELAY);
            ids.push_back(id);
        }
        Wait("missing volume completion", [&] { return !node.GetInventory().pending_read_tasks; });
    }
    writer.get();
    reader.get();
    AcquireReadSessionResult out;
    for (size_t i = 0; i < ids.size(); ++i) {
        const auto expected = i < 10000 ? Code::TASK_NOT_FOUND : Code::VOLUME_NOT_FOUND;
        REQUIRE(node.AcquireReadSession(ids[i], &out) == expected);
    }
    REQUIRE(node.Shutdown());
    REQUIRE(node.ReleaseReadSession(1) == Code::MANAGER_NOT_READY);
    REQUIRE(node.GetStatusDetail().find("STOPPED (Shutdown completed, runtime state persisted)") == 0);
    REQUIRE(TaskLogs(root).find("type=READ state=FAILED count=20000 ") != std::string::npos);
    REQUIRE(node.Run());
    REQUIRE(node.GetStatusDetail().find("last_failure=") == std::string::npos);
    REQUIRE(node.AcquireReadSession(ids.back(), &out) == Code::TASK_NOT_FOUND);
    REQUIRE(node.Shutdown());
    std::cerr << "PASS concurrent status reads, 20000 missing reads, bounded final errors and restart\n";
}

void TaskLogRetention(OpticalNodeConfig config) {
    config.archive_root += "-logs";
    const auto dir = fs::path(config.archive_root) / "log";
    fs::create_directories(dir);
    const auto now = std::time(nullptr);
    std::tm today{};
    REQUIRE(::localtime_r(&now, &today));
    std::vector<fs::path> logs;
    for (int age = 0; age <= 31; ++age) {
        auto date = today;
        date.tm_mday -= age;
        date.tm_hour = 12;
        date.tm_isdst = -1;
        REQUIRE(std::mktime(&date) != -1);
        char name[32];
        REQUIRE(std::strftime(name, sizeof(name), "task_done_%Y%m%d.log", &date));
        logs.push_back(dir / name);
        REQUIRE(std::ofstream(logs.back()) << "log");
    }
    const std::vector<std::string> keep = {"runtime_state_snapshot.loaded", "task_done_20010229.log",
                                           "task_done_20000101.log.bak", "other.log"};
    for (const auto& name : keep) REQUIRE(std::ofstream(dir / name) << "keep");
    fs::create_symlink("other.log", dir / "task_done_20000102.log");
    fs::create_directory(dir / "task_done_20000103.log");

    Node node(config);
    const auto after = std::time(nullptr);
    std::tm started{};
    REQUIRE(::localtime_r(&after, &started));
    for (size_t age = 0; age < logs.size(); ++age) {
        // 建立测试数据与启动节点恰好跨过午夜时，边界日期可能在扫描后才过期。
        if (age == 29 && started.tm_yday != today.tm_yday) continue;
        REQUIRE(fs::exists(logs[age]) == (age < 30));
    }
    for (const auto& name : keep) REQUIRE(fs::file_size(dir / name) == 4);
    REQUIRE(fs::is_symlink(dir / "task_done_20000102.log"));
    REQUIRE(fs::is_directory(dir / "task_done_20000103.log"));
    std::cerr << "PASS 30-day task log retention and snapshot preservation\n";
}

// 用独立的文件读取复算每个物理卷，确保偏移、卷尾摘要和分页清单一致。
void CheckMedia(Node& node, zb::rpc::OpticalNodeService_Stub& stub) {
    const auto images = node.service.ListArchivedImages();
    REQUIRE(!images.empty());
    const auto identity = node.service.GetReplicationStatus().node_id;
    const auto generation = node.service.instance_generation();
    zb::rpc::ListArchiveImagesRequest request;
    request.set_node_id(identity);
    request.set_instance_generation(generation + 1);
    request.set_limit(1);
    auto list = [&] {
        brpc::Controller controller;
        zb::rpc::ListArchiveImagesReply reply;
        stub.ListArchiveImages(&controller, &request, &reply, nullptr);
        REQUIRE(!controller.Failed() && reply.has_status());
        return reply;
    };
    REQUIRE(list().status().code() == zb::rpc::OPTICAL_STALE_GENERATION);
    request.set_instance_generation(generation);
    request.set_snapshot_token("expired");
    REQUIRE(list().status().code() == zb::rpc::OPTICAL_CONFLICT);
    request.clear_snapshot_token();
    std::map<std::string, uint64_t> ends;
    std::string buffer(MiB, 0);
    for (const auto& image : images) {
        const auto page = list();
        REQUIRE(page.status().code() == zb::rpc::OPTICAL_OK && !page.modeled());
        REQUIRE(page.node_id() == identity && page.instance_generation() == generation);
        REQUIRE(!page.snapshot_token().empty() && page.images_size() == 1);
        const auto& entry = page.images(0);
        const auto& loc = image.location;
        REQUIRE(entry.image_id() == "img-" + std::to_string(image.volume_id));
        REQUIRE(entry.disk_id() == "optical-disk-" + loc.disk_id);
        REQUIRE(entry.image_offset() == loc.offset_in_disc && entry.image_length() == loc.image_size_bytes);
        REQUIRE(entry.sha256() == loc.sha256_hex && entry.sha256().size() == 64);
        REQUIRE(entry.image_length() && entry.image_length() <= volume);
        const auto path = node.disc(image);
        const auto size = fs::file_size(path);
        REQUIRE(size <= disc_bytes && size % 2048 == 0);
        auto& end = ends[loc.disk_id];
        REQUIRE(entry.image_offset() && entry.image_offset() % 2048 == 0 && entry.image_offset() >= end);
        REQUIRE(entry.image_offset() < size && entry.image_length() + 64 <= size - entry.image_offset());
        end = entry.image_offset() + entry.image_length() + 64;
        std::ifstream in(path, std::ios::binary);
        in.seekg(entry.image_offset());
        optical_node_manager::Sha256 hash;
        for (uint64_t left = entry.image_length(); left;) {
            const auto n = std::min(left, MiB);
            REQUIRE(in.read(buffer.data(), n));
            hash.Update(reinterpret_cast<const uint8_t*>(buffer.data()), n);
            left -= n;
        }
        REQUIRE(hash.FinalHex() == entry.sha256());
        REQUIRE(in.read(buffer.data(), 64) && buffer.compare(0, 64, entry.sha256()) == 0);
        REQUIRE(page.has_more() == (request.offset() + 1 < images.size()));
        if (page.has_more()) {
            REQUIRE(page.next_offset() == request.offset() + 1);
            request.set_offset(page.next_offset());
            request.set_snapshot_token(page.snapshot_token());
        }
    }
    REQUIRE(ends.size() == node.Inventory().disc_used);
    size_t media = 0;
    for (const auto& item : fs::directory_iterator(node.root / "disc_sim")) {
        REQUIRE(item.path().extension() == ".vdisc");
        ++media;
    }
    REQUIRE(media == ends.size());

    zb::rpc::ListArchiveTasksRequest tasks;
    tasks.set_node_id(identity);
    tasks.set_instance_generation(generation);
    tasks.set_limit(1024);
    zb::rpc::ListArchiveTasksReply reply;
    brpc::Controller controller;
    stub.ListArchiveTasks(&controller, &tasks, &reply, nullptr);
    REQUIRE(!controller.Failed() && reply.has_status() && reply.status().code() == zb::rpc::OPTICAL_OK);
    REQUIRE(reply.tasks_size() && !reply.has_more());
    for (const auto& task : reply.tasks()) REQUIRE(task.terminal() && !task.failed());
    std::cerr << "PASS task states, inventory guards, offsets and volume trailers, discs=" << media
              << " volumes=" << images.size() << '\n';
}

// 逐卷经 RPC 翻页。前卷返回空页，尾卷和完整文件各出现一次，按源对象顺序核对摘要。
void CheckInventory(Node& node, const Corpus& corpus, std::set<uint64_t> expected) {
    brpc::Channel channel;
    brpc::ChannelOptions options;
    options.timeout_ms = 120000;
    options.max_retry = 0;
    REQUIRE(channel.Init(node.address.c_str(), &options) == 0);
    zb::rpc::OpticalNodeService_Stub stub(&channel);
    CheckMedia(node, stub);
    zb::rpc::GetArchiveImageFilesRequest request;
    request.set_node_id(node.service.GetReplicationStatus().node_id);
    request.set_instance_generation(node.service.instance_generation());
    request.set_limit(1);
    auto query = [&](uint64_t inode) {
        request.set_digest_inode_id(inode);
        brpc::Controller controller;
        zb::rpc::GetArchiveImageFilesReply reply;
        stub.GetArchiveImageFiles(&controller, &request, &reply, nullptr);
        if (controller.Failed()) throw std::runtime_error(controller.ErrorText());
        REQUIRE(reply.has_status());
        if (reply.status().code() != zb::rpc::OPTICAL_OK)
            throw std::runtime_error(request.image_id() + " " + reply.status().ShortDebugString());
        return reply;
    };
    for (const auto& image : node.service.ListArchivedImages()) {
        request.set_image_id("img-" + std::to_string(image.volume_id));
        request.set_disk_id("optical-disk-" + image.location.disk_id);
        request.clear_offset();
        request.clear_snapshot_token();
        for (;;) {
            const auto page = query(0);
            REQUIRE(!page.snapshot_token().empty() && page.files_size() <= 1);
            if (page.files_size() == 0) {
                REQUIRE(!request.offset() && !page.has_more());
                break;
            }
            const auto& file = page.files(0);
            const auto id = file.inode_id();
            REQUIRE(expected.erase(id) == 1 && file.payload_sha256().empty());
            REQUIRE(file.size() == corpus.Find(id)->file_size);
            REQUIRE(node.Entry(id, file.size()).volume_id == image.volume_id);
            optical_node_manager::Sha256 hash;
            for (uint64_t pos = 0; pos < file.size(); pos += MiB) {
                const auto source = corpus.Range(id, pos, std::min(MiB, file.size() - pos));
                hash.Update(reinterpret_cast<const uint8_t*>(source.data()), source.size());
            }
            const auto digest = query(id);
            REQUIRE(digest.snapshot_token() == page.snapshot_token() && digest.files_size() == 1);
            REQUIRE(digest.files(0).inode_id() == id && digest.files(0).payload_sha256().size() == 64);
            REQUIRE(digest.files(0).payload_sha256() == hash.FinalHex());
            if (!page.has_more()) break;
            REQUIRE(page.next_offset() == request.offset() + 1);
            request.set_offset(page.next_offset());
            request.set_snapshot_token(page.snapshot_token());
        }
    }
    REQUIRE(expected.empty() && fs::is_empty(node.root / "read") && fs::is_empty(node.root / "image"));
    std::cerr << "PASS paginated archive entries, logical sizes and whole-file digests\n";
}

void CheckInvalidFragments(Node& node, const Image& tail) {
    std::vector<volumemanager::FileMetadata> records;
    std::string error;
    REQUIRE(node.service.ReadArchivedImageFiles(tail, &records, &error));
    REQUIRE(records.size() == 1 && records.front().volume_table.size() == 3);
    auto& file = records.front();
    auto reject = [&] {
        std::string digest = "stale";
        REQUIRE(!node.service.HashArchivedFile(tail, file, &digest, &error));
        REQUIRE(digest.empty() && !error.empty());
    };
    std::swap(file.volume_table[0], file.volume_table[1]);
    reject();
    std::swap(file.volume_table[0], file.volume_table[1]);
    file.volume_table[1] = UINT64_MAX;
    reject();
    std::cerr << "PASS out-of-order and missing archive fragments rejected\n";
}

struct Prepared {
    client::OpticalReadClient& reader;
    client::FileInfo file;
    client::PrepareHandle handle;
    client::OpticalReadClient::Session opened;
    std::future<client::Completion> ready;

    Prepared(client::OpticalReadClient& c, Node& node, const Image& entry, uint64_t id, uint64_t size)
        : reader(c), file{node.address, id, "optical-disk-" + entry.location.disk_id,
                         "img-" + std::to_string(entry.volume_id), size, 7, "", 0},
          handle(reader.Prepare(file, "/loop/" + std::to_string(id))) {
        auto promise = std::make_shared<std::promise<client::Completion>>();
        ready = promise->get_future();
        reader.Watch(handle, [promise](auto result) { promise->set_value(result); });
    }
    void Open() {
        REQUIRE(ready.wait_for(180s) == std::future_status::ready);
        const auto done = ready.get();
        REQUIRE(!done.error && done.file.handle.value == handle.value && done.file.size == file.file_size);
        opened = reader.Open(file.inode_id, file.file_version);
    }
    void Verify(const Corpus& corpus) {
        const uint64_t size = corpus.Find(file.inode_id)->file_size;
        std::string got(5 * MiB + 13, 0);
        auto range = [&](uint64_t offset, size_t len) {
            const auto want = offset < size ? std::min<uint64_t>(len, size - offset) : 0;
            REQUIRE(reader.Read(opened, offset, len, got.data()) == want);
            if (want && got.compare(0, want, corpus.Range(file.inode_id, offset, want)) != 0)
                throw std::runtime_error("byte mismatch inode=" + std::to_string(file.inode_id) +
                                         " offset=" + std::to_string(offset));
        };
        range(0, 0);
        range(frame - 7, 101);
        range(volume - frame - 1000, 2 * frame);
        if (size > disc_bytes) range(disc_bytes - 7, 2 * frame);
        if (size) range(size - 1, 100);
        range(size, 1);
        range(size + 1, 9);
        for (uint64_t offset = 0; offset < size; offset += got.size()) range(offset, got.size());
    }
    void Release() {
        reader.Close(opened);
        reader.Release(handle);
    }
};

void SharedReads(Node& node, const Corpus& corpus) {
    const auto image = node.Entry(14, sliced);
    for (uint64_t id : {11, 12, 13})
        REQUIRE(node.Entry(id, corpus.Find(id)->file_size).volume_id == image.volume_id);
    REQUIRE(!fs::exists(node.cache(image)));
    client::OpticalReadClient a, b;
    Prepared first(a, node, image, 14, sliced), second(b, node, image, 14, sliced);
    Prepared small(a, node, image, 11, 311111), other(b, node, image, 12, 811111);
    Prepared empty(b, node, image, 13, 0);
    REQUIRE(a.Prepare(first.file, "/loop/14").value == first.handle.value);
    Wait("partial image", [&] { return node.HasPartial(); });
    REQUIRE(!fs::exists(node.cache(image)) && first.ready.wait_for(0s) == std::future_status::timeout);
    REQUIRE(node.service.GetLibraryInventory().staging_read_bytes >= image.location.image_size_bytes);
    first.Open();
    second.Open();
    small.Open();
    other.Open();
    empty.Open();
    node.CheckCache(image);
    const auto path = node.root / "read" / volumemanager::FileIdName(image.volume_id, 14);
    REQUIRE(fs::is_directory(path));
    first.Verify(corpus);
    first.Release();
    REQUIRE(fs::exists(path));
    b.Release(second.handle);
    REQUIRE(fs::exists(path));
    second.Verify(corpus);
    b.Close(second.opened);
    REQUIRE(!fs::exists(path));
    for (auto* file : {&small, &other, &empty}) {
        file->Verify(corpus);
        file->Release();
    }
    node.CheckIdle(1, image.location.image_size_bytes);
    Prepared hit(a, node, image, 11, 311111);
    hit.Open();
    hit.Verify(corpus);
    hit.Release();
    node.CheckIdle(0, 0);
    std::cerr << "PASS concurrent requests, shared file, independent release, empty file and cache hit\n";
}

// 故障和重启用例直接检查六个 RPC 的状态。通知协议保持成功时才发 ReadReady。
struct Probe {
    FakeReadClient client;
    uint64_t session = 0;
    Status status{};
    std::string error;

    explicit Probe(Node& node) : client(node.address) {
        REQUIRE(client.SubscribeReadEvents("loop-probe", &session, &status, &error));
        REQUIRE(status == zb::rpc::OPTICAL_OK && session);
    }
    uint64_t Submit(const Image& image, const std::string& request, uint64_t inode, uint64_t size) {
        uint64_t id = 0;
        REQUIRE(client.PrepareRead(session, request, inode, "optical-disk-" + image.location.disk_id,
                                 "img-" + std::to_string(image.volume_id), size, &id, &status, &error));
        REQUIRE(status == zb::rpc::OPTICAL_OK && id);
        return id;
    }
    uint64_t Acquire(uint64_t id, uint64_t expected, Status result = zb::rpc::OPTICAL_OK) {
        uint64_t handle = 0, size = 0;
        uint32_t limit = 0;
        Wait("AcquireReadSession " + std::to_string(id), [&] {
            REQUIRE(client.AcquireReadSession(id, &handle, &size, &limit, &status, &error));
            return status != zb::rpc::OPTICAL_NOT_READY;
        });
        if (status != result) throw std::runtime_error("unexpected acquire status " + std::to_string(status) + " " + error);
        if (status == zb::rpc::OPTICAL_OK) REQUIRE(handle && size == expected && limit == 4 * MiB);
        else REQUIRE(!handle);
        return handle;
    }
    void Read(uint64_t handle, const Corpus& corpus, uint64_t inode) {
        const auto size = corpus.Find(inode)->file_size;
        bool eof = false;
        uint64_t offset = 0;
        do {
            std::string actual;
            uint64_t count = 0;
            REQUIRE(client.ReadPreparedFile(handle, offset, 4 * MiB, &actual, &count, &eof, &status, &error));
            REQUIRE(status == zb::rpc::OPTICAL_OK && count == actual.size() && (count || eof));
            REQUIRE(actual == corpus.Range(inode, offset, count));
            offset += count;
            REQUIRE(eof == (offset == size));
        } while (!eof);
    }
    void Release(uint64_t id, uint64_t handle) {
        REQUIRE(client.ReleasePreparedRead(id, &status, &error) && status == zb::rpc::OPTICAL_OK);
        REQUIRE(client.ReleaseReadSession(handle, &status, &error) && status == zb::rpc::OPTICAL_OK);
    }
};

void SessionLimits(Node& node, const Corpus& corpus) {
    Probe p(node);
    const auto size = corpus.Find(11)->file_size;
    const auto image = node.Entry(11, size);
    const auto task = p.Submit(image, "two-handles", 11, size);
    ReadReadyNotice notice;
    REQUIRE(p.client.WaitReadReady("two-handles", &notice, 10000));
    REQUIRE(notice.task_id == task && notice.inode_id == 11 && notice.file_size == size);
    const auto a = p.Acquire(task, size);
    const auto b = p.Acquire(task, size);
    REQUIRE(a != b);
    std::string data;
    bool eof = false;
    uint64_t count = 0;
    REQUIRE(p.client.ReadPreparedFile(a, 0, 4 * MiB + 1, &data, &count, &eof, &p.status, &p.error));
    REQUIRE(p.status == zb::rpc::OPTICAL_INVALID_ARGUMENT && data.empty());
    REQUIRE(p.client.ReadPreparedFile(a, size - 1, 8, &data, &count, &eof, &p.status, &p.error));
    REQUIRE(p.status == zb::rpc::OPTICAL_OK && eof && count == 1 && data == corpus.Range(11, size - 1, 1));
    p.Read(a, corpus, 11);
    REQUIRE(p.client.ReleaseReadSession(a, &p.status, &p.error) && p.status == zb::rpc::OPTICAL_OK);
    const auto reopened = p.Acquire(task, size);
    p.Release(task, reopened);
    p.Acquire(task, size, zb::rpc::OPTICAL_NOT_FOUND);
    p.Read(b, corpus, 11);
    REQUIRE(p.client.ReleaseReadSession(b, &p.status, &p.error) && p.status == zb::rpc::OPTICAL_OK);
    REQUIRE(p.client.DrainReadReady().empty());
    node.CheckIdle(0, 0);
    std::cerr << "PASS independent handles, EOF, over-limit rejection and two-level release\n";
}

void IdleSessions(OpticalNodeConfig config, const Corpus& corpus) {
    REQUIRE(config.read_session_idle_timeout_seconds == 1800);
    const auto path = fs::path(config.archive_root).parent_path() / "idle.conf";
    std::string error;
    for (const auto* value : {"0", "-1", "2s", "4294967296"}) {
        std::ofstream(path) << "OPTICAL_READ_SESSION_IDLE_TIMEOUT_SECONDS=" << value << '\n';
        error.clear();
        OpticalNodeConfig::LoadFromFile(path, &error);
        REQUIRE(!error.empty());
    }
    std::ofstream(path) << "OPTICAL_READ_SESSION_IDLE_TIMEOUT_SECONDS=2\n";
    error.clear();
    config.read_session_idle_timeout_seconds = OpticalNodeConfig::LoadFromFile(path, &error)
                                                   .read_session_idle_timeout_seconds;
    REQUIRE(error.empty() && config.read_session_idle_timeout_seconds == 2);

    Node node(config);
    Probe p(node);
    const auto size = corpus.Find(11)->file_size;
    const auto image = node.Entry(11, size);
    const auto task = p.Submit(image, "keep-prepared", 11, size);
    const auto idle = p.Acquire(task, size);
    const auto active = p.Acquire(task, size);

    // 另一个文件只剩一个遗弃句柄，未显式关闭时也应由后台删除产物。
    const auto other_size = corpus.Find(12)->file_size;
    const auto other = p.Submit(image, "abandoned", 12, other_size);
    const auto abandoned = p.Acquire(other, other_size);
    const auto artifact = node.root / "read" / (volumemanager::FileIdName(image.volume_id, 12) + ".raw");
    REQUIRE(p.client.ReleasePreparedRead(other, &p.status, &p.error) && p.status == zb::rpc::OPTICAL_OK);
    REQUIRE(fs::exists(artifact));
    Wait("idle handle cleanup", [&] {
        p.Read(active, corpus, 11);
        if (!fs::exists(artifact)) return true;
        std::this_thread::sleep_for(100ms);
        return false;
    }, 10s);
    for (auto handle : {idle, abandoned}) {
        std::string data;
        uint64_t count = 0;
        bool eof = false;
        REQUIRE(p.client.ReadPreparedFile(handle, 0, 1, &data, &count, &eof, &p.status, &p.error));
        REQUIRE(p.status == zb::rpc::OPTICAL_NOT_FOUND && data.empty());
        REQUIRE(p.client.ReleaseReadSession(handle, &p.status, &p.error));
        REQUIRE(p.status == zb::rpc::OPTICAL_NOT_FOUND);
    }
    const auto reopened = p.Acquire(task, size);
    REQUIRE(reopened != idle && reopened != active);
    p.Release(task, reopened);
    p.Read(active, corpus, 11);
    REQUIRE(p.client.ReleaseReadSession(active, &p.status, &p.error) && p.status == zb::rpc::OPTICAL_OK);
    node.CheckIdle(0, 0);
    std::cerr << "PASS idle handles expire independently, active reads survive and orphaned artifacts are removed\n";
}

void CorruptRead(Node& node, const Image& image) {
    Probe probe(node);
    const auto gate = std::make_shared<MediaGate>(node.disc(image), image.location.offset_in_disc, true);
    std::atomic_store(&media_gate, gate);
    const auto interrupted = probe.Submit(image, "short", 14, sliced);
    probe.Acquire(interrupted, sliced, zb::rpc::OPTICAL_INTERNAL_ERROR);
    std::atomic_store(&media_gate, std::shared_ptr<MediaGate>{});
    REQUIRE(gate->calls == 33 && probe.client.DrainReadReady().empty() && !fs::exists(node.cache(image)));
    REQUIRE(node.service.GetArchiveStatusDetail().find("retries=32 space_requeues=0") != std::string::npos);
    node.CheckIdle(gate->calls, gate->calls * MiB);
    std::cerr << "PASS interrupted transfer, retries exhausted, no partial publication\n";
    // 只改本次测试临时光盘的一个载荷字节。传输长度正确，失败必须来自摘要检查。
    std::fstream disc(node.disc(image), std::ios::binary | std::ios::in | std::ios::out);
    const auto pos = image.location.offset_in_disc + image.location.image_size_bytes - 1;
    disc.seekg(pos);
    const auto saved = disc.get();
    REQUIRE(saved != EOF);
    disc.seekp(pos).put(static_cast<char>(saved ^ 1)).flush();
    REQUIRE(disc.good());
    const auto id = probe.Submit(image, "bad-sha", 14, sliced);
    probe.Acquire(id, sliced, zb::rpc::OPTICAL_INVALID_ARGUMENT);
    REQUIRE(probe.client.DrainReadReady().empty() && !fs::exists(node.cache(image)));
    node.CheckIdle(1, image.location.image_size_bytes);
    disc.seekp(pos).put(static_cast<char>(saved)).flush();
    REQUIRE(disc.good());
    std::cerr << "PASS corrupted payload rejected without publication or READY\n";
}

void Restart(OpticalNodeConfig config, const Corpus& corpus) {
    config.read_fixed_seconds = 2;
    uint64_t held, original, pending;
    {
        Node node(config);
        Probe probe(node);
        const auto tail = node.Entry(15, corpus.Find(15)->file_size);
        held = probe.Submit(tail, "held", 11, 311111);
        ReadReadyNotice ready;
        REQUIRE(probe.client.WaitReadReady("held", &ready, 5000) && ready.task_id == held);
        original = probe.Acquire(held, 311111);
        pending = probe.Submit(tail, "interrupted", 15, corpus.Find(15)->file_size);
        const auto front = node.service.ListArchivedImages().front();
        Wait("full unpublished image at shutdown", [&] {
            for (const auto& item : fs::directory_iterator(node.root / "image")) {
                if (item.path().extension() == ".part" && item.file_size() == front.location.image_size_bytes)
                    return true;
            }
            return false;
        });
        REQUIRE(!fs::exists(node.cache(front)));
        REQUIRE(probe.client.DrainReadReady().empty());
    }
    const fs::path root(config.archive_root);
    REQUIRE(fs::exists(root / "log/runtime_state_snapshot"));
    for (const auto& item : fs::directory_iterator(root / "image")) REQUIRE(item.path().extension() != ".part");
    config.read_fixed_seconds = 0.1;
    Node node(config);
    REQUIRE(node.service.GetArchiveStatusDetail().find("runtime state restored") != std::string::npos);
    Probe probe(node);
    const auto fresh = probe.Acquire(held, 311111);
    REQUIRE(fresh != original);
    REQUIRE(probe.client.ReleaseReadSession(original, &probe.status, &probe.error));
    REQUIRE(probe.status == zb::rpc::OPTICAL_NOT_FOUND);
    probe.Read(fresh, corpus, 11);
    probe.Release(held, fresh);
    const auto resumed = probe.Acquire(pending, corpus.Find(15)->file_size);
    probe.Read(resumed, corpus, 15);
    probe.Release(pending, resumed);
    REQUIRE(probe.client.DrainReadReady().empty());
    const auto images = node.service.ListArchivedImages();
    REQUIRE(images.size() == 2);
    for (const auto& i : images) node.CheckCache(i);
    node.CheckIdle(1, images.front().location.image_size_bytes);
    std::cerr << "PASS shutdown in predicted wait, READY takeover, original pending ID, stale handle rejection\n";
}

void LimitedCache(OpticalNodeConfig c, const Corpus& corpus) {
    uint64_t total = 0;
    Image tail{};
    {
        Node node(c);
        node.Submit(corpus, 2, {16});
        node.WaitBurn();
        tail = node.Entry(16, large);
        std::set<std::string> discs;
        const auto images = node.service.ListArchivedImages();
        for (const auto& image : images) {
            discs.insert(image.location.disk_id);
            total += image.location.image_size_bytes;
        }
        REQUIRE(images.size() == 3 && discs.size() == 1 && fs::is_empty(node.root / "image"));
        REQUIRE(total > 2 * volume);
        CheckInventory(node, corpus, {16});
        CheckInvalidFragments(node, tail);
        std::cerr << "PASS multi-volume archive volumes=" << images.size() << " discs=" << discs.size()
                  << " logical_bytes=" << large << '\n';
    }
    // 在同一已刻录介质上分别用一个和两个标准卷的缓存读回。第二轮沿用已有驻留镜像。
    for (unsigned slots : {1, 2}) {
        c.capacity_in_images = slots;
        c.max_write_images = 1;
        c.drive_count = slots;
        c.read_index_cache_bytes = slots == 1 ? budget : 0;
        Node node(c);
        uint64_t cached = 0;
        size_t hits = 0;
        for (const auto& i : node.service.ListArchivedImages()) {
            if (fs::exists(node.cache(i))) {
                cached += i.location.image_size_bytes;
                ++hits;
            }
        }
        REQUIRE(hits == slots - 1);
        client::OpticalReadClient reader;
        Prepared p(reader, node, tail, 16, large);
        Wait("cross-volume ready", [&] {
            const auto inv = node.service.GetLibraryInventory();
            REQUIRE(inv.staging_valid && inv.staging_used_bytes <= slots * volume && inv.drive_busy <= slots);
            return p.ready.wait_for(0s) == std::future_status::ready;
        });
        p.Open();
        p.Verify(corpus);
        p.Release();
        node.CheckIdle(3 - hits, total - cached);
        REQUIRE(node.service.GetLibraryInventory().staging_used_images == slots);
        std::cerr << "PASS full byte comparison, cross-slice ranges, EOF and eviction cache_slots=" << slots << '\n';
    }

    // 仅在测试节点已停止后丢弃本次生成的镜像缓存，模拟冷启动。所有盘片和快照保留。
    const auto cache = fs::path(c.archive_root) / "image";
    for (const auto& item : fs::directory_iterator(cache)) {
        REQUIRE(item.path().extension() == ".vimg");
        fs::remove(item.path());
    }
    {
        Node node(c);
        const auto images = node.service.ListArchivedImages();
        REQUIRE(images.size() == 3 && images.back().volume_id == tail.volume_id);
        const auto gate = std::make_shared<MediaGate>(
            node.disc(images.front()), images.front().location.offset_in_disc, false);
        std::atomic_store(&media_gate, gate);
        client::OpticalReadClient reader;
        Prepared p(reader, node, tail, 16, large);
        Wait("first front paused, second front published", [&] {
            return gate->calls && fs::exists(node.cache(images[1]));
        });
        REQUIRE(!gate->timed_out && !fs::exists(node.cache(images[0])) && node.HasPartial());
        REQUIRE(p.ready.wait_for(0s) == std::future_status::timeout);
        gate->released = true;
        p.Open();
        REQUIRE(!gate->timed_out && gate->calls == 1);
        std::atomic_store(&media_gate, std::shared_ptr<MediaGate>{});
        p.Verify(corpus);
        p.Release();
        node.CheckIdle(3, total);
        node.CheckCache(images[0]);
        node.CheckCache(images[1]);
        std::cerr << "PASS concurrent transfers and out-of-order front volumes\n";
    }

    // 在刻卷和尾卷无法共存。单光驱必须能在读池等待时完成刻录并唤醒调卷。
    c.capacity_in_images = c.drive_count = 1;
    c.burn_fixed_seconds = 2;
    Node node(c);
    node.Submit(corpus, 3, {17});
    Wait("burn holds write space", [&] {
        const auto inv = node.service.GetLibraryInventory();
        return inv.disc_burning == 1 && inv.staging_write_bytes + tail.location.image_size_bytes > volume;
    });
    client::OpticalReadClient reader;
    Prepared p(reader, node, tail, 16, large);
    Wait("read waits for the active burn", [&] {
        const auto inv = node.service.GetLibraryInventory();
        return inv.pending_read_tasks >= 2 && inv.disc_burning == 1;
    });
    REQUIRE(p.ready.wait_for(50ms) == std::future_status::timeout && !node.HasPartial());
    node.WaitBurn(3);
    p.Open();
    p.Verify(corpus);
    p.Release();
    node.CheckIdle(3, total);
    std::cerr << "PASS single-drive read resumes after competing burn frees cache\n";
}

// 用 MDS 收到的映射反查每个读入口和每张盘，前卷不能重复上报 inode。
void CheckReports(Node& node, const Corpus& corpus, const FakeMdsService& mds,
                  const std::set<uint64_t>& files) {
    std::map<std::string, std::string> locations;
    std::map<uint64_t, std::string> entries;
    for (const auto& image : node.service.ListArchivedImages()) {
        REQUIRE(image.volume_id > 1000 && std::stoull(image.location.disk_id) > 500);
        locations.emplace("img-" + std::to_string(image.volume_id), "disc-" + image.location.disk_id);
    }
    for (const auto id : files)
        entries.emplace(id, "img-" + std::to_string(node.Entry(id, corpus.Find(id)->file_size).volume_id));
    const auto reports = mds.Snapshot();
    const auto identity = node.service.GetReplicationStatus().node_id;
    for (const auto& pack : reports.packs) {
        REQUIRE(pack.node_id() == identity && pack.inode_ids_size());
        for (const auto id : pack.inode_ids()) {
            REQUIRE(entries.at(id) == pack.image_id());
            entries.erase(id);
        }
    }
    std::set<std::string> confirmed;
    for (const auto& burn : reports.burns) {
        REQUIRE(burn.node_id() == identity && burn.image_ids_size());
        REQUIRE(confirmed.insert(burn.disc_id()).second);
        for (const auto& id : burn.image_ids()) {
            REQUIRE(locations.at(id) == burn.disc_id());
            locations.erase(id);
        }
    }
    REQUIRE(locations.empty() && entries.empty() && confirmed.size() == node.Inventory().disc_used);
    REQUIRE(!reports.rejected.empty());
    for (const auto& failed : reports.rejected) {
        REQUIRE(std::any_of(reports.burns.begin(), reports.burns.end(), [&](const auto& retry) {
            return retry.SerializeAsString() == failed.SerializeAsString();
        }));
    }
}

// 在 MDS 尚未确认时停止节点，检查回执重放不重复写盘、追加索引或上报文件。
void ReportRecovery(OpticalNodeConfig config, const Corpus& corpus) {
    FakeMdsService mds;
    LocalServer server(&mds);
    mds.reject_burns = true;
    config.simple_archive_mds_enabled = true;
    config.mds_address = server.Address();
    uint64_t index_bytes = 0;
    fs::file_time_type written;
    Image image{};
    {
        Node node(config);
        node.Submit(corpus, 4, {19, 20, 21});
        Wait("unconfirmed MDS burn report", [&] { return !mds.Snapshot().rejected.empty(); });
        const auto images = node.service.ListArchivedImages();
        REQUIRE(images.size() == 1 && node.Inventory().staging_write_bytes > 0);
        image = images.front();
        REQUIRE(fs::is_directory(node.root / "image" / ("volume_" + std::to_string(image.volume_id) + ".bundle")));
        REQUIRE(fs::exists(node.root / "meta" / ("disc_" + image.location.disk_id + "_burned")));
        index_bytes = fs::file_size(node.root / "meta/node_discs_meta");
        written = fs::last_write_time(node.disc(image));
    }
    mds.reject_burns = false;
    Node node(config);
    node.WaitBurn();
    REQUIRE(fs::file_size(node.root / "meta/node_discs_meta") == index_bytes);
    REQUIRE(fs::last_write_time(node.disc(image)) == written);
    CheckReports(node, corpus, mds, {19, 20, 21});
    CheckInventory(node, corpus, {19, 20, 21});
    client::OpticalReadClient reader;
    for (const auto id : {19, 20, 21}) {
        Prepared p(reader, node, image, id, corpus.Find(id)->file_size);
        p.Open();
        p.Verify(corpus);
        p.Release();
    }
    node.CheckIdle(1, image.location.image_size_bytes);
    std::cerr << "PASS threshold, threshold+1, one byte, restart with unconfirmed burn report\n";
}

void CrossDisc(OpticalNodeConfig config, const Corpus& corpus, const FakeRealNodeService& hot) {
    FakeMdsService mds;
    LocalServer server(&mds);
    config.simple_archive_mds_enabled = true;
    config.mds_address = server.Address();
    mds.reject_burns = true;
    Node node(config);
    const auto before = hot.read_bytes.load();
    node.Submit(corpus, 5, {18});
    // 首盘未确认不能释放 WRITE。继续归档直至达到软水位，验证节流后仍能恢复。
    Wait("write watermark with pending burn", [&] {
        const auto inv = node.Inventory();
        return inv.staging_write_bytes >= config.max_write_images * volume &&
               node.service.GetArchiveStatusDetail().find("throttled=true") != std::string::npos;
    }, 180s);
    std::cerr << "PASS write watermark, waiting for first disc report\n";
    Wait("first disc report rejected", [&] { return !mds.Snapshot().rejected.empty(); }, 180s);
    REQUIRE(node.Inventory().staging_write_bytes >= config.max_write_images * volume);
    REQUIRE(hot.read_bytes.load() - before < spanning);
    mds.reject_burns = false;
    node.WaitBurn();
    REQUIRE(hot.read_bytes.load() - before == spanning);
    const auto images = node.service.ListArchivedImages();
    REQUIRE(images.size() > config.standard_images_per_disc && node.Inventory().disc_used >= 2);
    CheckReports(node, corpus, mds, {18});
    CheckInventory(node, corpus, {18});
    const auto tail = node.Entry(18, spanning);
    const auto write = node.service.metrics_disc()->TakeForReport(WR_task::NowMs());
    REQUIRE(write.write_bytes == spanning && write.write_operations && !write.active_requests);
    node.service.metrics_disc()->AcknowledgeReport(write.report_sequence);
    uint64_t bytes = 0;
    for (const auto& item : images) bytes += item.location.image_size_bytes;
    REQUIRE(bytes > disc_bytes);
    client::OpticalReadClient reader;
    Prepared p(reader, node, tail, 18, spanning);
    p.Open();
    p.Verify(corpus);
    p.Release();
    node.CheckIdle(images.size(), bytes);
    const auto read = node.service.metrics_cache_hit()->TakeForReport(WR_task::NowMs());
    REQUIRE(read.read_bytes >= spanning && read.read_operations && !read.active_requests);
    std::cerr << "PASS cross-disc read, full byte comparison, backpressure recovery and MDS retry\n";
}

// 注册及心跳只由 server 的 main 启动。复用已经刻录一张盘的根目录，检查恢复后的库存。
void Reporting(const fs::path& work, const OpticalNodeConfig& config, const FakeSchedulerService& scheduler) {
    struct Child {
        pid_t pid{-1};
        ~Child() {
            if (pid > 0) {
                ::kill(pid, SIGKILL);
                while (::waitpid(pid, nullptr, 0) == -1 && errno == EINTR) {}
            }
        }
        bool Exited() {
            int status = 0;
            const auto rc = ::waitpid(pid, &status, WNOHANG);
            if (!rc || (rc < 0 && errno == EINTR)) return false;
            pid = -1;
            REQUIRE(rc > 0 && WIFEXITED(status) && WEXITSTATUS(status) == 0);
            return true;
        }
    };
    std::string binary = OPTICAL_SERVER_PATH;
    std::string cfg = "--config=" + (work / "optical.conf").string();
    std::string port = "--port=0";
    char* args[]{binary.data(), cfg.data(), port.data(), nullptr};
    const auto snapshot = fs::path(config.archive_root) / "log/runtime_state_snapshot";
    for (int signal : {SIGTERM, SIGINT}) {
        Child child;
        const int heartbeats = scheduler.heartbeat_calls.load();
        const int reports = scheduler.optical_status_calls.load();
        const int registrations = scheduler.register_calls.load();
        pid_t pid = -1;
        const int result = ::posix_spawn(&pid, binary.c_str(), nullptr, nullptr, args, environ);
        if (result != 0) throw std::system_error(result, std::generic_category(), binary);
        child.pid = pid;
        Wait("optical_node_server reporting", [&] {
            REQUIRE(!child.Exited());
            return scheduler.heartbeat_calls >= heartbeats + 2 && scheduler.optical_status_calls >= reports + 2;
        }, 30s);
        REQUIRE(!fs::exists(snapshot));  // 已消费上次快照，退出后必须重新生成。
        REQUIRE(::kill(child.pid, signal) == 0);
        Wait("optical_node_server graceful exit", [&] { return child.Exited(); }, 30s);
        REQUIRE(fs::file_size(snapshot) > 0);
        REQUIRE(scheduler.register_calls == registrations + 1);
    }

    const auto reg = scheduler.RegisterSnapshot();
    const auto& spec = reg.spec();
    REQUIRE(spec.node_id() == config.node_id);
    REQUIRE(spec.kind() == zb::rpc::MANAGED_KIND_OPTICAL_LIBRARY &&
          spec.execution_mode() == zb::rpc::MANAGED_EXECUTION_PHYSICAL);
    REQUIRE(!reg.activate_immediately() && !spec.participates_in_placement() && spec.device_groups_size() == 3);
    const auto cache_bytes = config.capacity_in_images * volume;
    REQUIRE(spec.power().peak_milliwatts() == config.power_peak_milliwatts);
    std::set<std::string> groups;
    for (const auto& group : spec.device_groups()) {
        REQUIRE(groups.insert(group.name()).second);
        if (group.name() == "hdd-cache") REQUIRE(group.device_capacity_bytes() == cache_bytes);
        else if (group.name() == "disc") {
            REQUIRE(group.device_count() == config.total_disc_count && group.device_capacity_bytes() == disc_bytes);
        } else REQUIRE(group.name() == "optical-drive" && group.device_count() == config.drive_count);
    }
    const auto hb = scheduler.HeartbeatSnapshot();
    REQUIRE(hb.node_id() == config.node_id && hb.node_type() == zb::rpc::NODE_OPTICAL);
    REQUIRE(hb.readiness_reported() && hb.initialization_complete() && hb.metadata_ready());
    std::set<std::string> devices;
    for (const auto& disk : hb.disks()) {
        REQUIRE(devices.insert(disk.disk_id()).second);
        if (disk.disk_id() == "hdd-cache") REQUIRE(disk.capacity_bytes() == cache_bytes);
        else if (disk.disk_id() == "disc") {
            REQUIRE(disk.capacity_bytes() == disc_bytes * config.total_disc_count);
            REQUIRE(disk.free_bytes() == disc_bytes * (config.total_disc_count - 1));
        } else REQUIRE(disk.disk_id().rfind("optical-drive-", 0) == 0);
    }
    REQUIRE(devices.count("hdd-cache") && devices.count("disc") && devices.size() == 2 + config.drive_count);
    const auto report = scheduler.LibraryStatusSnapshot();
    const auto& st = report.status();
    REQUIRE(report.node_id() == config.node_id && st.observed() && st.total_slots() == config.slot_count);
    REQUIRE(st.local_disc_count() == config.total_disc_count && st.recorded_disc_count() == 1);
    REQUIRE(st.blank_disc_count() == config.total_disc_count - 1 && st.recording_disc_count() == 0);
    REQUIRE(st.staging_capacity_bytes() == cache_bytes && st.busy_drives() == 0);
    REQUIRE(scheduler.node_metrics_calls == 0);
    std::cerr << "PASS real server registration, restored inventory, heartbeat and graceful SIGTERM/SIGINT exit\n";
}

void RejectedRequests(Node& node) {
    brpc::Channel channel;
    REQUIRE(channel.Init(node.address.c_str(), nullptr) == 0);
    zb::rpc::OpticalNodeService_Stub stub(&channel);
    brpc::Controller controller;
    zb::rpc::SendArchiveMetadataRequest empty;
    zb::rpc::ArchiveReply ack;
    stub.SendArchiveMetadata(&controller, &empty, &ack, nullptr);
    REQUIRE(!controller.Failed() && ack.has_status() && ack.status().code() == zb::rpc::MDS_INVALID_ARGUMENT);
    zb::rpc::PrepareReadRequest prepare;
    zb::rpc::PrepareReadReply reply;
    controller.Reset();
    stub.PrepareRead(&controller, &prepare, &reply, nullptr);
    REQUIRE(!controller.Failed() && reply.status().code() == zb::rpc::OPTICAL_INVALID_ARGUMENT);
    prepare.set_request_id("absent-session");
    prepare.set_inode_id(11);
    prepare.set_image_id("img-1");
    prepare.set_disk_id("optical-disk-1");
    controller.Reset();
    stub.PrepareRead(&controller, &prepare, &reply, nullptr);
    REQUIRE(!controller.Failed() && reply.status().code() == zb::rpc::OPTICAL_NOT_FOUND);
    REQUIRE(!reply.task_id() && !node.Inventory().background_tasks && !node.Inventory().pending_archive_batches);
    std::cerr << "PASS invalid batch, missing fields and unknown event session\n";
}

// 刻录流已落到仿真盘，但尚未等到完成时刻，不能把文件存在当作成功回执。
void InterruptedBurn(OpticalNodeConfig config, const Corpus& corpus) {
    {
        auto slow = config;
        slow.burn_fixed_seconds = 30;
        Node node(slow);
        node.Submit(corpus, 6, {14});
        Wait("unconfirmed disc file", [&] {
            if (node.Inventory().disc_burning != 1) return false;
            for (const auto& file : fs::directory_iterator(node.root / "disc_sim"))
                if (file.path().extension() == ".vdisc") return true;
            return false;
        });
        REQUIRE(node.service.ListArchivedImages().empty());
        REQUIRE(node.Inventory().staging_write_bytes > 0);
    }
    Node node(config);
    node.WaitBurn();
    CheckInventory(node, corpus, {14});
    const auto image = node.Entry(14, sliced);
    client::OpticalReadClient reader;
    Prepared p(reader, node, image, 14, sliced);
    p.Open();
    p.Verify(corpus);
    p.Release();
    node.CheckIdle(1, image.location.image_size_bytes);
    std::cerr << "PASS interrupted burn, index recovery and read-back\n";
}

void Run(const fs::path& work) {
    CheckRuntimeStateCodec();
    TerminalRetention();
    MissingVolumeReads(work / "missing");
    Corpus corpus;
    Generate(corpus);
    FakeRealNodeService real(&corpus);
    LocalServer hot(&real);
    FakeSchedulerService scheduler;
    scheduler.node_address = hot.Address();
    LocalServer directory(&scheduler);
    const auto config = Config(work, directory.Address());
    TaskLogRetention(config);
    std::cerr << "disc=" << disc_bytes << " volume=" << volume << " frame=" << frame
              << " raw_cache=" << config.max_raw_cache_bytes << " work=" << work << '\n';
    {
        Node node(config);
        RejectedRequests(node);
        node.Submit(corpus, 1, {11, 12}, false);
        node.Submit(corpus, 2, {13, 14, 15}, false);
        node.Submit(corpus, 3, {});
        node.WaitBurn();
        REQUIRE(real.resolve_calls == 5 && real.read_calls > 120 && scheduler.get_cluster_view_calls > 0);
        const auto images = node.service.ListArchivedImages();
        REQUIRE(images.size() == 2 && images[0].location.disk_id == images[1].location.disk_id);
        REQUIRE(fs::is_empty(node.root / "image"));
        std::cerr << "PASS multi-batch archive, separate end marker, pack, burn, index and space release\n";
        CheckInventory(node, corpus, {11, 12, 13, 14, 15});
        CorruptRead(node, node.Entry(14, sliced));
        SharedReads(node, corpus);
        SessionLimits(node, corpus);
    }
    // 33 次短读和一次摘要不符分别只留一个最终调卷失败。
    const auto logs = TaskLogs(config.archive_root);
    REQUIRE(logs.find("type=CD_READ state=FAILED count=2 ") != std::string::npos);
    REQUIRE(logs.find("type=READ state=FINISH count=") != std::string::npos);
    REQUIRE(logs.find("type=CD_READ state=FINISH count=") != std::string::npos);
    REQUIRE(logs.find("type=DISC_BURN state=FINISH state_changed_at=") != std::string::npos);
    REQUIRE(logs.find("type=ARCHIVE_FLUSH state=FINISH state_changed_at=") != std::string::npos);
    REQUIRE(logs.find("type=READ state=FINISH state_changed_at=") == std::string::npos);
    std::cerr << "PASS shutdown flushes read summaries and individual burn and archive flush records\n";
    IdleSessions(config, corpus);
    Restart(config, corpus);
    Reporting(work, config, scheduler);
    auto limited = config;
    limited.archive_root = work / "limited";
    LimitedCache(limited, corpus);
    auto recovery = config;
    recovery.archive_root = work / "report";
    ReportRecovery(recovery, corpus);
    auto interrupted = config;
    interrupted.archive_root = work / "interrupted";
    InterruptedBurn(interrupted, corpus);
    auto spanning_config = config;
    spanning_config.archive_root = work / "cross";
    CrossDisc(spanning_config, corpus, real);
}
} // namespace

int main() {
    auto work = (fs::temp_directory_path() / "zb-optical-full-XXXXXX").string();
    if (!::mkdtemp(work.data())) {
        std::perror("mkdtemp");
        return 2;
    }
    const auto start = std::chrono::steady_clock::now();
    try {
        Run(work);
        fs::remove_all(work);
        const auto duration = std::chrono::steady_clock::now() - start;
        std::cerr << "PASS optical_node_full_test elapsed="
                  << std::chrono::duration_cast<std::chrono::seconds>(duration).count() << "s\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL " << e.what() << "\nretained " << work << '\n';
        return 1;
    }
}
