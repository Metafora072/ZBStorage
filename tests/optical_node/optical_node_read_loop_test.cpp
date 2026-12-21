// 独立入口，见 tests/optical_node/README.md。节点与读客户端通过回环 brpc 通信。
#include "fake_client.h"
#include "fake_services.h"
#include "client/optical/OpticalReadClient.h"
#include "data_node/optical_node/service/BrpcOpticalNodeService.h"
#include "data_node/optical_node/service/OpticalStorageServiceImpl.h"
#include "utils/sha256.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <map>
#include <random>
#include <set>
#include <stdexcept>
#include <thread>
#include <sys/stat.h>
#include <unistd.h>

namespace {
using namespace std::chrono_literals;
using namespace zb::optical_node;
using namespace zb::optical_node::test;
namespace client = zb::client::optical;
namespace fs = std::filesystem;
using Image = optical_node_manager::OpticalNodeManager::ArchivedImage;
using Status = zb::rpc::OpticalStatusCode;
constexpr uint64_t MiB = 1ULL << 20;
constexpr uint64_t volume = 100 * MiB;
constexpr uint64_t frame = 64 * MiB * 100 / 10240;
constexpr uint64_t unit = MiB;
constexpr uint64_t large = 227 * MiB + 173;
constexpr uint64_t sliced = 5 * MiB + 37;

#define CHECK(expr) do { if (!(expr)) throw std::runtime_error( \
    "line " + std::to_string(__LINE__) + " " #expr); } while (false)

template<typename Predicate>
void Wait(const std::string& what, Predicate done) {
    const auto limit = std::chrono::steady_clock::now() + 40s;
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
        CHECK(::stat(path.c_str(), &disc) == 0);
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
        const auto deadline = std::chrono::steady_clock::now() + 10s;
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
void Generate(Corpus& corpus, const fs::path& dir) {
    fs::create_directory(dir);
    std::ofstream manifest(dir / "manifest.tsv");
    const std::map<uint64_t, uint64_t> lengths{
        {11, 311111}, {12, 811111}, {13, 0}, {14, sliced},
        {15, 115 * MiB + 879}, {16, large}, {17, 78 * MiB + 7}};
    std::mt19937_64 random(20261220);
    std::vector<uint64_t> block(unit / sizeof(uint64_t));
    for (auto [id, size] : lengths) {
        const auto count = (size + unit - 1) / unit;
        manifest << id << '\t' << size << '\t' << unit << '\t' << count
                 << "\treal-1\tdisk0\t0\t" << dir.string() << '\n';
        for (uint64_t i = 0; i < count; ++i) {
            std::generate(block.begin(), block.end(), [&] { return random(); });
            std::ofstream file(dir / ("obj-" + std::to_string(id) + "-" + std::to_string(i) + ".dat"),
                               std::ios::binary);
            CHECK(file.write(reinterpret_cast<const char*>(block.data()), std::min(unit, size - i * unit)));
        }
    }
    manifest.close();
    std::string error;
    if (!corpus.LoadObjects(dir, &error)) throw std::runtime_error(error);
    CHECK(corpus.files().size() == lengths.size());
}

OpticalNodeConfig Config(const fs::path& root, const std::string& scheduler) {
    OpticalNodeConfig c;
    c.node_id = "optical-loop";
    c.node_address = "127.0.0.1:0";
    c.scheduler_addr = scheduler;
    c.archive_root = root;
    c.volume_size_bytes = c.burn_image_size_bytes = volume;
    c.slice_bytes = frame;
    c.slice_threshold_bytes = c.max_raw_cache_bytes = c.read_index_cache_bytes = 4 * frame;
    c.disc_capacity_bytes = 10240 * MiB;
    c.standard_images_per_disc = 100;
    c.capacity_in_images = 1000;
    c.max_write_images = 128;
    c.drive_count = c.arm_count = 2;
    c.read_worker_thread_count = c.write_worker_thread_count = 4;
    // 保留预测时刻和实际流式 I/O，只缩短模拟机械动作和传输时间。
    c.rack_rows = c.rack_cols = c.rack_depth = 1;
    c.grasp_seconds = c.drive_load_seconds = c.drive_eject_seconds = 0.005;
    c.read_fixed_seconds = 0.35;
    c.burn_fixed_seconds = 0.15;
    c.read_bandwidth_mbps = c.burn_bandwidth_mbps = 800;
    return c;
}

struct Node {
    const fs::path root;
    OpticalStorageServiceImpl service;
    BrpcOpticalNodeService api;
    std::unique_ptr<LocalServer> server;
    const std::string address;

    explicit Node(const OpticalNodeConfig& config)
        : root(config.archive_root), service(config), api(&service),
          server(std::make_unique<LocalServer>(&api)), address(server->Address()) {
        service.ConfigureReplication(config.node_id, config.node_id, false, true, "", "",
                                     config.replication_timeout_ms);
        if (!service.IsArchiveEngineReady()) throw std::runtime_error(service.GetArchiveStatusDetail());
    }

    ~Node() {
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

    void Submit(const Corpus& corpus, uint64_t batch, std::initializer_list<uint64_t> ids) {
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
        if (!mds.SendBatch(batch, files, &error, true)) throw std::runtime_error(error);
    }

    void WaitBurn(size_t previous = 0) {
        Wait("archive and burn", [&] {
            const auto inv = service.GetLibraryInventory();
            for (const auto& task : service.ListArchiveTasks())
                if (task.is_failed_terminal) throw std::runtime_error(task.last_error_detail);
            const auto detail = service.GetArchiveStatusDetail();
            if (detail.find("last_archive_error=") != std::string::npos) throw std::runtime_error(detail);
            return inv.staging_valid && !inv.pending_archive_batches && !inv.pending_write_tasks &&
                   !inv.staging_write_bytes && !inv.disc_burning && service.ListArchivedImages().size() > previous;
        });
    }

    // 只从已完成刻录的索引和卷内记录取入口，跨卷时逐卷核对分片范围。
    Image Entry(uint64_t id, uint64_t size) {
        Image entry{};
        std::map<uint32_t, volumemanager::FileMetadata> parts;
        for (const auto& image : service.ListArchivedImages()) {
            CHECK(image.location.offset_in_disc > 0 && image.location.image_size_bytes <= volume);
            std::vector<volumemanager::FileMetadata> files;
            std::string error;
            if (!service.ReadArchivedImageFiles(image, &files, &error)) throw std::runtime_error(error);
            for (const auto& f : files) {
                if (f.inode_id != id) continue;
                CHECK(f.total_file_size == size && parts.emplace(f.slice_start, f).second);
                if (!f.IsFrontFragment()) {
                    CHECK(!entry.volume_id);
                    entry = image;
                }
            }
        }
        CHECK(entry.volume_id);
        uint64_t bytes = 0;
        uint32_t next = 0;
        std::vector<uint64_t> volumes;
        for (const auto& [start, f] : parts) {
            CHECK(start == next);
            bytes += f.file_size;
            next = f.slice_end;
            volumes.push_back(f.volume_id);
        }
        CHECK(bytes == size && volumes.back() == entry.volume_id);
        if (parts.size() > 1) CHECK(volumes == parts.rbegin()->second.volume_table);
        return entry;
    }

    void CheckCache(const Image& image) {
        const auto& loc = image.location;
        CHECK(fs::file_size(cache(image)) == loc.image_size_bytes);
        std::ifstream source(disc(image), std::ios::binary), cached(cache(image), std::ios::binary);
        source.seekg(loc.offset_in_disc);
        std::string a(MiB, 0), b(MiB, 0);
        for (uint64_t i = 0; i < loc.image_size_bytes; i += MiB) {
            auto count = std::min(MiB, loc.image_size_bytes - i);
            CHECK(source.read(a.data(), count) && cached.read(b.data(), count));
            CHECK(a.compare(0, count, b, 0, count) == 0);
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
        CHECK(io.read_operations == reads && io.read_bytes == bytes && !io.active_requests);
        uint64_t allocated = 0;
        for (const auto& e : fs::directory_iterator(root / "image")) {
            struct stat st{};
            CHECK(e.path().extension() == ".vimg" && !::stat(e.path().c_str(), &st));
            allocated += uint64_t(st.st_blocks) * 512;
        }
        const auto inv = service.GetLibraryInventory();
        CHECK(inv.staging_valid && inv.staging_used_bytes == allocated && inv.staging_read_bytes == allocated);
    }
};

// 逐卷经 RPC 翻页。前卷返回空页，尾卷和完整文件各出现一次，按源对象顺序核对摘要。
void CheckInventory(Node& node, const Corpus& corpus, std::set<uint64_t> expected) {
    brpc::Channel channel;
    brpc::ChannelOptions options;
    options.timeout_ms = 5000;
    options.max_retry = 0;
    CHECK(channel.Init(node.address.c_str(), &options) == 0);
    zb::rpc::OpticalNodeService_Stub stub(&channel);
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
        CHECK(reply.has_status());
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
            CHECK(!page.snapshot_token().empty() && page.files_size() <= 1);
            if (page.files_size() == 0) {
                CHECK(!request.offset() && !page.has_more());
                break;
            }
            const auto& file = page.files(0);
            const auto id = file.inode_id();
            CHECK(expected.erase(id) == 1 && file.payload_sha256().empty());
            CHECK(file.size() == corpus.Find(id)->file_size);
            CHECK(node.Entry(id, file.size()).volume_id == image.volume_id);
            std::string source;
            CHECK(corpus.ReadFileContent(id, &source));
            optical_node_manager::Sha256 hash;
            hash.Update(reinterpret_cast<const uint8_t*>(source.data()), source.size());
            const auto digest = query(id);
            CHECK(digest.snapshot_token() == page.snapshot_token() && digest.files_size() == 1);
            CHECK(digest.files(0).inode_id() == id && digest.files(0).payload_sha256().size() == 64);
            CHECK(digest.files(0).payload_sha256() == hash.FinalHex());
            if (!page.has_more()) break;
            CHECK(page.next_offset() == request.offset() + 1);
            request.set_offset(page.next_offset());
            request.set_snapshot_token(page.snapshot_token());
        }
    }
    CHECK(expected.empty() && fs::is_empty(node.root / "read") && fs::is_empty(node.root / "image"));
    std::cerr << "PASS paginated archive entries, logical sizes and whole-file digests\n";
}

void CheckInvalidFragments(Node& node, const Image& tail) {
    std::vector<volumemanager::FileMetadata> records;
    std::string error;
    CHECK(node.service.ReadArchivedImageFiles(tail, &records, &error));
    CHECK(records.size() == 1 && records.front().volume_table.size() == 3);
    auto& file = records.front();
    auto reject = [&] {
        std::string digest = "stale";
        CHECK(!node.service.HashArchivedFile(tail, file, &digest, &error));
        CHECK(digest.empty() && !error.empty());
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
        CHECK(ready.wait_for(40s) == std::future_status::ready);
        const auto done = ready.get();
        CHECK(!done.error && done.file.handle.value == handle.value && done.file.size == file.file_size);
        opened = reader.Open(file.inode_id, file.file_version);
    }
    void Verify(const Corpus& corpus) {
        std::string expected;
        CHECK(corpus.ReadFileContent(file.inode_id, &expected));
        std::string got(5 * MiB + 13, 0);
        auto range = [&](uint64_t offset, size_t len) {
            size_t want = offset < expected.size() ? std::min(len, expected.size() - offset) : 0;
            CHECK(reader.Read(opened, offset, len, got.data()) == want);
            CHECK(!want || !expected.compare(offset, want, got, 0, want));
        };
        range(0, 0);
        range(frame - 7, 101);
        range(100 * MiB - frame - 1000, 2 * frame);
        range(expected.size(), 1);
        range(expected.size() + 1, 9);
        for (uint64_t offset = 0; offset < expected.size(); offset += got.size()) range(offset, got.size());
    }
    void Release() {
        reader.Close(opened);
        reader.Release(handle);
    }
};

void SharedReads(Node& node, const Corpus& corpus) {
    const auto image = node.Entry(14, sliced);
    for (uint64_t id : {11, 12, 13})
        CHECK(node.Entry(id, corpus.Find(id)->file_size).volume_id == image.volume_id);
    CHECK(!fs::exists(node.cache(image)));
    client::OpticalReadClient a, b;
    Prepared first(a, node, image, 14, sliced), second(b, node, image, 14, sliced);
    Prepared small(a, node, image, 11, 311111), other(b, node, image, 12, 811111);
    Prepared empty(b, node, image, 13, 0);
    CHECK(a.Prepare(first.file, "/loop/14").value == first.handle.value);
    Wait("partial image", [&] { return node.HasPartial(); });
    CHECK(!fs::exists(node.cache(image)) && first.ready.wait_for(0s) == std::future_status::timeout);
    CHECK(node.service.GetLibraryInventory().staging_read_bytes >= image.location.image_size_bytes);
    first.Open();
    second.Open();
    small.Open();
    other.Open();
    empty.Open();
    node.CheckCache(image);
    const auto path = node.root / "read" / volumemanager::FileIdName(image.volume_id, 14);
    CHECK(fs::is_directory(path));
    first.Verify(corpus);
    first.Release();
    CHECK(fs::exists(path));
    b.Release(second.handle);
    CHECK(fs::exists(path));
    second.Verify(corpus);
    b.Close(second.opened);
    CHECK(!fs::exists(path));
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
        CHECK(client.SubscribeReadEvents("loop-probe", &session, &status, &error));
        CHECK(status == zb::rpc::OPTICAL_OK && session);
    }
    uint64_t Submit(const Image& image, const std::string& request, uint64_t inode, uint64_t size) {
        uint64_t id = 0;
        CHECK(client.PrepareRead(session, request, inode, "optical-disk-" + image.location.disk_id,
                                 "img-" + std::to_string(image.volume_id), size, &id, &status, &error));
        CHECK(status == zb::rpc::OPTICAL_OK && id);
        return id;
    }
    uint64_t Acquire(uint64_t id, uint64_t expected, Status result = zb::rpc::OPTICAL_OK) {
        uint64_t handle = 0, size = 0;
        uint32_t limit = 0;
        Wait("AcquireReadSession " + std::to_string(id), [&] {
            CHECK(client.AcquireReadSession(id, &handle, &size, &limit, &status, &error));
            return status != zb::rpc::OPTICAL_NOT_READY;
        });
        if (status != result) throw std::runtime_error("unexpected acquire status " + std::to_string(status) + " " + error);
        if (status == zb::rpc::OPTICAL_OK) CHECK(handle && size == expected && limit == 4 * MiB);
        else CHECK(!handle);
        return handle;
    }
    void Read(uint64_t handle, const Corpus& corpus, uint64_t inode) {
        std::string expected, actual;
        CHECK(corpus.ReadFileContent(inode, &expected));
        bool eof = false;
        do {
            const auto offset = actual.size();
            uint64_t count = 0;
            CHECK(client.ReadPreparedFile(handle, offset, 4 * MiB, &actual, &count, &eof, &status, &error));
            CHECK(status == zb::rpc::OPTICAL_OK && count == actual.size() - offset);
            CHECK(eof == (actual.size() == expected.size()) && (count || eof));
        } while (!eof);
        CHECK(actual == expected);
    }
    void Release(uint64_t id, uint64_t handle) {
        CHECK(client.ReleasePreparedRead(id, &status, &error) && status == zb::rpc::OPTICAL_OK);
        CHECK(client.ReleaseReadSession(handle, &status, &error) && status == zb::rpc::OPTICAL_OK);
    }
};

void CorruptRead(Node& node, const Image& image) {
    Probe probe(node);
    const auto gate = std::make_shared<MediaGate>(node.disc(image), image.location.offset_in_disc, true);
    std::atomic_store(&media_gate, gate);
    const auto interrupted = probe.Submit(image, "short", 14, sliced);
    probe.Acquire(interrupted, sliced, zb::rpc::OPTICAL_INTERNAL_ERROR);
    std::atomic_store(&media_gate, std::shared_ptr<MediaGate>{});
    CHECK(gate->calls > 1 && probe.client.DrainReadReady().empty() && !fs::exists(node.cache(image)));
    node.CheckIdle(gate->calls, gate->calls * MiB);
    std::cerr << "PASS interrupted transfer, retries exhausted, no partial publication\n";
    // 只改本次测试临时光盘的一个载荷字节。传输长度正确，失败必须来自摘要检查。
    std::fstream disc(node.disc(image), std::ios::binary | std::ios::in | std::ios::out);
    const auto pos = image.location.offset_in_disc + image.location.image_size_bytes - 1;
    disc.seekg(pos);
    const auto saved = disc.get();
    CHECK(saved != EOF);
    disc.seekp(pos).put(static_cast<char>(saved ^ 1)).flush();
    CHECK(disc.good());
    const auto id = probe.Submit(image, "bad-sha", 14, sliced);
    probe.Acquire(id, sliced, zb::rpc::OPTICAL_INVALID_ARGUMENT);
    CHECK(probe.client.DrainReadReady().empty() && !fs::exists(node.cache(image)));
    node.CheckIdle(1, image.location.image_size_bytes);
    disc.seekp(pos).put(static_cast<char>(saved)).flush();
    CHECK(disc.good());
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
        CHECK(probe.client.WaitReadReady("held", &ready, 5000) && ready.task_id == held);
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
        CHECK(!fs::exists(node.cache(front)));
        CHECK(probe.client.DrainReadReady().empty());
    }
    const fs::path root(config.archive_root);
    CHECK(fs::exists(root / "log/runtime_state_snapshot"));
    for (const auto& item : fs::directory_iterator(root / "image")) CHECK(item.path().extension() != ".part");
    config.read_fixed_seconds = 0.1;
    Node node(config);
    CHECK(node.service.GetArchiveStatusDetail().find("runtime state restored") != std::string::npos);
    Probe probe(node);
    const auto fresh = probe.Acquire(held, 311111);
    CHECK(fresh != original);
    CHECK(probe.client.ReleaseReadSession(original, &probe.status, &probe.error));
    CHECK(probe.status == zb::rpc::OPTICAL_NOT_FOUND);
    probe.Read(fresh, corpus, 11);
    probe.Release(held, fresh);
    const auto resumed = probe.Acquire(pending, corpus.Find(15)->file_size);
    probe.Read(resumed, corpus, 15);
    probe.Release(pending, resumed);
    CHECK(probe.client.DrainReadReady().empty());
    const auto images = node.service.ListArchivedImages();
    CHECK(images.size() == 2);
    for (const auto& i : images) node.CheckCache(i);
    node.CheckIdle(1, images.front().location.image_size_bytes);
    std::cerr << "PASS shutdown in predicted wait, READY takeover, original pending ID, stale handle rejection\n";
}

void LimitedCache(OpticalNodeConfig c, const Corpus& corpus) {
    c.disc_capacity_bytes = 101 * MiB;
    c.standard_images_per_disc = 1;
    c.capacity_in_images = 4;
    c.max_write_images = 3;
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
        CHECK(images.size() == 3 && discs.size() == 3 && fs::is_empty(node.root / "image"));
        CHECK(total > 2 * volume);
        CheckInventory(node, corpus, {16});
        CheckInvalidFragments(node, tail);
        std::cerr << "PASS cross-disc archive volumes=" << images.size() << " discs=" << discs.size()
                  << " logical_bytes=" << large << '\n';
    }
    // 在同一已刻录介质上分别用一个和两个标准卷的缓存读回。第二轮沿用已有驻留镜像。
    for (unsigned slots : {1, 2}) {
        c.capacity_in_images = slots;
        c.max_write_images = 1;
        c.drive_count = slots;
        c.read_index_cache_bytes = slots == 1 ? 4 * frame : 0;
        Node node(c);
        uint64_t cached = 0;
        size_t hits = 0;
        for (const auto& i : node.service.ListArchivedImages()) {
            if (fs::exists(node.cache(i))) {
                cached += i.location.image_size_bytes;
                ++hits;
            }
        }
        CHECK(hits == slots - 1);
        client::OpticalReadClient reader;
        Prepared p(reader, node, tail, 16, large);
        Wait("cross-volume ready", [&] {
            const auto inv = node.service.GetLibraryInventory();
            CHECK(inv.staging_valid && inv.staging_used_bytes <= slots * volume && inv.drive_busy <= slots);
            return p.ready.wait_for(0s) == std::future_status::ready;
        });
        p.Open();
        p.Verify(corpus);
        p.Release();
        node.CheckIdle(3 - hits, total - cached);
        CHECK(node.service.GetLibraryInventory().staging_used_images == slots);
        std::cerr << "PASS full byte comparison, cross-slice ranges, EOF and eviction cache_slots=" << slots << '\n';
    }

    // 仅在测试节点已停止后丢弃本次生成的镜像缓存，模拟冷启动。所有盘片和快照保留。
    const auto cache = fs::path(c.archive_root) / "image";
    for (const auto& item : fs::directory_iterator(cache)) {
        CHECK(item.path().extension() == ".vimg");
        fs::remove(item.path());
    }
    {
        Node node(c);
        const auto images = node.service.ListArchivedImages();
        CHECK(images.size() == 3 && images.back().volume_id == tail.volume_id);
        const auto gate = std::make_shared<MediaGate>(
            node.disc(images.front()), images.front().location.offset_in_disc, false);
        std::atomic_store(&media_gate, gate);
        client::OpticalReadClient reader;
        Prepared p(reader, node, tail, 16, large);
        Wait("first front paused, second front published", [&] {
            return gate->calls && fs::exists(node.cache(images[1]));
        });
        CHECK(!gate->timed_out && !fs::exists(node.cache(images[0])) && node.HasPartial());
        CHECK(p.ready.wait_for(0s) == std::future_status::timeout);
        gate->released = true;
        p.Open();
        CHECK(!gate->timed_out && gate->calls == 1);
        std::atomic_store(&media_gate, std::shared_ptr<MediaGate>{});
        p.Verify(corpus);
        p.Release();
        node.CheckIdle(3, total);
        node.CheckCache(images[0]);
        node.CheckCache(images[1]);
        std::cerr << "PASS concurrent transfers and out-of-order front volumes\n";
    }

    // 78 MiB 的在刻卷和尾卷无法共存。单光驱必须能在读池等待时完成刻录并唤醒调卷。
    c.capacity_in_images = c.drive_count = 1;
    c.burn_fixed_seconds = 1.5;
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
    CHECK(p.ready.wait_for(50ms) == std::future_status::timeout && !node.HasPartial());
    node.WaitBurn(3);
    p.Open();
    p.Verify(corpus);
    p.Release();
    node.CheckIdle(3, total);
    std::cerr << "PASS single-drive read resumes after competing burn frees cache\n";
}

void Run(const fs::path& work) {
    Corpus corpus;
    Generate(corpus, work / "objects");
    FakeRealNodeService real(&corpus);
    LocalServer hot(&real);
    FakeSchedulerService scheduler;
    scheduler.node_address = hot.Address();
    LocalServer directory(&scheduler);
    const auto config = Config(work / "normal", directory.Address());
    std::cerr << "volume=" << volume << " frame=" << frame << " cache=" << config.max_raw_cache_bytes << '\n';
    {
        Node node(config);
        node.Submit(corpus, 1, {11, 12, 13, 14, 15});
        node.WaitBurn();
        CHECK(real.resolve_calls == 5 && real.read_calls > 120 && scheduler.get_cluster_view_calls > 0);
        const auto images = node.service.ListArchivedImages();
        CHECK(images.size() == 2 && images[0].location.disk_id == images[1].location.disk_id);
        CHECK(fs::is_empty(node.root / "image"));
        std::cerr << "PASS archive through RPC, pack, burn, index and write space release\n";
        CheckInventory(node, corpus, {11, 12, 13, 14, 15});
        CorruptRead(node, node.Entry(14, sliced));
        SharedReads(node, corpus);
    }
    Restart(config, corpus);
    LimitedCache(Config(work / "limited", directory.Address()), corpus);
}
} // namespace

int main() {
    auto work = (fs::temp_directory_path() / "zb-optical-read-XXXXXXXX").string();
    if (!::mkdtemp(work.data())) return 2;
    try {
        Run(work);
        fs::remove_all(work);
        std::cerr << "PASS optical node 100 MiB read loop\n";
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "FAIL " << e.what() << "\nretained " << work << '\n';
        return 1;
    }
}
