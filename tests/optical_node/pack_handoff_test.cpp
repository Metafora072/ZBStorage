// 独立交接和后台结果测试。用 V4 序列化器构造输入，无需启动归档服务或光驱。
// mgr=src/data_node/optical_node/optical_node_manager
// c++ -std=gnu++17 -pthread -I"$mgr" "$mgr"/space_manager/space_manager.cpp "$mgr"/utils/sha256.cpp "$mgr"/volume_manager/{serializer,slice_volume_planner,volume_bundle,async_file_io,utils}.cpp tests/optical_node/pack_handoff_test.cpp -Wl,--wrap=fsync -lz -lcrypto -o build/pack_handoff_test
// build/pack_handoff_test
#include "optical_node_manager_classes.h"
#include "pack_test_bundle.h"
#include "space_manager/space_manager.h"
#include "utils/sha256.h"
#include "volume_manager/serializer.h"
#include "volume_manager/volume_manager.h"

#include <array>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace fs = std::filesystem;
using namespace volumemanager;

static int fail_sync_at = 0;
extern "C" int __real_fsync(int fd);
extern "C" int __wrap_fsync(int fd) {
    if (fail_sync_at > 0 && --fail_sync_at == 0) {
        errno = EIO;
        return -1;
    }
    return __real_fsync(fd);
}

namespace {

#define CHECK(expr) do { if (!(expr)) throw std::runtime_error( \
    "line " + std::to_string(__LINE__) + " " #expr); } while (false)

constexpr uint64_t capacity = 1ULL << 20;
using optical_test::Form;

fs::path NewRoot() {
    auto pattern = (fs::temp_directory_path() / "pack-handoff-XXXXXX").string();
    CHECK(::mkdtemp(pattern.data()) != nullptr);
    return pattern;
}

struct Fixture {
    fs::path root = NewRoot();
    fs::path temp = root / "temp";
    fs::path meta = root / "meta";
    fs::path image = root / "image";
    space_manager::SpaceManager space{image.string(), {}};
    optical_node_manager::PackHandoff handoff;

    Fixture() {
        fs::create_directory(temp);
        fs::create_directory(meta);
        CHECK(Restart() == ErrorCode::SUCCESS);
    }
    ~Fixture() {
        handoff.Close();
        std::error_code ec;
        fs::remove_all(root, ec);
    }

    ErrorCode Restart(uint64_t limit_bytes = 8 * capacity) {
        handoff.Close();
        CHECK(space.RebuildManagementTable() == ErrorCode::SUCCESS);
        CHECK(space.SetCapacityInBytes(limit_bytes) == ErrorCode::SUCCESS);
        return handoff.Open(space, temp.string() + "/", meta.string() + "/", capacity);
    }

    PackReport Publish(uint64_t id, Form form = Form::Whole) {
        return optical_test::Publish(temp, capacity, id, form);
    }
};

void RestorePublishedReport() {
    Fixture f;
    const std::atomic<bool> stop{false};
    optical_node_manager::PackResultProcessor processor(f.handoff, f.space, stop);
    uint64_t id = 91;
    for (auto form : {Form::Front, Form::Tail, Form::Empty, Form::Whole, Form::MultiFrame}) {
        const auto report = f.Publish(id++, form);
        PackReport recovered{};
        CHECK(processor.RestorePublished(report.volume_path, report.volume_id, recovered) == ErrorCode::SUCCESS);
        CHECK(recovered.inode_ids == report.inode_ids && recovered.handoff_crc == report.handoff_crc);
        CHECK(recovered.file_count == report.file_count && recovered.image_size == report.image_size);
        CHECK(f.handoff.Accept(recovered) == ErrorCode::SUCCESS);
    }
    CHECK(f.handoff.PendingCount() == 5);
}

void OrderedDelivery() {
    Fixture f;
    auto front = f.Publish(91, Form::Front);
    auto tail = f.Publish(12, Form::Tail);
    auto empty = f.Publish(5, Form::Empty);
    CHECK(f.handoff.Accept(front) == ErrorCode::SUCCESS);
    CHECK(f.handoff.Accept(tail) == ErrorCode::SUCCESS);
    CHECK(f.handoff.Accept(empty) == ErrorCode::SUCCESS);
    CHECK(!fs::exists(front.volume_path) && fs::exists(f.meta / "pack_91.state"));
    CHECK(f.handoff.Accept(front) == ErrorCode::SUCCESS);
    CHECK(f.space.GetWriteImageCount() == 3 && f.handoff.PendingCount() == 3);
    // 回调返回后，前卷已明确无需上报，尾卷和空文件已带有各自的上报名单。
    const auto first = f.handoff.WaitPop();
    const auto second = f.handoff.WaitPop();
    const auto third = f.handoff.WaitPop();
    CHECK(first && first->inode_ids && first->inode_ids->empty());
    CHECK(second && second->inode_ids && *second->inode_ids == tail.inode_ids);
    CHECK(third && third->inode_ids && *third->inode_ids == empty.inode_ids);
    CHECK(f.Restart() == ErrorCode::SUCCESS);
    CHECK(f.handoff.PendingCount() == 3);
    uint64_t sequence = 0;
    for (const auto* report : {&front, &tail, &empty}) {
        const auto task = f.handoff.WaitPop();
        CHECK(task && task->sequence == ++sequence && task->volume_id == report->volume_id);
        CHECK(task->image_size == report->image_size && task->file_count == report->file_count);
        CHECK(!task->inode_ids.has_value());
    }
    CHECK(f.handoff.Accept(tail) == ErrorCode::SUCCESS && f.handoff.PendingCount() == 0);
    auto next = f.Publish(8);
    CHECK(f.handoff.Accept(next) == ErrorCode::SUCCESS);
    CHECK(f.handoff.WaitPop()->sequence == 4);
}

void RejectInvalidReports() {
    Fixture f;
    PackReport failure{};
    failure.result = ErrorCode::WRITE_FAILED;
    CHECK(f.handoff.Accept(failure) == failure.result && !f.handoff.LastFailure().empty());
    auto good = f.Publish(8);
    auto bad = good;
    bad.volume_id = 0;
    CHECK(f.handoff.Accept(bad) == ErrorCode::INVALID_VOLUME_ID);
    bad = good;
    bad.volume_path = (f.root / "8").string();
    CHECK(f.handoff.Accept(bad) == ErrorCode::INVALID_PATH);
    bad = good;
    bad.inode_ids.clear();
    CHECK(f.handoff.Accept(bad) == ErrorCode::INVALID_VOLUME_FORMAT);
    bad = good;
    ++bad.inode_ids.front();
    CHECK(f.handoff.Accept(bad) == ErrorCode::INVALID_VOLUME_FORMAT);
    bad = good;
    ++bad.image_size;
    CHECK(f.handoff.Accept(bad) == ErrorCode::INVALID_VOLUME_FORMAT);
    // 上报只带校验值。改动落盘的二进制全局元数据也必须被拒绝。
    std::fstream meta(f.temp / "8/volume.meta", std::ios::binary | std::ios::in | std::ios::out);
    meta.seekp(200);
    meta.put('y').flush();
    CHECK(f.handoff.Accept(good) == ErrorCode::INVALID_VOLUME_FORMAT);
    meta.seekp(200);
    meta.put('\0');
    meta.close();
    fs::resize_file(f.temp / "8/manifest", 4 * sizeof(uint64_t));
    CHECK(f.handoff.Accept(good) == ErrorCode::INVALID_VOLUME_FORMAT);
    std::ofstream(f.temp / "8/manifest", std::ios::binary) << "invalid";
    CHECK(f.handoff.Accept(good) == ErrorCode::INVALID_VOLUME_FORMAT);
    CHECK(f.handoff.PendingCount() == 0 && f.space.GetWriteImageCount() == 0);
    CHECK(fs::is_empty(f.meta) && fs::is_directory(good.volume_path));
}

void SyncFailures() {
    // 依次故障注入到意图文件、意图父目录、镜像目录、暂存目录和确认父目录。
    for (int cut = 1; cut <= 5; ++cut) {
        Fixture f;
        const auto report = f.Publish(17);
        fail_sync_at = cut;
        CHECK(f.handoff.Accept(report) == ErrorCode::IO_ERROR && fail_sync_at == 0);
        CHECK(f.handoff.PendingCount() == 0);
        CHECK(fs::exists(report.volume_path) == (cut < 3));
        CHECK(f.space.HasWriteBundle(17) == (cut >= 3));
        CHECK(fs::exists(f.meta / "pack_17.preparing") == (cut >= 2 && cut <= 4));
        CHECK(fs::exists(f.meta / "pack_17.state") == (cut == 5));
        if (cut == 2 || cut == 3) {
            CHECK(f.Restart() == ErrorCode::SUCCESS);
            CHECK(f.handoff.PendingCount() == 1);
        }
        CHECK(f.handoff.Accept(report) == ErrorCode::SUCCESS);
        CHECK(f.space.GetWriteImageCount() == 1 && f.handoff.PendingCount() == 1);
        CHECK(!fs::exists(f.meta / "pack_17.preparing") && fs::exists(f.meta / "pack_17.state"));
        CHECK(f.handoff.WaitPop()->sequence == 1);
    }
}

void ConflictsAndCapacity() {
    Fixture f;
    auto first = f.Publish(27);
    CHECK(f.handoff.Accept(first) == ErrorCode::SUCCESS);
    const auto bytes = f.space.GetWriteBytes();
    CHECK(bytes > 0);
    // 写入量尚未达到上限，但剩余的一字节不足以接管下一卷。
    CHECK(f.Restart(bytes + 1) == ErrorCode::SUCCESS);
    const auto blocked = f.Publish(28);
    CHECK(f.handoff.Accept(blocked) == ErrorCode::VOLUME_FULL_NO_READABLE);
    CHECK(f.space.GetWriteBytes() == bytes);
    CHECK(fs::exists(blocked.volume_path) && !fs::exists(f.meta / "pack_28.preparing"));
    first.handoff_crc ^= 1;
    CHECK(f.handoff.Accept(first) != ErrorCode::SUCCESS);
    auto collision = f.Publish(27);
    CHECK(f.handoff.Accept(collision) == ErrorCode::VOLUME_ALREADY_EXISTS);
    CHECK(fs::exists(collision.volume_path) && f.handoff.PendingCount() == 1);
}

void ByteCapacityAndReplay() {
    using optical_node_manager::ImageCapacityBytes;
    CHECK(ImageCapacityBytes(1000, 10ULL << 30) == (10000ULL << 30));
    CHECK(ImageCapacityBytes(128, 10ULL << 30) == (1280ULL << 30));
    CHECK(ImageCapacityBytes(UINT64_MAX / 2 + 1, 2) == 0);
    CHECK(ImageCapacityBytes(1, 0) == 0);
    Fixture f;
    CHECK(f.Restart(ImageCapacityBytes(1, capacity)) == ErrorCode::SUCCESS);
    CHECK(f.handoff.Accept(f.Publish(31, Form::Empty)) == ErrorCode::SUCCESS);
    const auto first = f.space.GetWriteBytes();
    const auto next = f.Publish(32, Form::MultiFrame);
    CHECK(f.handoff.Accept(next) == ErrorCode::SUCCESS);
    const auto both = f.space.GetWriteBytes();
    CHECK(both > first && both < capacity && f.space.GetWriteImageCount() == 2);
    CHECK(f.Restart(both) == ErrorCode::SUCCESS);
    CHECK(f.handoff.Accept(next) == ErrorCode::SUCCESS);
    CHECK(f.handoff.PendingCount() == 2 && f.space.GetWriteBytes() == both);
}

void CorruptRecovery() {
    Fixture f;
    CHECK(f.handoff.Accept(f.Publish(39)) == ErrorCode::SUCCESS);
    const auto path = f.image / "volume_39.bundle/volume.meta";
    std::fstream meta(path, std::ios::in | std::ios::out | std::ios::binary);
    meta.seekp(VOLUME_METADATA_SIZE);
    meta.put('x');
    meta.close();
    CHECK(f.Restart() == ErrorCode::VOLUME_ALREADY_EXISTS);
    CHECK(f.handoff.PendingCount() == 0 && fs::exists(path));
    std::ofstream(f.meta / "pack_39.state") << "broken";
    CHECK(f.Restart() == ErrorCode::INVALID_VOLUME_FORMAT);
    CHECK(fs::exists(path) && f.space.HasWriteBundle(39));
}

void Notifications() {
    Fixture f;
    const auto report = f.Publish(42);
    auto waiter = std::async(std::launch::async, [&] { return f.handoff.WaitPop(); });
    const auto result = f.handoff.Accept(report);
    if (result != ErrorCode::SUCCESS) f.handoff.Close();
    CHECK(result == ErrorCode::SUCCESS);
    auto task = waiter.get();
    CHECK(task && task->volume_id == 42);
    auto stopping = std::async(std::launch::async, [&] { return f.handoff.WaitPop(); });
    f.handoff.Close();
    CHECK(!stopping.get());
    CHECK(f.handoff.Accept(report) == ErrorCode::MANAGER_NOT_READY);
}

using optical_node_manager::PackReportOutcome;
using optical_node_manager::PackResultProcessor;
using optical_node_manager::ReadyVolume;

struct Results {
    std::vector<ReadyVolume> ready;
    std::vector<std::vector<uint64_t>> consumed_inodes;
    std::vector<std::pair<uint64_t, std::vector<uint64_t>>> reports;
    PackResultProcessor::Reporter reporter = [this](uint64_t id, const std::vector<uint64_t>& inodes) {
        reports.emplace_back(id, inodes);
        return PackReportOutcome{true, inodes.size()};
    };

    ErrorCode Drain(Fixture& f, ErrorCode consume = ErrorCode::SUCCESS) {
        ready.clear();
        consumed_inodes.clear();
        std::atomic<bool> stop{false};
        PackResultProcessor processor(f.handoff, f.space, stop);
        std::thread worker([&] {
            processor.Run(reporter, [&](ReadyVolume&& item, const auto& inodes) {
                if (consume == ErrorCode::SUCCESS) {
                    consumed_inodes.push_back(inodes);
                    ready.push_back(std::move(item));
                }
                return consume;
            });
        });
        const auto ret = f.handoff.WaitProcessed();
        f.handoff.Close();
        worker.join();
        return ret;
    }
};

void Sha256StreamsAndFiles() {
    using optical_node_manager::Sha256;
    using optical_node_manager::Sha256FileHex;
    Sha256 empty;
    empty.Update(nullptr, 0);
    CHECK(empty.FinalHex() == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    CHECK(!empty.IsValid() && empty.FinalHex().empty());

    Sha256 sha;
    const uint8_t abc[] = {'a', 'b', 'c'};
    sha.Update(abc, 1);
    sha.Update(abc + 1, 2);
    CHECK(sha.FinalHex() == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");

    Sha256 failed;
    failed.Update(abc, 1);
    failed.Update(nullptr, 1);
    CHECK(!failed.IsValid() && failed.FinalHex().empty());

    Fixture f;
    const auto path = f.root / "payload";
    std::string hex = "stale";
    CHECK(!Sha256FileHex(path.string(), &hex) && hex.empty());
    CHECK(!Sha256FileHex(f.root.string(), &hex) && hex.empty());
    std::vector<uint8_t> data((1U << 20) + 65);
    for (size_t i = 0; i < data.size(); ++i) data[i] = static_cast<uint8_t>(i);
    std::ofstream(path, std::ios::binary).write(reinterpret_cast<const char*>(data.data()), data.size());
    Sha256 stream;
    stream.Update(data.data(), 63);
    stream.Update(data.data() + 63, data.size() - 63);
    CHECK(Sha256FileHex(path.string(), &hex) && hex == stream.FinalHex());
}

void DeferDigestUntilBurn() {
    Fixture f;
    const auto multi = f.Publish(87, Form::MultiFrame);
    CHECK(f.handoff.Accept(multi) == ErrorCode::SUCCESS);
    Results results;
    CHECK(results.Drain(f) == ErrorCode::SUCCESS);
    CHECK(results.ready.size() == 1 && results.ready[0].image.sha256_hex.empty());
    CHECK(fs::file_size(f.meta / "pack_87.result") == 10 * sizeof(uint64_t));
    CHECK(results.ready[0].image.image_size_bytes == multi.image_size);
    CHECK(results.reports.size() == 1 && results.reports[0].second == multi.inode_ids);
    CHECK(!fs::exists(f.image / "volume_87.vimg"));

    // 旧回执含 64 字节摘要。确认状态不能因格式升级而重发。
    const auto receipt = f.meta / "pack_87.result";
    std::array<uint64_t, 10> current{};
    CHECK(std::ifstream(receipt, std::ios::binary).read(reinterpret_cast<char*>(current.data()), sizeof(current)));
    std::array<uint64_t, 17> legacy{};
    std::copy_n(current.begin(), 6, legacy.begin());
    legacy.front() = 0x5a42524553550001ULL;
    std::memset(legacy.data() + 6, 'a', 64);
    legacy[14] = current[7];
    legacy[15] = current[8];
    legacy.back() = ::crc32(0, reinterpret_cast<const Bytef*>(legacy.data()), sizeof(legacy) - sizeof(uint64_t));
    CHECK(std::ofstream(receipt, std::ios::binary).write(reinterpret_cast<const char*>(legacy.data()), sizeof(legacy)));
    CHECK(f.Restart() == ErrorCode::SUCCESS);
    CHECK(results.Drain(f) == ErrorCode::SUCCESS && results.reports.size() == 1);
}

void CrossVolumeReportAndReplay() {
    Fixture f;
    const auto front = f.Publish(91, Form::Front);
    const auto tail = f.Publish(12, Form::Tail);
    const auto empty = f.Publish(5, Form::Empty);
    for (const auto* report : {&front, &tail, &empty})
        CHECK(f.handoff.Accept(*report) == ErrorCode::SUCCESS);
    Results results;
    for (int pass = 0; pass < 2; ++pass) {
        if (pass) CHECK(f.Restart() == ErrorCode::SUCCESS);
        CHECK(results.Drain(f) == ErrorCode::SUCCESS);
        CHECK(results.ready.size() == 3 && results.reports.size() == 2);
        CHECK(results.ready[0].sequence == 1 && results.ready[0].image.volume_id == 91);
        CHECK(results.ready[1].sequence == 2 && results.ready[1].image.volume_id == 12);
        CHECK(results.ready[2].sequence == 3 && results.ready[2].image.volume_id == 5);
        CHECK(results.consumed_inodes.size() == 3 && results.consumed_inodes[0].empty());
        CHECK(results.consumed_inodes[1] == tail.inode_ids);
        CHECK(results.consumed_inodes[2] == empty.inode_ids);
        CHECK(results.reports[0].first == 12 && results.reports[0].second == tail.inode_ids);
        CHECK(results.reports[1].first == 5 && results.reports[1].second == empty.inode_ids);
        CHECK(f.space.GetWriteImageCount() == 3 && f.handoff.PendingCount(true) == 0);
    }
}

void MissingRecoveryRecords() {
    Fixture f;
    CHECK(f.handoff.Accept(f.Publish(87)) == ErrorCode::SUCCESS);
    CHECK(f.handoff.Accept(f.Publish(6)) == ErrorCode::SUCCESS);
    Results results;
    CHECK(results.Drain(f) == ErrorCode::SUCCESS && results.reports.size() == 2);
    // 后卷已有回执，不能把前卷缺失的回执当成未上报。
    fs::rename(f.meta / "pack_87.result", f.root / "saved.result");
    CHECK(f.Restart() == ErrorCode::INVALID_VOLUME_FORMAT && f.handoff.PendingCount() == 0);
    fs::rename(f.root / "saved.result", f.meta / "pack_87.result");
    // 仅剩上报回执也不能静默丢掉这个卷。
    fs::rename(f.meta / "pack_6.state", f.root / "saved.state");
    fs::rename(f.image / "volume_6.bundle", f.root / "saved.bundle");
    CHECK(f.Restart() == ErrorCode::INVALID_VOLUME_FORMAT && f.handoff.PendingCount() == 0);
    fs::rename(f.root / "saved.state", f.meta / "pack_6.state");
    fs::rename(f.root / "saved.bundle", f.image / "volume_6.bundle");
    CHECK(f.Restart() == ErrorCode::SUCCESS && results.Drain(f) == ErrorCode::SUCCESS);
    CHECK(results.reports.size() == 2 && results.ready.size() == 2);
}

void IncompleteReportStopsFifo() {
    for (auto reply : {PackReportOutcome{false, 1}, PackReportOutcome{true, 1},
                       PackReportOutcome{false, 2}}) {
        Fixture f;
        CHECK(f.handoff.Accept(f.Publish(91, Form::Front)) == ErrorCode::SUCCESS);
        CHECK(f.handoff.Accept(f.Publish(12, Form::Tail)) == ErrorCode::SUCCESS);
        CHECK(f.handoff.Accept(f.Publish(8)) == ErrorCode::SUCCESS);
        Results results;
        int calls = 0;
        results.reporter = [&](uint64_t, const auto&) { ++calls; return reply; };
        for (int pass = 0; pass < 2; ++pass) {
            if (pass) CHECK(f.Restart() == ErrorCode::SUCCESS);
            CHECK(results.Drain(f) == ErrorCode::PACK_FAILED);
            CHECK(calls == 1 && results.ready.size() == 1 && results.ready[0].image.volume_id == 91);
            CHECK(f.handoff.PendingCount(true) == 2 && f.space.HasWriteBundle(12));
            CHECK(f.handoff.LastFailure().find("volume_id=12") != std::string::npos);
            CHECK(f.handoff.LastFailure().find("updated_files=" + std::to_string(reply.updated_files))
                  != std::string::npos);
            CHECK(fs::exists(f.meta / "pack_12.state") && fs::exists(f.meta / "pack_12.result"));
            CHECK(!fs::exists(f.meta / "pack_8.result"));
        }
    }
}

void InterruptedConfirmation() {
    // 第一次 fsync 在 RPC 之前，第三次在 MDS 已返回、确认尚未改名时。
    for (int cut : {1, 3}) {
        Fixture f;
        CHECK(f.handoff.Accept(f.Publish(37)) == ErrorCode::SUCCESS);
        Results results;
        fail_sync_at = cut;
        CHECK(results.Drain(f) == ErrorCode::IO_ERROR && !fail_sync_at);
        CHECK(results.ready.empty() && results.reports.size() == (cut == 1 ? 0u : 1u));
        CHECK(f.Restart() == ErrorCode::SUCCESS);
        CHECK(results.Drain(f) == (cut == 1 ? ErrorCode::SUCCESS : ErrorCode::PACK_FAILED));
        CHECK(results.reports.size() == 1 && results.ready.empty() == (cut == 3));
    }

    Fixture f;
    CHECK(f.handoff.Accept(f.Publish(42)) == ErrorCode::SUCCESS);
    Results results;
    CHECK(results.Drain(f, ErrorCode::VOLUME_FULL) == ErrorCode::VOLUME_FULL);
    CHECK(f.Restart() == ErrorCode::SUCCESS);
    CHECK(results.Drain(f) == ErrorCode::SUCCESS && results.ready.size() == 1);
    CHECK(results.reports.size() == 1);
}

void RejectDamagedBundles() {
    for (const auto& file : {"volume.meta", "0.zst"}) {
        Fixture f;
        CHECK(f.handoff.Accept(f.Publish(45)) == ErrorCode::SUCCESS);
        auto path = f.image / "volume_45.bundle" / file;
        if (path.extension() == ".meta") {
            std::fstream metadata(path, std::ios::binary | std::ios::in | std::ios::out);
            metadata.seekp(200);  // 只改变被索引跳过的 global_metadata 字节
            metadata.put('!');
        } else {
            fs::resize_file(path, 1);
        }
        Results results;
        CHECK(results.Drain(f) == ErrorCode::INVALID_VOLUME_FORMAT);
        CHECK(results.ready.empty() && results.reports.empty());
        CHECK(!fs::exists(f.meta / "pack_45.result") && f.space.HasWriteBundle(45));
    }

    Fixture f;
    CHECK(f.handoff.Accept(f.Publish(46)) == ErrorCode::SUCCESS);
    Results results;
    results.reporter = {};
    CHECK(results.Drain(f) == ErrorCode::SUCCESS && results.ready.size() == 1);
    CHECK(f.Restart() == ErrorCode::SUCCESS);
    // 无需预读载荷。保持长度不变但更改 mtime，验证卷清单的源文件检查。
    const auto frame = f.image / "volume_46.bundle/0.zst";
    const auto modified = fs::last_write_time(frame);
    std::ofstream(frame) << "DATA";
    fs::last_write_time(frame, modified + std::chrono::seconds(1));
    CHECK(results.Drain(f) == ErrorCode::INVALID_VOLUME_FORMAT && results.ready.empty());
}

void StopDuringReport() {
    Fixture f;
    CHECK(f.handoff.Accept(f.Publish(51)) == ErrorCode::SUCCESS);
    std::atomic<bool> stop{false};
    PackResultProcessor processor(f.handoff, f.space, stop);
    std::promise<void> entered, resume;
    auto gate = resume.get_future();
    bool consumed = false;
    std::thread worker([&] {
        processor.Run([&](uint64_t, const auto&) {
            entered.set_value();
            gate.wait();
            return PackReportOutcome{false, 0};
        }, [&](ReadyVolume&&, const auto&) {
            consumed = true;
            return ErrorCode::SUCCESS;
        });
    });
    entered.get_future().wait();
    auto waiter = std::async(std::launch::async, [&] { return f.handoff.WaitProcessed(); });
    const auto pending = f.handoff.PendingCount(true);
    stop.store(true);
    f.handoff.Close();
    const auto result = waiter.get();
    resume.set_value();
    worker.join();
    CHECK(result == ErrorCode::MANAGER_NOT_READY && pending == 1 && !consumed);
    CHECK(f.Restart() == ErrorCode::SUCCESS);
    Results results;
    CHECK(results.Drain(f) == ErrorCode::PACK_FAILED && results.reports.empty());
}

}  // namespace

int main() try {
    OrderedDelivery();
    RejectInvalidReports();
    SyncFailures();
    ConflictsAndCapacity();
    ByteCapacityAndReplay();
    CorruptRecovery();
    Notifications();
    std::cout << "PackHandoff: 7 cases passed\n";
    Sha256StreamsAndFiles();
    std::cout << "SHA-256: stream and file checks passed\n";
    RestorePublishedReport();
    DeferDigestUntilBurn();
    CrossVolumeReportAndReplay();
    MissingRecoveryRecords();
    IncompleteReportStopsFifo();
    InterruptedConfirmation();
    RejectDamagedBundles();
    StopDuringReport();
    std::cout << "PackResultProcessor: 8 cases passed\n";
    return 0;
} catch (const std::exception& ex) {
    std::cerr << "PackHandoff / PackResultProcessor: " << ex.what() << '\n';
    return 1;
}
