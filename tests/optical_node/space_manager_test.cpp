// 独立手动测试，只链接 space_manager.cpp。仓库根目录下执行
// mgr=src/data_node/optical_node/optical_node_manager
// c++ -std=gnu++17 -pthread -I"$mgr" "$mgr"/space_manager/space_manager.cpp tests/optical_node/space_manager_test.cpp -Wl,--wrap=fsync,--wrap=renameat2 -o build/space_manager_test
// build/space_manager_test
#include "space_manager/space_manager.h"

#include <array>
#include <cerrno>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>

namespace fs = std::filesystem;
using space_manager::ImageCategory;
using space_manager::SpaceManager;
using volumemanager::ErrorCode;

// 仅在指定的第 N 次目录同步返回错误，覆盖 rename/rmdir 已经生效的窗口。
static int fail_sync_at = 0;
extern "C" int __real_fsync(int fd);
extern "C" int __wrap_fsync(int fd) {
    if (fail_sync_at > 0 && --fail_sync_at == 0) {
        errno = EIO;
        return -1;
    }
    return __real_fsync(fd);
}

static bool fail_rename = false;
extern "C" int __real_renameat2(int, const char*, int, const char*, unsigned);
extern "C" int __wrap_renameat2(int from, const char* src, int to, const char* dst, unsigned flags) {
    if (fail_rename) {
        fail_rename = false;
        errno = EIO;
        return -1;
    }
    return __real_renameat2(from, src, to, dst, flags);
}

namespace {

#define CHECK(expr) do { if (!(expr)) throw std::runtime_error( \
    "line " + std::to_string(__LINE__) + " " #expr); } while (false)

struct Workspace {
    fs::path root;
    fs::path image;
    fs::path temp;
    volumemanager::ReadImageUsageSnapshot usage;
    std::vector<uint64_t> attempts, arrived, removed;
    uint64_t reject_arrival = 0;
    uint64_t raced = 0;
    uint64_t error = 0;
    int snapshots = 0;

    SpaceManager::ReadImageCallbacks Callbacks() {
        return {
            [this] { ++snapshots; return usage; },
            [this](uint64_t id) {
                attempts.push_back(id);
                if (id == raced) return ErrorCode::VOLUME_BUSY;
                return id == error ? ErrorCode::IO_ERROR : ErrorCode::SUCCESS;
            },
            [this](uint64_t id, const std::string& path) {
                CHECK(fs::exists(path));
                if (reject_arrival == id) return ErrorCode::OUT_OF_MEMORY;
                arrived.push_back(id);
                return ErrorCode::SUCCESS;
            },
            [this](uint64_t id) {
                removed.push_back(id);
                return ErrorCode::SUCCESS;
            }
        };
    }

    Workspace() {
        auto pattern = (fs::temp_directory_path() / "space-manager-XXXXXX").string();
        CHECK(::mkdtemp(pattern.data()) != nullptr);
        root = pattern;
        image = root / "image";
        temp = root / "temp";
        fs::create_directory(temp);
    }

    ~Workspace() {
        std::error_code ec;
        fs::remove_all(root, ec);
    }

    // 此层只依赖卷目录结构。元文件内容和数据区间由卷管理器及回调验证。
    fs::path Publish(uint64_t id) const {
        const auto dir = temp / std::to_string(id);
        fs::create_directory(dir);
        std::ofstream(dir / "volume.meta") << "meta";
        std::ofstream(dir / "manifest") << "plan";
        return dir;
    }

    fs::path ReadImage(uint64_t id) const {
        const auto path = temp / ("volume_" + std::to_string(id) + ".vimg");
        std::ofstream(path) << "image";
        return path;
    }
};

uint64_t Allocated(const fs::path& path) {
    struct stat st {};
    CHECK(::lstat(path.c_str(), &st) == 0);
    return static_cast<uint64_t>(st.st_blocks) * 512;
}

uint64_t BundleBase(const fs::path& path) {
    return Allocated(path) + Allocated(path / "volume.meta") + Allocated(path / "manifest");
}

void CheckStats(const SpaceManager& space, uint64_t reads, uint64_t writes,
                uint64_t read_bytes, uint64_t write_bytes) {
    space_manager::ImageDirStats stats{};
    CHECK(space.GetStats(stats) == ErrorCode::SUCCESS);
    CHECK(stats.used_images == reads + writes);
    CHECK(stats.read_images == reads && stats.write_images == writes);
    CHECK(space.GetWriteImageCount() == writes);
    CHECK(stats.read_bytes == read_bytes && stats.write_bytes == write_bytes);
    CHECK(space.GetWriteBytes() == write_bytes);
    CHECK(stats.capacity_bytes == space.capacity_bytes());
    CHECK(stats.used_bytes == read_bytes + write_bytes);
    CHECK(stats.free_bytes == (stats.capacity_bytes > stats.used_bytes ?
                               stats.capacity_bytes - stats.used_bytes : 0));
}

void HandoffAndRelease() {
    Workspace w;
    SpaceManager space(w.image.string() + "/", w.Callbacks());
    const auto first = w.Publish(1);
    const auto second = w.Publish(2);
    std::ofstream(first / "0.zst") << "shared";
    fs::create_hard_link(first / "0.zst", second / "3.zst");
    fs::create_hard_link(first / "0.zst", first / "1.zst");
    const auto shared = Allocated(first / "0.zst");
    const auto a_bytes = BundleBase(first) + shared;
    const auto b_bytes = BundleBase(second) + shared;
    const auto limit = a_bytes + b_bytes - shared;
    CHECK(space.AdoptWriteBundle(1, first.string()) == ErrorCode::INVALID_PARAMETER);
    CHECK(space.SetCapacityInBytes(0) == ErrorCode::INVALID_PARAMETER);
    CHECK(space.SetCapacityInBytes(limit) == ErrorCode::SUCCESS);
    CHECK(space.SetCapacityInBytes(limit) == ErrorCode::INVALID_PARAMETER);
    fail_sync_at = 2;
    CHECK(space.AdoptWriteBundle(1, first.string()) == ErrorCode::IO_ERROR);
    CHECK(!fs::exists(first) && space.HasWriteBundle(1));
    CheckStats(space, 0, 1, 0, a_bytes);
    CHECK(space.AdoptWriteBundle(1, first.string() + "/") == ErrorCode::SUCCESS);
    CHECK(space.CheckWriteBundleCapacity(second.string()) == ErrorCode::SUCCESS);
    CHECK(space.AdoptWriteBundle(2, second.string()) == ErrorCode::SUCCESS);
    CHECK(space.AdoptWriteBundle(1, first.string()) == ErrorCode::SUCCESS);
    CheckStats(space, 0, 2, 0, limit);
    CHECK(space.RebuildManagementTable() == ErrorCode::SUCCESS);
    CHECK(space.SetCapacityInBytes(limit) == ErrorCode::SUCCESS);
    CheckStats(space, 0, 2, 0, limit);

    std::string a, b;
    CHECK(space.GetWriteBundlePath(1, a) == ErrorCode::SUCCESS);
    CHECK(space.GetWriteBundlePath(2, b) == ErrorCode::SUCCESS);
    CHECK(fs::path(a) == w.image / "volume_1.bundle");
    CHECK(fs::equivalent(fs::path(a) / "0.zst", fs::path(b) / "3.zst"));
    CHECK(space.RemoveWriteImage(1) == ErrorCode::VOLUME_NOT_FOUND);
    CHECK(space.ReleaseWriteBundle(1) == ErrorCode::SUCCESS);
    CHECK(!fs::exists(a) && !space.HasWriteBundle(1));
    CHECK(space.GetWriteBundlePath(1, a) == ErrorCode::VOLUME_NOT_FOUND && a.empty());
    CHECK(fs::file_size(fs::path(b) / "3.zst") == 6);
    CHECK(fs::hard_link_count(fs::path(b) / "3.zst") == 1);
    fail_sync_at = 1;
    CHECK(space.ReleaseWriteBundle(2) == ErrorCode::IO_ERROR);
    CHECK(!fs::exists(b));
    CheckStats(space, 0, 1, 0, b_bytes);
    CHECK(space.ReleaseWriteBundle(2) == ErrorCode::SUCCESS);
    CHECK(space.ReleaseWriteBundle(2) == ErrorCode::VOLUME_NOT_FOUND);
    CheckStats(space, 0, 0, 0, 0);
}

void CapacityAndLru() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    const auto a = w.ReadImage(10);
    const auto b = w.ReadImage(11);
    const auto c = w.ReadImage(12);
    const auto bundle = w.Publish(13);
    const auto read = Allocated(a);
    const auto write = BundleBase(bundle);
    CHECK(read > 0 && write >= Allocated(b) + Allocated(c));
    CHECK(space.SetCapacityInBytes(write + read) == ErrorCode::SUCCESS);
    for (const auto& file : {a, b, c})
        CHECK(space.MoveFrom(file.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    space.ReadLock();
    space.Touch(10);
    space.ReadUnlock();

    CHECK(space.CheckWriteBundleCapacity(bundle.string()) == ErrorCode::SUCCESS);
    CHECK(space.SnapshotImageEntries().size() == 3);
    CHECK(space.AdoptWriteBundle(13, bundle.string()) == ErrorCode::SUCCESS);
    CHECK(w.snapshots == 1 && w.attempts == (std::vector<uint64_t>{11, 12}));
    CHECK(fs::exists(w.image / a.filename()));
    CHECK(!fs::exists(w.image / b.filename()) && !fs::exists(w.image / c.filename()));
    CheckStats(space, 1, 1, read, write);

    // 剩余 READ 全部淘汰也放不下。预检和接管均不得破坏缓存。
    const auto waiting = w.Publish(14);
    CHECK(space.CheckWriteBundleCapacity(waiting.string()) == ErrorCode::VOLUME_FULL_NO_READABLE);
    CHECK(space.AdoptWriteBundle(14, waiting.string()) == ErrorCode::VOLUME_FULL_NO_READABLE);
    CHECK(fs::exists(waiting) && !space.HasWriteBundle(14));
    CHECK(fs::exists(w.image / a.filename()));
    const auto large = w.ReadImage(15);
    std::ofstream(large) << std::string(128 * 1024, 'x');
    CHECK(space.MoveFrom(large.string(), ImageCategory::READ) == ErrorCode::VOLUME_FULL_NO_READABLE);
    CheckStats(space, 1, 1, read, write);
    CHECK(space.ReleaseWriteBundle(13) == ErrorCode::SUCCESS);
    CHECK(space.AdoptWriteBundle(14, waiting.string()) == ErrorCode::SUCCESS);
    CHECK(space.RemoveSingleReadImage() == ErrorCode::SUCCESS);
    CHECK(space.RemoveSingleReadImage() == ErrorCode::VOLUME_NOT_FOUND);
    CheckStats(space, 0, 1, 0, BundleBase(w.image / "volume_14.bundle"));
}

void SharedReadAndRollback() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    const auto read = w.ReadImage(51);
    const auto bundle = w.Publish(52);
    fs::create_hard_link(read, bundle / "0.zst");
    const auto bytes = Allocated(read);
    const auto total = bytes + BundleBase(bundle);
    CHECK(space.SetCapacityInBytes(total) == ErrorCode::SUCCESS);
    CHECK(space.MoveFrom(read.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    fail_rename = true;
    CHECK(space.AdoptWriteBundle(52, bundle.string()) == ErrorCode::IO_ERROR);
    CHECK(fs::exists(bundle) && !space.HasWriteBundle(52));
    CheckStats(space, 1, 0, bytes, 0);
    CHECK(space.AdoptWriteBundle(52, bundle.string()) == ErrorCode::SUCCESS);
    CheckStats(space, 1, 1, 0, total);
    CHECK(space.ReleaseWriteBundle(52) == ErrorCode::SUCCESS);
    CheckStats(space, 1, 0, bytes, 0);
    CHECK(space.RemoveSingleReadImage() == ErrorCode::SUCCESS);
    CheckStats(space, 0, 0, 0, 0);
}

void SparseAndVariableReadSizes() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    const auto sparse = w.ReadImage(61);
    fs::resize_file(sparse, 8U << 20);
    const auto small = w.ReadImage(62);
    const auto large = w.ReadImage(63);
    std::ofstream(large) << std::string(128 * 1024, 'x');
    const auto bytes = Allocated(large);
    const auto small_bytes = Allocated(sparse) + Allocated(small);
    CHECK(small_bytes < bytes && bytes < fs::file_size(sparse));
    CHECK(space.SetCapacityInBytes(bytes) == ErrorCode::SUCCESS);
    CHECK(space.MoveFrom(sparse.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    CHECK(space.MoveFrom(small.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    CheckStats(space, 2, 0, small_bytes, 0);
    CHECK(space.MoveFrom(large.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    CHECK(fs::exists(w.image / large.filename()));
    CheckStats(space, 1, 0, bytes, 0);
}

void UsageAndBestFit() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    auto file = [&](uint64_t id, size_t kib) {
        auto path = w.ReadImage(id);
        std::ofstream(path) << std::string(kib * 1024, 'a');
        return path;
    };
    const auto small = file(1, 16), large = file(2, 128), best = file(3, 64);
    const auto wanted = file(4, 48), active = file(5, 48), incoming = file(6, 48);
    const auto capacity = Allocated(small) + Allocated(large) + Allocated(best) +
                          Allocated(wanted) + Allocated(active);
    CHECK(space.SetCapacityInBytes(capacity) == ErrorCode::SUCCESS);
    for (auto& path : {small, large, best, wanted, active})
        CHECK(space.MoveFrom(path.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    CHECK(w.snapshots == 0 && w.attempts.empty());
    w.usage.required = {1, 4, 5, 999};
    w.usage.first_read_protected = {1};
    w.usage.busy = {5};
    CHECK(space.MoveFrom(incoming.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    CHECK(w.snapshots == 1 && w.attempts == std::vector<uint64_t>{3});
    CHECK(!fs::exists(w.image / best.filename()) && fs::exists(w.image / small.filename()));
    CHECK(fs::exists(w.image / large.filename()) && fs::exists(w.image / wanted.filename()));
    w.usage.busy = {2, 5, 6};
    CHECK(space.RemoveSingleReadImage() == ErrorCode::SUCCESS);
    CHECK(w.snapshots == 2 && w.attempts.back() == 4);
    CHECK(space.RemoveSingleReadImage() == ErrorCode::VOLUME_BUSY);
    CHECK(w.snapshots == 3 && w.attempts.size() == 2);
    CHECK(fs::exists(w.image / small.filename()) && fs::exists(w.image / active.filename()));
}

void UsageRaceAndRollback() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    const auto a = w.ReadImage(1), b = w.ReadImage(2), c = w.ReadImage(3);
    const auto bytes = Allocated(a);
    CHECK(space.SetCapacityInBytes(2 * bytes) == ErrorCode::SUCCESS);
    CHECK(space.MoveFrom(a.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    CHECK(space.MoveFrom(b.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    w.usage.busy = {1, 2};
    CHECK(space.MoveFrom(c.string(), ImageCategory::READ) == ErrorCode::VOLUME_BUSY);
    CHECK(w.snapshots == 1 && w.attempts.empty() && fs::exists(c));
    CheckStats(space, 2, 0, 2 * bytes, 0);
    w.usage.busy.clear();
    w.raced = 1;
    w.error = 2;
    CHECK(space.MoveFrom(c.string(), ImageCategory::READ) == ErrorCode::IO_ERROR);
    CHECK(w.snapshots == 2 && w.attempts == (std::vector<uint64_t>{1, 2}));
    CHECK(fs::exists(w.image / a.filename()) && fs::exists(w.image / b.filename()) && fs::exists(c));
    CheckStats(space, 2, 0, 2 * bytes, 0);
    w.error = 0;
    CHECK(space.MoveFrom(c.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    CHECK(w.snapshots == 3 && w.attempts == (std::vector<uint64_t>{1, 2, 1, 2}));
    CHECK(fs::exists(w.image / a.filename()) && !fs::exists(w.image / b.filename()));
    CHECK(w.removed == std::vector<uint64_t>{2});
    CHECK(w.arrived == (std::vector<uint64_t>{1, 2, 3}));
    // 模拟复核成功但 unlink 失败。通知原卷恢复可读，不发移除通知。
    fs::rename(w.image / a.filename(), a);
    fs::create_directory(w.image / a.filename());
    w.raced = 0;
    CHECK(space.RemoveSingleReadImage() == ErrorCode::IO_ERROR);
    CheckStats(space, 2, 0, 2 * bytes, 0);
    CHECK(w.removed == std::vector<uint64_t>{2});
    CHECK(w.arrived == (std::vector<uint64_t>{1, 2, 3, 1}));
    fs::remove(w.image / a.filename());
    fs::rename(a, w.image / a.filename());
    CHECK(space.RemoveSingleReadImage() == ErrorCode::SUCCESS);
    CheckStats(space, 1, 0, bytes, 0);
    CHECK(w.removed == (std::vector<uint64_t>{2, 1}));
    w.reject_arrival = 4;
    const auto d = w.ReadImage(4);
    CHECK(space.MoveFrom(d.string(), ImageCategory::READ) == ErrorCode::OUT_OF_MEMORY);
    CHECK(fs::exists(d) && !fs::exists(w.image / d.filename()));
    CheckStats(space, 1, 0, bytes, 0);
}

void SharedReadUsage() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    const auto a = w.ReadImage(1), b = w.temp / "volume_2.vimg", c = w.ReadImage(3);
    fs::create_hard_link(a, b);
    CHECK(space.SetCapacityInBytes(Allocated(a)) == ErrorCode::SUCCESS);
    CHECK(space.MoveFrom(a.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    CHECK(space.MoveFrom(b.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    w.usage.busy = {2};
    CHECK(space.MoveFrom(c.string(), ImageCategory::READ) == ErrorCode::VOLUME_BUSY);
    CHECK(w.attempts.empty() && fs::exists(w.image / a.filename()));
    w.usage.busy.clear();
    CHECK(space.MoveFrom(c.string(), ImageCategory::READ) == ErrorCode::SUCCESS);
    CHECK(w.snapshots == 2 && w.attempts == (std::vector<uint64_t>{1, 2}));
    CheckStats(space, 1, 0, Allocated(w.image / c.filename()), 0);
}

void IncompleteAndOverCapacity() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    const auto dir = w.image / "volume_71.bundle";
    fs::create_directory(dir);
    std::ofstream(dir / "0.zst") << "unfinished release";
    const auto bytes = Allocated(dir) + Allocated(dir / "0.zst");
    CHECK(bytes > 1);
    CHECK(space.RebuildManagementTable() == ErrorCode::SUCCESS);
    CHECK(space.SetCapacityInBytes(bytes - 1) == ErrorCode::SUCCESS);
    CheckStats(space, 0, 1, 0, bytes);
    CHECK(space.RemoveSingleReadImage() == ErrorCode::VOLUME_NOT_FOUND);
    CHECK(space.MoveFrom(w.ReadImage(72).string(), ImageCategory::READ) ==
          ErrorCode::VOLUME_FULL_NO_READABLE);
    CHECK(space.ReleaseWriteBundle(71) == ErrorCode::SUCCESS);
    CheckStats(space, 0, 0, 0, 0);
}

void Recovery() {
    Workspace w;
    {
        SpaceManager space(w.image.string(), w.Callbacks());
        CHECK(space.SetCapacityInBytes(1ULL << 20) == ErrorCode::SUCCESS);
        CHECK(space.AdoptWriteBundle(21, w.Publish(21).string()) == ErrorCode::SUCCESS);
        CHECK(space.MoveFrom(w.ReadImage(22).string(), ImageCategory::READ) == ErrorCode::SUCCESS);
        CHECK(space.AdoptWriteBundle(23, w.Publish(23).string()) == ErrorCode::SUCCESS);
    }
    SpaceManager space(w.image.string(), w.Callbacks());
    fs::create_directory_symlink(w.image / "volume_21.bundle", w.image / "volume_24.bundle");
    std::ofstream(w.image / ".volume_24_3.part") << "interrupted";
    std::ofstream(w.image / ".volume_24_other.part") << "foreign";
    fs::create_symlink(w.image / "volume_22.vimg", w.image / ".volume_25_4.part");
    CHECK(space.RebuildManagementTable() == ErrorCode::SUCCESS);
    CHECK(!fs::exists(w.image / ".volume_24_3.part"));
    CHECK(fs::exists(w.image / ".volume_24_other.part"));
    CHECK(fs::is_symlink(w.image / ".volume_25_4.part"));
    CHECK(space.HasWriteBundle(21) && space.HasWriteBundle(23) && !space.HasWriteBundle(24));
    CHECK(space.GetWriteImageCount() == 2);
    space_manager::RebuildReport report;
    CHECK(space.RebuildManagementTable({{22, ImageCategory::READ}, {21, ImageCategory::READ},
                                        {21, ImageCategory::WRITE}, {25, ImageCategory::WRITE}},
                                       &report) == ErrorCode::SUCCESS);
    CHECK(report.snapshot_only == std::vector<uint64_t>{25});
    CHECK(report.disk_only == std::vector<uint64_t>{23});
    const auto snapshot = space.SnapshotImageEntries();
    CHECK(snapshot.size() == 3 && snapshot[0].volume_id == 22);
    CHECK(snapshot[1].volume_id == 21 && snapshot[1].category == ImageCategory::WRITE);
    CHECK(snapshot[2].volume_id == 23 && snapshot[2].category == ImageCategory::WRITE);
    CHECK(space.SetCapacityInBytes(1ULL << 20) == ErrorCode::SUCCESS);
    CHECK(space.AdoptWriteBundle(21, (w.temp / "21").string()) == ErrorCode::SUCCESS);
    // 启动扫描后按快照重新分类。通知新镜像失败必须恢复旧驻留和空间表。
    CHECK(w.arrived == (std::vector<uint64_t>{22, 22}));
    const auto extra = w.image / "volume_26.vimg";
    std::ofstream(extra) << "another image";
    w.reject_arrival = 26;
    CHECK(space.RebuildManagementTable({{22, ImageCategory::WRITE}}) == ErrorCode::OUT_OF_MEMORY);
    CHECK(w.removed == std::vector<uint64_t>{22});
    CHECK(w.arrived == (std::vector<uint64_t>{22, 22, 22}));
    CHECK(space.GetWriteImageCount() == 2);
    fs::remove(extra);
    std::ofstream(w.image / "volume_21.vimg") << "conflict";
    CHECK(space.RebuildManagementTable() == ErrorCode::VOLUME_ALREADY_EXISTS);
    CheckStats(space, 1, 2, Allocated(w.image / "volume_22.vimg"),
               BundleBase(w.image / "volume_21.bundle") + BundleBase(w.image / "volume_23.bundle"));
}

void RejectConflictsAndUnsafePaths() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    CHECK(space.SetCapacityInBytes(1ULL << 20) == ErrorCode::SUCCESS);
    const auto source = w.Publish(31);
    CHECK(space.AdoptWriteBundle(0, source.string()) == ErrorCode::INVALID_VOLUME_ID);
    CHECK(space.AdoptWriteBundle(32, source.string()) == ErrorCode::INVALID_PATH);
    fs::create_directory_symlink(source, w.temp / "32");
    CHECK(space.AdoptWriteBundle(32, (w.temp / "32").string()) == ErrorCode::INVALID_VOLUME_FORMAT);
    const auto broken = w.Publish(33);
    fs::remove(broken / "manifest");
    CHECK(space.AdoptWriteBundle(33, broken.string()) == ErrorCode::INVALID_VOLUME_FORMAT);
    fs::create_symlink(source / "manifest", broken / "manifest");
    CHECK(space.AdoptWriteBundle(33, broken.string()) == ErrorCode::INVALID_VOLUME_FORMAT);
    const auto target = w.image / "volume_31.bundle";
    fs::create_directory(target);
    CHECK(space.AdoptWriteBundle(31, source.string()) == ErrorCode::VOLUME_ALREADY_EXISTS);
    CHECK(fs::is_empty(target) && fs::exists(source));
    fs::remove(target);
    CheckStats(space, 0, 0, 0, 0);
    CHECK(space.AdoptWriteBundle(31, source.string()) == ErrorCode::SUCCESS);
    CHECK(space.AdoptWriteBundle(31, w.Publish(31).string()) == ErrorCode::VOLUME_ALREADY_EXISTS);
    CHECK(space.MoveFrom(w.ReadImage(31).string(), ImageCategory::READ) == ErrorCode::VOLUME_ALREADY_EXISTS);
    fs::create_symlink(source / "manifest", target / "0.zst");
    CHECK(space.ReleaseWriteBundle(31) == ErrorCode::INVALID_VOLUME_FORMAT);
    CHECK(fs::exists(source / "manifest") && fs::exists(target / "manifest"));
    fs::remove(target / "0.zst");
    fs::rename(target, w.image / "original");
    fs::rename(source, target);
    CHECK(space.ReleaseWriteBundle(31) == ErrorCode::VOLUME_ALREADY_EXISTS);
    CHECK(fs::exists(target / "manifest"));
    CheckStats(space, 0, 1, 0, BundleBase(w.image / "original"));
}

void OversizedBundle() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    const auto dir = w.Publish(51);
    const auto bytes = BundleBase(dir);
    CHECK(bytes > 1 && space.SetCapacityInBytes(bytes - 1) == ErrorCode::SUCCESS);
    CHECK(space.CheckWriteBundleCapacity(dir.string()) == ErrorCode::VOLUME_FULL);
    CHECK(space.AdoptWriteBundle(51, dir.string()) == ErrorCode::VOLUME_FULL);
    CHECK(fs::exists(dir / "volume.meta") && fs::is_empty(w.image));
    CheckStats(space, 0, 0, 0, 0);
}

void ReadReservation() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    const auto bundle = w.Publish(90);
    const auto capacity = BundleBase(bundle);
    CHECK(space.SetCapacityInBytes(capacity) == ErrorCode::SUCCESS);
    space_manager::ReadImageHandle a, b;
    CHECK(space.BeginReadImage(1, 10, UINT64_MAX, a) == ErrorCode::VOLUME_FULL);
    CHECK(space.BeginReadImage(1, 10, 4, a) == ErrorCode::SUCCESS);
    CHECK(fs::exists(w.image / ".volume_10_1.part") && w.arrived.empty());
    CHECK(space.BeginReadImage(2, 10, 4, b) == ErrorCode::VOLUME_ALREADY_EXISTS);
    CHECK(space.BeginReadImage(2, 11, capacity, b) == ErrorCode::VOLUME_FULL_NO_READABLE);
    CHECK(space.CheckWriteBundleCapacity(bundle) == ErrorCode::VOLUME_FULL_NO_READABLE);
    CHECK(space.AdoptWriteBundle(90, bundle) == ErrorCode::VOLUME_FULL_NO_READABLE);
    CHECK(space.RebuildManagementTable() == ErrorCode::VOLUME_BUSY);
    space_manager::ImageDirStats stats;
    CHECK(space.GetStats(stats) == ErrorCode::SUCCESS && !stats.used_bytes &&
          stats.read_reserved_bytes && stats.free_bytes + stats.read_reserved_bytes == capacity);
    CHECK(::write(a.fd(), "abcd", 4) == 4 && ::fsync(a.fd()) == 0);
    CHECK(space.CommitReadImage(a) == ErrorCode::SUCCESS);
    CHECK(a.fd() < 0 && !fs::exists(w.image / ".volume_10_1.part"));
    CHECK(space.GetStats(stats) == ErrorCode::SUCCESS && !stats.read_reserved_bytes);
    CHECK(w.arrived == std::vector<uint64_t>{10});
    CheckStats(space, 1, 0, Allocated(w.image / "volume_10.vimg"), 0);
    w.usage.first_read_protected.insert(10);
    w.usage.required.insert(10);
    CHECK(space.BeginReadImage(2, 11, capacity, b) == ErrorCode::VOLUME_BUSY);
    CHECK(space.RemoveSingleReadImage() == ErrorCode::VOLUME_BUSY && w.attempts.empty());
    w.usage.first_read_protected.clear();
    w.usage.busy.insert(10);
    CHECK(space.BeginReadImage(2, 11, capacity, b) == ErrorCode::VOLUME_BUSY);
    w.usage.busy.clear();
    CHECK(space.BeginReadImage(2, 11, capacity, b) == ErrorCode::SUCCESS);
    CHECK(w.removed == std::vector<uint64_t>{10});
    CHECK(space.AbortReadImage(b) == ErrorCode::SUCCESS && fs::is_empty(w.image));
    CHECK(space.AbortReadImage(b) == ErrorCode::SUCCESS);
    CHECK(space.AdoptWriteBundle(90, bundle) == ErrorCode::SUCCESS);
    CHECK(space.BeginReadImage(3, 12, 1, a) == ErrorCode::VOLUME_FULL_NO_READABLE);
}

void ReadRollback() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    CHECK(space.SetCapacityInBytes(100ULL << 20) == ErrorCode::SUCCESS);
    {
        space_manager::ReadImageHandle abandoned;
        CHECK(space.BeginReadImage(1, 10, 100ULL << 20, abandoned) == ErrorCode::SUCCESS);
    }
    CHECK(fs::is_empty(w.image));
    space_manager::ReadImageHandle h;
    CHECK(space.BeginReadImage(2, 10, 4, h) == ErrorCode::SUCCESS);
    CHECK(::write(h.fd(), "abc", 3) == 3);
    CHECK(space.CommitReadImage(h) == ErrorCode::INVALID_VOLUME_FORMAT);
    CHECK(space.BeginReadImage(3, 10, 4, h) == ErrorCode::SUCCESS);
    CHECK(::write(h.fd(), "abcd", 4) == 4);
    w.reject_arrival = 10;
    CHECK(space.CommitReadImage(h) == ErrorCode::OUT_OF_MEMORY);
    CHECK(w.arrived.empty() && fs::is_empty(w.image));
    CHECK(space.BeginReadImage(4, 10, 4, h) == ErrorCode::SUCCESS);
    CHECK(::write(h.fd(), "abcd", 4) == 4);
    std::ofstream(w.image / "volume_10.vimg") << "existing";
    CHECK(space.CommitReadImage(h) == ErrorCode::VOLUME_ALREADY_EXISTS);
    CHECK(fs::file_size(w.image / "volume_10.vimg") == 8);
    CHECK(!fs::exists(w.image / ".volume_10_4.part"));
    CheckStats(space, 0, 0, 0, 0);
}

void ConcurrentReadReservations() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    CHECK(space.SetCapacityInBytes(100ULL << 20) == ErrorCode::SUCCESS);
    std::array<space_manager::ReadImageHandle, 8> handles;
    std::array<ErrorCode, 8> results{};
    std::vector<std::thread> threads;
    for (size_t i = 0; i < handles.size(); ++i)
        threads.emplace_back([&, i] {
            results[i] = space.BeginReadImage(i + 1, i + 1, 50ULL << 20, handles[i]);
        });
    for (auto& thread : threads) thread.join();
    size_t accepted = 0;
    for (auto result : results) {
        if (result == ErrorCode::SUCCESS) ++accepted;
        else CHECK(result == ErrorCode::VOLUME_FULL_NO_READABLE);
    }
    space_manager::ImageDirStats stats;
    CHECK(accepted == 2 && space.GetStats(stats) == ErrorCode::SUCCESS);
    CHECK(stats.read_reserved_bytes == (100ULL << 20) && stats.free_bytes == 0);
    for (auto& handle : handles) CHECK(space.AbortReadImage(handle) == ErrorCode::SUCCESS);
    CHECK(fs::is_empty(w.image));
    CheckStats(space, 0, 0, 0, 0);
}

void ConcurrentDelivery() {
    Workspace w;
    SpaceManager space(w.image.string(), w.Callbacks());
    const auto source = w.Publish(41).string();
    const auto bytes = BundleBase(source);
    CHECK(space.SetCapacityInBytes(bytes) == ErrorCode::SUCCESS);
    std::array<ErrorCode, 8> results{};
    std::vector<std::thread> threads;
    for (size_t i = 0; i < results.size(); ++i) {
        threads.emplace_back([&, i] { results[i] = space.AdoptWriteBundle(41, source); });
    }
    for (auto& thread : threads) thread.join();
    for (const auto code : results) CHECK(code == ErrorCode::SUCCESS);
    CheckStats(space, 0, 1, 0, bytes);
}

}  // namespace

int main() try {
    HandoffAndRelease();
    CapacityAndLru();
    SharedReadAndRollback();
    SparseAndVariableReadSizes();
    UsageAndBestFit();
    UsageRaceAndRollback();
    SharedReadUsage();
    IncompleteAndOverCapacity();
    Recovery();
    RejectConflictsAndUnsafePaths();
    OversizedBundle();
    ConcurrentDelivery();
    ReadReservation();
    ReadRollback();
    ConcurrentReadReservations();
    std::cout << "SpaceManager: 15 cases passed\n";
    return 0;
} catch (const std::exception& ex) {
    std::cerr << "SpaceManager: " << ex.what() << '\n';
    return 1;
}
