// 由 run_volume_manager_new_10g_test.sh 在独立工作目录中分进程调用。
#include "volume_manager.h"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <stdexcept>
#include <sys/resource.h>

namespace {
namespace fs = std::filesystem;
using namespace volumemanager;

constexpr uint64_t MiB = 1ULL << 20;
constexpr uint64_t capacity = 10ULL << 30;
constexpr uint64_t firstVolume = (1ULL << 32) + 1;
constexpr uint64_t fileBytes = 32 * MiB;
constexpr size_t ordinaryFiles = capacity / fileBytes;
constexpr uint64_t cacheBytes = 256 * MiB;

void Require(bool ok, const std::string& message) {
    if (!ok) throw std::runtime_error(message);
}

void Check(ErrorCode code, const std::string& operation) {
    if (code != ErrorCode::SUCCESS)
        throw std::runtime_error(operation + " failed (" + GetErrorMessage(code) + ")");
}

// 只有末尾的 1 MiB 零数据用于容纳压缩帧和元数据开销，其余为确定性高熵数据。
// 跨卷场景不留空余，并在 10 GiB 后多写一个字节，覆盖非整帧尾部。
void Generate(const std::string& scenario) {
    std::mt19937_64 rng(20261215);
    std::vector<uint64_t> block(MiB / sizeof(uint64_t));
    auto writeFile = [&](size_t id, uint64_t bytes, bool zeroTail) {
        std::ofstream out;
        out.exceptions(std::ios::failbit | std::ios::badbit);
        out.open("input/" + std::to_string(id), std::ios::binary);
        while (bytes) {
            const auto n = std::min(bytes, MiB);
            if (zeroTail && bytes == MiB) std::fill(block.begin(), block.end(), 0);
            else std::generate(block.begin(), block.end(), [&] { return rng(); });
            out.write(reinterpret_cast<const char*>(block.data()), n);
            bytes -= n;
        }
        out.close();
    };
    if (scenario == "mixed" || scenario == "cross") {
        writeFile(1, scenario == "cross" ? capacity + 1 : capacity, scenario == "mixed");
        writeFile(2, MiB / 2, false);
        writeFile(3, 0, false);
    } else {
        for (size_t i = 1; i <= ordinaryFiles; ++i) writeFile(i, fileBytes, i == ordinaryFiles);
    }
}

std::string Image(uint64_t id) {
    return "image-" + std::to_string(id) + ".vimg";
}

// 只替代上层的卷号分配和镜像接管。真正的封卷、落盘和挂载均由模块执行。
struct Receiver final : IPackReporter {
    uint64_t next = firstVolume;
    ErrorCode RequestVolumeId(uint64_t& id) override {
        id = next++;
        return ErrorCode::SUCCESS;
    }
    ErrorCode OnPackFinished(const PackReport& report) override {
        if (report.result != ErrorCode::SUCCESS) return report.result;
        fs::rename(report.volume_path, Image(report.volume_id));
        return ErrorCode::SUCCESS;
    }
};

// ru_maxrss 是从进程启动至当前检查点的累计峰值。
uint64_t PrintPeak(const char* step) {
    rusage usage{};
    Require(getrusage(RUSAGE_SELF, &usage) == 0, "getrusage failed");
    std::cout << "peak_through_" << step << "_KiB=" << usage.ru_maxrss << std::endl;
    return static_cast<uint64_t>(usage.ru_maxrss) * 1024;
}

// 逐段比对原文件，测试本身也不生成完整的还原副本。
void Verify(const std::string& path, const std::string& original, uint64_t inode,
            uint64_t volume, uint32_t expected_frames) {
    PreparedFile file;
    Check(file.Open(path), "open prepared file");
    const auto bytes = fs::file_size(original);
    const auto task = "task_" + std::to_string(file.task_id());
    Require(file.total_file_size() == bytes && file.slices().size() == expected_frames,
            "prepared file size or frame count mismatch");
    if (expected_frames == 1) {
        Require(fs::is_regular_file(path) && fs::path(path).filename() == task + ".raw" &&
                    !fs::exists(fs::path(path).parent_path() / task), "expected standalone raw file");
        Require(file.volume_id() == 0 && file.inode_id() == 0 && file.file_name().empty() &&
                    file.slices()[0].size == bytes && !file.slices()[0].offset, "unexpected raw metadata");
    } else {
        Require(file.file_name() == fs::path(original).filename() && file.volume_id() == volume &&
                    file.inode_id() == inode && fs::path(path).filename() == task, "manifest identity mismatch");
        size_t entries = 0;
        for (const auto& item : fs::directory_iterator(path)) {
            Require(item.is_regular_file(), "unexpected directory entry");
            ++entries;
        }
        Require(entries == file.slices().size() + 1, "unexpected files in task directory");
    }
    std::ifstream input(original, std::ios::binary);
    std::string reference(MiB, '\0'), data;
    for (uint64_t pos = 0; pos < bytes;) {
        const auto n = std::min<uint64_t>(MiB, bytes - pos);
        Check(file.ReadRange(pos, n, data), "read logical range");
        Require(input.read(reference.data(), n) && data.size() == n &&
                    data.compare(0, n, reference, 0, n) == 0, "incorrect data at " + std::to_string(pos));
        pos += n;
    }
    Check(file.ReadRange(bytes, 1, data), "EOF");
    Require(data.empty(), "nonempty EOF");
    Check(file.ReadRange(UINT64_MAX, UINT64_MAX, data), "past EOF");
    Require(data.empty(), "offset overflow");
    Check(file.ReadRange(0, 0, data), "zero length");
    Require(data.empty(), "zero length read returned data");
    if (bytes) {
        Check(file.ReadRange(bytes - 1, UINT64_MAX, data), "clamp at EOF");
        Require(data.size() == 1 && data.front() == reference[(bytes - 1) % MiB], "wrong final byte");
    }
    for (size_t i = 1; i < file.slices().size(); ++i) {
        const auto start = file.slices()[i].offset - 1;
        input.seekg(start);
        Check(file.ReadRange(start, 2, data), "read across slice boundary");
        Require(input.read(reference.data(), 2) && data.size() == 2 &&
                    data.compare(0, 2, reference, 0, 2) == 0, "bad transition at " + std::to_string(start));
    }
}

// 用小样本覆盖缓存边界、后续分组出错时的回滚和同一组 inode 重试。
void CheckCache() {
    VolumeManager vm(32 * MiB);
    vm.temp_dir_ = "tmp/";
    vm.SetMaxCacheSize(2 * MiB);
    Check(vm.SetBasePath("input"), "SetBasePath");
    std::ofstream("input/block", std::ios::binary) << std::string(MiB, 'a');
    std::ofstream("input/byte", std::ios::binary) << 'b';
    Check(vm.AddFilesToCollect({"block", "block"}, {1, 2}), "exact fit");
    Require(vm.GetCacheSize() == 2 * MiB && vm.GetPoolBytes() == 0, "exact fit bypassed cache");
    Check(vm.AddFileToCollect("byte", 3), "flush before reading");
    Require(vm.GetCacheSize() == 1 && vm.GetPoolBytes() > 0, "prior cache not flushed");
    Check(vm.ForceSeal(), "seal prior data");
    for (auto id : vm.GetMountedVolumeIds()) Check(vm.ReleaseVolumeImage(id), "release prior data");

    // 第三个文件恰好越界一个字节。预先占用其暂存路径，验证前一组不会留在池里。
    const std::vector<std::string> names{"block", "block", "byte"};
    const std::vector<uint64_t> ids{4, 5, 6};
    const auto collision = vm.temp_dir_ + "temp_6.zst";
    std::ofstream(collision) << 'x';
    Require(vm.AddFilesToCollect(names, ids) == ErrorCode::IO_ERROR, "missing staging error");
    Require(vm.GetCacheFileCount() == 0 && vm.GetTempBytes() == 0 && vm.GetPoolBytes() == 0,
            "failed batch left pending entries");
    Require(fs::file_size(collision) == 1 && fs::remove(collision) && fs::is_empty("tmp"),
            "staging cleanup mismatch");
    Check(vm.AddFilesToCollect(names, ids), "retry same batch");
    Check(vm.ForceSeal(), "seal retry");
    Require(vm.GetMountedVolumeCount() == 1, "retry volume missing");
    const auto volume = vm.GetMountedVolumeIds().front();
    Check(vm.SetReadDir("read"), "SetReadDir");
    auto restore = [&] {
        std::string path;
        Check(vm.ReadFile(volume, 4, path), "restore block");
        Verify(path, "input/block", 4, volume, 1);
        Require(fs::remove(path) && fs::is_empty("read"), "extra single-frame files or directories");
    };
    restore();
    restore();
    const auto disabled = vm.GetReadCacheStats();
    Require(!disabled.raw_count && !disabled.compressed_count && !disabled.volume_count &&
                !disabled.raw_refills && !disabled.compressed_refills && !disabled.volume_refills,
            "read cache populated by default");
    vm.SetReadCacheCapacity(2 * MiB, 2 * MiB, 0);
    restore();
    restore();
    const auto enabled = vm.GetReadCacheStats();
    Require(enabled.raw_hits == 1 && enabled.compressed_refills == 1, "read cache opt-in failed");
    vm.SetReadCacheCapacity(0, 2 * MiB, 0);
    restore();
    Require(vm.GetReadCacheStats().compressed_hits == 1, "single-frame compressed cache miss");
    Check(vm.ReleaseVolumeImage(volume), "release retry");
    Require(fs::is_empty("tmp") && !vm.GetTempBytes(), "retry cleanup incomplete");
    std::cout << "PASS cache\n";
}

// 小样本独立覆盖乱序多帧、跨片读取、缓存命中、损坏及目录生命周期。
void CheckSlices() {
    SliceOptions options;
    options.threshold_bytes = MiB;
    options.slice_bytes = MiB;
    VolumeManager vm(8 * MiB, 3, options);
    vm.temp_dir_ = "tmp/";
    Check(vm.SetBasePath("input"), "SetBasePath");
    const std::string name = "sample file";
    const std::string bytes = std::string(MiB, 'A') + std::string(MiB, 'B') +
                              std::string(MiB, 'C') + "tail";
    std::ofstream("input/" + name, std::ios::binary) << bytes;
    std::ofstream("input/empty", std::ios::binary);
    std::ofstream("input/single", std::ios::binary) << "single frame";
    Check(vm.AddFilesToCollect({name, "empty", "single"}, {1, 2, 3}), "add slices");
    Check(vm.ForceSeal(), "seal slices");
    const auto id = vm.GetMountedVolumeIds().at(0);
    FileReadTask task(10001);
    std::string path;
    Check(vm.ReadFile(id, 1, path, task), "default read directory");
    Require(path == "tmp/read/task_10001", "default directory");
    Verify(path, "input/" + name, 1, id, 4);
    std::string other;
    FileReadTask duplicate(10001);
    Require(vm.ReadFile(id, 2, other, duplicate) == ErrorCode::INVALID_PARAMETER && other.empty(),
            "existing task replaced");
    Require(vm.ReadFile(id, 3, other, duplicate) == ErrorCode::INVALID_PARAMETER && other.empty(),
            "single-frame file reused a directory task ID");

    PreparedFile file;
    Check(file.Open(path), "open sliced task");
    std::string data;
    Check(file.ReadRange(MiB - 1, 2 * MiB + 5, data), "read across four slices");
    Require(data == bytes.substr(MiB - 1), "cross-slice content mismatch");
    Check(file.ReadRange(2 * MiB, 1, data), "boundary read");
    Require(data == "C", "boundary off by one");
    fs::remove(path + "/slice_1.raw");
    Require(file.ReadRange(MiB - 1, 3, data) == ErrorCode::IO_ERROR && data == "C",
            "partial result on missing slice");
    Require(file.Open(path) != ErrorCode::SUCCESS, "missing slice ignored");
    fs::remove_all(path);

    Check(vm.ReadFile(id, 3, path, task), "single frame with explicit ID");
    Require(path == "tmp/read/task_10001.raw", "single frame path");
    Require(vm.ReadFile(id, 3, other, duplicate) == ErrorCode::INVALID_PARAMETER &&
                vm.ReadFile(id, 1, other, duplicate) == ErrorCode::INVALID_PARAMETER && other.empty(),
            "existing raw task replaced");
    Verify(path, "input/single", 3, id, 1);
    Check(file.Open(path), "reopen single frame");
    Check(file.ReadRange(2, 5, data), "raw subrange");
    Require(data == "ngle " && fs::remove(path) && fs::is_empty("tmp/read"), "raw content or cleanup");
    Require(file.ReadRange(0, 1, data) == ErrorCode::IO_ERROR && data == "ngle ", "removed raw file");

    Check(vm.SetReadDir("read"), "SetReadDir");
    Check(vm.ReadFile(id, 2, path), "restore empty");
    Verify(path, "input/empty", 2, id, 0);
    fs::remove_all(path);
    vm.SetReadCacheCapacity(5 * MiB, MiB, 0);
    Check(vm.ReadFile(id, 1, path), "populate cache");
    Check(vm.ReadFile(id, 1, other), "raw cache hit");
    Require(path != other && vm.GetReadCacheStats().raw_hits == 1, "raw cache/auto ID");
    Verify(path, "input/" + name, 1, id, 4);
    Verify(other, "input/" + name, 1, id, 4);
    fs::remove_all(path);
    fs::remove_all(other);
    vm.SetReadCacheCapacity(0, MiB, 0);
    Check(vm.ReadFile(id, 1, path), "compressed cache hit");
    Require(vm.GetReadCacheStats().compressed_hits == 1, "compressed cache miss");
    Verify(path, "input/" + name, 1, id, 4);
    std::ofstream(path + "/manifest", std::ios::app) << "extra";
    Require(file.Open(path) == ErrorCode::INVALID_VOLUME_FORMAT, "malformed manifest accepted");
    fs::remove_all(path);
    vm.SetReadCacheCapacity(0, 0, 0);

    FileMetadata meta;
    Check(vm.GetFileMetadata(id, 1, meta), "lookup record");
    FileMetadata single;
    Check(vm.GetFileMetadata(id, 3, single), "lookup single frame");
    std::fstream image(vm.mounted_volume_paths_.at(id), std::ios::binary | std::ios::in | std::ios::out);
    image.seekp(meta.offset_in_volume);
    image.put(0);
    image.seekp(single.offset_in_volume);
    image.put(0);
    image.close();
    path.clear();
    Require(vm.ReadFile(id, 1, path) == ErrorCode::INVALID_VOLUME_FORMAT && path.empty() &&
                fs::is_empty("read"), "bad frame left a published or partial directory");
    Require(vm.ReadFile(id, 3, path) == ErrorCode::INVALID_VOLUME_FORMAT && path.empty() &&
                fs::is_empty("read"), "bad single frame left a published or partial file");
    Check(vm.ReleaseVolumeImage(id), "release corrupt test image");
}

// 前、尾卷各含一帧。应按全文件的两帧发布目录。
void CheckSingleFrameTail() {
    SliceOptions options;
    options.slice_bytes = options.threshold_bytes = MiB;
    Receiver receiver;
    VolumeManager vm(3 * MiB / 2, 3, options);
    vm.temp_dir_ = "tmp/";
    vm.SetPackReporter(&receiver);
    Check(vm.SetBasePath("input"), "set cross input");
    Check(vm.SetReadDir("read"), "set cross output");
    std::mt19937_64 rng(42);
    std::vector<uint64_t> bytes(2 * MiB / sizeof(uint64_t));
    std::generate(bytes.begin(), bytes.end(), [&] { return rng(); });
    std::ofstream("input/pair", std::ios::binary).write(reinterpret_cast<const char*>(bytes.data()), 2 * MiB);
    Check(vm.AddFileToCollect("pair", 9), "pack two frames");
    Check(vm.ForceSeal(), "seal two volumes");
    const auto tail = firstVolume + 1;
    Check(vm.MountVolume(Image(tail)), "mount one-frame tail");
    FileReadTask task(10002);
    std::string path;
    Require(vm.ReadFile(tail, 9, path, task) == ErrorCode::VOLUME_NOT_FOUND && path.empty() &&
                !fs::exists("read/task_10002.raw"), "tail published as single frame");
    Check(vm.MountVolume(Image(firstVolume)), "mount one-frame front");
    Check(vm.ReadFile(tail, 9, path, task), "resume two-frame task");
    Require(path == "read/task_10002", "wrong two-frame path");
    Verify(path, "input/pair", 9, tail, 2);
    fs::remove_all(path);
    Check(vm.ReleaseVolumeImage(firstVolume), "release front");
    Check(vm.ReleaseVolumeImage(tail), "release tail");
}

void Pack(VolumeManager& vm, const std::string& scenario, size_t count) {
    Check(vm.SetBasePath("input"), "SetBasePath");
    const size_t batch = scenario == "chunked" ? 8 : count;
    uint64_t maxCached = 0;
    for (size_t start = 1; start <= count; start += batch) {
        std::vector<std::string> names;
        std::vector<uint64_t> inodes;
        for (size_t i = start; i < start + batch && i <= count; ++i) {
            names.push_back(std::to_string(i));
            inodes.push_back(i);
        }
        Check(vm.AddFilesToCollect(names, inodes), "AddFilesToCollect");
        maxCached = std::max(maxCached, vm.GetCacheSize());
    }
    std::cout << "max_cache_after_add_bytes=" << maxCached << std::endl;
    PrintPeak("add");
    Require(maxCached <= cacheBytes, "raw cache exceeded 256 MiB");
    Check(vm.FlushCache(), "FlushCache");
    PrintPeak("flush");
    Require(vm.GetCacheFileCount() == 0 && vm.GetCacheSize() == 0, "raw cache not drained");
    Check(vm.ForceSeal(), "ForceSeal");
    // 同时检查整个写入进程的累计峰值，避免只在返回前降到缓存上限。
    if (scenario == "bulk" || scenario == "chunked")
        Require(PrintPeak("seal") < 4 * cacheBytes, "ordinary packing peak RSS reached 1 GiB");
    Require(vm.GetMountedVolumeCount() == 0 && vm.GetTempBytes() == 0, "handoff incomplete");
    Require(fs::is_empty("tmp"), "staging files left behind");
}

void Restore(VolumeManager& vm, bool cross, size_t count) {
    Check(vm.SetReadDir("read/"), "SetReadDir");
    const auto tail = cross ? firstVolume + 1 : firstVolume;
    Check(vm.MountVolume(Image(tail)), "MountVolume(tail)");
    FileReadTask task(10001);
    std::string output;
    if (cross) {
        {
            FileReadTask abandoned(10001);
            Require(vm.ReadFile(tail, 1, output, abandoned) == ErrorCode::VOLUME_NOT_FOUND &&
                        !fs::is_empty("read") && !fs::exists("read/task_10001"), "expected private slices");
        }
        Require(fs::is_empty("read"), "abandoned task leaked slices");
        Require(vm.ReadFile(tail, 1, output, task) == ErrorCode::VOLUME_NOT_FOUND && output.empty(),
                "missing volume did not defer publication");
        Require(!fs::exists("read/task_10001"), "partial manifest visible");
        Check(vm.MountVolume(Image(firstVolume)), "MountVolume(front)");
        FileMetadata front, last;
        Check(vm.GetFileMetadata(firstVolume, 1, front), "GetFileMetadata(front)");
        Check(vm.GetFileMetadata(tail, 1, last), "GetFileMetadata(tail)");
        Require(front.slice_start == 0 && front.slice_end == last.slice_start &&
                    front.volume_table.empty() && last.volume_table == std::vector<uint64_t>{firstVolume, tail} &&
                    front.file_size + last.file_size == last.total_file_size,
                "invalid cross-volume slice ranges or volume table");
        std::cout << "slices=[0," << front.slice_end << "),[" << last.slice_start
                  << "," << last.slice_end << ")\n";
    }
    uint64_t maxOffset = 0;
    for (size_t i = 1; i <= count; ++i) {
        const auto name = std::to_string(i);
        FileMetadata meta;
        Check(vm.GetFileMetadata(tail, i, meta), "GetFileMetadata " + name);
        Require(meta.file_name == name && meta.total_file_size == fs::file_size("input/" + name),
                "metadata mismatch for " + name);
        if (meta.file_size) maxOffset = std::max(maxOffset, meta.offset_in_volume);
        FileReadTask next(10000 + i);
        Check(vm.ReadFile(tail, i, output, i == 1 ? task : next), "ReadFile " + name);
        Require(output == "read/task_" + std::to_string(10000 + i) +
                    (meta.slice_end == 1 ? ".raw" : ""), "wrong task path");
    }
    if (!cross) {
        Require(maxOffset > UINT32_MAX, "no nonempty file beyond 4 GiB");
        std::cout << "max_offset_bytes=" << maxOffset << "\n";
    }
    const auto cache = vm.GetReadCacheStats();
    Require(!cache.raw_count && !cache.compressed_count && !cache.volume_count, "cache retained slices");
    std::cout << "read_cache_raw_bytes=" << cache.raw_bytes
              << " read_cache_compressed_bytes=" << cache.compressed_bytes << "\n";
    for (auto id : vm.GetMountedVolumeIds()) {
        Check(vm.ReleaseVolumeImage(id), "ReleaseVolumeImage");
        Require(!fs::exists(Image(id)), "image not deleted");
    }
    Require(vm.GetMountedVolumeCount() == 0 && fs::is_empty("tmp"), "restore cleanup incomplete");
}
} // namespace

int main(int argc, char** argv) try {
    if (argc == 2 && std::string(argv[1]) == "cache") {
        CheckCache();
        return 0;
    }
    if (argc == 2 && std::string(argv[1]) == "slices") {
        CheckSlices();
        CheckSingleFrameTail();
        std::cout << "PASS slices\n";
        return 0;
    }
    Require(argc == 3, "expected scenario and phase");
    const std::string scenario = argv[1], phase = argv[2];
    const bool cross = scenario == "cross";
    const size_t count = (cross || scenario == "mixed") ? 3 : ordinaryFiles;
    if (phase == "generate") {
        Generate(scenario);
        return 0;
    }
    Receiver receiver;
    VolumeManager vm(capacity);
    vm.temp_dir_ = "tmp/";
    if (phase == "pack") {
        vm.SetPackReporter(&receiver);
        Pack(vm, scenario, count);
        Require(receiver.next == firstVolume + (cross ? 2 : 1), "unexpected volume count");
        for (auto id = firstVolume; id < receiver.next; ++id) {
            const auto bytes = fs::file_size(Image(id));
            std::cout << "volume=" << id << " bytes=" << bytes << "\n";
            Require(bytes > 0 && bytes <= capacity, "invalid image size");
            if (id == firstVolume) Require(bytes >= capacity * 99 / 100, "image below 99% capacity");
        }
    } else if (phase == "read") {
        Restore(vm, cross, count);
    } else if (phase == "verify") {
        for (size_t i = 1; i <= count; ++i) {
            const auto n = (cross || scenario == "mixed")
                ? (i == 1 ? (cross ? 161u : 160u) : (i == 2 ? 1u : 0u)) : 1u;
            Verify("read/task_" + std::to_string(10000 + i) + (n == 1 ? ".raw" : ""), "input/" + std::to_string(i),
                   i, cross ? firstVolume + 1 : firstVolume, n);
        }
        std::cout << "PASS " << scenario << " verified_files=" << count << "\n";
    } else {
        throw std::runtime_error("unknown phase");
    }
    return 0;
} catch (const std::exception& e) {
    std::cerr << "FAIL " << e.what() << "\n";
    return 1;
}
