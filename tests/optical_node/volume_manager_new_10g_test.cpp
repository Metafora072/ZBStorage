// 由 run_volume_manager_new_10g_test.sh 在独立工作目录中分进程调用。
#include "volume_manager.h"
#include "volume_bundle.h"
#include <unistd.h>
#include "pack_selector.h"
#include "serializer.h"
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <random>
#include <set>
#include <stdexcept>
#include <sys/resource.h>
#include <sys/stat.h>
#include <thread>
#include <zstd.h>

// 用例在没有其他读操作时设置屏障，暂停下一次 pread。
static std::atomic<bool> pause_next_pread{false};
static std::promise<void> read_started, resume_read;
extern "C" ssize_t __real_pread(int, void*, size_t, off_t);
extern "C" ssize_t __wrap_pread(int fd, void* data, size_t len, off_t off) {
    if (pause_next_pread.load() && pause_next_pread.exchange(false)) {
        read_started.set_value();
        if (resume_read.get_future().wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
            errno = EIO;
            return -1;
        }
    }
    return __real_pread(fd, data, len, off);
}

namespace {
namespace fs = std::filesystem;
using namespace volumemanager;

constexpr uint64_t MiB = 1ULL << 20;
constexpr uint64_t firstVolume = (1ULL << 32) + 1;
constexpr uint64_t cacheBytes = 256 * MiB;
uint64_t scaledCapacity = 100 * MiB;
constexpr uint64_t baseCapacity = 10 * 1024 * MiB;
uint64_t ScaleBytes(uint64_t bytes) {
    return (bytes * scaledCapacity + baseCapacity / 2) / baseCapacity;
}
bool scaled = false;

VolumeManagerOptions ScaledOptions() {
    VolumeManagerOptions opts;
    opts.volume_size = scaledCapacity;
    opts.slices.slice_bytes = ScaleBytes(opts.slices.slice_bytes);
    opts.slices.threshold_bytes = ScaleBytes(opts.slices.threshold_bytes);
    opts.max_raw_cache_bytes = ScaleBytes(opts.max_raw_cache_bytes);
    opts.read_index_cache_bytes = ScaleBytes(opts.read_index_cache_bytes);
    opts.processing_bytes = ScaleBytes(cacheBytes + ZSTD_compressBound(cacheBytes));
    opts.read_processing_bytes = ScaleBytes(opts.read_worker_thread_count *
        (FrameDecodeOptions::header_bytes + FrameDecodeOptions::buffer_limit));
    return opts;
}

void Require(bool ok, const std::string& message) {
    if (!ok) throw std::runtime_error(message);
}

void Check(ErrorCode code, const std::string& operation) {
    if (code != ErrorCode::SUCCESS)
        throw std::runtime_error(operation + " failed (" + GetErrorMessage(code) + ")");
}

// 只观察后台进度，不触发封卷或压缩。
void WaitForCompression(VolumeManager& vm) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (vm.GetCacheFileCount()) {
        Require(std::chrono::steady_clock::now() < deadline, "background compression stalled");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

void CheckNodeErrorCodes() {
    // 下标是节点运行快照中的数值，旧卷管理器移除后仍要能按原义恢复。
    constexpr ErrorCode codes[] = {
        ErrorCode::SUCCESS, ErrorCode::FILE_NOT_FOUND, ErrorCode::INVALID_PATH,
        ErrorCode::VOLUME_FULL, ErrorCode::VOLUME_NOT_FOUND, ErrorCode::VOLUME_ALREADY_EXISTS,
        ErrorCode::INVALID_VOLUME_FORMAT, ErrorCode::INODE_NOT_FOUND, ErrorCode::SERIALIZATION_ERROR,
        ErrorCode::IO_ERROR, ErrorCode::OUT_OF_MEMORY, ErrorCode::INVALID_VOLUME_ID,
        ErrorCode::READ_DELAY, ErrorCode::TASK_NOT_FOUND, ErrorCode::TASK_NOT_FINISH,
        ErrorCode::TASK_ALREADY_FINISH, ErrorCode::INVALID_PARAMETER, ErrorCode::MANAGER_NOT_READY,
        ErrorCode::VOLUME_FULL_NO_READABLE, ErrorCode::READ_FAILED, ErrorCode::WRITE_FAILED,
        ErrorCode::COMPRESS_FAILED, ErrorCode::PACK_FAILED, ErrorCode::BURN_FAILED,
        ErrorCode::TEMP_QUOTA_EXCEEDED, ErrorCode::RAW_CACHE_FULL, ErrorCode::SLICE_REQUIRED,
        ErrorCode::VOLUME_BUSY, ErrorCode::TASK_CANCELLED
    };
    const std::string unknown = GetErrorMessage(static_cast<ErrorCode>(-1));
    int32_t value = 0;
    for (const auto code : codes) {
        Require(static_cast<int32_t>(code) == value, "changed error code " + std::to_string(value));
        Require(GetErrorMessage(code) != unknown, "missing error message " + std::to_string(value));
        ++value;
    }
}

// 光盘节点接管写侧目录。只有测试程序将卷数据流还原到独立的读侧 image_dir。
std::string Image(uint64_t id) {
    return "image_dir/volume_" + std::to_string(id) + ".vimg";
}

VolumeMetadata ReadHeader(uint64_t id) {
    VolumeMetadata metadata;
    std::vector<uint8_t> data(VOLUME_METADATA_SIZE);
    Check(AsyncReadAt(Image(id), 0, data.size(), data), "read header");
    Check(Serializer::DeserializeVolumeMetadata(data, metadata), "decode header");
    return metadata;
}

// 独立驱动代替上层管理测试镜像。先阻止新读，文件删除成功后再通知。
void RemoveImage(VolumeManager& vm, uint64_t id) {
    Check(vm.BeginReadImageRemoval(id), "begin image removal");
    Require(fs::remove(Image(id)), "image was deleted by the volume manager");
    Check(vm.UnregisterReadImage(id), "notify image removal");
}

std::string Received(uint64_t id) {
    return "received/" + std::to_string(id);
}

void Receive(const PackReport& report) {
    const auto& dir = report.volume_path;
    Require(fs::path(dir).filename() == std::to_string(report.volume_id) &&
            fs::is_regular_file(dir + "/manifest") &&
            fs::file_size(dir + "/volume.meta") + report.user_data_size == report.image_size,
            "invalid volume directory or length");
    fs::create_directories("received");
    fs::rename(dir, Received(report.volume_id));
}

void Assemble(const std::string& dir, uint64_t id) {
    Require(!fs::exists(Image(id)), "image existed before test assembly");
    Check(WriteFileAtomically(Image(id), [&](FILE* out) {
        auto ret = StreamVolumeBundle(dir, id, [&](const uint8_t* data, size_t size) {
            return std::fwrite(data, 1, size, out) == size ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
        });
        if (ret != ErrorCode::SUCCESS) return ret;
        return !std::fflush(out) && !::fsync(::fileno(out)) ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
    }), "assemble vimg");
    fs::remove_all(dir);
}

uint64_t AssembleLocal(VolumeManager& vm, const std::string& root = "tmp") {
    Require(vm.GetRegisteredReadImageCount() == 0 && vm.GetTempBytes() == 0, "write directory mounted or charged");
    std::vector<fs::path> dirs;
    for (const auto& e : fs::directory_iterator(root))
        if (e.is_directory()) dirs.push_back(e.path());
    Require(dirs.size() == 1, "expected one sealed directory");
    const auto id = std::stoull(dirs.front().filename().string());
    Assemble(dirs.front().string(), id);
    Check(vm.RegisterReadImage(id, Image(id)), "mount assembled image");
    return id;
}

void ConfigureDirectories(VolumeManager& vm) {
    Check(vm.SetInputFileDir("input"), "SetInputFileDir");
    Check(vm.SetTempDir("tmp"), "SetTempDir");
    Check(vm.SetReadDir("read"), "SetReadDir");
}

void CheckDirectories() {
    VolumeManager writer(MiB);
    for (const auto& path : {std::string{}, std::string("bad\0path", 8)}) {
        Require(writer.SetInputFileDir(path) == ErrorCode::INVALID_PATH &&
                writer.SetTempDir(path) == ErrorCode::INVALID_PATH &&
                writer.SetReadDir(path) == ErrorCode::INVALID_PATH, "accepted invalid directory");
    }
    std::ofstream("input/source") << "data";
    Check(writer.SetInputFileDir("input"), "set input only");
    Require(writer.AddFileToCollect("source", 1) == ErrorCode::INVALID_PATH &&
            !writer.GetCacheFileCount(), "cached input without temporary directory");
    Check(writer.SetTempDir("custom/staging"), "create staging directory");
    Require(writer.SetTempDir("input/source") == ErrorCode::IO_ERROR, "accepted file as directory");
    Check(writer.AddFileToCollect("source", 1), "collect after setting directories");
    Require(writer.SetTempDir("other") == ErrorCode::INVALID_PARAMETER, "moved active staging");
    Check(writer.ForceSeal(), "seal in explicit directory");
    const auto id = AssembleLocal(writer, "custom/staging");
    const auto image = Image(id);
    Require(fs::is_regular_file(image), "missing image in image_dir");

    VolumeManager reader(MiB);
    Require(reader.RegisterReadImage(0, image) == ErrorCode::INVALID_VOLUME_ID &&
            reader.UnregisterReadImage(0) == ErrorCode::INVALID_VOLUME_ID &&
            reader.RegisterReadImage(id, "") == ErrorCode::INVALID_PATH &&
            reader.SnapshotReadImageUsage().busy.empty() && !reader.GetRegisteredReadImageCount(),
            "failed registration leaked state");
    Check(reader.UnregisterReadImage(id), "unregister before first registration");
    FileMetadata probe;
    Check(reader.RegisterReadImage(id + 1, image), "notify mismatched image");
    Require(reader.GetFileMetadata(id + 1, 1, probe) == ErrorCode::INVALID_VOLUME_ID,
            "first mount skipped volume id validation");
    Check(reader.UnregisterReadImage(id + 1), "drop mismatched image");
    Check(reader.RegisterReadImage(id, "absent"), "disk notification opened the file");
    Require(reader.IsReadImageOnDisk(id) && !reader.GetReadIndexCacheStats().peak_bytes &&
            reader.GetFileMetadata(id, 1, probe) == ErrorCode::FILE_NOT_FOUND &&
            reader.IsReadImageOnDisk(id), "file failure changed disk residency");
    Check(reader.UnregisterReadImage(id), "drop absent image");
    Check(reader.RegisterReadImage(id, image), "register by explicit path");
    Check(reader.BeginReadImageRemoval(id), "prevent new readers during unlink");
    Require(reader.IsReadImageOnDisk(id) &&
            reader.GetFileMetadata(id, 1, probe) == ErrorCode::VOLUME_NOT_FOUND &&
            reader.BeginReadImageRemoval(id) == ErrorCode::VOLUME_BUSY, "removal gate ignored");
    Check(reader.RegisterReadImage(id, image), "restore after failed unlink");
    Require(reader.RegisterReadImage(id, image) == ErrorCode::VOLUME_ALREADY_EXISTS,
            "duplicate registration replaced existing index");
    std::string output;
    Require(reader.ReadAllInodesAndDirectories(id, output) == ErrorCode::INVALID_PATH && output.empty(),
            "exported index without temporary directory");
    Check(reader.SetReadDir("custom/restored"), "set output only");
    Check(reader.ReadFile(id, 1, output), "read from external image");
    Require(fs::path(output).parent_path() == "custom/restored" && fs::file_size(output) == 4,
            "wrong output directory");
    Check(reader.SetTempDir("custom/tmp/"), "set temporary directory only for collection");
    Require(reader.AddFileToCollect("input/source", 2) == ErrorCode::INVALID_PATH,
            "implicitly used current directory for input");
    Require(reader.GetReadIndexCacheStats().cached_images == 1, "expected mounted external image");
    Check(reader.UnregisterReadImage(id), "unregister external image");
    const auto after_unregister = reader.GetReadIndexCacheStats();
    Require(!after_unregister.cached_images && !after_unregister.reserved_bytes && !reader.IsReadImageOnDisk(id),
            "unregister did not release the mounted index and residency");
    Check(reader.UnregisterReadImage(id), "repeat unregister");
    FileMetadata removed;
    Require(!reader.IsReadImageOnDisk(id) && reader.GetFileMetadata(id, 1, removed) == ErrorCode::VOLUME_NOT_FOUND,
            "unregister left a stale inode");
    RemoveImage(writer, id);
}

// 用末尾的零数据为压缩帧和元数据留空间，其余为确定性高熵数据。
// 跨卷场景不留空余，并在达到卷容量后多写一个字节，覆盖非整帧尾部。
void Generate(const std::string& scenario, uint64_t capacity, size_t count) {
    std::mt19937_64 rng(20261215);
    std::vector<uint64_t> block(MiB / sizeof(uint64_t));
    auto writeFile = [&](size_t id, uint64_t bytes, bool zeroTail) {
        std::ofstream out;
        out.exceptions(std::ios::failbit | std::ios::badbit);
        out.open("input/" + std::to_string(id), std::ios::binary);
        while (bytes) {
            const auto n = std::min(bytes, MiB);
            std::generate(block.begin(), block.end(), [&] { return rng(); });
            if (zeroTail) {
                // V4 记录与帧头长度不会随测试规模缩小，尾部留出相应元数据空间。
                const uint64_t padding = !scaled ? MiB :
                    (scenario == "mixed" ? ScaleBytes(MiB) + 8192 : capacity / count);
                const auto start = bytes > padding ? std::min(n, bytes - padding) : 0;
                std::memset(reinterpret_cast<char*>(block.data()) + start, 0, n - start);
            }
            out.write(reinterpret_cast<const char*>(block.data()), n);
            bytes -= n;
        }
        out.close();
    };
    if (scenario == "mixed" || scenario == "cross") {
        writeFile(1, scenario == "cross" ? capacity + 1 : capacity, scenario == "mixed");
        writeFile(2, scaled ? ScaleBytes(MiB / 2) : MiB / 2, false);
        writeFile(3, 0, false);
    } else {
        // 缩放后仍有 10240 份定长记录与归档元数据，约需 2 MB，预留 240 个小文件的空间。
        const size_t zeroTails = scenario == "small" ? (scaled ? 240 : capacity >> 30) : 1;
        for (size_t i = 1; i <= count; ++i) writeFile(i, capacity / count, i > count - zeroTails);
    }
}

std::string Id(uint64_t volume, uint64_t inode) {
    return "v" + std::to_string(volume) + "_i" + std::to_string(inode);
}

// 未定义业务格式，刻意包含 NUL、非 UTF-8 字节和路径分隔符。
std::string ArchiveBytes(uint64_t inode) {
    if (inode % 3 == 0) return {};
    return std::to_string(inode) + "/../not-a-path" + std::string("\0\xff", 2) +
           std::string(128 + inode % 32, 'x');
}

// 只替代上层的卷号分配和镜像接管。真正的封卷、落盘和挂载均由模块执行。
struct Receiver final : IPackReporter {
    uint64_t next = firstVolume;
    bool reject_next = false;
    bool reject_front_once = false;
    std::unordered_map<uint64_t, uint64_t> sizes;
    ErrorCode RequestVolumeId(uint64_t& id) override {
        if (reject_next) {
            reject_next = false;
            return ErrorCode::IO_ERROR;
        }
        id = next++;
        return ErrorCode::SUCCESS;
    }
    ErrorCode OnPackFinished(const PackReport& report) override {
        if (report.result != ErrorCode::SUCCESS) return report.result;
        if (reject_front_once) {
            Require(report.volume_id == firstVolume && report.file_count == 1 && report.inode_ids.empty(),
                    "unexpected report for the first fragment");
            reject_front_once = false;
            return ErrorCode::IO_ERROR;
        }
        // 从实际 V4 记录检查归档字节，同时独立核对回调只列出完整文件和尾卷。
        std::ifstream input(report.volume_path + "/volume.meta", std::ios::binary);
        uint64_t cursor = VOLUME_METADATA_SIZE;
        const uint64_t end = report.image_size - report.user_data_size;
        input.seekg(cursor);
        size_t reported = 0;
        for (uint32_t i = 0; i < report.file_count; ++i) {
            FileIndex index;
            Check(Serializer::ReadFileIndex(input, cursor, end, index), "read published index");
            const auto expected = ArchiveBytes(index.inode_id);
            Require(index.global_size == expected.size(), "wrong opaque length in volume.meta");
            if (index.global_size) {
                std::string actual(index.global_size, '\0');
                input.seekg(index.global_offset);
                Require(input.read(actual.data(), index.global_size) && actual == expected,
                        "wrong opaque bytes in volume.meta");
                input.seekg(cursor);
            }
            if (index.file_size == index.total_file_size || !index.volume_table.empty()) {
                Require(reported < report.inode_ids.size() && report.inode_ids[reported] == index.inode_id,
                        "missing or misplaced report inode");
                ++reported;
            }
        }
        Require(cursor == end && reported == report.inode_ids.size(), "extra record or reported inode");
        Receive(report);
        sizes.emplace(report.volume_id, report.image_size);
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
    const auto task = Id(volume, inode);
    Require(file.volume_id() == volume && file.inode_id() == inode, "wrong volume/inode");
    Require(file.total_file_size() == bytes && file.slices().size() == expected_frames,
            "prepared file size or frame count mismatch");
    if (expected_frames == 1) {
        Require(fs::is_regular_file(path) && fs::path(path).filename() == task + ".raw" &&
                    !fs::exists(fs::path(path).parent_path() / task), "expected standalone raw file");
        Require(!file.task_id() && file.slices()[0].volume_id == volume &&
                    file.slices()[0].size == bytes && !file.slices()[0].offset, "unexpected raw metadata");
    } else {
        Require(file.task_id() && fs::path(path).filename() == task, "manifest identity mismatch");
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

void CheckIndependentPools() {
    VolumeManagerOptions options;
    options.volume_size = MiB;
    options.write_worker_thread_count = 1;
    options.read_worker_thread_count = 1;
    options.slices.threshold_bytes = options.slices.slice_bytes = 64 * 1024;
    VolumeManager vm(options);
    ConfigureDirectories(vm);
    std::ofstream("input/ordinary") << "first volume";
    std::ofstream("input/sliced") << std::string(100 * 1024, 's');
    Check(vm.AddFileToCollect("ordinary", 1), "collect first volume");
    Check(vm.ForceSeal(), "seal first volume");
    const auto first = AssembleLocal(vm);

    // 单帧无需扫描帧头，首次 pread 由唯一的解压线程执行。
    std::string path;
    pause_next_pread = true;
    auto reading = std::async(std::launch::async, [&] { return vm.ReadFile(first, 1, path); });
    Require(read_started.get_future().wait_for(std::chrono::seconds(10)) == std::future_status::ready,
            "read worker did not start");
    const auto active = vm.SnapshotReadImageUsage();
    Require(active.busy.count(first) && active.required.count(first) &&
            vm.UnregisterReadImage(first) == ErrorCode::VOLUME_BUSY && fs::exists(Image(first)),
            "unregistered a busy volume");
    Check(vm.AddFilesToCollect({"ordinary", "sliced"}, {2, 3}), "collect while read is blocked");
    Check(vm.ForceSeal(), "seal while read is blocked");
    resume_read.set_value();
    Check(reading.get(), "read worker timed out waiting for independent write pool");
    const auto completed = vm.SnapshotReadImageUsage();
    Require(completed.busy.empty() && completed.required.empty(), "read completion leaked references");
    Verify(path, "input/ordinary", 1, first, 1);
    fs::remove(path);
    RemoveImage(vm, first);

    const auto second = AssembleLocal(vm);
    Check(vm.ReadFile(second, 3, path), "read concurrent sliced write");
    Verify(path, "input/sliced", 3, second, 2);
    fs::remove_all(path);
    RemoveImage(vm, second);
}

// 只记录回调。各用例通过真实镜像和公开接口改变任务状态。
struct ReadReceiver final : IReadReporter {
    std::mutex mutex;
    std::condition_variable changed;
    std::vector<std::vector<uint64_t>> requests;
    std::unordered_map<uint64_t, ReadReport> reports;
    size_t completions = 0;
    std::function<ErrorCode(const std::vector<uint64_t>&)> load;
    std::function<ErrorCode(const ReadReport&)> finish;

    ErrorCode OnVolumesRequired(const std::vector<uint64_t>& ids) override {
        {
            std::lock_guard<std::mutex> lock(mutex);
            requests.push_back(ids);
            changed.notify_all();
        }
        return load ? load(ids) : ErrorCode::SUCCESS;
    }

    ErrorCode OnReadFinished(const ReadReport& report) override {
        const auto result = finish ? finish(report) : ErrorCode::SUCCESS;
        std::lock_guard<std::mutex> lock(mutex);
        reports.emplace(report.task_id, report);
        ++completions;
        changed.notify_all();
        return result;
    }

    void ExpectRequest(size_t index, std::vector<uint64_t> expected) {
        std::unique_lock<std::mutex> lock(mutex);
        Require(changed.wait_for(lock, std::chrono::seconds(5), [&] { return requests.size() > index; }),
                "missing load request " + std::to_string(index));
        auto ids = requests[index];
        std::sort(ids.begin(), ids.end());
        Require(ids == expected, "incorrect volume request " + std::to_string(index));
    }

    ReadReport Wait(uint64_t id, ErrorCode expected) {
        std::unique_lock<std::mutex> lock(mutex);
        Require(changed.wait_for(lock, std::chrono::seconds(5), [&] { return reports.count(id); }),
                "missing read result " + std::to_string(id));
        auto report = reports.at(id);
        Require(report.result == expected, "task " + std::to_string(id) + ": " + GetErrorMessage(report.result));
        if (expected != ErrorCode::SUCCESS)
            Require(!report.file_size && report.prepared_path.empty(), "failed read handed off an output");
        return report;
    }
};

VolumeManagerOptions ReadOptions(size_t workers) {
    auto opts = scaled ? ScaledOptions() : VolumeManagerOptions{};
    opts.read_worker_thread_count = workers;
    if (scaled) return opts;
    opts.write_worker_thread_count = 2;
    opts.volume_size = 3 * MiB / 2;
    opts.slices.slice_bytes = opts.slices.threshold_bytes = MiB;
    return opts;
}

void PauseRead(VolumeManager& vm, uint64_t id, uint64_t inode = 1) {
    read_started = std::promise<void>();
    resume_read = std::promise<void>();
    pause_next_pread = true;
    Check(vm.SubmitRead(1, id, inode), "submit blocked file");
    Require(read_started.get_future().wait_for(std::chrono::seconds(5)) == std::future_status::ready,
            "asynchronous read did not start");
}

void CheckReadDispatch(uint64_t first, uint64_t second) {
    ReadReceiver receiver, replacement;
    {
        VolumeManager vm(ReadOptions(1));
        Require(vm.SubmitRead(1, first, 1) == ErrorCode::MANAGER_NOT_READY, "missing reporter");
        vm.SetReadReporter(&receiver);
        Require(vm.SubmitRead(1, first, 1) == ErrorCode::INVALID_PATH, "missing read directory");
        ConfigureDirectories(vm);
        Require(vm.SubmitRead(0, first, 1) == ErrorCode::INVALID_PARAMETER &&
                vm.SubmitRead(1, first, 0) == ErrorCode::INVALID_PARAMETER &&
                vm.SubmitRead(1, 0, 1) == ErrorCode::INVALID_VOLUME_ID &&
                vm.NotifyVolumeLoadFailed(first, ErrorCode::SUCCESS) == ErrorCode::INVALID_PARAMETER &&
                vm.NotifyVolumeLoadFailed(first, ErrorCode::IO_ERROR) == ErrorCode::VOLUME_NOT_FOUND &&
                vm.CancelRead(123) == ErrorCode::TASK_NOT_FOUND, "invalid async input accepted");
        Check(vm.RegisterReadImage(first, Image(first)), "register first");
        Check(vm.RegisterReadImage(second, Image(second)), "register second");
        receiver.load = [&](const std::vector<uint64_t>& ids) {
            return vm.RegisterReadImage(ids.at(0), Image(ids.at(0)));
        };
        receiver.finish = [&](const ReadReport& report) {
            if (vm.CancelRead(report.task_id) != ErrorCode::TASK_ALREADY_FINISH)
                throw std::runtime_error("cancelled during handoff");
            if (vm.StopAsyncReads() != ErrorCode::INVALID_PARAMETER)
                throw std::runtime_error("stopped from a read callback");
            return ErrorCode::SUCCESS;
        };
        PauseRead(vm, first);
        Require(vm.SubmitRead(1, second, 3) == ErrorCode::INVALID_PARAMETER, "duplicate id accepted");
        Check(vm.SubmitRead(2, second, 3), "queue cancelled file");
        Check(vm.SubmitRead(3, second, 3), "queue multi-frame file");
        const auto usage = vm.SnapshotReadImageUsage();
        Require(usage.required.size() == 2 && usage.required.count(second) &&
                usage.busy.size() == 1 && usage.busy.count(first), "queued file pinned early");
        Check(vm.UnregisterReadImage(second), "evict queued image");
        Check(vm.CancelRead(2), "cancel queued");
        Check(vm.CancelRead(1), "cancel in flight");
        Require(vm.UnregisterReadImage(first) == ErrorCode::VOLUME_BUSY, "cancel released live source");
        vm.SetReadReporter(&replacement);
        Check(vm.SetReadDir("other"), "switch output root");
        resume_read.set_value();
        receiver.Wait(1, ErrorCode::TASK_CANCELLED);
        receiver.Wait(2, ErrorCode::TASK_CANCELLED);
        receiver.ExpectRequest(0, {second});
        const auto report = receiver.Wait(3, ErrorCode::SUCCESS);
        Require(report.volume_id == second && report.inode_id == 3 && report.file_size == fs::file_size("input/multi") &&
                fs::path(report.prepared_path).parent_path() == "read", "lost submit-time context");
        Verify(report.prepared_path, "input/multi", 3, second, scaled ? 5 : 2);
        PreparedFile prepared;
        Check(prepared.Open(report.prepared_path), "open async manifest");
        Require(prepared.task_id() == 3, "wrong async manifest task id");
        Check(prepared.Remove(), "release accepted async manifest");
        Check(vm.SubmitRead(4, first, 1000), "submit missing inode");
        replacement.Wait(4, ErrorCode::INODE_NOT_FOUND);
        vm.SetReadReporter(nullptr);
        Require(vm.SubmitRead(5, first, 1) == ErrorCode::MANAGER_NOT_READY, "detached reporter accepted");
    }
    Require(receiver.completions == 3 && receiver.requests.size() == 1 && replacement.completions == 1 &&
            fs::is_empty("read"), "duplicate result or cancelled output leaked");
}

void CheckParallelReads(uint64_t id) {
    ReadReceiver receiver;
    {
        auto options = ReadOptions(2);
        options.read_processing_bytes = 0; // 专项验证两名读者并行，另有单额度限流用例。
        VolumeManager vm(options);
        ConfigureDirectories(vm);
        vm.SetReadReporter(&receiver);
        Check(vm.RegisterReadImage(id, Image(id)), "register parallel reads");
        PauseRead(vm, id);
        Check(vm.SubmitRead(2, id, 2), "parallel second file");
        const auto report = receiver.Wait(2, ErrorCode::SUCCESS);
        Verify(report.prepared_path, "input/two", 2, id, 1);
        Require(vm.UnregisterReadImage(id) == ErrorCode::VOLUME_BUSY, "lost other reader's pin");
        resume_read.set_value();
        auto first = receiver.Wait(1, ErrorCode::SUCCESS);
        Check(vm.UnregisterReadImage(id), "release after parallel reads");
        Verify(first.prepared_path, "input/one", 1, id, 1);
        fs::remove(first.prepared_path);
        fs::remove(report.prepared_path);
        Check(vm.RegisterReadImage(id, Image(id)), "register for queue stress");
        for (uint64_t i = 3; i <= 514; ++i) Check(vm.SubmitRead(i, id, 9999), "submit queue stress");
        for (uint64_t i = 3; i <= 514; ++i) receiver.Wait(i, ErrorCode::INODE_NOT_FOUND);
        auto usage = vm.SnapshotReadImageUsage();
        Require(usage.busy.empty() && usage.required.empty(), "dispatch leaked volume references");
    }
    Require(receiver.completions == 514 && receiver.requests.empty(), "unexpected parallel read report");
}

void CheckReadFailures(uint64_t id, uint64_t raw) {
    ReadReceiver receiver;
    ReadReport thrown{};
    receiver.load = [](const std::vector<uint64_t>& ids) {
        if (ids.front() == 95) return ErrorCode::IO_ERROR;
        if (ids.front() == 96) throw std::runtime_error("load callback failure");
        return ErrorCode::SUCCESS;
    };
    receiver.finish = [&](const ReadReport& report) {
        if (report.task_id == 1) return ErrorCode::IO_ERROR;
        if (report.task_id == 9) {
            thrown = report;
            throw std::runtime_error("raw handoff failure");
        }
        return ErrorCode::SUCCESS;
    };
    {
        VolumeManager vm(ReadOptions(1));
        ConfigureDirectories(vm);
        vm.SetReadReporter(&receiver);
        Check(vm.RegisterReadImage(id, Image(id)), "register rejected output");
        Check(vm.SubmitRead(1, id, 3), "submit rejected output");
        auto rejected = receiver.Wait(1, ErrorCode::SUCCESS);
        // 单线程串行执行，第二次读取同一文件必须在拒收清理后成功。
        Check(vm.SubmitRead(2, id, 3), "repeat after rejection");
        auto accepted = receiver.Wait(2, ErrorCode::SUCCESS);
        Require(rejected.prepared_path == accepted.prepared_path, "changed prepared path");
        fs::remove_all(accepted.prepared_path);
        Check(vm.RegisterReadImage(raw, Image(raw)), "register raw output");
        Check(vm.SubmitRead(9, raw, 1), "throw in raw handoff");
        Check(vm.SubmitRead(10, raw, 1), "repeat after throwing handoff");
        auto retried = receiver.Wait(10, ErrorCode::SUCCESS);
        Require(thrown.task_id == 9 && thrown.result == ErrorCode::SUCCESS &&
                retried.prepared_path == thrown.prepared_path, "raw handoff leaked output");
        fs::remove(retried.prepared_path);
        Check(vm.SubmitRead(3, 91, 3), "submit load failure");
        receiver.ExpectRequest(0, {91});
        Check(vm.NotifyVolumeLoadFailed(91, ErrorCode::IO_ERROR), "load failed");
        receiver.Wait(3, ErrorCode::IO_ERROR);
        Check(vm.SubmitRead(4, 92, 3), "submit cancelled wait");
        receiver.ExpectRequest(1, {92});
        Check(vm.CancelRead(4), "cancel waiting");
        receiver.Wait(4, ErrorCode::TASK_CANCELLED);
        Check(vm.SubmitRead(7, 95, 3), "reject load");
        receiver.Wait(7, ErrorCode::IO_ERROR);
        Check(vm.SubmitRead(8, 96, 3), "throw in load callback");
        receiver.Wait(8, ErrorCode::READ_FAILED);
        Check(vm.SubmitRead(5, 93, 3), "submit shutdown wait");
        receiver.ExpectRequest(4, {93});
        Check(vm.SubmitRead(6, 94, 3), "worker free while missing");
        receiver.ExpectRequest(5, {94});
    }
    receiver.Wait(5, ErrorCode::TASK_CANCELLED);
    receiver.Wait(6, ErrorCode::TASK_CANCELLED);
    // 抛出异常的第 9 号任务未进入接收方的完成表。
    Require(receiver.completions == 9 && fs::is_empty("read"), "shutdown missed a task or leaked files");
}

void CheckAsyncCrossVolume(uint64_t small) {
    Receiver pack;
    ReadReceiver reader;
    auto scan_options = ReadOptions(2);
    scan_options.read_index_cache_bytes = sizeof(FileIndex); // 尾卷的卷表使其超出预算
    VolumeManager vm(scan_options);
    ConfigureDirectories(vm);
    vm.SetPackReporter(&pack);
    vm.SetReadReporter(&reader);
    std::mt19937_64 rng(42);
    const uint32_t frames = scaled ? 321 : 3;
    const auto frame = ReadOptions(2).slices.slice_bytes;
    {
        std::vector<uint64_t> bytes(frame / sizeof(uint64_t));
        std::ofstream out("input/three", std::ios::binary);
        for (uint32_t i = 0; i < frames; ++i) {
            std::generate(bytes.begin(), bytes.end(), [&] { return rng(); });
            out.write(reinterpret_cast<const char*>(bytes.data()), frame);
        }
    }
    Check(vm.AddFileToCollect("three", 8, ArchiveBytes(8)), "collect three volumes");
    Check(vm.ForceSeal(), "seal three volumes");
    const auto middle = firstVolume + 1, tail = firstVolume + 2;
    Require(pack.next == tail + 1, "expected three volumes");
    for (auto id = firstVolume; id <= tail; ++id) Assemble(Received(id), id);

    // 单工作线程且全部镜像可用。跨卷文件处理完第一卷后应让已经排队的小文件先完成。
    {
        std::vector<uint64_t> order;
        ReadReceiver fifo;
        fifo.finish = [&](const ReadReport& report) {
            order.push_back(report.task_id);
            return ErrorCode::SUCCESS;
        };
        auto options = ReadOptions(1);
        options.read_index_cache_bytes = sizeof(FileIndex) + 3 * sizeof(uint64_t);
        VolumeManager serial(options);
        ConfigureDirectories(serial);
        serial.SetReadReporter(&fifo);
        for (auto id : {firstVolume, middle, tail, small})
            Check(serial.RegisterReadImage(id, Image(id)), "register FIFO fixture");
        Require(!serial.GetReadIndexCacheStats().peak_bytes, "registration mounted FIFO indexes");
        FileMetadata probe;
        for (auto id : {firstVolume, middle, tail})
            Check(serial.GetFileMetadata(id, 8, probe), "mount cross-volume index");
        const auto cached = serial.GetReadIndexCacheStats();
        Require(cached.cached_images == 1 && cached.reserved_bytes == options.read_index_cache_bytes &&
                cached.evictions == 2, "cross-volume table not charged");
        PauseRead(serial, tail, 8);
        Check(serial.SubmitRead(2, small, 1), "queue short read");
        resume_read.set_value();
        const auto short_read = fifo.Wait(2, ErrorCode::SUCCESS);
        const auto long_read = fifo.Wait(1, ErrorCode::SUCCESS);
        Require(order == std::vector<uint64_t>{2, 1}, "cross-volume file monopolized worker");
        Require(fifo.requests.empty() && serial.GetRegisteredReadImageCount() == 4 &&
                serial.GetReadIndexCacheStats().rebuilds == 2, "cold volume prompted another disc load");
        Verify(long_read.prepared_path, "input/three", 8, tail, frames);
        fs::remove_all(long_read.prepared_path);
        fs::remove(short_read.prepared_path);
    }

    Check(vm.SubmitRead(1, tail, 8), "submit missing tail");
    reader.ExpectRequest(0, {tail});
    Check(vm.RegisterReadImage(tail, Image(tail)), "load tail");
    reader.ExpectRequest(1, {firstVolume, middle});
    Require(!vm.GetReadIndexCacheStats().reserved_bytes && vm.GetReadIndexCacheStats().bypasses == 1,
            "uncached volume table leaked a reservation");
    Check(vm.NotifyVolumeLoadFailed(middle, ErrorCode::READ_FAILED), "fail partial restore");
    reader.Wait(1, ErrorCode::READ_FAILED);
    Require(fs::is_empty("read") && vm.SnapshotReadImageUsage().required.empty(), "partial restore leaked");

    Check(vm.SubmitRead(2, tail, 8), "retry cross-volume read");
    reader.ExpectRequest(2, {firstVolume, middle});
    RemoveImage(vm, tail);
    Check(vm.RegisterReadImage(middle, Image(middle)), "load middle before front");
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    for (;;) {
        const auto usage = vm.SnapshotReadImageUsage();
        if (usage.required.size() == 1 && usage.required.count(firstVolume) && usage.busy.empty()) break;
        Require(std::chrono::steady_clock::now() < deadline, "middle volume stalled");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    RemoveImage(vm, middle);
    Check(vm.RegisterReadImage(firstVolume, Image(firstVolume)), "load front last");
    const auto report = reader.Wait(2, ErrorCode::SUCCESS);
    RemoveImage(vm, firstVolume);
    Require(report.file_size == frames * frame && report.volume_id == tail &&
            reader.requests.size() == 3 && reader.completions == 2, "incorrect cross-volume completion");
    Verify(report.prepared_path, "input/three", 8, tail, frames);
    fs::remove_all(report.prepared_path);
}

void RemovePrepared(const std::string& path) {
    PreparedFile file;
    Check(file.Open(path), "open before removal");
    Check(file.Remove(), "remove prepared output");
    std::string data;
    Require(!fs::exists(path) && file.slices().empty() &&
            file.ReadRange(0, 1, data) == ErrorCode::INVALID_PARAMETER, "stale prepared index");
    Check(file.Remove(), "repeat removal");
}

void CheckPreparedRemoval(uint64_t first, uint64_t second) {
    VolumeManager vm(ReadOptions(2));
    ConfigureDirectories(vm);
    Check(vm.RegisterReadImage(first, Image(first)), "register raw and empty");
    Check(vm.RegisterReadImage(second, Image(second)), "register slices");
    std::string path;
    Check(vm.ReadFile(first, 1, path), "restore raw");
    PreparedFile old;
    Check(old.Open(path), "retain original identity");
    fs::rename(path, path + ".previous");
    Check(vm.ReadFile(first, 1, path), "restore replacement");
    Require(old.Remove() == ErrorCode::INVALID_PATH && fs::exists(path), "removed replacement raw file");
    RemovePrepared(path);
    fs::rename(path + ".previous", path);
    RemovePrepared(path);

    Check(vm.ReadFile(first, 4, path), "restore empty file");
    Require(fs::is_regular_file(path + "/manifest"), "empty output missing manifest");
    RemovePrepared(path);

    Check(vm.ReadFile(second, 3, path), "restore directory");
    PreparedFile prepared;
    Check(prepared.Open(path), "open directory");
    fs::create_symlink(fs::absolute("input/one"), path + "/unexpected");
    Require(prepared.Remove() == ErrorCode::INVALID_PATH && fs::exists(path + "/manifest") &&
            fs::exists(path + "/slice_0.raw") && fs::exists("input/one"), "removed unrelated content");
    fs::remove(path + "/unexpected");
    Check(prepared.Remove(), "retry after removing unrelated entry");
    Require(!fs::exists(path) && fs::is_empty("read"), "directory not released");
}

// 占住唯一工作线程以确定性地积累一批缺卷，同时检查首次申请者取消后的接替。
void CheckSharedLoads(uint64_t first, uint64_t second) {
    ReadReceiver reader;
    VolumeManager vm(ReadOptions(1));
    ConfigureDirectories(vm);
    vm.SetReadReporter(&reader);
    Check(vm.RegisterReadImage(first, Image(first)), "register blocker");
    PauseRead(vm, first);
    Check(vm.SubmitRead(2, second, 3), "first waiting task");
    Check(vm.SubmitRead(3, second, 3), "second waiting task");
    Check(vm.CancelRead(2), "cancel load initiator");
    Check(vm.SubmitRead(4, 77, 1), "shared failure A");
    Check(vm.SubmitRead(5, 77, 2), "shared failure B");
    resume_read.set_value();
    reader.ExpectRequest(0, {77, second});
    Check(vm.SubmitRead(6, 77, 3), "join active load");
    Check(vm.NotifyVolumeLoadFailed(77, ErrorCode::FILE_NOT_FOUND), "notify shared load failure");
    Check(vm.RegisterReadImage(second, Image(second)), "load remaining volume");
    RemovePrepared(reader.Wait(1, ErrorCode::SUCCESS).prepared_path);
    reader.Wait(2, ErrorCode::TASK_CANCELLED);
    RemovePrepared(reader.Wait(3, ErrorCode::SUCCESS).prepared_path);
    for (auto id : {4, 5, 6}) reader.Wait(id, ErrorCode::FILE_NOT_FOUND);
    Check(vm.UnregisterReadImage(first), "evict first");
    Check(vm.SubmitRead(7, first, 1), "join first file");
    reader.ExpectRequest(1, {first});
    Check(vm.SubmitRead(8, first, 2), "join second file");
    Check(vm.RegisterReadImage(first, Image(first)), "wake both files");
    RemovePrepared(reader.Wait(7, ErrorCode::SUCCESS).prepared_path);
    RemovePrepared(reader.Wait(8, ErrorCode::SUCCESS).prepared_path);
    Check(vm.StopAsyncReads(), "stop shared reads");
    Require(reader.requests.size() == 2 && reader.completions == 8 &&
            vm.SnapshotReadImageUsage().required.empty(), "duplicate request or stale waiters");
}

void CheckReadBudget(uint64_t first, uint64_t second) {
    auto options = ReadOptions(4);
    if (!scaled) options.read_processing_bytes = 64 * 1024;
    ReadReceiver reader;
    VolumeManager vm(options);
    ConfigureDirectories(vm);
    vm.SetReadReporter(&reader);
    Check(vm.RegisterReadImage(first, Image(first)), "budget raw");
    Check(vm.RegisterReadImage(second, Image(second)), "budget slices");
    PauseRead(vm, first);
    Check(vm.SubmitRead(2, second, 3), "queued for budget");
    Check(vm.CancelRead(2), "cancel before budget");
    reader.Wait(2, ErrorCode::TASK_CANCELLED);
    const auto active = vm.GetReadProcessingMemoryStats();
    Require(active.limit_bytes == options.read_processing_bytes && active.reserved_bytes == active.limit_bytes &&
            !vm.GetProcessingMemoryStats().reserved_bytes && !vm.SnapshotReadImageUsage().busy.count(second),
            "read processing budget isolation");
    std::string restored;
    auto sync = std::async(std::launch::async, [&] { return vm.ReadFile(second, 3, restored); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!vm.SnapshotReadImageUsage().required.count(second)) {
        Require(std::chrono::steady_clock::now() < deadline, "sync read not admitted");
        std::this_thread::yield();
    }
    const bool blocked = !vm.SnapshotReadImageUsage().busy.count(second) &&
                         sync.wait_for(std::chrono::milliseconds(0)) == std::future_status::timeout;
    resume_read.set_value();
    Check(sync.get(), "sync after budget release");
    Require(blocked, "sync bypassed read budget");
    RemovePrepared(restored);
    RemovePrepared(reader.Wait(1, ErrorCode::SUCCESS).prepared_path);
    const auto stats = vm.GetReadProcessingMemoryStats();
    Require(!stats.reserved_bytes && stats.peak_bytes == stats.limit_bytes, "read budget not returned");
    std::cout << "read_limit_bytes=" << stats.limit_bytes << " read_peak_bytes=" << stats.peak_bytes << "\n";

    options.read_processing_bytes = 1;
    VolumeManager tiny(options);
    ConfigureDirectories(tiny);
    tiny.SetReadReporter(&reader);
    Require(tiny.SubmitRead(10, first, 1) == ErrorCode::OUT_OF_MEMORY &&
            tiny.ReadFile(first, 1, restored) == ErrorCode::OUT_OF_MEMORY &&
            tiny.SnapshotReadImageUsage().required.empty(), "impossible budget stalled or leaked");
}

void CheckReadShutdown(uint64_t first) {
    ReadReceiver reader;
    VolumeManager vm(ReadOptions(4));
    ConfigureDirectories(vm);
    vm.SetReadReporter(&reader);
    Check(vm.RegisterReadImage(first, Image(first)), "shutdown raw");
    Check(vm.SubmitRead(2, 55, 1), "missing at shutdown");
    reader.ExpectRequest(0, {55});
    PauseRead(vm, first);
    auto stop = std::async(std::launch::async, [&] { return vm.StopAsyncReads(); });
    reader.Wait(2, ErrorCode::TASK_CANCELLED);
    const bool draining = stop.wait_for(std::chrono::milliseconds(0)) == std::future_status::timeout &&
                          vm.UnregisterReadImage(first) == ErrorCode::VOLUME_BUSY;
    resume_read.set_value();
    Check(stop.get(), "drain shutdown");
    reader.Wait(1, ErrorCode::TASK_CANCELLED);
    Check(vm.StopAsyncReads(), "repeat shutdown");
    const auto usage = vm.SnapshotReadImageUsage();
    Require(draining && reader.completions == 2 && usage.busy.empty() && usage.required.empty() &&
            !vm.GetReadProcessingMemoryStats().reserved_bytes && fs::is_empty("read") &&
            vm.SubmitRead(3, 55, 2) == ErrorCode::MANAGER_NOT_READY, "shutdown did not drain");
}

void CheckFirstReadProtection(uint64_t first) {
    std::atomic<int> released{0}, abandoned{0};
    ReadReceiver reader;
    VolumeManager vm(ReadOptions(1));
    vm.SetReadImageReleaseCallback([&](uint64_t id) {
        // 回调须在驻留表锁外执行，首次保护转 BUSY 不可触发。
        const auto state = vm.SnapshotReadImageUsage();
        if (id == first && state.busy.empty()) ++released;
        if (!id && state.first_read_protected.empty()) ++abandoned;
    });
    ConfigureDirectories(vm);
    std::string file;
    {
        FileReadTask one(71);
        Require(vm.ReadFile(first, 1, file, one) == ErrorCode::VOLUME_NOT_FOUND, "first demand");
        {
            FileReadTask two(72);
            Require(vm.ReadFile(first, 2, file, two) == ErrorCode::VOLUME_NOT_FOUND, "second demand");
            Check(vm.RegisterReadImage(first, Image(first)), "register demanded image");
            auto usage = vm.SnapshotReadImageUsage();
            Require(usage.required.count(first) && usage.first_read_protected.count(first) &&
                    usage.busy.empty() && vm.BeginReadImageRemoval(first) == ErrorCode::VOLUME_BUSY &&
                    vm.UnregisterReadImage(first) == ErrorCode::VOLUME_BUSY, "evicted before first read");
        }
        Require(vm.SnapshotReadImageUsage().first_read_protected.count(first),
                "second demand dropped shared protection");
    }
    auto usage = vm.SnapshotReadImageUsage();
    Require(usage.required.empty() && usage.first_read_protected.empty() && abandoned == 1, "abandoned protection");
    Check(vm.UnregisterReadImage(first), "evict unused image");
    Check(vm.RegisterReadImage(first, Image(first)), "late arrival without demand");
    Require(vm.SnapshotReadImageUsage().first_read_protected.empty(), "late arrival protected");
    Check(vm.UnregisterReadImage(first), "evict late arrival");

    vm.SetReadReporter(&reader);
    reader.load = [&](const auto&) { return vm.RegisterReadImage(first, Image(first)); };
    PauseRead(vm, first);
    usage = vm.SnapshotReadImageUsage();
    const bool busy = !released && usage.busy.count(first) && usage.first_read_protected.empty() &&
                      vm.BeginReadImageRemoval(first) == ErrorCode::VOLUME_BUSY;
    resume_read.set_value();
    RemovePrepared(reader.Wait(1, ErrorCode::SUCCESS).prepared_path);
    Check(vm.StopAsyncReads(), "drain first read");
    Require(busy && released == 1 && reader.requests.size() == 1, "protection to busy transition");
    Check(vm.UnregisterReadImage(first), "evict after first read");
}

void CheckReadDuringRemoval(uint64_t first, uint64_t second) {
    ReadReceiver reader;
    VolumeManager vm(ReadOptions(1));
    ConfigureDirectories(vm);
    vm.SetReadReporter(&reader);
    Check(vm.RegisterReadImage(first, Image(first)), "notify first image");
    Check(vm.RegisterReadImage(second, Image(second)), "notify second image");
    for (uint64_t task : {1, 3}) {
        Check(vm.BeginReadImageRemoval(first), "gate image removal");
        Check(vm.SubmitRead(task, first, 1), "arrive during unlink");
        // 单工作线程处理完后一任务，确认前一任务已让出执行名额。
        Check(vm.SubmitRead(task + 1, second, 999), "other image during unlink");
        reader.Wait(task + 1, ErrorCode::INODE_NOT_FOUND);
        Require(reader.requests.empty() && vm.IsReadImageOnDisk(first) &&
                vm.SnapshotReadImageUsage().required.count(first), "premature disc request");
        if (task == 3) {
            Check(vm.UnregisterReadImage(first), "confirm removal");
            reader.ExpectRequest(0, {first});
        }
        Check(vm.RegisterReadImage(first, Image(first)), "rollback or reload");
        RemovePrepared(reader.Wait(task, ErrorCode::SUCCESS).prepared_path);
    }
    Require(reader.requests.size() == 1, "unexpected disc request after rollback");
}

void CheckReadIndexCache(uint64_t first, uint64_t second, uint64_t third) {
    auto options = ReadOptions(2);
    options.read_index_cache_bytes = 4 * sizeof(FileIndex);
    {
        VolumeManager vm(options);
        ConfigureDirectories(vm);
        FileMetadata meta;
        Check(vm.RegisterReadImage(first, Image(first)), "cache three records");
        Check(vm.RegisterReadImage(second, Image(second)), "cache fourth record");
        Require(!vm.GetReadIndexCacheStats().peak_bytes, "notification reserved index memory");
        Check(vm.GetFileMetadata(first, 2, meta), "mount first");
        Check(vm.GetFileMetadata(second, 3, meta), "mount second");
        Check(vm.GetFileMetadata(first, 2, meta), "touch first");
        Check(vm.RegisterReadImage(third, Image(third)), "announce third");
        Require(!vm.GetReadIndexCacheStats().evictions, "notification evicted an index");
        Check(vm.GetFileMetadata(third, 5, meta), "evict second");
        auto stats = vm.GetReadIndexCacheStats();
        Require(stats.cached_images == 2 && stats.evictions == 1 &&
                stats.reserved_bytes == options.read_index_cache_bytes &&
                vm.GetRegisteredReadImageCount() == 3 && vm.IsReadImageOnDisk(second) && fs::exists(Image(second)) &&
                vm.RegisterReadImage(second, Image(second)) == ErrorCode::VOLUME_ALREADY_EXISTS,
                "LRU eviction changed registration or image");
        Check(vm.GetFileMetadata(first, 1, meta), "retained hot index");
        Require(!vm.GetReadIndexCacheStats().rebuilds, "wrong eviction order");

        std::promise<void> start;
        auto gate = start.get_future().share();
        std::vector<std::future<ErrorCode>> readers;
        for (int i = 0; i < 16; ++i) {
            readers.push_back(std::async(std::launch::async, [&, gate] {
                FileMetadata result;
                gate.wait();
                return vm.GetFileMetadata(second, 3, result);
            }));
        }
        start.set_value();
        for (auto& reader : readers) Check(reader.get(), "concurrent index rebuild");
        stats = vm.GetReadIndexCacheStats();
        Require(stats.rebuilds == 1 && stats.evictions == 2 && stats.peak_bytes == stats.limit_bytes,
                "cold readers duplicated rebuild or overcharged index");

        fs::rename(Image(third), Image(third) + ".away");
        Require(vm.GetFileMetadata(third, 5, meta) == ErrorCode::FILE_NOT_FOUND &&
                vm.GetReadIndexCacheStats().reserved_bytes == sizeof(FileIndex) &&
                vm.SnapshotReadImageUsage().busy.empty(), "failed rebuild leaked budget or busy pin");
        fs::rename(Image(third) + ".away", Image(third));
        std::string path;
        Check(vm.ReadAllInodesAndDirectories(third, path), "retry cold export");
        Require(fs::file_size(path) && vm.GetReadIndexCacheStats().rebuilds == 2, "cold export lost data");
        fs::remove(path);
        Check(vm.GetFileMetadata(third, 5, meta), "opaque metadata after eviction");
        Require(meta.global_metadata == ArchiveBytes(5), "cold index lost global metadata");
        Check(vm.ReadFile(first, 1, path), "sync rebuild");
        Verify(path, "input/one", 1, first, 1);
        RemovePrepared(path);
        for (auto id : {first, second, third}) Check(vm.UnregisterReadImage(id), "drop cold or hot image");
        stats = vm.GetReadIndexCacheStats();
        Require(!stats.reserved_bytes && !stats.cached_images && !vm.GetRegisteredReadImageCount(),
                "unregister leaked index");
    }
    {
        options.read_index_cache_bytes = 3 * sizeof(FileIndex);
        ReadReceiver reader;
        VolumeManager vm(options);
        ConfigureDirectories(vm);
        vm.SetReadReporter(&reader);
        Check(vm.RegisterReadImage(first, Image(first)), "fill busy index cache");
        PauseRead(vm, first);
        Check(vm.RegisterReadImage(second, Image(second)), "register while full");
        FileMetadata meta;
        Check(vm.GetFileMetadata(second, 3, meta), "scan while busy");
        auto stats = vm.GetReadIndexCacheStats();
        Require(stats.bypasses == 1 && !stats.evictions && stats.cached_images == 1 &&
                vm.BeginReadImageRemoval(first) == ErrorCode::VOLUME_BUSY &&
                vm.UnregisterReadImage(first) == ErrorCode::VOLUME_BUSY, "evicted busy index");
        resume_read.set_value();
        RemovePrepared(reader.Wait(1, ErrorCode::SUCCESS).prepared_path);
        Check(vm.SubmitRead(2, second, 3), "async rebuild after busy");
        RemovePrepared(reader.Wait(2, ErrorCode::SUCCESS).prepared_path);
        stats = vm.GetReadIndexCacheStats();
        Require(reader.requests.empty() && stats.rebuilds == 1 && stats.evictions == 1 &&
                stats.peak_bytes <= stats.limit_bytes, "index eviction caused a disc load");
        Check(vm.RegisterReadImage(third, Image(third)), "add second small index");
        Check(vm.GetFileMetadata(third, 5, meta), "mount second small index");
        Check(vm.GetFileMetadata(first, 2, meta), "reclaim two small indexes");
        stats = vm.GetReadIndexCacheStats();
        Require(stats.evictions == 3 && stats.cached_images == 1 && stats.reserved_bytes == stats.limit_bytes,
                "multi-index reclamation");
        std::vector<std::future<void>> queries;
        for (int i = 0; i < 8; ++i) {
            queries.push_back(std::async(std::launch::async, [&, i] {
                for (int n = 0; n < 50; ++n) {
                    const int k = (i + n) % 3;
                    const auto volume = k == 0 ? first : k == 1 ? second : third;
                    const uint64_t inode = k == 0 ? 1 : k == 1 ? 3 : 5;
                    FileMetadata item;
                    Check(vm.GetFileMetadata(volume, inode, item), "parallel eviction and lookup");
                    Require(item.inode_id == inode && item.volume_id == volume, "wrong record after eviction");
                }
            }));
        }
        for (auto& query : queries) query.get();
        stats = vm.GetReadIndexCacheStats();
        Require(stats.peak_bytes <= stats.limit_bytes && vm.SnapshotReadImageUsage().busy.empty() &&
                vm.GetRegisteredReadImageCount() == 3, "parallel eviction leaked memory or pins");
    }
    {
        options.read_index_cache_bytes = 1;
        VolumeManager vm(options);
        ConfigureDirectories(vm);
        const auto copy = Image(first) + ".duplicate";
        fs::copy_file(Image(first), copy);
        // 三条定长记录均无归档字节和卷表。让第二条与第一条 inode 相同。
        std::fstream bad(copy, std::ios::binary | std::ios::in | std::ios::out);
        uint64_t inode;
        bad.seekg(VOLUME_METADATA_SIZE);
        bad.read(reinterpret_cast<char*>(&inode), sizeof(inode));
        bad.seekp(VOLUME_METADATA_SIZE + FILE_METADATA_BASE_SIZE);
        bad.write(reinterpret_cast<const char*>(&inode), sizeof(inode));
        bad.close();
        Check(vm.RegisterReadImage(first, copy), "notify duplicate inode fixture");
        FileMetadata probe;
        Require(vm.GetFileMetadata(first, 1, probe) == ErrorCode::INVALID_VOLUME_FORMAT &&
                vm.IsReadImageOnDisk(first), "uncached mount ignored duplicate inode");
        fs::remove(copy);
        Check(vm.UnregisterReadImage(first), "drop duplicate inode fixture");
        Check(vm.RegisterReadImage(first, Image(first)), "register oversized index");
        std::string path;
        Check(vm.ReadFile(first, 2, path), "restore without caching");
        Verify(path, "input/two", 2, first, 1);
        RemovePrepared(path);
        FileMetadata meta;
        Require(vm.GetFileMetadata(first, 999, meta) == ErrorCode::INODE_NOT_FOUND, "missing inode in scan");
        const auto stats = vm.GetReadIndexCacheStats();
        Require(!stats.peak_bytes && !stats.cached_images && stats.bypasses == 2, "oversized index allocated");
    }
}

void CheckAsyncReads() {
    uint64_t first, second, third;
    {
        VolumeManager writer(ReadOptions(1));
        ConfigureDirectories(writer);
        std::ofstream("input/one") << "file one";
        std::ofstream("input/two") << "file two";
        std::ofstream("input/multi") << std::string((scaled ? 5 : 2) * ReadOptions(1).slices.slice_bytes, 'm');
        std::ofstream("input/empty");
        Check(writer.AddFilesToCollect({"one", "two", "empty"}, {1, 2, 4}), "collect async files");
        Check(writer.ForceSeal(), "seal async files");
        first = AssembleLocal(writer);
        Check(writer.UnregisterReadImage(first), "release first fixture");
        Check(writer.AddFileToCollect("multi", 3), "collect multi-frame file");
        Check(writer.ForceSeal(), "seal multi-frame file");
        second = AssembleLocal(writer);
        Check(writer.UnregisterReadImage(second), "release second fixture");
        Check(writer.AddFileToCollect("one", 5, ArchiveBytes(5)), "collect third index");
        Check(writer.ForceSeal(), "seal third fixture");
        third = AssembleLocal(writer);
    }
    CheckFirstReadProtection(first);
    CheckReadDuringRemoval(first, second);
    CheckReadIndexCache(first, second, third);
    CheckReadDispatch(first, second);
    CheckParallelReads(first);
    CheckReadFailures(second, first);
    CheckSharedLoads(first, second);
    CheckReadBudget(first, second);
    CheckReadShutdown(first);
    CheckPreparedRemoval(first, second);
    CheckAsyncCrossVolume(first);
}

void CheckPackSelector() {
    constexpr uint64_t header = VOLUME_METADATA_SIZE;
    const std::vector<Candidate> snapshot{
        {0, 600, 80, 1, 4}, {1, 300, 72, 0, 2}, {2, 300, 71, 0, 1},
        {3, 400, 75, 0, 3}, {4, 100, 67, 1, 5}};
    const auto exact = SelectUniqueBatch(snapshot, header + 1000, header);
    Require(exact.ids == std::vector<uint64_t>{3, 2, 1} && exact.bytes == 1000 &&
            exact.meta_bytes == 218, "wrong round, cost or sequence priority");
    const auto skip = SelectUniqueBatch(snapshot, header + 800, header);
    Require(skip.ids == std::vector<uint64_t>{3, 2, 4} && skip.bytes == 800 &&
            skip.meta_bytes == 213, "stopped at an oversized candidate");
    for (size_t i = 0; i < snapshot.size(); ++i)
        Require(snapshot[i].id == i, "selector reordered the caller's snapshot");

    const std::vector<Candidate> repeated{
        {7, 900, 75, 1, 4}, {7, 650, 70, 0, 3}, {7, 400, 67, 0, 1}, {9, 500, 68, 0, 2}};
    for (uint32_t rounds : {0u, 2u}) {
        auto batch = SelectBatch(repeated, header + 1300, header, rounds);
        Require(batch.ids == std::vector<uint64_t>{9, 7} && batch.bytes == 900 &&
                batch.meta_bytes == 135, "generic selection lost earliest record");
    }
    const auto tied = SelectBatch({{2, 400, 67, 0, 0}, {1, 400, 67, 0, 0}}, header + 400, header, 2);
    Require(tied.ids == std::vector<uint64_t>{1}, "ambiguous priority did not use ID");

    constexpr uint64_t limit = UINT32_MAX - header;
    const auto meta = SelectUniqueBatch({{1, limit, limit - 67, 0, 1}, {2, 100, 68, 0, 2},
                                         {3, 67, 67, 0, 3}}, 10 * 1024 * MiB, header);
    Require(meta.ids == std::vector<uint64_t>{1, 3} && meta.meta_bytes == limit,
            "metadata budget was not enforced independently");
    const auto large = SelectUniqueBatch({{1, UINT64_MAX - header, 67, 0, 1},
                                          {2, 100, 67, 0, 2}}, UINT64_MAX, header);
    Require(large.ids == std::vector<uint64_t>{1}, "overflow in cost check");
    Require(SelectUniqueBatch(snapshot, header, header).ids.empty() &&
            SelectBatch({}, 1024, header, 2).ids.empty(), "empty selection expected");
}

void CheckMetadata() {
    static_assert(VOLUME_METADATA_SIZE == 64 && FILE_METADATA_BASE_SIZE == 67);
    FileMetadata original, decoded;
    std::vector<uint8_t> record;
    Check(Serializer::SerializeFileMetadata(original, record), "empty record");
    Require(record.size() == 67, "wrong empty record cost");
    original.global_metadata = ArchiveBytes(5) + std::string(65536, '\0');
    original.volume_table = {firstVolume, firstVolume + 1};
    Check(Serializer::SerializeFileMetadata(original, record), "binary record");
    Require(record.size() == 67 + original.global_metadata.size() + 16, "wrong record cost");
    Check(Serializer::DeserializeFileMetadata(record, decoded), "parse binary record");
    Require(decoded.global_metadata == original.global_metadata && decoded.volume_table == original.volume_table,
            "opaque record mismatch");
    record.pop_back();
    Require(Serializer::DeserializeFileMetadata(record, decoded) == ErrorCode::SERIALIZATION_ERROR,
            "truncated volume table accepted");
    const uint32_t bad = UINT32_MAX;
    std::memcpy(record.data() + FILE_METADATA_FIXED_SIZE, &bad, sizeof(bad));
    Require(Serializer::DeserializeFileMetadata(record, decoded) == ErrorCode::SERIALIZATION_ERROR,
            "oversize payload accepted");
    uint32_t size;
    Require(SliceRecordMetadataSize(UINT32_MAX, 0, size) == ErrorCode::VOLUME_FULL,
            "record size wrapped");
    SliceVolumeRange tail;
    SliceVolumePlanner exact(64 + 67 + 7, 7), overflow(64 + 67 + 7, 8);
    Check(exact.Finish(tail), "exact metadata fit");
    Require(overflow.Finish(tail) == ErrorCode::VOLUME_FULL, "planner ignored opaque bytes");

    // 首次取号失败后，要求同一批文件及其归档字节能够完整重试。
    Receiver failure;
    failure.reject_next = true;
    VolumeManager vm(MiB);
    ConfigureDirectories(vm);
    std::ofstream("input/opaque source", std::ios::binary) << "payload";
    Require(vm.AddFileToCollect("opaque source", 5, std::string(MiB, 'a')) == ErrorCode::VOLUME_FULL,
            "oversize record admitted");
    vm.SetPackReporter(&failure);
    Check(vm.AddFileToCollect("opaque source", 5, original.global_metadata), "single metadata");
    WaitForCompression(vm);
    Require(fs::is_regular_file("tmp/v0_i5.zst"), "wrong unbound path");
    const auto pending = vm.GetPoolBytes();
    Require(vm.ForceSeal() == ErrorCode::IO_ERROR && vm.GetInflightCount() == 0 &&
            vm.GetPoolBytes() == pending && vm.GetReservedImageBytes() == 0, "bind rollback lost entry");
    vm.SetPackReporter(nullptr);
    Check(vm.ForceSeal(), "retry metadata");
    const auto id = AssembleLocal(vm);
    const auto image = Image(id);
    Require(ReadHeader(id).version == 4 && fs::file_size(image) == pending + 64,
            "image version or size mismatch");
    Check(vm.GetFileMetadata(id, 5, decoded), "immediate lookup");
    Require(decoded.global_metadata == original.global_metadata, "lost metadata on bind failure");
    Check(vm.UnregisterReadImage(id), "unmount metadata");
    Check(vm.RegisterReadImage(id, image), "remount metadata");
    Check(vm.GetFileMetadata(id, 5, decoded), "remounted lookup");
    Require(decoded.global_metadata == original.global_metadata, "remount changed opaque bytes");
    std::string output;
    Check(vm.ReadAllInodesAndDirectories(id, output), "export index");
    Require(output == "tmp/inodes_" + std::to_string(id) + ".txt", "wrong index directory");
    std::ifstream text(output);
    const std::string summary{std::istreambuf_iterator<char>(text), {}};
    Require(summary.find("not-a-path") == std::string::npos && summary.find("opaque source") == std::string::npos,
            "archive bytes or path leaked into text export");
    Check(vm.ReadFile(id, 5, output), "opaque data restore");
    Verify(output, "input/opaque source", 5, id, 1);
    fs::remove(output);
    Check(vm.UnregisterReadImage(id), "unmount before corruption");
    std::fstream corrupt(image, std::ios::in | std::ios::out | std::ios::binary);
    corrupt.seekp(64 + FILE_METADATA_FIXED_SIZE);
    corrupt.write(reinterpret_cast<const char*>(&bad), sizeof(bad));
    corrupt.close();
    Check(vm.RegisterReadImage(id, image), "notify corrupt fixture");
    Require(vm.GetFileMetadata(id, 5, decoded) == ErrorCode::INVALID_VOLUME_FORMAT &&
            vm.SnapshotReadImageUsage().busy.empty() && vm.IsReadImageOnDisk(id) &&
            !vm.GetReadIndexCacheStats().reserved_bytes, "mount accepted out-of-bounds opaque field");
    Require(vm.ReadAllInodesAndDirectories(id, output) == ErrorCode::INVALID_VOLUME_FORMAT &&
            !summary.empty() && fs::file_size(output) == summary.size(), "failed mount truncated prior export");
    Check(vm.UnregisterReadImage(id), "drop corrupt fixture");
}

// 用小样本覆盖写缓存边界、后续分组出错时的回滚和同一组 inode 重试。
size_t OpenFiles() {
    return std::distance(fs::directory_iterator("/proc/self/fd"), fs::directory_iterator{});
}

// 同步交接确认丢失时，重试只发送同一份报告。上层可以已经移走目录。
void CheckBundleDelivery() {
    struct LostAck final : IPackReporter {
        size_t requests = 0, calls = 0;
        std::string directory;
        uint32_t handoff_crc = 0;
        ErrorCode RequestVolumeId(uint64_t& id) override {
            ++requests;
            id = firstVolume;
            return ErrorCode::SUCCESS;
        }
        ErrorCode OnPackFinished(const PackReport& report) override {
            if (report.result != ErrorCode::SUCCESS) return report.result;
            Require(report.inode_ids == std::vector<uint64_t>{90}, "lost inode on delivery");
            ++calls;
            if (calls == 1) {
                directory = report.volume_path;
                handoff_crc = report.handoff_crc;
                Receive(report);
                return ErrorCode::IO_ERROR;
            }
            Require(report.volume_path == directory && report.handoff_crc == handoff_crc &&
                    fs::is_directory(Received(report.volume_id)),
                    "lost directory after missing ack");
            return ErrorCode::SUCCESS;
        }
    } receiver;
    VolumeManagerOptions options;
    options.volume_size = MiB;
    options.pack_factor = 1;
    options.max_raw_cache_bytes = 0;
    options.write_worker_thread_count = 1;
    options.read_worker_thread_count = 1;
    VolumeManager vm(options);
    ConfigureDirectories(vm);
    vm.SetPackReporter(&receiver);
    Require(vm.HighWater() == MiB, "reserved an extra volume");
    std::ofstream("input/bundle") << "hardlink";
    Check(vm.AddFileToCollect("bundle", 90), "collect bundle");
    WaitForCompression(vm);
    Require(vm.GetPoolBytes() > 0, "automatic bundle staging failed");
    const auto file = vm.pack_pool_.at(90).file;
    Require(vm.ForceSeal() == ErrorCode::IO_ERROR && receiver.calls == 1 &&
            !vm.GetTempBytes() && !vm.GetRegisteredReadImageCount() && fs::is_empty("tmp"),
            "unconfirmed delivery charged or mounted");
    const std::string directory = Received(firstVolume);
    const auto part = directory + "/0.zst";
    struct stat st{};
    Require(!::stat(part.c_str(), &st) && file->device == st.st_dev && file->inode == st.st_ino &&
            file->synced.get() == ErrorCode::SUCCESS, "copied or unsynced frame");
    Check(vm.ForceSeal(), "retry delivery");
    Require(receiver.calls == 2 && receiver.requests == 1, "rebound on delivery retry");
    const auto fail = [](const uint8_t*, size_t) { return ErrorCode::IO_ERROR; };
    const auto consume = [](const uint8_t*, size_t) { return ErrorCode::SUCCESS; };
    Require(StreamVolumeBundle(directory, firstVolume, fail) == ErrorCode::IO_ERROR,
            "ignored output failure");
    Require(StreamVolumeBundle(directory, firstVolume + 1, consume) == ErrorCode::INVALID_VOLUME_FORMAT,
            "accepted wrong volume ID");
    const auto manifest = directory + "/manifest";
    std::vector<uint8_t> bytes;
    Check(AsyncReadAll(manifest, bytes), "read manifest");
    Require(bytes.size() == 64, "expected one manifest extent");
    bytes.back() ^= 1;
    Check(AsyncWriteAll(manifest, bytes), "corrupt extent");
    Require(StreamVolumeBundle(directory, firstVolume, consume) == ErrorCode::INVALID_VOLUME_FORMAT,
            "accepted invalid volume offset");
    bytes.back() ^= 1;
    Check(AsyncWriteAll(manifest, bytes), "repair extent");
    Assemble(directory, firstVolume);
    Check(vm.RegisterReadImage(firstVolume, Image(firstVolume)), "mount after acknowledgement");
    std::string output;
    Check(vm.ReadFile(firstVolume, 90, output), "read assembled volume");
    Verify(output, "input/bundle", 90, firstVolume, 1);
    fs::remove(output);
    RemoveImage(vm, firstVolume);
}

void CheckMemoryCollect() {
    const std::string payload("ab\0cd\xffgh", 8);
    const std::string_view bytes(payload);
    VolumeManagerOptions options;
    options.volume_size = MiB;
    options.max_raw_cache_bytes = payload.size();
    options.write_worker_thread_count = 2;
    options.read_worker_thread_count = 2;
    VolumeManager vm(options);
    CollectHandle file, other;
    const auto invalid = ErrorCode::INVALID_PARAMETER;
    Require(vm.BeginCollect(1, 8, {}, file) == ErrorCode::INVALID_PATH, "missing staging accepted");
    Check(vm.SetTempDir("tmp"), "memory staging"); // 无 input 目录配置
    Require(vm.BeginCollect(0, 8, {}, file) == invalid &&
            vm.BeginCollect(1, 9, {}, file) == ErrorCode::SLICE_REQUIRED &&
            vm.BeginCollect(1, UINT64_MAX, {}, file) == ErrorCode::SLICE_REQUIRED,
            "invalid or oversized memory input accepted");
    Check(vm.BeginCollect(1, 8, ArchiveBytes(1), file), "reserve memory");
    Require(vm.GetCacheReservedBytes() == 8 && vm.GetCacheSize() == 0 &&
            vm.BeginCollect(1, 8, {}, other) == invalid && vm.BeginCollect(2, 0, {}, file) == invalid &&
            vm.BeginCollect(2, 1, {}, other) == ErrorCode::RAW_CACHE_FULL &&
            vm.WaitForCacheSpace(1, std::chrono::milliseconds(1)) == ErrorCode::RAW_CACHE_FULL &&
            vm.WaitForCacheSpace(9, std::chrono::milliseconds(1)) == ErrorCode::SLICE_REQUIRED,
            "memory reservation or inode not exclusive");
    Check(file.Write(6, bytes.substr(6)), "last chunk");
    Check(file.Write(2, bytes.substr(2, 2)), "second chunk");
    Require(file.Write(2, "x") == invalid && file.Write(3, "xy") == invalid &&
            file.Write(5, "xy") == invalid && file.Write(7, "xx") == invalid &&
            file.Write(UINT64_MAX, "x") == invalid, "overlap or overflow accepted");
    Check(file.Write(0, bytes.substr(0, 2)), "first chunk");
    Require(file.Write(0, "a") == invalid && vm.FinishCollect(file) == invalid, "gap accepted");
    Require(!vm.GetCacheFileCount() && !vm.GetPoolBytes() && fs::is_empty("tmp"),
            "incomplete input exposed to compression");
    CollectHandle moved(std::move(file));
    Check(moved.Write(4, bytes.substr(4, 2)), "close gap");
    auto waiting = std::async(std::launch::async, [&] {
        return vm.WaitForCacheSpace(8, std::chrono::seconds(5));
    });
    Check(vm.FinishCollect(moved), "commit download");
    Check(waiting.get(), "automatic compression did not return capacity");
    Require(!vm.GetCacheReservedBytes() && moved.Write(0, "x") == invalid &&
            vm.FinishCollect(moved) == invalid, "invalid completed memory state");
    Check(vm.BeginCollect(2, 0, {}, other), "empty download");
    Check(vm.FinishCollect(other), "finish empty download");
    WaitForCompression(vm);
    Require(!vm.GetCacheSize() && vm.GetPoolBytes() && vm.BeginCollect(1, 1, {}, file) == invalid,
            "premature inode reuse");
    Check(vm.ForceSeal(), "seal downloads");
    const auto volume = AssembleLocal(vm);
    Check(vm.SetReadDir("read"), "memory read directory");
    FileMetadata meta;
    Check(vm.GetFileMetadata(volume, 1, meta), "memory metadata");
    Require(meta.global_metadata == ArchiveBytes(1) && meta.total_file_size == payload.size(),
            "lost memory metadata");
    for (uint64_t inode : {1, 2}) {
        std::string path, result;
        Check(vm.ReadFile(volume, inode, path), "restore memory input");
        PreparedFile restored;
        Check(restored.Open(path), "open memory output");
        Check(restored.ReadRange(0, 100, result), "read memory output");
        Require(result == (inode == 1 ? payload : ""), "memory payload mismatch");
        fs::remove_all(path);
    }
    RemoveImage(vm, volume);

    Check(vm.SetInputFileDir("input"), "enable local input");
    std::ofstream("input/local") << "a";
    {
        CollectHandle partial;
        Check(vm.BeginCollect(1, 8, {}, partial), "reuse after seal");
        Check(partial.Write(0, "a"), "interrupted download");
        Require(vm.AddFileToCollect("local", 1) == invalid, "local collection reused receiving inode");
    }
    Check(vm.AddFileToCollect("local", 1), "release on destruction");
    WaitForCompression(vm);
    Require(vm.BeginCollect(1, 1, {}, file) == invalid && vm.GetPoolBytes(),
            "lost local input before seal");
    Check(vm.BeginCollect(2, 8, {}, file), "reuse all memory");
    Check(vm.AbortCollect(file), "abort download");
    Require(!vm.GetCacheReservedBytes() && !vm.GetCacheSize(), "abort leaked memory");
    vm.SetMaxCacheSize(0);
    Check(vm.BeginCollect(2, 9, {}, file), "reserve beyond previous limit after reset");
    Check(file.Write(0, "123456789"), "receive after reset");
    Check(vm.FinishCollect(file), "commit after reset");
    vm.SetMaxCacheSize(8);
    WaitForCompression(vm);
    Require(!vm.GetCacheSize() && !vm.GetCacheReservedBytes() && vm.GetPoolBytes(),
            "cache shrink did not release memory");
    Check(vm.ForceSeal(), "seal mixed inputs");
    RemoveImage(vm, AssembleLocal(vm));

    // 验证正常文件按顺序接收、额度复用、暂存失败重试以及管理器先销毁的情形。
    options.max_raw_cache_bytes = MiB;
    options.slices.threshold_bytes = MiB / 2;
    {
        VolumeManager writer(options);
        Check(writer.SetTempDir("tmp"), "retry staging");
        Require(writer.BeginCollect(1, MiB / 2 + 1, {}, file) == ErrorCode::SLICE_REQUIRED,
                "ignored slice threshold");
        Check(writer.BeginCollect(1, MiB / 2, {}, file), "sequential download");
        const std::string chunk(MiB / 4, 'x');
        Check(file.Write(0, chunk), "first half");
        Check(file.Write(chunk.size(), chunk), "second half");
        Require(vm.AbortCollect(file) == invalid && vm.FinishCollect(file) == invalid,
                "wrong manager accepted handle");
        const std::string collision = "tmp/v0_i1.zst";
        std::ofstream(collision) << 'x';
        Check(writer.FinishCollect(file), "finish sequential input");
        Require(writer.ForceSeal() == ErrorCode::IO_ERROR && writer.GetCacheSize() == MiB / 2 &&
                writer.WaitForCacheSpace(MiB, std::chrono::seconds(1)) == ErrorCode::IO_ERROR &&
                writer.BeginCollect(2, 1, {}, other) == ErrorCode::SUCCESS &&
                writer.BeginCollect(3, MiB / 2, {}, file) == ErrorCode::RAW_CACHE_FULL &&
                fs::remove(collision), "failed compression lost cached data or quota");
        Check(writer.AbortCollect(other), "release before retry");
        Check(writer.ForceSeal(), "seal retry");
        RemoveImage(writer, AssembleLocal(writer));
        Check(writer.BeginCollect(2, 1, {}, other), "second reservation");
        Check(writer.BeginCollect(3, MiB / 2, {}, file), "retry after seal");
        other = std::move(file);
        Require(writer.GetCacheReservedBytes() == MiB / 2, "move assignment leaked quota");
        Check(writer.AbortCollect(other), "release moved reservation");
        Check(writer.BeginCollect(4, 1, {}, file), "outliving handle");
    }
    Require(file.Write(0, "x") == invalid, "destroyed manager still accepts input");
}

// 先让封卷交付一个已完成文件，确保封卷范围已固定，再完成或取消在途下载。
void CheckReceivingSeal(bool abort, bool sliced = false) {
    struct Reporter final : IPackReporter {
        std::promise<void> first;
        std::vector<uint64_t> seen;
        uint64_t next = firstVolume;
        ErrorCode RequestVolumeId(uint64_t& id) override {
            id = next++;
            return ErrorCode::SUCCESS;
        }
        ErrorCode OnPackFinished(const PackReport& report) override {
            if (report.result != ErrorCode::SUCCESS) return report.result;
            fs::remove_all(report.volume_path);
            seen.insert(seen.end(), report.inode_ids.begin(), report.inode_ids.end());
            if (report.volume_id == firstVolume) first.set_value();
            return ErrorCode::SUCCESS;
        }
    } reporter;
    VolumeManager vm(MiB);
    Check(vm.SetTempDir("tmp"), "concurrent download staging");
    vm.SetPackReporter(&reporter);
    CollectHandle early, late;
    Check(vm.BeginCollect(1, 1, {}, early), "first download");
    Check(early.Write(0, "1"), "first byte");
    Check(vm.FinishCollect(early), "finish first");
    SliceCollectHandle download;
    RawSliceHandle frame;
    if (sliced) {
        Check(vm.BeginSliceCollect(2, 1, {}, download), "in-flight slices");
        Check(vm.AcquireSlice(download, frame), "reserve in-flight slice");
    } else {
        Check(vm.BeginCollect(2, 1, {}, early), "in-flight download");
    }
    auto first = reporter.first.get_future();
    auto seal = std::async(std::launch::async, [&] { return vm.ForceSeal(); });
    first.wait();
    Check(vm.BeginCollect(3, 1, {}, late), "post-cutoff download");
    Check(late.Write(0, "3"), "third byte");
    Check(vm.FinishCollect(late), "finish third");
    if (sliced) {
        Check(frame.Write(0, "2"), "second slice byte");
        if (!abort) Check(vm.SubmitSlice(frame), "submit during seal");
        Check(abort ? vm.AbortSliceCollect(download) : vm.FinishSliceCollect(download), "end slices");
    } else {
        Check(early.Write(0, "2"), "second byte");
        Check(abort ? vm.AbortCollect(early) : vm.FinishCollect(early), "end second");
    }
    Require(seal.get() == (abort ? ErrorCode::READ_FAILED : ErrorCode::SUCCESS) &&
            reporter.seen == (abort ? std::vector<uint64_t>{1} : std::vector<uint64_t>{1, 2}) &&
            !vm.GetCacheReservedBytes(), "download seal boundary");
    Check(vm.ForceSeal(), "seal later downloads");
    Require(reporter.seen.back() == 3 && fs::is_empty("tmp"), "lost later input");
}

// 单 worker 和一卷暂存预算。第一份数据未达到打包水位，第二份需要先交付第一卷。
void CheckAutomaticCompression() {
    Receiver receiver;
    VolumeManagerOptions options;
    options.volume_size = MiB;
    options.max_raw_cache_bytes = MiB;
    options.pack_factor = 1;
    options.write_worker_thread_count = 1;
    options.read_worker_thread_count = 1;
    VolumeManager vm(options);
    Check(vm.SetTempDir("tmp"), "automatic temp");
    Check(vm.SetReadDir("read"), "automatic read");
    vm.SetPackReporter(&receiver);
    std::string bytes(600 * 1024, 0);
    std::mt19937 rng(104);
    std::generate(bytes.begin(), bytes.end(), [&] { return static_cast<char>(rng()); });
    for (uint64_t inode : {1, 2}) {
        CollectHandle file;
        Check(vm.BeginCollect(inode, bytes.size(), ArchiveBytes(inode), file), "automatic reserve");
        Check(file.Write(0, bytes), "automatic input");
        Check(vm.FinishCollect(file), "automatic submit");
        WaitForCompression(vm);
        Require(!vm.GetCacheReservedBytes() && vm.GetPoolBytes() > bytes.size() / 2 &&
                !vm.GetProcessingMemoryStats().reserved_bytes, "background staging or credit release failed");
    }
    Check(vm.ForceSeal(), "seal after automatic pressure relief");
    Require(receiver.sizes.size() == 2 && fs::is_empty("tmp"), "quota retry lost a volume");
    for (uint64_t inode : {1, 2}) {
        const auto volume = firstVolume + inode - 1;
        Assemble(Received(volume), volume);
        Check(vm.RegisterReadImage(volume, Image(volume)), "mount automatic volume");
        std::string path, actual;
        Check(vm.ReadFile(volume, inode, path), "read automatic input");
        PreparedFile restored;
        Check(restored.Open(path), "open automatic input");
        Check(restored.ReadRange(0, bytes.size(), actual), "verify automatic input");
        Require(actual == bytes, "wrong automatic input");
        fs::remove_all(path);
        RemoveImage(vm, volume);
    }
}

void CheckCache() {
    VolumeManagerOptions options;
    options.volume_size = 32 * MiB;
    options.pack_factor = 5;
    options.max_raw_cache_bytes = 2 * MiB;
    VolumeManager vm(options);
    Require(vm.HighWater() == 160 * MiB, "configured temporary budget mismatch");
    ConfigureDirectories(vm);
    std::ofstream("input/block", std::ios::binary) << std::string(MiB, 'a');
    std::ofstream("input/byte", std::ios::binary) << 'b';
    Check(vm.AddFilesToCollect({"block", "block"}, {1, 2}), "exact fit");
    Check(vm.AddFileToCollect("byte", 3), "wait for background compression");
    WaitForCompression(vm);
    Require(!vm.GetCacheSize() && vm.GetPoolBytes() > 0, "prior cache not released");
    Check(vm.ForceSeal(), "seal prior data");
    AssembleLocal(vm);
    for (auto id : vm.GetRegisteredReadImageIds()) RemoveImage(vm, id);

    // 第三个文件恰好越界一个字节。预先占用其暂存路径，验证前一组不会留在池里。
    const std::vector<std::string> names{"block", "block", "byte"};
    const std::vector<uint64_t> ids{4, 5, 6};
    const std::string collision = "tmp/v0_i6.zst";
    std::ofstream(collision) << 'x';
    Require(vm.AddFilesToCollect(names, ids) == ErrorCode::IO_ERROR, "missing staging error");
    Require(vm.GetCacheFileCount() == 0 && vm.GetTempBytes() == 0 && vm.GetPoolBytes() == 0 &&
            !vm.GetCacheReservedBytes() && !vm.GetProcessingMemoryStats().reserved_bytes,
            "failed batch left pending entries");
    Require(fs::file_size(collision) == 1 && fs::remove(collision) && fs::is_empty("tmp"),
            "staging cleanup mismatch");
    const auto fds = OpenFiles();
    Check(vm.AddFilesToCollect(names, ids), "retry same batch");
    std::vector<uint8_t> saved;
    Check(AsyncReadAll(collision, saved), "save staged entry");
    fs::resize_file(collision, 0);
    Require(vm.ForceSeal() == ErrorCode::IO_ERROR && !vm.GetRegisteredReadImageCount() &&
            OpenFiles() == fds, "link failure leaked directory or descriptor");
    Check(AsyncWriteAll(collision, saved), "restore staged entry");
    Check(vm.ForceSeal(), "seal retry");
    AssembleLocal(vm);
    Require(vm.GetRegisteredReadImageCount() == 1 && OpenFiles() == fds, "retry image or descriptor mismatch");
    const auto volume = vm.GetRegisteredReadImageIds().front();
    auto restore = [&] {
        std::string path;
        Check(vm.ReadFile(volume, 4, path), "restore block");
        Verify(path, "input/block", 4, volume, 1);
        Require(fs::remove(path) && fs::is_empty("read"), "extra single-frame files or directories");
    };
    restore();
    restore();
    RemoveImage(vm, volume);
    Require(fs::is_empty("tmp") && !vm.GetTempBytes(), "retry cleanup incomplete");
}

// 一个整帧的处理额度同时供普通文件的读取、后台压缩和分片使用。
void CheckProcessingMemory() {
    SliceOptions options;
    options.slice_bytes = options.threshold_bytes = MiB;
    options.window = 4;
    const uint64_t limit = MiB + ZSTD_compressBound(MiB);
    std::ofstream("input/long", std::ios::binary) << std::string(5 * MiB + 1, 'x');
    for (uint64_t cache : {2 * MiB, 8 * MiB}) {
        VolumeManager vm(16 * MiB, 3, options, limit);
        ConfigureDirectories(vm);
        vm.SetMaxCacheSize(cache);
        const std::string collision = "tmp/v0_i5_s1.zst";
        std::ofstream(collision) << 'z';
        Require(vm.AddFileToCollect("long", 5) == ErrorCode::IO_ERROR &&
                !vm.GetProcessingMemoryStats().reserved_bytes && !vm.GetTempBytes() &&
                fs::remove(collision) && fs::is_empty("tmp"), "failed slice leaked resources");
        auto ordinary = std::async(std::launch::async, [&] {
            Check(vm.AddFilesToCollect(std::vector<std::string>(4, "block"), {1, 2, 3, 4}),
                  "concurrent ordinary writes");
        });
        Check(vm.AddFilesToCollect({{"long", 5}, {"block", 6}}), "retry mixed writes");
        ordinary.get();
        Check(vm.ForceSeal(), "seal mixed writes");
        const auto stats = vm.GetProcessingMemoryStats();
        Require(stats.limit_bytes == limit && stats.peak_bytes == limit && !stats.reserved_bytes,
                "shared processing budget mismatch");
        const auto volume = AssembleLocal(vm);
        for (uint64_t inode = 1; inode <= 6; ++inode) {
            std::string path;
            Check(vm.ReadFile(volume, inode, path), "read mixed writes");
            Verify(path, inode == 5 ? "input/long" : "input/block", inode, volume, inode == 5 ? 6 : 1);
            fs::remove_all(path);
        }
        RemoveImage(vm, volume);
    }
    VolumeManager small(16 * MiB, 3, options, limit - 1);
    ConfigureDirectories(small);
    Require(small.AddFileToCollect("long", 5) == ErrorCode::OUT_OF_MEMORY &&
            !small.GetProcessingMemoryStats().reserved_bytes && !small.GetTempBytes(),
            "oversized explicit frame should fail without waiting");
}

// 同一个暂存段的条目可以进不同卷。第二次取号和第一次尾卷拷贝分别失败一次。
void CheckSegments(uint64_t cache) {
    struct SegmentReceiver final : IPackReporter {
        size_t requests = 0;
        std::vector<uint64_t> volumes;
        ErrorCode RequestVolumeId(uint64_t& id) override {
            if (++requests == 2) return ErrorCode::IO_ERROR;
            id = firstVolume + volumes.size();
            return ErrorCode::SUCCESS;
        }
        ErrorCode OnPackFinished(const PackReport& report) override {
            if (report.result != ErrorCode::SUCCESS) return report.result;
            Receive(report);
            volumes.push_back(report.volume_id);
            return ErrorCode::SUCCESS;
        }
    } receiver;
    VolumeManager vm(64 * 1024, 5);
    ConfigureDirectories(vm);
    vm.SetMaxCacheSize(cache);
    vm.SetPackReporter(&receiver);
    std::mt19937 rng(411);
    std::vector<CollectFileInfo> files;
    for (uint64_t id = 1; id <= 24; ++id) {
        const auto path = "segment-" + std::to_string(id);
        std::string bytes(4096, 0);
        std::generate_n(bytes.begin(), 3100, [&] { return static_cast<char>(rng()); });
        std::ofstream("input/" + path, std::ios::binary) << bytes;
        files.push_back({path, id});
    }
    Check(vm.AddFilesToCollect(std::move(files)), "segment input");
    WaitForCompression(vm);
    Require(!vm.GetCacheReservedBytes(), "leaked segment reservation");
    Require(vm.GetTempBytes() == vm.GetPoolBytes() &&
            std::distance(fs::directory_iterator("tmp"), fs::directory_iterator{}) == 2,
            "expected two shared segments");
    Require(vm.ForceSeal() == ErrorCode::IO_ERROR && receiver.volumes.size() == 1 &&
            !vm.GetInflightCount() && !vm.GetReservedImageBytes(), "failed second bind not rolled back");
    const auto held = vm.GetTempBytes();
    uint64_t physical = 0;
    std::string path;
    for (const auto& file : fs::directory_iterator("tmp")) {
        physical += file.file_size();
        path = file.path().string();
    }
    Require(held > vm.GetPoolBytes() && held == physical + vm.pack_pool_.size() * FILE_METADATA_BASE_SIZE,
            "partially consumed segment lost disk charges");
    Require(fs::hard_link_count(path) == 2, "first volume did not share a staging inode");
    std::vector<uint8_t> saved;
    Check(AsyncReadAll(path, saved), "save shared segment");
    // 只替换暂存名来模拟短文件，已交付的共享 inode 不可改写。
    fs::rename(path, path + ".saved");
    saved.pop_back();
    Check(AsyncWriteAll(path, saved), "replace staging with short file");
    Require(vm.ForceSeal() == ErrorCode::IO_ERROR && vm.GetTempBytes() == held &&
            vm.GetInflightCount() && !vm.GetReservedImageBytes(), "truncated segment lost bound batch");
    fs::rename(path + ".saved", path);
    Check(vm.ForceSeal(), "retry shared segment");
    Require(receiver.requests == 3 && receiver.volumes.size() == 2 && !vm.GetTempBytes() &&
            fs::is_empty("tmp"), "duplicate reservation or leftover segment");
    std::set<uint64_t> seen;
    for (auto volume : receiver.volumes) {
        // 前卷拼完立即删除其目录，后卷仍需通过自己的链接读到完整数据。
        Assemble(Received(volume), volume);
        Check(vm.RegisterReadImage(volume, Image(volume)), "mount segment image");
        for (uint64_t id = 1; id <= 24; ++id) {
            FileMetadata m;
            if (vm.GetFileMetadata(volume, id, m) == ErrorCode::INODE_NOT_FOUND) continue;
            Require(seen.insert(id).second, "duplicate packed entry");
            Check(vm.ReadFile(volume, id, path), "restore segment entry");
            Verify(path, "input/segment-" + std::to_string(id), id, volume, 1);
            fs::remove(path);
        }
        RemoveImage(vm, volume);
    }
    Require(seen.size() == 24, "missing segment entries");
}

// 前四帧的压缩上界之和略低于 4 MiB。再加入 4 KiB 时原始总量仍能放下，压缩上界已超限。
void CheckCompressionBatchLimits() {
    VolumeManager vm(16 * MiB);
    ConfigureDirectories(vm);
    const uint64_t sizes[] = {MiB - 1, MiB - 1, MiB - 1, MiB - 16 * 1024, 4096, MiB - 1, MiB};
    std::vector<CollectFileInfo> files;
    for (uint64_t size : sizes) {
        const auto inode = files.size() + 1;
        const auto name = "batch-" + std::to_string(inode);
        std::ofstream("input/" + name, std::ios::binary) << std::string(size, static_cast<char>(inode));
        files.push_back({name, inode});
    }
    Check(vm.AddFilesToCollect(files), "collect batch boundaries");
    WaitForCompression(vm);
    const auto& pool = vm.pack_pool_;
    const auto& first = pool.at(1).segment;
    const auto& second = pool.at(5).segment;
    Require(first && first == pool.at(2).segment && first == pool.at(3).segment &&
            first == pool.at(4).segment, "split batch below 4 MiB bound");
    Require(second && second != first && second == pool.at(6).segment,
            "ignored 4 MiB compression bound");
    Require(!pool.at(7).segment, "batched a file of exactly 1 MiB");
    Check(vm.ForceSeal(), "seal batch boundaries");
    const auto volume = AssembleLocal(vm);
    for (const auto& file : files) {
        std::string path;
        Check(vm.ReadFile(volume, file.inode_id, path), "restore batch entry");
        Verify(path, "input/" + file.file_path, file.inode_id, volume, 1);
        fs::remove(path);
    }
    RemoveImage(vm, volume);
}

void CheckBatchRollback() {
    VolumeManager vm(16 * MiB);
    ConfigureDirectories(vm);
    vm.SetMaxCacheSize(2 * MiB);
    // 前面包含共享段和多轮独立任务。最后一轮发生路径冲突，已派发的任务必须全部回收。
    std::ofstream("input/large-block", std::ios::binary) << std::string(MiB, 'a');
    std::vector<CollectFileInfo> files;
    for (uint64_t id = 1; id <= 640; ++id)
        files.push_back({id <= 512 ? "segment-1" : "large-block", id});
    const std::string occupied = "tmp/v0_i638.zst";
    std::ofstream(occupied) << "occupied";
    Require(vm.AddFilesToCollect(files) == ErrorCode::IO_ERROR && !vm.GetTempBytes() &&
            !vm.GetProcessingMemoryStats().reserved_bytes && fs::file_size(occupied) == 8 &&
            fs::remove(occupied) && fs::is_empty("tmp"), "failed batch leaked staging or a worker");
    Check(vm.AddFilesToCollect(std::move(files)), "retry rolled back batch");
    Check(vm.ForceSeal(), "seal rolled back batch");
    const auto id = AssembleLocal(vm);
    Require(ReadHeader(id).file_count == 640, "incomplete batch after retry");
    RemoveImage(vm, id);
}

void CheckConcurrentSeal() {
    struct Receiver final : IPackReporter {
        uint64_t next = firstVolume;
        std::set<uint64_t> seen;
        ErrorCode RequestVolumeId(uint64_t& id) override {
            id = next++;
            return ErrorCode::SUCCESS;
        }
        ErrorCode OnPackFinished(const PackReport& report) override {
            if (report.result != ErrorCode::SUCCESS) return report.result;
            for (auto id : report.inode_ids)
                if (!seen.insert(id).second) return ErrorCode::INVALID_PARAMETER;
            fs::remove_all(report.volume_path);
            return ErrorCode::SUCCESS;
        }
    } receiver;
    VolumeManager vm(2 * MiB, 8);
    ConfigureDirectories(vm);
    vm.SetPackReporter(&receiver);
    std::ofstream("input/shared", std::ios::binary) << std::string(4096, 's');
    constexpr size_t batches = 16, batch = 256;
    auto collect = [&](uint64_t start) {
        for (size_t j = 0; j < batches; ++j) {
            std::vector<CollectFileInfo> files;
            for (size_t i = 0; i < batch; ++i) files.push_back({"shared", start++});
            Check(vm.AddFilesToCollect(std::move(files)), "concurrent collection");
        }
    };
    auto first = std::async(std::launch::async, collect, 1);
    auto second = std::async(std::launch::async, collect, batches * batch + 1);
    auto seal = [&] {
        for (size_t i = 0; i < batches; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            Check(vm.ForceSeal(), "concurrent seal");
        }
    };
    auto other = std::async(std::launch::async, seal);
    seal();
    first.get();
    second.get();
    other.get();
    Check(vm.ForceSeal(), "drain concurrent inputs");
    Require(receiver.seen.size() == 2 * batches * batch && !vm.GetTempBytes() &&
            !vm.GetCacheSize() && !vm.GetProcessingMemoryStats().reserved_bytes && fs::is_empty("tmp"),
            "concurrent seal lost an entry or leaked a reservation");
}

void CheckCompressionLevels() {
    std::vector<uint8_t> input(64 * 1024), frame, decoded, reference(ZSTD_compressBound(input.size()));
    std::mt19937 rng(123);
    std::generate(input.begin(), input.end(), [&] { return rng() % 11; });
    for (int level : {1, 7, 3, 1}) {
        Check(CompressionUtils::CompressDataZstd(input, frame, level), "switch compression level");
        std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> fresh(ZSTD_createCCtx(), ZSTD_freeCCtx);
        Require(fresh && !ZSTD_isError(ZSTD_CCtx_setParameter(fresh.get(), ZSTD_c_compressionLevel, level)) &&
                !ZSTD_isError(ZSTD_CCtx_setParameter(fresh.get(), ZSTD_c_checksumFlag, 1)), "reference context");
        const auto n = ZSTD_compress2(fresh.get(), reference.data(), reference.size(), input.data(), input.size());
        Require(n == frame.size() && n > 4 && (frame[4] & 4) &&
                std::equal(frame.begin(), frame.end(), reference.begin()), "stale compression parameters");
        frame.back() ^= 1;
        Require(CompressionUtils::DecompressDataZstd(frame, decoded) != ErrorCode::SUCCESS,
                "corrupt checksum accepted after level switch");
    }
}

// 旧版写出的无校验和帧仍可读，允许它与新帧出现在同一段数据中。
void CheckLegacyFrame() {
    const std::vector<uint8_t> raw{'o', 'l', 'd'};
    std::vector<uint8_t> frames(ZSTD_compressBound(raw.size()));
    const auto size = ZSTD_compress(frames.data(), frames.size(), raw.data(), raw.size(), 3);
    Require(!ZSTD_isError(size) && size > 4 && !(frames[4] & 4), "expected legacy frame");
    frames.resize(size);
    std::vector<uint8_t> current, decoded;
    Check(CompressionUtils::CompressDataZstd({'n', 'e', 'w'}, current), "compress current frame");
    frames.insert(frames.end(), current.begin(), current.end());
    FrameDecodeResult stats;
    Check(CompressionUtils::DecompressFramesToMemory(frames, 6, decoded, stats), "decode mixed frames");
    Require(stats.frame_count == 2 && std::string(decoded.begin(), decoded.end()) == "oldnew",
            "legacy frame compatibility");
}

// 仅配置暂存和读回目录。按网络回包顺序填充内存，整个采集过程没有本地原始文件。
void CheckNetworkSlices() {
    constexpr uint64_t frame = 64 * 1024;
    VolumeManagerOptions options;
    options.volume_size = 2 * MiB;
    options.slices.slice_bytes = frame;
    options.slices.window = 3;
    options.max_raw_cache_bytes = 2 * frame;
    options.processing_bytes = frame + ZSTD_compressBound(frame);
    options.write_worker_thread_count = 2;
    options.read_worker_thread_count = 1;
    VolumeManager vm(options);
    SliceCollectHandle file, other;
    RawSliceHandle a, b, c;
    CollectHandle ordinary;
    const auto invalid = ErrorCode::INVALID_PARAMETER;
    std::string bytes(12 * frame + 7, 0);
    std::mt19937 rng(2026);
    std::generate(bytes.begin(), bytes.end(), [&] { return static_cast<char>(rng()); });
    const std::string_view src(bytes);
    Require(vm.BeginSliceCollect(1, bytes.size(), {}, file) == ErrorCode::INVALID_PATH, "no stage path");
    Check(vm.SetTempDir("tmp"), "network temp");
    Check(vm.SetReadDir("read"), "network read");
    Require(vm.BeginSliceCollect(0, frame, {}, file) == invalid &&
            vm.BeginSliceCollect(1, 0, {}, file) == invalid &&
            vm.BeginSliceCollect(1, UINT64_MAX, {}, file) == ErrorCode::VOLUME_FULL &&
            vm.BeginCollect(1, bytes.size(), {}, ordinary) == ErrorCode::SLICE_REQUIRED,
            "invalid network file or wrong receive mode");
    Check(vm.BeginSliceCollect(1, bytes.size(), ArchiveBytes(1), file, 9), "begin network file");
    Require(vm.BeginCollect(1, 1, {}, ordinary) == invalid &&
            vm.BeginSliceCollect(2, frame, {}, other) == ErrorCode::TASK_NOT_FINISH &&
            vm.FinishSliceCollect(file) == invalid, "duplicate or incomplete session");
    Check(vm.BeginCollect(2, 1, {}, ordinary), "shared ordinary reservation");
    Check(vm.AcquireSlice(file, a), "first network frame");
    Require(vm.GetCacheReservedBytes() == frame + 1 && vm.AcquireSlice(file, b) == ErrorCode::RAW_CACHE_FULL,
            "network input bypassed shared cache");
    Check(vm.AbortCollect(ordinary), "release shared byte");
    Check(vm.AcquireSlice(file, b), "second network frame");
    Require(a.Index() == 0 && b.Index() == 1 && a.Offset() == 0 && b.Offset() == frame &&
            a.Size() == frame && vm.GetCacheReservedBytes() == 2 * frame &&
            vm.AcquireSlice(file, c) == ErrorCode::RAW_CACHE_FULL &&
            vm.BeginCollect(2, 1, {}, ordinary) == ErrorCode::RAW_CACHE_FULL,
            "frame geometry or cache limit");
    Require(b.Write(0, "x") == invalid && b.Write(UINT64_MAX, "x") == invalid &&
            b.Write(2 * frame - 1, "ab") == invalid, "out-of-bounds write");
    Check(b.Write(frame + 1, src.substr(frame + 1, frame - 1)), "out-of-order bytes");
    Require(b.Write(frame, "xx") == invalid && vm.SubmitSlice(b) == invalid, "overlap or hole");
    Check(b.Write(frame, src.substr(frame, 1)), "complete second");
    Check(vm.SubmitSlice(b), "submit later frame first");
    Require(vm.SubmitSlice(b) == invalid && b.Write(frame, "x") == invalid, "submitted handle reused");
    std::vector<std::future<ErrorCode>> writes;
    for (size_t i = 0; i < 16; ++i) {
        writes.push_back(std::async(std::launch::async, [&, i] {
            const auto offset = (15 - i) * (frame / 16);
            return a.Write(offset, src.substr(offset, frame / 16));
        }));
    }
    for (auto& write : writes) Check(write.get(), "parallel RPC chunks");
    Check(vm.SubmitSlice(a), "submit first frame");
    for (uint32_t index = 2; index <= 12; ++index) {
        Check(vm.AcquireSlice(file, a), "advance network window");
        Require(a.Index() == index && a.Offset() == frame * index &&
                a.Size() == (index == 12 ? 7 : frame) && vm.GetCacheReservedBytes() <= 2 * frame,
                "wrong window position or quota");
        Check(a.Write(a.Offset(), src.substr(a.Offset(), a.Size())), "fill frame");
        if (index == 12) Require(vm.FinishSliceCollect(file) == invalid, "accepted unsubmitted tail");
        Check(vm.SubmitSlice(a), "submit frame");
    }
    Require(vm.AcquireSlice(file, a) == ErrorCode::TASK_ALREADY_FINISH, "issued extra frame");
    Check(vm.FinishSliceCollect(file), "finish network slices");
    Require(!vm.GetCacheReservedBytes() && !vm.GetProcessingMemoryStats().reserved_bytes &&
            !vm.GetSliceBudgetStats().flight_used && vm.GetPoolBytes() && vm.FinishSliceCollect(file) == invalid,
            "leaked frame or missing tail");
    Check(vm.ForceSeal(), "seal network slices");
    const auto id = AssembleLocal(vm);
    std::string path, result;
    Check(vm.ReadFile(id, 1, path), "restore network slices");
    PreparedFile restored;
    Check(restored.Open(path), "open network slices");
    Check(restored.ReadRange(0, bytes.size(), result), "read network slices");
    Require(result == bytes && restored.slices().size() == 13, "network frame mismatch");
    fs::remove_all(path);
    RemoveImage(vm, id);

    // 暂存冲突由调用方排除后直接使用原缓冲区重试。
    Check(vm.BeginSliceCollect(1, frame, {}, file), "begin retry");
    Check(vm.AcquireSlice(file, a), "retry buffer");
    Check(a.Write(0, src.substr(0, frame)), "retry payload");
    const std::string collision = "tmp/v0_i1_s0.zst";
    std::ofstream(collision) << 'x';
    Check(vm.SubmitSlice(a), "enqueue retry");
    Require(vm.FinishSliceCollect(file) == ErrorCode::IO_ERROR && file.Active() &&
            vm.GetCacheReservedBytes() == frame &&
            fs::file_size(collision) == 1 && fs::remove(collision), "lost failed frame");
    Check(vm.FinishSliceCollect(file), "retry without redownload");
    Check(vm.ForceSeal(), "seal retry");
    RemoveImage(vm, AssembleLocal(vm));

    {
        SliceCollectHandle abandoned;
        Check(vm.BeginSliceCollect(1, 2 * frame, {}, abandoned), "begin abandoned");
        Check(vm.AcquireSlice(abandoned, a), "acquire before cancel");
        Check(vm.AcquireSlice(abandoned, b), "unfilled frame");
        Check(a.Write(0, src.substr(0, frame)), "cancel payload");
        Check(vm.SubmitSlice(a), "cancel submitted work");
    }
    Require(b.Write(frame, "x") == invalid && !vm.GetCacheReservedBytes() && !vm.GetTempBytes() &&
            !vm.GetProcessingMemoryStats().reserved_bytes && fs::is_empty("tmp"), "abandon leaked work");
    {
        VolumeManager short_lived(options);
        Check(short_lived.SetTempDir("tmp"), "short-lived temp");
        Check(short_lived.BeginSliceCollect(1, frame, {}, file), "manager lifetime");
        Check(short_lived.AcquireSlice(file, a), "surviving buffer");
        Require(vm.SubmitSlice(a) == invalid && vm.AbortSliceCollect(file) == invalid, "wrong owner");
    }
    Require(a.Write(0, "x") == invalid, "destroyed manager accepted network data");
}

void CheckNetworkSliceResume() {
    constexpr uint64_t frame = 64 * 1024;
    VolumeManagerOptions options;
    options.volume_size = frame * 3 / 2;
    options.max_raw_cache_bytes = frame;
    options.slices.slice_bytes = frame;
    options.slices.window = 1;
    options.write_worker_thread_count = 1;
    options.read_worker_thread_count = 2;
    Receiver receiver;
    VolumeManager vm(options);
    Check(vm.SetTempDir("tmp"), "resume temp");
    Check(vm.SetReadDir("read"), "resume read");
    vm.SetPackReporter(&receiver);
    std::string bytes(4 * frame, 0);
    std::mt19937 rng(37);
    std::generate(bytes.begin(), bytes.end(), [&] { return static_cast<char>(rng()); });
    SliceCollectHandle file;
    RawSliceHandle slice;
    const auto begin = [&](uint64_t version) {
        return vm.BeginSliceCollect(8, bytes.size(), ArchiveBytes(8), file, version);
    };
    const auto send = [&](size_t index) {
        Check(vm.AcquireSlice(file, slice), "resume frame");
        Require(slice.Index() == index && slice.Offset() == frame * index, "wrong resume position");
        Check(slice.Write(slice.Offset(), std::string_view(bytes).substr(slice.Offset(), frame)), "resume write");
        Check(vm.SubmitSlice(slice), "resume submit");
    };
    Check(begin(17), "start network cross");
    send(0);
    send(1);
    receiver.reject_next = true;
    Require(vm.AcquireSlice(file, slice) == ErrorCode::IO_ERROR && !file.Active() && !vm.GetCacheReservedBytes(),
            "failed binding lost or retained download");
    Require(begin(18) == ErrorCode::INVALID_PARAMETER &&
            vm.BeginSliceCollect(8, bytes.size(), "changed", file, 17) == ErrorCode::INVALID_PARAMETER,
            "accepted changed network source");
    // 前卷的上报名单为空，交接失败仍须关联原受理记录，重试复用已绑定卷号。
    receiver.reject_front_once = true;
    Require(begin(17) == ErrorCode::IO_ERROR && !receiver.reject_front_once && !file.Active(),
            "failed front delivery was acknowledged");
    Check(begin(17), "retry outstanding front");
    Require(receiver.next == firstVolume + 1 && receiver.sizes.count(firstVolume) == 1,
            "front retry allocated a new volume");
    send(1);
    send(2);
    Check(vm.AcquireSlice(file, slice), "acquire before interrupt");
    Require(receiver.sizes.size() == 2, "front volumes not delivered");
    Check(vm.AbortSliceCollect(file), "interrupt after delivery");
    Require(vm.ForceSeal() == ErrorCode::READ_FAILED && !vm.GetCacheReservedBytes() && !vm.GetTempBytes(),
            "seal attempted to reopen network source");
    Check(begin(17), "resume from last confirmed front");
    send(2);
    send(3);
    Check(vm.FinishSliceCollect(file), "complete resumed frames");
    Check(vm.ForceSeal(), "seal resumed tail");
    Require(receiver.sizes.size() == 4 && fs::is_empty("tmp"), "missing or duplicated volume");
    const auto tail = firstVolume + 3;
    for (uint64_t id = firstVolume; id <= tail; ++id) {
        Assemble(Received(id), id);
        Check(vm.RegisterReadImage(id, Image(id)), "mount resumed image");
    }
    FileMetadata meta;
    Check(vm.GetFileMetadata(tail, 8, meta), "resumed tail metadata");
    Require(meta.volume_table == std::vector<uint64_t>{firstVolume, firstVolume + 1, firstVolume + 2, tail},
            "resumed volume table");
    std::string path, result;
    Check(vm.ReadFile(tail, 8, path), "restore resumed file");
    PreparedFile restored;
    Check(restored.Open(path), "open resumed file");
    Check(restored.ReadRange(0, bytes.size(), result), "read resumed file");
    Require(result == bytes, "resumed payload mismatch");
    fs::remove_all(path);
    for (uint64_t id = firstVolume; id <= tail; ++id)
        RemoveImage(vm, id);
}

// 小样本独立覆盖乱序多帧、跨片读取、重复读取、损坏及目录生命周期。
void CheckSlices() {
    VolumeManagerOptions options;
    options.volume_size = 8 * MiB;
    options.slices.threshold_bytes = 2 * MiB;
    options.slices.slice_bytes = MiB;
    VolumeManager vm(options);
    Check(vm.SetInputFileDir("input/"), "set slice input");
    Check(vm.SetTempDir("tmp/"), "set slice staging");
    const std::string name = "sample file";
    const std::string bytes = std::string(MiB, 'A') + std::string(MiB, 'B') +
                              std::string(MiB, 'C') + "tail";
    std::ofstream("input/" + name, std::ios::binary) << bytes;
    std::ofstream("input/empty", std::ios::binary);
    std::ofstream("input/single", std::ios::binary) << "single frame";
    Check(vm.AddFilesToCollect({{name, 1, ArchiveBytes(1)}, {"empty", 2, ArchiveBytes(2)},
                                {"single", 3, {}}}), "add slices");
    Check(vm.ForceSeal(), "seal slices");
    const auto id = AssembleLocal(vm);
    FileReadTask task(10001);
    std::string path;
    Require(vm.ReadFile(id, 1, path, task) == ErrorCode::INVALID_PATH && path.empty() &&
            !fs::exists("tmp/read"), "implicit read directory");
    Check(vm.SetReadDir("output/first/"), "set first output");
    Check(vm.ReadFile(id, 1, path, task), "explicit read directory");
    Require(path == "output/first/" + Id(id, 1), "wrong slice directory");
    Verify(path, "input/" + name, 1, id, 4);
    std::string other;
    FileReadTask duplicate(10002);
    Require(vm.ReadFile(id, 1, other, duplicate) == ErrorCode::INVALID_PARAMETER && other.empty(),
            "existing directory replaced");
    FileReadTask different(10001);
    Check(vm.ReadFile(id, 2, other, different), "task ID must not collide across inodes");
    Verify(other, "input/empty", 2, id, 0);
    fs::remove_all(other);
    other.clear();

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
    Require(path == "output/first/" + Id(id, 3) + ".raw", "single frame path");
    Require(vm.ReadFile(id, 3, other, duplicate) == ErrorCode::INVALID_PARAMETER && other.empty(),
            "existing raw task replaced");
    Verify(path, "input/single", 3, id, 1);
    Check(file.Open(path), "reopen single frame");
    Check(file.ReadRange(2, 5, data), "raw subrange");
    Require(data == "ngle " && fs::remove(path) && fs::is_empty("output/first"), "raw content or cleanup");
    Require(file.ReadRange(0, 1, data) == ErrorCode::IO_ERROR && data == "ngle ", "removed raw file");

    Check(vm.SetReadDir("read"), "switch read directory");
    Check(vm.ReadFile(id, 2, path), "restore empty");
    Require(path == "read/" + Id(id, 2), "read directory did not switch");
    Verify(path, "input/empty", 2, id, 0);
    fs::remove_all(path);
    Check(vm.ReadFile(id, 1, path), "restore sliced file");
    Require(vm.ReadFile(id, 1, other) == ErrorCode::INVALID_PARAMETER && other.empty(),
            "implicit task replaced published data");
    Verify(path, "input/" + name, 1, id, 4);
    std::ifstream manifest(path + "/manifest", std::ios::binary);
    std::string header;
    std::getline(manifest, header);
    Require(header.find("ZB_SLICES 2 ") == 0 && header.find(name) == std::string::npos &&
            header.find("not-a-path") == std::string::npos, "names or global payload in manifest");
    std::ofstream(path + "/manifest", std::ios::app) << "extra";
    Require(file.Open(path) == ErrorCode::INVALID_VOLUME_FORMAT, "malformed manifest accepted");
    fs::remove_all(path);

    FileMetadata meta;
    Check(vm.GetFileMetadata(id, 1, meta), "lookup record");
    FileMetadata single;
    Check(vm.GetFileMetadata(id, 3, single), "lookup single frame");
    Require(meta.global_metadata == ArchiveBytes(1) && single.global_metadata.empty(),
            "freshly sealed metadata mismatch");
    std::fstream image(Image(id), std::ios::binary | std::ios::in | std::ios::out);
    // 检查实际写入的每一帧。单帧翻转负载末位，多帧只损坏尾帧校验和，保留帧头和长度。
    for (const auto* record : {&single, &meta}) {
        std::vector<uint8_t> frames(record->compressed_size);
        image.seekg(record->offset_in_volume);
        Require(image.read(reinterpret_cast<char*>(frames.data()), frames.size()).good(), "read frames");
        size_t pos = 0;
        for (auto i = record->slice_start; i < record->slice_end; ++i) {
            Require(frames.size() - pos > 4 && (frames[pos + 4] & 4), "missing Zstd content checksum");
            const auto n = ZSTD_findFrameCompressedSize(frames.data() + pos, frames.size() - pos);
            Require(!ZSTD_isError(n) && n <= frames.size() - pos, "invalid frame extent");
            pos += n;
        }
        Require(pos == frames.size() && pos > 5, "incorrect frame length");
        const auto byte = pos - (record == &single ? 5 : 1);
        image.seekp(record->offset_in_volume + byte);
        image.put(static_cast<char>(frames[byte] ^ 1));
        image.flush();
        Require(image.good(), "inject frame corruption");
        path.clear();
        Require(vm.ReadFile(id, record->inode_id, path) == ErrorCode::INVALID_VOLUME_FORMAT &&
                    path.empty() && fs::is_empty("read"), "checksum failure published data");
        image.seekp(record->offset_in_volume + byte);
        image.put(static_cast<char>(frames[byte]));
    }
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
    RemoveImage(vm, id);
}

// 前、尾卷各含一帧。应按全文件的两帧发布目录。
void CheckSingleFrameTail() {
    SliceOptions options;
    options.slice_bytes = options.threshold_bytes = MiB;
    Receiver receiver;
    VolumeManager vm(3 * MiB / 2, 2, options);
    ConfigureDirectories(vm);
    vm.SetPackReporter(&receiver);
    std::mt19937_64 rng(42);
    std::vector<uint64_t> bytes(2 * MiB / sizeof(uint64_t));
    std::generate(bytes.begin(), bytes.end(), [&] { return rng(); });
    std::ofstream("input/pair", std::ios::binary).write(reinterpret_cast<const char*>(bytes.data()), 2 * MiB);
    receiver.reject_next = true;
    Require(vm.AddFileToCollect("pair", 8, ArchiveBytes(8)) == ErrorCode::IO_ERROR &&
            fs::exists("tmp/v0_i8_s0.zst"), "interrupted front not retained");
    Require(vm.AddFileToCollect("pair", 8, "changed") == ErrorCode::INVALID_PARAMETER,
            "accepted changed metadata on retry");
    const auto mtime = fs::last_write_time("input/pair");
    fs::last_write_time("input/pair", mtime + std::chrono::seconds(1));
    Require(vm.AddFileToCollect("pair", 8, ArchiveBytes(8)) == ErrorCode::INVALID_PARAMETER,
            "accepted changed source on retry");
    fs::last_write_time("input/pair", mtime);
    Check(vm.AddFileToCollect("pair", 8, ArchiveBytes(8)), "resume interrupted front");
    Check(vm.ForceSeal(), "seal two volumes");
    const auto tail = firstVolume + 1;
    Assemble(Received(firstVolume), firstVolume);
    Assemble(Received(tail), tail);
    std::string path;
    FileReadTask task(10002);
    {
        FileReadTask abandoned;
        Require(vm.ReadFile(tail, 8, path, task) == ErrorCode::VOLUME_NOT_FOUND &&
                vm.ReadFile(tail, 8, path, abandoned) == ErrorCode::VOLUME_NOT_FOUND,
                "missing entry volume");
    }
    auto usage = vm.SnapshotReadImageUsage();
    Require(usage.required.size() == 1 && usage.required.count(tail) && usage.busy.empty(),
            "one task dropped another task's demand");
    Check(vm.RegisterReadImage(tail, Image(tail)), "register one-frame tail");
    Require(vm.ReadFile(tail, 8, path, task) == ErrorCode::VOLUME_NOT_FOUND && path.empty() &&
                !fs::exists("read/" + Id(tail, 8) + ".raw"), "tail published as single frame");
    usage = vm.SnapshotReadImageUsage();
    Require(usage.required.size() == 1 && usage.required.count(firstVolume) && usage.busy.empty(),
            "completed tail stayed pinned or missing front was lost");
    // 前一轮解压完成的帧随任务保存，补齐前卷时尾卷已被移除。
    RemoveImage(vm, tail);
    Check(vm.RegisterReadImage(firstVolume, Image(firstVolume)), "register one-frame front");
    usage = vm.SnapshotReadImageUsage();
    Require(usage.required.count(firstVolume) && usage.first_read_protected.count(firstVolume) &&
            usage.busy.empty() && vm.UnregisterReadImage(firstVolume) == ErrorCode::VOLUME_BUSY,
            "front evicted before its first use");
    // 另一读取先使用前卷，释放后原任务仍需此卷，此时才允许逐出。
    FileMetadata probe;
    Check(vm.GetFileMetadata(firstVolume, 8, probe), "first use of front");
    usage = vm.SnapshotReadImageUsage();
    Require(usage.required.count(firstVolume) && usage.first_read_protected.empty() && usage.busy.empty(),
            "idle front retained protection after first use");
    Check(vm.UnregisterReadImage(firstVolume), "evict required but idle front");
    Require(vm.SnapshotReadImageUsage().required.count(firstVolume), "eviction lost demand");
    Check(vm.RegisterReadImage(firstVolume, Image(firstVolume)), "re-register front");
    Check(vm.ReadFile(tail, 8, path, task), "resume two-frame task");
    usage = vm.SnapshotReadImageUsage();
    Require(usage.required.empty() && usage.first_read_protected.empty() && usage.busy.empty(),
            "resumed task leaked usage");
    Require(path == "read/" + Id(tail, 8), "wrong two-frame path");
    RemoveImage(vm, firstVolume);
    Verify(path, "input/pair", 8, tail, 2);
    fs::remove_all(path);
}

void CheckSliceCleanup() {
    SliceOptions options;
    options.slice_bytes = MiB;
    options.window = 4;
    VolumeManager vm(7 * MiB / 2, 3, options);
    FileMetadata meta;
    meta.inode_id = 17;
    meta.file_size = meta.total_file_size = 7 * MiB;
    std::mt19937_64 rng(7);
    std::vector<uint64_t> data(meta.file_size / sizeof(uint64_t));
    std::generate(data.begin(), data.end(), [&] { return rng(); });
    const std::string source = "input/original";
    std::ofstream(source, std::ios::binary).write(reinterpret_cast<const char*>(data.data()), meta.file_size);
    StagedSliceRange tail;
    const auto fds = OpenFiles();
    auto cancel = [](const auto&) { return ErrorCode::IO_ERROR; };
    Require(vm.StageSliceFile(source, meta, cancel, tail) == ErrorCode::INVALID_PATH,
            "slice accepted missing temporary directory");
    Check(vm.SetTempDir("tmp/session/"), "set slice directory");
    Require(vm.StageSliceFile(source, meta, cancel, tail) == ErrorCode::IO_ERROR &&
            !vm.GetProcessingMemoryStats().reserved_bytes && !vm.GetTempBytes() &&
            !vm.GetSliceBudgetStats().flight_used && fs::is_empty("tmp/session") && OpenFiles() == fds,
            "cancelled session leaked resources");
    // 第一卷交接时替换路径，最后一个尚未派发的分片仍应从原文件读取。
    size_t fronts = 0;
    auto consume = [&](const auto&) {
        if (!fronts++) {
            fs::rename(source, source + ".old");
            std::ofstream(source).close();
            fs::resize_file(source, meta.file_size);
        }
        return ErrorCode::SUCCESS;
    };
    Check(vm.StageSliceFile(source, meta, consume, tail), "retry cancelled session");
    Require(fronts == 2 && tail.frames.size() == 1 && OpenFiles() == fds, "unexpected tail or descriptor leak");
    std::vector<uint8_t> frame, decoded;
    Check(AsyncReadAll(tail.frames.front().path, frame), "read final frame");
    Check(CompressionUtils::DecompressDataZstd(frame, decoded), "decode final frame");
    Require(decoded.size() == MiB && !std::memcmp(decoded.data(),
            reinterpret_cast<const char*>(data.data()) + 6 * MiB, MiB), "read replacement file");
    vm.ReleaseSliceRange(tail);
    Require(!vm.GetTempBytes() && !vm.GetProcessingMemoryStats().reserved_bytes, "retry leaked resources");
}

void Pack(VolumeManager& vm, const std::string& scenario, size_t count) {
    const size_t batch = scenario == "chunked" ? 8 : count;
    uint64_t maxCached = 0;
    for (size_t start = 1; start <= count; start += batch) {
        std::vector<CollectFileInfo> files;
        for (size_t i = start; i < start + batch && i <= count; ++i)
            files.push_back({std::to_string(i), i, ArchiveBytes(i)});
        Check(vm.AddFilesToCollect(std::move(files)), "AddFilesToCollect");
        maxCached = std::max(maxCached, vm.GetCacheSize());
    }
    std::cout << "max_cache_after_add_bytes=" << maxCached << std::endl;
    PrintPeak("add");
    Require(maxCached <= (scaled ? ScaledOptions().max_raw_cache_bytes : cacheBytes), "raw cache exceeded limit");
    Check(vm.ForceSeal(), "ForceSeal");
    Require(vm.GetCacheFileCount() == 0 && vm.GetCacheSize() == 0, "raw cache not drained");
    // 同时检查整个写入进程的累计峰值，避免只在返回前降到缓存上限。
    if (scaled) {
        const auto stats = vm.GetProcessingMemoryStats();
        Require(!stats.reserved_bytes && stats.peak_bytes <= stats.limit_bytes &&
                stats.limit_bytes == ScaledOptions().processing_bytes, "scaled write budget exceeded");
        PrintPeak("seal");
    } else if (scenario == "bulk" || scenario == "chunked" || scenario == "small")
        Require(PrintPeak("seal") < 4 * cacheBytes, "ordinary packing peak RSS reached 1 GiB");
    Require(vm.GetRegisteredReadImageCount() == 0 && vm.GetTempBytes() == 0, "handoff incomplete");
    Require(fs::is_empty("tmp"), "staging files left behind");
}

void Restore(VolumeManager& vm, bool cross, size_t count) {
    const auto tail = cross ? firstVolume + 1 : firstVolume;
    Check(vm.RegisterReadImage(tail, Image(tail)), "register tail");
    FileReadTask task(10001);
    std::string output;
    if (cross) {
        {
            FileReadTask abandoned(10001);
            Require(vm.ReadFile(tail, 1, output, abandoned) == ErrorCode::VOLUME_NOT_FOUND &&
                        !fs::is_empty("read") && !fs::exists("read/" + Id(tail, 1)), "expected private slices");
        }
        Require(fs::is_empty("read"), "abandoned task leaked slices");
        Require(vm.ReadFile(tail, 1, output, task) == ErrorCode::VOLUME_NOT_FOUND && output.empty(),
                "missing volume did not defer publication");
        Require(!fs::exists("read/" + Id(tail, 1)), "partial manifest visible");
        FileReadTask duplicate(20001);
        Require(vm.ReadFile(tail, 1, output, duplicate) == ErrorCode::INVALID_PARAMETER && output.empty(),
                "second reader replaced unfinished task");
        Check(vm.RegisterReadImage(firstVolume, Image(firstVolume)), "register front");
        FileMetadata front, last;
        Check(vm.GetFileMetadata(firstVolume, 1, front), "GetFileMetadata(front)");
        Check(vm.GetFileMetadata(tail, 1, last), "GetFileMetadata(tail)");
        Require(front.global_metadata == ArchiveBytes(1) && last.global_metadata == front.global_metadata &&
                    front.slice_start == 0 && front.slice_end == last.slice_start &&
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
        Require(meta.global_metadata == ArchiveBytes(i) && meta.total_file_size == fs::file_size("input/" + name),
                "metadata mismatch for " + name);
        if (meta.file_size) maxOffset = std::max(maxOffset, meta.offset_in_volume);
        FileReadTask next(10000 + i);
        Check(vm.ReadFile(tail, i, output, i == 1 ? task : next), "ReadFile " + name);
        Require(output == "read/" + Id(tail, i) +
                    (meta.slice_end == 1 ? ".raw" : ""), "wrong task path");
    }
    if (!cross) {
        const auto requiredOffset = std::min<uint64_t>(UINT32_MAX, vm.volume_size_ / 2);
        Require(maxOffset > requiredOffset, "expected a nonempty file at a high offset");
        std::cout << "max_offset_bytes=" << maxOffset << "\n";
    }
    Require(fs::is_empty("tmp"), "unexpected local copy of mounted image");
    const auto index = vm.GetReadIndexCacheStats();
    Require(index.peak_bytes <= index.limit_bytes, "index cache exceeded its budget");
    if (scaled && !cross) {
        Require(index.reserved_bytes == count * sizeof(FileIndex), "wrong index accounting");
        std::cout << "index_cache_bytes=" << index.reserved_bytes << " index_limit_bytes="
                  << index.limit_bytes << "\n";
    }
    for (auto id : vm.GetRegisteredReadImageIds()) {
        RemoveImage(vm, id);
        Require(!fs::exists(Image(id)), "image not deleted");
    }
    Require(vm.GetRegisteredReadImageCount() == 0 && fs::is_empty("tmp"), "restore cleanup incomplete");
}
} // namespace

int main(int argc, char** argv) try {
    if (argc >= 3 && std::string(argv[argc - 1]) == "100MB") scaledCapacity = 100'000'000;
    const auto scaledProfile = [](const std::string& value) {
        return value == "100MiB" || value == "100MB";
    };
    if ((argc == 2 || (argc == 3 && scaledProfile(argv[2]))) && std::string(argv[1]) == "async") {
        scaled = argc == 3;
        CheckAsyncReads();
        std::cout << "PASS async\n";
        return 0;
    }
    if (argc == 2 && std::string(argv[1]) == "metadata") {
        CheckNodeErrorCodes();
        CheckPackSelector();
        CheckDirectories();
        CheckMetadata();
        std::cout << "PASS metadata\n";
        return 0;
    }
    if (argc == 2 && std::string(argv[1]) == "cache") {
        CheckIndependentPools();
        CheckMemoryCollect();
        CheckReceivingSeal(false);
        CheckReceivingSeal(true);
        CheckBundleDelivery();
        CheckAutomaticCompression();
        CheckCache();
        CheckProcessingMemory();
        CheckSegments(15 * 4096);
        CheckSegments(cacheBytes);
        CheckCompressionBatchLimits();
        CheckBatchRollback();
        CheckConcurrentSeal();
        std::cout << "PASS cache\n";
        return 0;
    }
    if (argc == 2 && std::string(argv[1]) == "slices") {
        CheckNetworkSlices();
        CheckNetworkSliceResume();
        CheckReceivingSeal(false, true);
        CheckReceivingSeal(true, true);
        CheckCompressionLevels();
        CheckLegacyFrame();
        CheckSlices();
        CheckSingleFrameTail();
        CheckSliceCleanup();
        std::cout << "PASS slices\n";
        return 0;
    }
    Require(argc == 3 || argc == 4, "expected scenario, phase and optional capacity in GiB");
    const std::string scenario = argv[1], phase = argv[2];
    const std::string profile = argc == 4 ? argv[3] : "10";
    scaled = scaledProfile(profile);
    Require(scaled || profile == "1" || profile == "10", "expected 100MiB, 100MB, 1 or 10 GiB");
    auto options = scaled ? ScaledOptions() : VolumeManagerOptions{};
    if (!scaled) options.volume_size = profile == "1" ? (1ULL << 30) : baseCapacity;
    const auto capacity = options.volume_size;
    const bool cross = scenario == "cross";
    const uint64_t fileBytes = scenario == "small" ? MiB : 32 * MiB;
    const size_t count = (cross || scenario == "mixed") ? 3 : (scaled ? baseCapacity : capacity) / fileBytes;
    if (phase == "generate") {
        std::cout << "volume_bytes=" << capacity << " slice_bytes=" << options.slices.slice_bytes
                  << " cache_bytes=" << options.max_raw_cache_bytes << " files=" << count << "\n";
        Generate(scenario, capacity, count);
        return 0;
    }
    Receiver receiver;
    VolumeManager vm(options);
    ConfigureDirectories(vm);
    if (phase == "pack") {
        vm.SetPackReporter(&receiver);
        Pack(vm, scenario, count);
        Require(receiver.next == firstVolume + (cross ? 2 : 1), "unexpected volume count");
        for (auto id = firstVolume; id < receiver.next; ++id) {
            const auto bytes = receiver.sizes.at(id);
            Require(!fs::exists(Image(id)), "pack wrote an image");
            std::cout << "volume=" << id << " bytes=" << bytes << "\n";
            Require(bytes > 0 && bytes <= capacity, "invalid image size");
            // 不可压缩数据跨卷时，首卷剩余空间可接近一整帧。
            const auto minimum = cross ? capacity - options.slices.slice_bytes : capacity * 99 / 100;
            if (id == firstVolume) Require(bytes >= minimum, "first image is underfilled");
        }
    } else if (phase == "assemble") {
        for (auto id = firstVolume; id <= firstVolume + (cross ? 1 : 0); ++id)
            Assemble(Received(id), id);
        Require(fs::is_empty("received"), "unconsumed write directories");
    } else if (phase == "read") {
        Restore(vm, cross, count);
        const auto stats = vm.GetReadProcessingMemoryStats();
        Require(!stats.reserved_bytes && stats.peak_bytes && stats.peak_bytes <= stats.limit_bytes,
                "invalid read memory accounting");
    } else if (phase == "verify") {
        const auto fullFrames = static_cast<uint32_t>(capacity / options.slices.slice_bytes);
        for (size_t i = 1; i <= count; ++i) {
            const auto n = (cross || scenario == "mixed")
                ? (i == 1 ? fullFrames + (cross ? 1u : 0u) : (i == 2 ? 1u : 0u)) : 1u;
            const auto tail = cross ? firstVolume + 1 : firstVolume;
            const auto path = "read/" + Id(tail, i) + (n == 1 ? ".raw" : "");
            Verify(path, "input/" + std::to_string(i), i, tail, n);
            if (scaled) RemovePrepared(path);
        }
        if (scaled) Require(fs::is_empty("read"), "prepared output not fully removed");
        std::cout << "PASS " << scenario << " verified_files=" << count << "\n";
    } else {
        throw std::runtime_error("unknown phase");
    }
    return 0;
} catch (const std::exception& e) {
    std::cerr << "FAIL " << e.what() << "\n";
    return 1;
}
