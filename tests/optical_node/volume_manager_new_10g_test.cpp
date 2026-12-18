// 由 run_volume_manager_new_10g_test.sh 在独立工作目录中分进程调用。
#include "volume_manager.h"
#include "volume_bundle.h"
#include <unistd.h>
#include "pack_selector.h"
#include "serializer.h"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <random>
#include <set>
#include <stdexcept>
#include <sys/resource.h>
#include <sys/stat.h>
#include <zstd.h>

namespace {
namespace fs = std::filesystem;
using namespace volumemanager;

constexpr uint64_t MiB = 1ULL << 20;
constexpr uint64_t firstVolume = (1ULL << 32) + 1;
constexpr uint64_t cacheBytes = 256 * MiB;

void Require(bool ok, const std::string& message) {
    if (!ok) throw std::runtime_error(message);
}

void Check(ErrorCode code, const std::string& operation) {
    if (code != ErrorCode::SUCCESS)
        throw std::runtime_error(operation + " failed (" + GetErrorMessage(code) + ")");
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
        ErrorCode::TEMP_QUOTA_EXCEEDED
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
    Require(vm.GetMountedVolumeCount() == 0 && vm.GetTempBytes() == 0, "write directory mounted or charged");
    std::vector<fs::path> dirs;
    for (const auto& e : fs::directory_iterator(root))
        if (e.is_directory()) dirs.push_back(e.path());
    Require(dirs.size() == 1, "expected one sealed directory");
    const auto id = std::stoull(dirs.front().filename().string());
    Assemble(dirs.front().string(), id);
    Check(vm.MountVolume(Image(id)), "mount assembled image");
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
    const auto image = writer.mounted_volume_paths_.at(id);
    Require(image == Image(id), "mounted outside image_dir");

    VolumeManager reader(MiB);
    Check(reader.MountVolume(image), "mount by explicit path");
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
    Check(reader.UnmountVolume(id), "unmount external image");
    Check(writer.ReleaseVolumeImage(id), "release local image");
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
        // 1 MiB 文件较多时，按每 GiB 一个零数据文件为归档元数据和索引留空间。
        const size_t zeroTails = scenario == "small" ? capacity >> 30 : 1;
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
        for (const auto& m : report.fragments)
            Require(m.global_metadata == ArchiveBytes(m.inode_id), "wrong opaque bytes in report");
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
    Check(vm.FlushCache(), "stage metadata");
    Require(fs::is_regular_file("tmp/v0_i5.zst"), "wrong unbound path");
    const auto pending = vm.GetPoolBytes();
    Require(vm.ForceSeal() == ErrorCode::IO_ERROR && vm.GetInflightCount() == 0 &&
            vm.GetPoolBytes() == pending && vm.GetReservedImageBytes() == 0, "bind rollback lost entry");
    vm.SetPackReporter(nullptr);
    Check(vm.ForceSeal(), "retry metadata");
    const auto id = AssembleLocal(vm);
    const auto image = vm.mounted_volume_paths_.at(id);
    Require(image == Image(id), "wrong image directory");
    Require(vm.mounted_volumes_.at(id).version == 4 && fs::file_size(image) == pending + 64,
            "image version or size mismatch");
    Check(vm.GetFileMetadata(id, 5, decoded), "immediate lookup");
    Require(decoded.global_metadata == original.global_metadata, "lost metadata on bind failure");
    Check(vm.UnmountVolume(id), "unmount metadata");
    Check(vm.MountVolume(image), "remount metadata");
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
    Check(vm.UnmountVolume(id), "unmount before corruption");
    std::fstream corrupt(image, std::ios::in | std::ios::out | std::ios::binary);
    corrupt.seekp(64 + FILE_METADATA_FIXED_SIZE);
    corrupt.write(reinterpret_cast<const char*>(&bad), sizeof(bad));
    corrupt.close();
    Require(vm.MountVolume(image) == ErrorCode::INVALID_VOLUME_FORMAT && !vm.GetMountedVolumeCount(),
            "mount accepted out-of-bounds opaque field");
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
        ErrorCode RequestVolumeId(uint64_t& id) override {
            ++requests;
            id = firstVolume;
            return ErrorCode::SUCCESS;
        }
        ErrorCode OnPackFinished(const PackReport& report) override {
            if (report.result != ErrorCode::SUCCESS) return report.result;
            ++calls;
            if (calls == 1) {
                directory = report.volume_path;
                Receive(report);
                return ErrorCode::IO_ERROR;
            }
            Require(report.volume_path == directory && fs::is_directory(Received(report.volume_id)),
                    "lost directory after missing ack");
            return ErrorCode::SUCCESS;
        }
    } receiver;
    VolumeManagerOptions options;
    options.volume_size = MiB;
    options.pack_factor = 1;
    options.max_raw_cache_bytes = 0;
    options.worker_thread_count = 1;
    VolumeManager vm(options);
    ConfigureDirectories(vm);
    vm.SetPackReporter(&receiver);
    Require(vm.HighWater() == MiB, "reserved an extra volume");
    std::ofstream("input/bundle") << "hardlink";
    Check(vm.AddFileToCollect("bundle", 90), "collect bundle");
    const auto file = vm.pack_pool_.at(90).file;
    Require(vm.ForceSeal() == ErrorCode::IO_ERROR && receiver.calls == 1 &&
            !vm.GetTempBytes() && !vm.GetMountedVolumeCount() && fs::is_empty("tmp"),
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
    Check(vm.MountVolume(Image(firstVolume)), "mount after acknowledgement");
    std::string output;
    Check(vm.ReadFile(firstVolume, 90, output), "read assembled volume");
    Verify(output, "input/bundle", 90, firstVolume, 1);
    fs::remove(output);
    Check(vm.ReleaseVolumeImage(firstVolume), "release after acknowledgement");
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
    Require(vm.GetCacheSize() == 2 * MiB && vm.GetPoolBytes() == 0, "exact fit bypassed cache");
    Check(vm.AddFileToCollect("byte", 3), "flush before reading");
    Require(vm.GetCacheSize() == 1 && vm.GetPoolBytes() > 0, "prior cache not flushed");
    Check(vm.ForceSeal(), "seal prior data");
    AssembleLocal(vm);
    for (auto id : vm.GetMountedVolumeIds()) Check(vm.ReleaseVolumeImage(id), "release prior data");

    // 第三个文件恰好越界一个字节。预先占用其暂存路径，验证前一组不会留在池里。
    const std::vector<std::string> names{"block", "block", "byte"};
    const std::vector<uint64_t> ids{4, 5, 6};
    const std::string collision = "tmp/v0_i6.zst";
    std::ofstream(collision) << 'x';
    Require(vm.AddFilesToCollect(names, ids) == ErrorCode::IO_ERROR, "missing staging error");
    Require(vm.GetCacheFileCount() == 0 && vm.GetTempBytes() == 0 && vm.GetPoolBytes() == 0 &&
            !vm.GetProcessingMemoryStats().reserved_bytes,
            "failed batch left pending entries");
    Require(fs::file_size(collision) == 1 && fs::remove(collision) && fs::is_empty("tmp"),
            "staging cleanup mismatch");
    const auto fds = OpenFiles();
    Check(vm.AddFilesToCollect(names, ids), "retry same batch");
    std::vector<uint8_t> saved;
    Check(AsyncReadAll(collision, saved), "save staged entry");
    fs::resize_file(collision, 0);
    Require(vm.ForceSeal() == ErrorCode::IO_ERROR && !vm.GetMountedVolumeCount() &&
            OpenFiles() == fds, "link failure leaked directory or descriptor");
    Check(AsyncWriteAll(collision, saved), "restore staged entry");
    Check(vm.ForceSeal(), "seal retry");
    AssembleLocal(vm);
    Require(vm.GetMountedVolumeCount() == 1 && OpenFiles() == fds, "retry image or descriptor mismatch");
    const auto volume = vm.GetMountedVolumeIds().front();
    auto restore = [&] {
        std::string path;
        Check(vm.ReadFile(volume, 4, path), "restore block");
        Verify(path, "input/block", 4, volume, 1);
        Require(fs::remove(path) && fs::is_empty("read"), "extra single-frame files or directories");
    };
    restore();
    restore();
    Check(vm.ReleaseVolumeImage(volume), "release retry");
    Require(fs::is_empty("tmp") && !vm.GetTempBytes(), "retry cleanup incomplete");
}

// 一个整帧的处理额度同时供普通文件、缓存刷新和分片使用。
void CheckProcessingMemory() {
    SliceOptions options;
    options.slice_bytes = options.threshold_bytes = MiB;
    options.window = 4;
    const uint64_t limit = MiB + ZSTD_compressBound(MiB);
    std::ofstream("input/long", std::ios::binary) << std::string(5 * MiB + 1, 'x');
    for (uint64_t cache : {uint64_t{0}, 8 * MiB}) {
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
            Check(vm.FlushCache(), "concurrent flush");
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
        Check(vm.ReleaseVolumeImage(volume), "release mixed writes");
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
    Check(vm.FlushCache(), "segment staging");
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
        Check(vm.MountVolume(Image(volume)), "mount segment image");
        for (uint64_t id = 1; id <= 24; ++id) {
            FileMetadata m;
            if (vm.GetFileMetadata(volume, id, m) == ErrorCode::INODE_NOT_FOUND) continue;
            Require(seen.insert(id).second, "duplicate packed entry");
            Check(vm.ReadFile(volume, id, path), "restore segment entry");
            Verify(path, "input/segment-" + std::to_string(id), id, volume, 1);
            fs::remove(path);
        }
        Check(vm.ReleaseVolumeImage(volume), "release segment image");
    }
    Require(seen.size() == 24, "missing segment entries");
}

void CheckBatchRollback() {
    VolumeManager vm(16 * MiB);
    ConfigureDirectories(vm);
    vm.SetMaxCacheSize(0);
    // 前面包含共享段和多轮独立任务。最后一轮发生路径冲突，已派发的任务必须全部回收。
    std::ofstream("input/large-block", std::ios::binary) << std::string(65537, 'a');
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
    Require(vm.mounted_volumes_.at(id).file_count == 640, "incomplete batch after retry");
    Check(vm.ReleaseVolumeImage(id), "release batch image");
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
            if (j % 3 == 0) Check(vm.FlushCache(), "concurrent cache flush");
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
    std::fstream image(vm.mounted_volume_paths_.at(id), std::ios::binary | std::ios::in | std::ios::out);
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
    Check(vm.ReleaseVolumeImage(id), "release corrupt test image");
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
    Check(vm.MountVolume(Image(tail)), "mount one-frame tail");
    FileReadTask task(10002);
    std::string path;
    Require(vm.ReadFile(tail, 8, path, task) == ErrorCode::VOLUME_NOT_FOUND && path.empty() &&
                !fs::exists("read/" + Id(tail, 8) + ".raw"), "tail published as single frame");
    // 前一轮解压完成的帧随任务保存，补齐前卷时尾卷已被移除。
    Check(vm.ReleaseVolumeImage(tail), "release decoded tail");
    Check(vm.MountVolume(Image(firstVolume)), "mount one-frame front");
    Check(vm.ReadFile(tail, 8, path, task), "resume two-frame task");
    Require(path == "read/" + Id(tail, 8), "wrong two-frame path");
    Check(vm.ReleaseVolumeImage(firstVolume), "release front");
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
    Require(maxCached <= cacheBytes, "raw cache exceeded 256 MiB");
    Check(vm.FlushCache(), "FlushCache");
    PrintPeak("flush");
    Require(vm.GetCacheFileCount() == 0 && vm.GetCacheSize() == 0, "raw cache not drained");
    Check(vm.ForceSeal(), "ForceSeal");
    // 同时检查整个写入进程的累计峰值，避免只在返回前降到缓存上限。
    if (scenario == "bulk" || scenario == "chunked" || scenario == "small")
        Require(PrintPeak("seal") < 4 * cacheBytes, "ordinary packing peak RSS reached 1 GiB");
    Require(vm.GetMountedVolumeCount() == 0 && vm.GetTempBytes() == 0, "handoff incomplete");
    Require(fs::is_empty("tmp"), "staging files left behind");
}

void Restore(VolumeManager& vm, bool cross, size_t count) {
    const auto tail = cross ? firstVolume + 1 : firstVolume;
    Check(vm.MountVolume(Image(tail)), "MountVolume(tail)");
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
        Check(vm.MountVolume(Image(firstVolume)), "MountVolume(front)");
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
    for (auto id : vm.GetMountedVolumeIds()) {
        Check(vm.ReleaseVolumeImage(id), "ReleaseVolumeImage");
        Require(!fs::exists(Image(id)), "image not deleted");
    }
    Require(vm.GetMountedVolumeCount() == 0 && fs::is_empty("tmp"), "restore cleanup incomplete");
}
} // namespace

int main(int argc, char** argv) try {
    if (argc == 2 && std::string(argv[1]) == "metadata") {
        CheckNodeErrorCodes();
        CheckPackSelector();
        CheckDirectories();
        CheckMetadata();
        std::cout << "PASS metadata\n";
        return 0;
    }
    if (argc == 2 && std::string(argv[1]) == "cache") {
        CheckBundleDelivery();
        CheckCache();
        CheckProcessingMemory();
        CheckSegments(0);
        CheckSegments(cacheBytes);
        CheckBatchRollback();
        CheckConcurrentSeal();
        std::cout << "PASS cache\n";
        return 0;
    }
    if (argc == 2 && std::string(argv[1]) == "slices") {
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
    const std::string gib = argc == 4 ? argv[3] : "10";
    Require(gib == "1" || gib == "10", "volume capacity must be 1 or 10 GiB");
    const uint64_t capacity = (gib == "1" ? 1ULL : 10ULL) << 30;
    const bool cross = scenario == "cross";
    const uint64_t fileBytes = scenario == "small" ? MiB : 32 * MiB;
    const size_t count = (cross || scenario == "mixed") ? 3 : capacity / fileBytes;
    if (phase == "generate") {
        Generate(scenario, capacity, count);
        return 0;
    }
    Receiver receiver;
    VolumeManager vm(capacity);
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
            const auto minimum = cross ? capacity - SliceOptions{}.slice_bytes : capacity * 99 / 100;
            if (id == firstVolume) Require(bytes >= minimum, "first image is underfilled");
        }
    } else if (phase == "assemble") {
        for (auto id = firstVolume; id <= firstVolume + (cross ? 1 : 0); ++id)
            Assemble(Received(id), id);
        Require(fs::is_empty("received"), "unconsumed write directories");
    } else if (phase == "read") {
        Restore(vm, cross, count);
    } else if (phase == "verify") {
        const auto fullFrames = static_cast<uint32_t>(capacity / SliceOptions{}.slice_bytes);
        for (size_t i = 1; i <= count; ++i) {
            const auto n = (cross || scenario == "mixed")
                ? (i == 1 ? fullFrames + (cross ? 1u : 0u) : (i == 2 ? 1u : 0u)) : 1u;
            const auto tail = cross ? firstVolume + 1 : firstVolume;
            Verify("read/" + Id(tail, i) + (n == 1 ? ".raw" : ""), "input/" + std::to_string(i),
                   i, tail, n);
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
