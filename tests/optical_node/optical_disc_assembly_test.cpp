// cmake --build build --target optical_disc_assembly_test && build/optical_disc_assembly_test
#include "optical_node_manager.h"
#include "pack_test_bundle.h"
#include "utils/sha256.h"
#include "volume_manager/volume_bundle.h"

#include <array>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <stdexcept>

// 统计 ReadExactAt 对特定压缩源的实际 pread 字节数，不把元数据 IO 和文件 stat 混入。
static struct stat tracked_source {};
static std::atomic<uint64_t> payload_read{0};
static std::atomic<bool> pause_image_read{false};
static std::promise<void> image_read_started, resume_image_read;
extern "C" ssize_t __real_pread(int, void*, size_t, off_t);
extern "C" ssize_t __wrap_pread(int fd, void* data, size_t len, off_t off) {
    const auto bytes = __real_pread(fd, data, len, off);
    struct stat st {};
    if (bytes > 0 && ::fstat(fd, &st) == 0 && st.st_dev == tracked_source.st_dev &&
        st.st_ino == tracked_source.st_ino) {
        payload_read += bytes;
        if (pause_image_read.exchange(false)) {
            image_read_started.set_value();
            if (resume_image_read.get_future().wait_for(std::chrono::seconds(5)) != std::future_status::ready)
                return 0;
        }
    }
    return bytes;
}

namespace optical_node_manager {
namespace fs = std::filesystem;
using volumemanager::ErrorCode;

#define CHECK(expr) do { if (!(expr)) throw std::runtime_error( \
    "line " + std::to_string(__LINE__) + " " #expr); } while (false)

// 无需网络和外部服务。用临时目录检查节点排盘与仿真器的数据交接。
struct DiscAssemblyTest {
    fs::path root;
    OpticalNodeManager node;

    static volumemanager::VolumeManagerOptions TestOptions() {
        volumemanager::VolumeManagerOptions options;
        options.write_worker_thread_count = 2;
        options.read_worker_thread_count = 2;
        return options;
    }

    explicit DiscAssemblyTest(uint64_t capacity = 16384, uint64_t block = 512)
        : node(TestOptions(), "", 8, 1, capacity, 1, block, 4, "", {}) {
        auto pattern = (fs::temp_directory_path() / "disc-assembly-XXXXXX").string();
        CHECK(::mkdtemp(pattern.data()));
        root = pattern;
        for (auto dir : {"image", "meta", "disc", "temp", "log"}) fs::create_directory(root / dir);
        node.meta_dir_ = root.string() + "/meta/";
        node.log_dir_ = root.string() + "/log/";
        node.RebuildDiscImageIndex();
        node.image_dir_ = root.string() + "/image/";
        node.disc_sim_dir_ = root.string() + "/disc/";
        node.temp_dir_ = root.string() + "/temp/";
        node.space_manager_ = std::make_unique<space_manager::SpaceManager>(
            node.image_dir_, space_manager::SpaceManager::ReadImageCallbacks{});
    }

    ~DiscAssemblyTest() {
        if (node.burn_result_thread_.joinable() || node.pack_result_thread_.joinable() ||
            node.archive_task_thread_.joinable() || node.volume_id_thread_.joinable())
            node.StopBackgroundWorkers();
        node.volume_manager_.reset();
        if (node.cd_manager_) node.cd_manager_->Stop();
        std::error_code ec;
        fs::remove_all(root, ec);
    }

    void Bundle(uint64_t id) {
        const auto dir = root / "image" / ("volume_" + std::to_string(id) + ".bundle");
        fs::create_directory(dir);
        std::ofstream(dir / "volume.meta") << "meta";
        std::ofstream(dir / "manifest") << "plan";
    }

    void Scan(uint64_t capacity = 1 << 20) {
        CHECK(node.space_manager_->RebuildManagementTable() == ErrorCode::SUCCESS);
        CHECK(node.space_manager_->SetCapacityInBytes(capacity) == ErrorCode::SUCCESS);
        node.capacity_bytes_ = capacity;
    }

    ErrorCode Add(uint64_t id, uint64_t size) {
        ReadyVolume ready;
        ready.image.volume_id = id;
        ready.image.image_size_bytes = size;
        ready.image.metadata_crc = 123;
        return node.AccumulatePackedImage(ready);
    }

    void Layout() {
        for (auto id : {9, 1, 3, 2}) Bundle(id);
        Scan();
        CHECK(Add(9, 448) == ErrorCode::SUCCESS);
        CHECK(Add(1, 449) == ErrorCode::SUCCESS);
        CHECK(Add(3, 300) == ErrorCode::SUCCESS);
        const auto& pending = node.pending_disc_entries_;
        CHECK(node.pending_disc_data_bytes_ == 2048 && fs::is_empty(root / "meta"));
        CHECK(Add(2, 100) == ErrorCode::SUCCESS);
        CHECK(pending.size() == 4 && pending[0].volume_id == 9 && pending[3].volume_id == 2);
        CHECK(pending[1].metadata_crc == 123 && pending[1].image_size_bytes == 449);
        CHECK(Add(1, 449) == ErrorCode::SUCCESS && pending.size() == 4);
        CHECK(Add(1, 450) == ErrorCode::INVALID_VOLUME_FORMAT);
        CHECK(Add(4, UINT64_MAX) == ErrorCode::VOLUME_FULL);
        CHECK(Add(4, UINT64_MAX - DISC_VOLUME_TRAILER_BYTES) == ErrorCode::VOLUME_FULL);
        CHECK(Add(4, 12000) == ErrorCode::VOLUME_FULL);
        CHECK(pending.size() == 4 && node.pending_disc_data_bytes_ == 2560);
        CHECK(node.task_map_->SnapshotAll().empty() && fs::is_empty(root / "meta"));
        CHECK(fs::is_empty(root / "disc") && node.space_manager_->GetWriteImageCount() == 4);

        // 第四条记录令元数据区从 512 扩展到 1024 字节。所有卷按最终起点确定偏移。
        CHECK(node.SealPendingDiscAndSubmitBurn() == ErrorCode::SUCCESS);
        CHECK(pending.empty() && node.pending_disc_index_.empty() && !node.pending_disc_data_bytes_);
        CHECK(node.task_map_->SnapshotAll().front().expected_image_size_bytes == 7680);
        std::ifstream meta(root / "meta/disc_1_meta", std::ios::binary);
        meta.seekg(DISC_META_HEADER_SIZE);
        const uint64_t ids[] = {9, 1, 3, 2};
        const uint64_t offsets[] = {5120, 5632, 6656, 7168};
        for (size_t i = 0; i < 4; ++i) {
            std::array<uint8_t, DISC_IMAGE_RECORD_SIZE> record{};
            DiscImageEntry entry;
            CHECK(meta.read(reinterpret_cast<char*>(record.data()), record.size()));
            CHECK(DiscImageEntry::Parse(record.data(), record.size(), entry));
            CHECK(entry.volume_id == ids[i] && entry.offset_in_disc == offsets[i]);
            CHECK(entry.aligned_size_bytes == (i == 1 ? 1024 : 512));
            CHECK(entry.metadata_crc == 123 && entry.sha256_hex.empty());
        }
        CHECK(meta.peek() == std::char_traits<char>::eof());
    }

    void MetadataGrowth() {
        // 三卷后剩余 512 字节，仅够卷数据，第四条记录还会占用一个元数据块。
        for (auto id : {9, 1, 3}) Bundle(id);
        Scan();
        CHECK(Add(9, 448) == ErrorCode::SUCCESS && Add(1, 448) == ErrorCode::SUCCESS);
        CHECK(fs::is_empty(root / "meta"));
        CHECK(Add(3, 448) == ErrorCode::SUCCESS && node.pending_disc_entries_.empty());
        const auto tasks = node.task_map_->SnapshotAll();
        CHECK(tasks.size() == 1 && tasks.front().expected_image_size_bytes == 6144);
    }

    void Seal() {
        Bundle(10);
        Scan();
        CHECK(node.SealPendingDiscAndSubmitBurn() == ErrorCode::SUCCESS);
        CHECK(node.task_map_->SnapshotAll().empty());
        CHECK(Add(10, 448) == ErrorCode::SUCCESS);
        CHECK(node.pending_disc_entries_.empty());
        CHECK(fs::file_size(root / "meta/disc_1_header") == DISC_SUPERBLOCK_SIZE);
        CHECK(fs::file_size(root / "meta/disc_1_meta") == DiscMetaAreaSize(1));
        CHECK(!fs::exists(root / "meta/pending_disc_meta"));
        CHECK(node.task_map_->HasActiveDiscBurn());
        CHECK(node.cd_burn_task_queue_->SnapshotAll().size() == 1);
        CHECK(node.task_map_->SnapshotAll().front().expected_image_size_bytes == 5120);
        CHECK(fs::is_empty(root / "disc"));
        DiscAssemblyTest restored(65536, 4096);
        restored.node.meta_dir_ = node.meta_dir_;
        restored.node.space_manager_ = std::move(node.space_manager_);
        CHECK(restored.node.ReconcileAndReplay());
        CHECK(restored.node.task_map_->SnapshotAll().size() == 1);
        CHECK(restored.node.task_map_->SnapshotAll().front().expected_image_size_bytes == 5120);
        CHECK(restored.Add(10, 448) == ErrorCode::SUCCESS && restored.node.pending_disc_entries_.empty());
        std::ofstream(root / "meta/disc_1_meta", std::ios::app) << "x";
        CHECK(!restored.node.ReconcileAndReplay());
    }

    void SealFailure() {
        Bundle(5);
        Scan();
        CHECK(Add(5, 449) == ErrorCode::SUCCESS);
        fs::create_directory(root / "meta/disc_1_meta");
        CHECK(node.SealPendingDiscAndSubmitBurn() == ErrorCode::IO_ERROR);
        CHECK(fs::is_directory(root / "meta/disc_1_meta"));
        CHECK(node.pending_disc_entries_.size() == 1 && node.task_map_->SnapshotAll().empty());
        fs::remove(root / "meta/disc_1_meta");
        fs::create_directory(root / "meta/disc_1_meta.tmp");
        CHECK(node.SealPendingDiscAndSubmitBurn() == ErrorCode::IO_ERROR);
        CHECK(fs::exists(root / "meta/disc_1_header") && !fs::exists(root / "meta/disc_1_meta"));
        CHECK(node.pending_disc_data_bytes_ == 1024 && node.pending_disc_entries_.size() == 1);
        CHECK(node.task_map_->SnapshotAll().empty() && Add(5, 449) == ErrorCode::SUCCESS);
        fs::remove(root / "meta/disc_1_meta.tmp");
        CHECK(node.SealPendingDiscAndSubmitBurn() == ErrorCode::SUCCESS);
        CHECK(node.task_map_->SnapshotAll().front().disk_id == "1");
        CHECK(node.SealPendingDiscAndSubmitBurn() == ErrorCode::SUCCESS);
        CHECK(node.task_map_->SnapshotAll().size() == 1);
    }

    void Pressure() {
        Bundle(3);
        std::ofstream(root / "image/volume_8.vimg") << "read";
        Scan();
        const auto used = node.space_manager_->GetWriteBytes();
        CHECK(used > 0);
        Scan(used + 4096);
        node.max_write_bytes_ = used;
        CHECK(Add(3, 130) == ErrorCode::SUCCESS);
        CHECK(node.task_map_->SnapshotAll().empty());  // READ 可换出，软水位本身不封盘。
        const auto state = node.GetArchiveBackpressureState();
        CHECK(state.write_overloaded && !state.throttled && node.WaitIfArchiveDownloadThrottled());
        const auto blocked = root / "temp/4";
        fs::create_directory(blocked);
        std::ofstream(blocked / "volume.meta") << "meta";
        std::ofstream(blocked / "manifest") << "plan";
        CHECK(node.SealUnderPressureLocked(blocked.string()) == ErrorCode::SUCCESS);
        CHECK(node.pending_disc_entries_.empty() && node.task_map_->HasActiveDiscBurn());
        CHECK(node.GetArchiveBackpressureState().throttled);
        Bundle(6);
        Scan(used * 2);
        CHECK(Add(6, 130) == ErrorCode::SUCCESS && node.pending_disc_entries_.size() == 1);
        const auto task = node.task_map_->SnapshotAll().front();
        CHECK(node.MarkTaskState(task.task_id, WR_task::WRTaskState::CD_BURNING));
        CHECK(node.SealUnderPressureLocked() == ErrorCode::SUCCESS && !node.pending_disc_entries_.empty());
        CHECK(node.MarkTaskState(task.task_id, WR_task::WRTaskState::FINISH));
        CHECK(node.SealUnderPressureLocked() == ErrorCode::SUCCESS && !node.pending_disc_entries_.empty());
        CHECK(node.space_manager_->ReleaseWriteBundle(3) == ErrorCode::SUCCESS);
        CHECK(node.SealUnderPressureLocked() == ErrorCode::SUCCESS && !node.pending_disc_entries_.empty());
        Scan(used);
        CHECK(node.SealUnderPressureLocked() == ErrorCode::SUCCESS && node.pending_disc_entries_.empty());
    }

    template<class Predicate>
    static bool WaitUntil(Predicate predicate) {
        using namespace std::chrono_literals;
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (!predicate()) {
            if (std::chrono::steady_clock::now() >= deadline) return false;
            std::this_thread::sleep_for(2ms);
        }
        return true;
    }

    void Tail() {
        Scan();
        CHECK(node.OpenPackHandoff(*node.space_manager_) == ErrorCode::SUCCESS);
        node.volume_manager_ = std::make_unique<volumemanager::VolumeManager>(node.volume_options_);
        auto& vm = *node.volume_manager_;
        CHECK(vm.SetTempDir(node.temp_dir_) == ErrorCode::SUCCESS);
        vm.SetPackReporter(&node);
        node.volume_id_status_ = ErrorCode::SUCCESS;
        node.volume_id_thread_ = std::thread([this] { node.EnsureAvailableVolumeIds(); });

        volumemanager::CollectHandle raw;
        CHECK(vm.BeginCollect(101, 4, {}, raw) == ErrorCode::SUCCESS);
        CHECK(raw.Write(0, "tail") == ErrorCode::SUCCESS);
        CHECK(vm.FinishCollect(raw) == ErrorCode::SUCCESS);
        node.SetStatus(manager_status::kRunning, "test");
        CHECK(node.SendArchiveMetadata({12, {}, false}) == ErrorCode::INVALID_PARAMETER);
        CHECK(node.SendArchiveMetadata({12, {}, true}) == ErrorCode::SUCCESS);
        CHECK(node.SendArchiveMetadata({13, {}, true}) == ErrorCode::SUCCESS);
        node.archive_task_queue_->Close();
        CHECK(node.SendArchiveMetadata({14, {}, true}) == ErrorCode::MANAGER_NOT_READY);
        node.archive_task_thread_ = std::thread([this] { node.ArchiveTaskProcessor(); });

        // 暂不启动排盘线程。第一批尚未排盘时，下一批必须留在下载队列。
        CHECK(WaitUntil([&] { return node.pack_handoff_.PendingCount() == 1; }));
        CHECK(node.archive_task_queue_->Size() == 1 && node.telemetry_archive_batches_.load() == 2);
        CHECK(node.cd_burn_task_queue_->Empty());
        node.pack_result_thread_ = std::thread([this] { node.ProcessPackResults(); });
        CHECK(WaitUntil([&] { return node.telemetry_archive_batches_.load() == 0; }));
        node.archive_task_thread_.join();
        CHECK(node.pending_disc_entries_.empty() && node.cd_burn_task_queue_->Size() == 1);
        CHECK(node.space_manager_->GetWriteImageCount() == 1 && fs::is_empty(root / "disc"));
        const auto tasks = node.ListArchiveTasks();
        CHECK(std::count_if(tasks.begin(), tasks.end(), [](const auto& t) {
            return t.type == WR_task::WRTaskType::ARCHIVE_FLUSH && t.isTaskFinish();
        }) == 2);
        CHECK(node.pack_handoff_.PendingCount(true) == 0 && fs::exists(root / "meta/disc_1_meta"));
    }

    void CompleteNext(uint64_t volume_id) {
        CHECK(!node.cd_burn_task_queue_->Empty());
        const auto task = node.task_map_->Get(node.cd_burn_task_queue_->Pop()->task_id);
        CHECK(task && task->volume_ids == std::vector<std::string>{std::to_string(volume_id)});
        CHECK(node.MarkTaskState(task->task_id, WR_task::WRTaskState::CD_BURNING));
        const auto request = node.MakeBurnRequest(*task);
        CHECK(request.stream([](const uint8_t*, size_t) { return true; }));
        node.OnCDBurnComplete({task->task_id, task->disk_id, task->volume_id, task->file_path, true});
        CHECK(node.burn_results_.size() == 1);
        auto result = std::move(node.burn_results_.begin()->second);
        node.burn_results_.clear();
        CHECK(node.FinalizeBurn(result, [](const auto&, const auto&) { return true; }));
    }

    enum class PressureExit { Soft, Release, Stop, Failure };
    void BlockedHandoff(PressureExit exit) {
        using namespace std::chrono_literals;
        using optical_test::Form;
        Scan();
        CHECK(node.OpenPackHandoff(*node.space_manager_) == ErrorCode::SUCCESS);
        node.pack_result_thread_ = std::thread([this] { node.ProcessPackResults(); });
        const auto size = node.volume_options_.volume_size;
        for (uint64_t id : {11, 12}) {
            const auto report = optical_test::Publish(root / "temp", size, id, Form::Empty);
            CHECK(node.OnPackFinished(report) == ErrorCode::SUCCESS);
            CHECK(node.pack_handoff_.WaitProcessed() == ErrorCode::SUCCESS);
            if (id == 11) CHECK(node.SealPendingDiscAndSubmitBurn() == ErrorCode::SUCCESS);
        }
        if (exit == PressureExit::Soft) {
            // 第一盘释放后仍超过软水位。最后一个任务退出时必须唤醒下载以便继续凑盘。
            node.max_write_bytes_ = 1;
            auto download = std::async(std::launch::async, [&] { return node.WaitIfArchiveDownloadThrottled(); });
            const bool paused = download.wait_for(50ms) == std::future_status::timeout;
            CompleteNext(11);
            const bool woke = download.wait_for(3s) == std::future_status::ready;
            if (!woke) node.StopBackgroundWorkers();
            CHECK(paused && woke && download.get());
            CHECK(node.space_manager_->GetWriteBytes() > node.max_write_bytes_);
            CHECK(node.cd_burn_task_queue_->Empty() && node.pending_disc_entries_.size() == 1);
            return;
        }
        // 余量只有一字节。第三卷比第一卷多一个实际分配的压缩帧，释放第一卷仍然不够。
        Scan(node.space_manager_->GetWriteBytes() + 1);
        const auto third = optical_test::Publish(root / "temp", size, 13, Form::MultiFrame);
        auto accepted = std::async(std::launch::async, [&] { return node.OnPackFinished(third); });
        const bool blocked = accepted.wait_for(50ms) == std::future_status::timeout;
        const bool retained = fs::exists(third.volume_path) && !fs::exists(root / "meta/pack_13.preparing");
        const auto before = node.cd_burn_task_queue_->Size();
        bool sealed_after_release = false;
        if (exit == PressureExit::Release) {
            CompleteNext(11);
            sealed_after_release = WaitUntil([&] { return node.cd_burn_task_queue_->Size() == 1; });
            if (sealed_after_release) CompleteNext(12);
        } else if (exit == PressureExit::Stop) {
            node.StopBackgroundWorkers();
        } else {
            const auto task = node.cd_burn_task_queue_->Peek();
            CHECK(task && node.MarkTaskFailed(task->task_id, ErrorCode::BURN_FAILED, "test"));
        }
        const bool woke = accepted.wait_for(3s) == std::future_status::ready;
        if (!woke) node.StopBackgroundWorkers();
        const auto result = accepted.get();
        CHECK(blocked && retained && before == 1 && woke);
        if (exit != PressureExit::Release) {
            CHECK(result == (exit == PressureExit::Stop ? ErrorCode::MANAGER_NOT_READY
                                                       : ErrorCode::VOLUME_FULL_NO_READABLE));
            CHECK(fs::exists(third.volume_path) && node.space_manager_->GetWriteImageCount() == 2);
            CHECK(node.pending_disc_entries_.size() == 1 && !fs::exists(root / "meta/disc_2_meta"));
            return;
        }
        CHECK(sealed_after_release && result == ErrorCode::SUCCESS);
        CHECK(node.pack_handoff_.WaitProcessed() == ErrorCode::SUCCESS);
        CHECK(node.pack_handoff_.LastFailure().empty() && !fs::exists(third.volume_path));
        CHECK(node.space_manager_->GetWriteImageCount() == 1 && node.space_manager_->HasWriteBundle(13));
        CHECK(node.pending_disc_entries_.size() == 1 && node.pending_disc_entries_[0].volume_id == 13);
        CHECK(node.cd_burn_task_queue_->Empty() && node.sealed_volume_sizes_.empty());
    }

    static void ConfigureRestart(OpticalNodeManager& manager, const fs::path& path) {
        manager.root_dir_ = path.string();
        auto& config = manager.cd_manager_config_;
        config.rack_rows = config.rack_cols = config.rack_depth = 1;
        config.num_drives = config.num_arms = 1;
        config.time_grasp_seconds = config.time_drive_eject_seconds = 0;
        config.time_drive_load_seconds = config.time_burn_fixed_seconds = 0;
    }

    // 受控装盘替身。介质目录只交给光盘库，节点本地 disc_sim 为空。
    void MountedDrive() {
        using namespace std::chrono_literals;
        using namespace cd_manager_sim;
        ConfigureRestart(node, root);
        node.capacity_bytes_ = 100ULL << 20;
        CHECK(node.InitializeDir());
        auto cfg = node.cd_manager_config_;
        cfg.workspace_root = (root / "drive").string();
        cfg.time_read_fixed_seconds = 0.02;
        fs::create_directory(cfg.workspace_root);
        node.cd_manager_ = std::make_unique<CDManager>(cfg);
        auto& drive = *node.cd_manager_;
        auto& space = *node.space_manager_;
        const auto occupied = root / "volume_91.vimg";
        int fd = ::open(occupied.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
        CHECK(fd >= 0 && !::posix_fallocate(fd, 0, node.capacity_bytes_) && !::close(fd));
        CHECK(space.MoveFrom(occupied, space_manager::ImageCategory::WRITE) == ErrorCode::SUCCESS);
        node.task_map_->Insert(WR_task::WRTask(809, WR_task::WRTaskType::DISC_BURN));

        const std::string bytes = "range-only";
        std::ofstream(root / "drive/disc_31.vdisc") << "head" << bytes << "trailer";
        Sha256 sha;
        sha.Update(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size());
        node.disc_image_index_[51] = {"31", 4, bytes.size(), sha.FinalHex()};

        std::promise<void> loading, loaded, yielded, burned;
        auto gate = loaded.get_future().share();
        std::atomic<unsigned> attempts{0}, blocks{0}, completions{0};
        std::atomic<uint64_t> first{0}, retry{0};
        drive.SetReadReadyCallback([&](uint64_t id) {
            if (++attempts == 1) {
                first = id;
                loading.set_value();
                if (gate.wait_for(3s) != std::future_status::ready) return false;
            } else {
                retry = id;
            }
            return node.OnCDReadReady(id, OpticalNodeManager::ReadDrive::Mounted);
        });
        drive.SetReadDataCallback([&](auto id, auto data, auto size) {
            ++blocks;
            return node.OnCDReadData(id, data, size);
        });
        drive.SetReadCompleteCallback([&](const ReadCompleteEvent& event) {
            ++completions;
            node.OnCDReadComplete(event);
            if (event.task_id == first && event.status == ReadStatus::SinkRejected)
                yielded.set_value();
        });
        drive.SetBurnCompleteCallback([&](const auto& event) {
            if (event.stream_written) burned.set_value();
        });
        drive.Start();
        node.cd_read_task_thread_ = std::thread([this] { node.CDReadTaskProcessor(); });
        struct Guard {
            OpticalNodeManager& manager;
            ~Guard() { manager.StopBackgroundWorkers(); }
        } guard{node};
        CHECK(node.OnVolumesRequired({51}) == ErrorCode::SUCCESS);
        CHECK(loading.get_future().wait_for(2s) == std::future_status::ready);
        space_manager::ImageDirStats stats;
        CHECK(space.GetStats(stats) == ErrorCode::SUCCESS && !stats.read_reserved_bytes && !blocks);
        loaded.set_value();
        // 只有确认读请求让出唯一的光驱，才允许刻录开始。
        CHECK(yielded.get_future().wait_for(2s) == std::future_status::ready);
        CHECK(!blocks && !node.OnCDReadReady(first, OpticalNodeManager::ReadDrive::Mounted) &&
              !node.OnCDReadData(first, nullptr, 0));
        CHECK(drive.SubmitBurnTask({809, "32", {}, {}, 1, [](const auto& sink) {
            const uint8_t data = 1;
            return sink(&data, 1);
        }}));
        CHECK(burned.get_future().wait_for(2s) == std::future_status::ready);
        CHECK(attempts == 1 && !blocks && !node.volume_manager_->IsReadImageOnDisk(51));
        CHECK(space.RemoveWriteImage(91) == ErrorCode::SUCCESS);
        CHECK(node.MarkTaskState(809, WR_task::WRTaskState::FINISH));
        node.NotifyArchiveCompressionProgress();
        CHECK(WaitUntil([&] { return node.volume_manager_->IsReadImageOnDisk(51); }));
        CHECK(attempts == 2 && completions == 2 && first != retry && retry && blocks == 1);
        node.OnCDReadComplete({first, ReadStatus::MediaError, 0});
        CHECK(!node.OnCDReadData(retry, nullptr, 0) && fs::is_empty(node.disc_sim_dir_));
        CHECK(space.GetStats(stats) == ErrorCode::SUCCESS && !stats.read_reserved_bytes && stats.used_images == 1);
        std::ifstream file(root / "image/volume_51.vimg");
        CHECK(std::string(std::istreambuf_iterator<char>(file), {}) == bytes);

        // 保持区间和摘要正确，分别多送一个字节、少报一个交付字节。
        for (uint64_t volume : {52, 53}) {
            {
                std::lock_guard<std::mutex> lock(node.disc_image_index_mutex_);
                const auto location = node.disc_image_index_.at(51);
                node.disc_image_index_[volume] = location;
            }
            drive.SetReadDataCallback([&, volume](auto id, auto data, auto size) {
                if (!node.OnCDReadData(id, data, size)) return false;
                return volume != 52 || node.OnCDReadData(id, data, 1);
            });
            drive.SetReadCompleteCallback([&, volume](ReadCompleteEvent event) {
                if (volume == 53 && event.bytes_delivered) --event.bytes_delivered;
                ++completions;
                node.OnCDReadComplete(event);
            });
            retry = 0;
            CHECK(node.OnVolumesRequired({volume}) == ErrorCode::SUCCESS);
            CHECK(WaitUntil([&] {
                const auto task = node.task_map_->Get(retry.load());
                return task && task->last_error_code == ErrorCode::INVALID_VOLUME_FORMAT;
            }));
            CHECK(!node.volume_manager_->IsReadImageOnDisk(volume));
            CHECK(space.GetStats(stats) == ErrorCode::SUCCESS && !stats.read_reserved_bytes &&
                  stats.used_images == 1);
            CHECK(std::distance(fs::directory_iterator(root / "image"), fs::directory_iterator{}) == 1);
        }
        CHECK(attempts == 4 && completions == 4);
    }

    void StopDuringReads() {
        using namespace cd_manager_sim;
        ConfigureRestart(node, root);
        node.capacity_bytes_ = 100ULL << 20;
        node.cd_manager_config_.num_drives = 2;
        node.cd_manager_config_.time_drive_load_seconds = 30;
        std::atomic<unsigned> ready{0}, blocks{0}, completed{0}, success{0};
        CHECK(node.Run());
        struct Guard {
            OpticalNodeManager& manager;
            ~Guard() { if (manager.cd_read_task_thread_.joinable()) manager.StopBackgroundWorkers(); }
        } guard{node};
        auto& drive = *node.cd_manager_;
        // 首个任务预留全部容量，传完首块后暂停，第二个等空间，第三个在读池排队。
        const auto media = root / "disc_sim/disc_41.vdisc";
        std::ofstream(media).put('x');
        fs::resize_file(media, node.capacity_bytes_);
        {
            std::lock_guard<std::mutex> lock(node.disc_image_index_mutex_);
            for (auto id : {61, 62, 63})
                node.disc_image_index_[id] = {"41", 0, node.capacity_bytes_, std::string(64, '0')};
        }
        drive.SetReadReadyCallback([&](uint64_t id) {
            ++ready;
            return node.OnCDReadReady(id, OpticalNodeManager::ReadDrive::Simulated);
        });
        drive.SetReadDataCallback([&](auto id, auto data, auto size) {
            if (!node.OnCDReadData(id, data, size)) return false;
            ++blocks;
            return WaitUntil([&] { return node.stop_requested_.load(); });
        });
        drive.SetReadCompleteCallback([&](const ReadCompleteEvent& event) {
            ++completed;
            if (event.status == ReadStatus::Success) ++success;
            node.OnCDReadComplete(event);
        });
        CHECK(node.OnVolumesRequired({61}) == ErrorCode::SUCCESS);
        CHECK(WaitUntil([&] { return blocks == 1; }));
        CHECK(node.OnVolumesRequired({62, 63}) == ErrorCode::SUCCESS);
        CHECK(WaitUntil([&] { return ready == 2 && drive.ActiveTaskCount() == 3; }));
        space_manager::ImageDirStats stats;
        CHECK(node.space_manager_->GetStats(stats) == ErrorCode::SUCCESS &&
              stats.read_reserved_bytes == node.capacity_bytes_ && !stats.used_images);
        auto entries = fs::directory_iterator(root / "image");
        CHECK(entries != fs::directory_iterator{} && entries->path().extension() == ".part");
        CHECK(entries->file_size() == (1U << 20) && ++entries == fs::directory_iterator{});
        CHECK(!completed && node.volume_manager_->GetRegisteredReadImageCount() == 0);
        node.StopBackgroundWorkers();
        CHECK(blocks == 1 && completed == 3 && !success && !drive.ActiveTaskCount());
        CHECK(node.space_manager_->GetStats(stats) == ErrorCode::SUCCESS &&
              !stats.read_reserved_bytes && !stats.used_images);
        CHECK(fs::is_empty(root / "image") && !node.volume_manager_->GetRegisteredReadImageCount());
    }

    void ReadImageEviction() {
        using namespace std::chrono_literals;
        ConfigureRestart(node, root);
        const auto staging = root / "staging";
        volumemanager::VolumeManager writer(TestOptions());
        CHECK(writer.SetTempDir(staging.string()) == ErrorCode::SUCCESS);
        for (const uint64_t inode : {1, 2}) {
            volumemanager::CollectHandle handle;
            CHECK(writer.BeginCollect(inode, 4, {}, handle) == ErrorCode::SUCCESS);
            CHECK(handle.Write(0, "data") == ErrorCode::SUCCESS);
            CHECK(writer.FinishCollect(handle) == ErrorCode::SUCCESS);
        }
        CHECK(writer.ForceSeal() == ErrorCode::SUCCESS);
        const auto dir = fs::directory_iterator(staging)->path();
        const auto id = std::stoull(dir.filename().string());
        const auto image = root / "image" / ("volume_" + std::to_string(id) + ".vimg");
        std::ofstream out(image, std::ios::binary);
        CHECK(volumemanager::StreamVolumeBundle(dir.string(), id, [&](const uint8_t* data, size_t size) {
            out.write(reinterpret_cast<const char*>(data), size);
            return out ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
        }) == ErrorCode::SUCCESS);
        out.close();

        // 启动扫描仅登记磁盘驻留。暂停首次挂载期间的 pread，验证在途任务阻止逐出。
        const auto restored = root / image.filename();
        fs::copy_file(image, restored);
        node.capacity_bytes_ = 100ULL << 20;
        CHECK(node.Run());
        CHECK(node.volume_manager_->IsReadImageOnDisk(id));
        CHECK(!node.volume_manager_->GetReadIndexCacheStats().peak_bytes);
        CHECK(node.space_manager_->RemoveSingleReadImage() == ErrorCode::SUCCESS);
        const auto media = root / "disc_sim/disc_81.vdisc";
        fs::copy_file(restored, media);
        std::ifstream source(media, std::ios::binary);
        const std::vector<uint8_t> payload(std::istreambuf_iterator<char>(source), {});
        Sha256 digest;
        digest.Update(payload.data(), payload.size());
        {
            std::lock_guard<std::mutex> lock(node.disc_image_index_mutex_);
            node.disc_image_index_[id] = {"81", 0, payload.size(), digest.FinalHex()};
        }
        // 把真实缺卷请求交给调卷线程，暂缓当前文件再次调度，直到首次保护已被检查。
        struct Paused : volumemanager::IReadReporter {
            volumemanager::IReadReporter& next;
            std::atomic<unsigned> requests{0};
            std::promise<void> resume;
            explicit Paused(volumemanager::IReadReporter& receiver) : next(receiver) {}
            ErrorCode OnVolumesRequired(const std::vector<uint64_t>& ids) override {
                const auto result = next.OnVolumesRequired(ids);
                if (++requests == 1 && resume.get_future().wait_for(10s) != std::future_status::ready)
                    return ErrorCode::READ_FAILED;
                return result;
            }
            ErrorCode OnReadFinished(const volumemanager::ReadReport& report) override {
                return next.OnReadFinished(report);
            }
        } paused(node);
        struct StopBeforeReporterDestruction {
            OpticalNodeManager& node;
            ~StopBeforeReporterDestruction() { node.StopBackgroundWorkers(); }
        } guard{node};
        node.volume_manager_->SetReadReporter(&paused);
        auto submit = [&](uint64_t inode, const std::string& request) {
            uint64_t task = 0;
            PrepareReadParams params{"", std::to_string(id), std::to_string(inode), request, 7, 4, true, 3};
            CHECK(node.SubmitPrepareTask(params, &task) == ErrorCode::READ_DELAY);
            return task;
        };
        auto ready = [&](uint64_t task) {
            CHECK(WaitUntil([&] {
                auto record = node.task_map_->Get(task);
                return record && record->isReadTaskReady();
            }));
            return node.task_map_->Get(task)->file_path;
        };
        const auto first = submit(1, "first");
        CHECK(WaitUntil([&] { return node.volume_manager_->IsReadImageOnDisk(id); }));
        const auto protected_usage = node.volume_manager_->SnapshotReadImageUsage();
        CHECK(protected_usage.required.count(id) && protected_usage.first_read_protected.count(id) &&
              !protected_usage.busy.count(id));
        CHECK(node.volume_manager_->BeginReadImageRemoval(id) == ErrorCode::VOLUME_BUSY);
        space_manager::ReadImageHandle next;
        auto reserve = [&] {
            return node.space_manager_->BeginReadImage(900, id + 1, node.capacity_bytes_, next);
        };
        CHECK(reserve() == ErrorCode::VOLUME_BUSY && next.fd() == -1);
        CHECK(::stat(image.c_str(), &tracked_source) == 0);
        pause_image_read = true;
        paused.resume.set_value();
        CHECK(image_read_started.get_future().wait_for(3s) == std::future_status::ready);
        const auto shared = submit(1, "shared");
        CHECK(shared != first);
        const auto usage = node.volume_manager_->SnapshotReadImageUsage();
        CHECK(usage.required.count(id) && usage.busy.count(id) && usage.first_read_protected.empty());
        CHECK(node.space_manager_->RemoveSingleReadImage() == ErrorCode::VOLUME_BUSY);
        std::atomic<unsigned> attempts{0};
        auto evict = std::async(std::launch::async, [&] {
            return node.RetryBusyImages([&] {
                const auto result = reserve();
                ++attempts;
                return result;
            });
        });
        const auto blocked = WaitUntil([&] { return attempts.load() == 1; }) && fs::exists(image);
        resume_image_read.set_value();
        if (evict.wait_for(3s) != std::future_status::ready) node.StopBackgroundWorkers();
        CHECK(blocked && evict.get() == ErrorCode::SUCCESS);
        CHECK(attempts.load() == 2 && !fs::exists(image) && next.fd() >= 0 && paused.requests == 1);
        CHECK(node.space_manager_->AbortReadImage(next) == ErrorCode::SUCCESS);
        node.volume_manager_->SetReadReporter(&node);
        {
            std::lock_guard<std::mutex> lock(node.disc_image_index_mutex_);
            node.disc_image_index_.erase(id);
        }
        CHECK(fs::remove(media));
        CHECK(node.volume_manager_->GetRegisteredReadImageCount() == 0);
        const auto path = ready(first);
        CHECK(fs::file_size(path) == 4 && path == ready(shared));
        CHECK(node.ReleasePreparedRead(first) == ErrorCode::SUCCESS && fs::exists(path));
        CHECK(node.ReleasePreparedRead(shared) == ErrorCode::SUCCESS && !fs::exists(path));

        const auto missing = submit(1, "missing");
        CHECK(WaitUntil([&] {
            auto task = node.task_map_->Get(missing);
            return task && task->last_error_code == ErrorCode::VOLUME_NOT_FOUND;
        }));
        CHECK(!node.volume_manager_->IsReadImageOnDisk(id));
        CHECK(node.space_manager_->MoveFrom(restored.string(), space_manager::ImageCategory::READ)
              == ErrorCode::SUCCESS);
        CHECK(node.volume_manager_->IsReadImageOnDisk(id));
        CHECK(!node.volume_manager_->GetReadIndexCacheStats().cached_images);
        const auto again = submit(1, "again");
        const auto second = submit(2, "second");
        CHECK(ready(again) == path && fs::file_size(ready(second)) == 4);
        CHECK(node.volume_manager_->GetReadIndexCacheStats().cached_images == 1);

        // 同一产物的发起者释放准备引用但仍持有会话。关机后只恢复其他持有者。
        const auto keep = submit(1, "keep");
        AcquireReadSessionResult old_session, fresh;
        CHECK(node.AcquireReadSession(again, &old_session) == ErrorCode::SUCCESS);
        CHECK(node.ReleasePreparedRead(again) == ErrorCode::SUCCESS);
        CHECK(node.ReleasePreparedRead(second) == ErrorCode::SUCCESS);
        // 模拟关机收齐取消回调后仍有效的 READ，重启后应按原任务号从本地镜像恢复。
        const auto pending_id = node.GenerateTaskId();
        WR_task::WRTask pending(pending_id, WR_task::WRTaskType::READ);
        pending.SetReadTask("", std::to_string(id), "2");
        pending.SetPrepareContext("pending", 7, 4, true, 3);
        pending.state = WR_task::WRTaskState::WAITING;
        node.task_map_->Insert(pending);
        CHECK(node.Shutdown());
        const auto partial = root / "read" / (".vm-restore-v" + std::to_string(id) + "_i2");
        std::ofstream(partial) << "incomplete";
        std::ofstream(root / "read" / "unrelated") << "keep";
        CHECK(node.Run());
        CHECK(!fs::exists(partial) && fs::exists(root / "read" / "unrelated"));
        CHECK(fs::file_size(ready(pending_id)) == 4 && !node.task_map_->Get(pending_id)->session_id);
        CHECK(!node.task_map_->Get(again) && ready(keep) == path);
        CHECK(node.task_map_->Get(keep)->session_id == 0);
        CHECK(node.AcquireReadSession(keep, &fresh) == ErrorCode::SUCCESS);
        std::string bytes;
        ReadPreparedFileResult result;
        CHECK(node.ReadPreparedFile(old_session.read_handle, 0, 4, &bytes, &result) == ErrorCode::TASK_NOT_FOUND);
        CHECK(node.ReadPreparedFile(fresh.read_handle, 0, 4, &bytes, &result) == ErrorCode::SUCCESS);
        CHECK(bytes == "data" && result.eof);
        CHECK(node.ReleaseReadSession(fresh.read_handle) == ErrorCode::SUCCESS);
        CHECK(node.ReleasePreparedRead(keep) == ErrorCode::SUCCESS && !fs::exists(path));
        CHECK(node.ReleasePreparedRead(pending_id) == ErrorCode::SUCCESS);
        CHECK(node.Shutdown());
    }

    void RecoverPublished() {
        ConfigureRestart(node, root);
        const auto size = node.volume_options_.volume_size;
        // 第一卷已上报、排盘，下一卷已发布但尚未调用 OnPackFinished。没有关机快照。
        Scan();
        CHECK(node.OpenPackHandoff(*node.space_manager_) == ErrorCode::SUCCESS);
        const auto first = optical_test::Publish(root / "temp", size, 6, optical_test::Form::Empty);
        CHECK(node.OnPackFinished(first) == ErrorCode::SUCCESS);
        std::thread worker([this] { node.ProcessPackResults(); });
        const auto processed = node.pack_handoff_.WaitProcessed();
        node.pack_handoff_.Close();
        worker.join();
        CHECK(processed == ErrorCode::SUCCESS && !fs::exists(root / "meta/pending_disc_meta"));
        CHECK(fs::exists(root / "meta/pack_6.state") && fs::exists(root / "meta/pack_6.result"));
        optical_test::Publish(root / "temp", size, 87, optical_test::Form::MultiFrame);
        CHECK(::stat((root / "temp/87/0.zst").c_str(), &tracked_source) == 0);
        payload_read.store(0);
        fs::create_directory(root / "temp/89.building.ABCDEF");
        fs::create_directory(root / "disc_sim");
        std::ofstream(root / "disc_sim/disc_8.vdisc") << "early";
        std::ofstream(root / "meta/archive_flush", std::ios::binary) << "ZBAF\1";
        CHECK(node.Run());
        CHECK(WaitUntil([&] {
            return node.ListArchivedImages().size() == 2 && !node.task_map_->HasActiveDiscBurn() &&
                   !fs::exists(root / "meta/archive_flush");
        }));
        CHECK(node.cd_manager_->UsedDiscCount() == 1 && node.space_manager_->GetWriteImageCount() == 0);
        CHECK(fs::file_size(root / "disc_sim/disc_8.vdisc") == 5 && fs::exists(root / "disc_sim/disc_9.vdisc"));
        CHECK(fs::exists(root / "temp/89.building.ABCDEF") && !fs::exists(root / "temp/87"));
        const auto images = node.ListArchivedImages();
        CHECK(images[0].volume_id == 6 && images[1].volume_id == 87 &&
              images[0].location.offset_in_disc < images[1].location.offset_in_disc);
        uint64_t volume_id = 0;
        CHECK(node.RequestVolumeId(volume_id) == ErrorCode::SUCCESS && volume_id > 87);
        CHECK(payload_read.load() == 4);
        CHECK(node.Shutdown());

        // 覆盖快照尾部的已用盘数，长度不变。校验失败后只能按索引中的唯一盘号恢复。
        const auto snapshot = root / "log/runtime_state_snapshot";
        {
            std::fstream file(snapshot, std::ios::binary | std::ios::in | std::ios::out);
            file.seekp(-1, std::ios::end);
            CHECK(file.put('x'));
        }
        CHECK(node.Run());
        CHECK(!node.telemetry_metadata_ready_.load() && fs::exists(snapshot));
        CHECK(node.cd_manager_->UsedDiscCount() == 1 && node.ListArchiveTasks().empty());
        CHECK(node.Shutdown());
        fs::rename(snapshot, root / "log/saved");
        CHECK(node.Run());
        CHECK(node.telemetry_metadata_ready_.load() && node.cd_manager_->UsedDiscCount() == 1);
        CHECK(node.ListArchiveTasks().empty() && node.ListArchivedImages().size() == 2 && payload_read.load() == 4);
        CHECK(node.Shutdown());
    }

    void RetryStart(const WR_task::WRTask& task) {
        // 保留失效的预取号、在途刻录和未处理批次，确保恢复不会重复发号或重放任务。
        node.available_volume_ids.push(87);
        node.available_volume_ids.push(99);
        node.available_disk_ids.push(1);
        CHECK(node.archive_task_queue_->Push({17, {}, true}));
        CHECK(node.PersistRuntimeState());
        const auto snapshot = root / "log/runtime_state_snapshot";
        const auto header = root / "meta/disc_1_header";
        fs::rename(header, root / "meta/backup");
        DiscAssemblyTest restored(131072, 8192);
        auto& other = restored.node;
        ConfigureRestart(other, root);
        CHECK(!other.Run() && other.archive_task_queue_->Size() == 1);
        CHECK(other.Shutdown() && fs::exists(snapshot) && !fs::exists(snapshot.string() + ".loaded"));
        CHECK(payload_read.load() == 0);
        fs::rename(root / "meta/backup", header);
        CHECK(other.Run());
        CHECK(!fs::exists(snapshot) && fs::exists(snapshot.string() + ".loaded"));
        CHECK(WaitUntil([&] {
            return !other.telemetry_archive_batches_.load() && !other.task_map_->HasActiveDiscBurn() &&
                   other.ListArchivedImages().size() == 2;
        }));
        CHECK(other.ListArchiveTasks().size() == 2 && other.task_map_->Get(task.task_id)->isTaskFinish());
        CHECK(fs::exists(root / "disc_sim/disc_1.vdisc") && !fs::exists(task.file_path));
        CHECK(other.cd_manager_->UsedDiscCount() == 1 && payload_read.load() == 4);
        uint64_t id = 0;
        CHECK(other.RequestVolumeId(id) == ErrorCode::SUCCESS && id == 99);
        CHECK(other.Shutdown() && other.available_disk_ids.empty());
    }

    void RecoverUnsealed() {
        // 盘头已落盘，元数据尚未提交。移除阻塞文件后模拟中断残留的临时文件。
        const auto tmp = root / "meta/disc_1_meta.tmp";
        fs::create_directory(tmp);
        CHECK(node.SealPendingDiscAndSubmitBurn() == ErrorCode::IO_ERROR);
        CHECK(fs::exists(root / "meta/disc_1_header") && !fs::exists(root / "meta/disc_1_meta"));
        fs::remove(tmp);
        std::ofstream(tmp) << "partial";
        CHECK(!fs::exists(root / "log/runtime_state_snapshot") && !fs::exists(root / "meta/pending_disc_meta"));
        struct stat before {};
        CHECK(::stat((root / "meta/pack_87.result").c_str(), &before) == 0);

        DiscAssemblyTest restored(131072, 8192);
        auto& other = restored.node;
        ConfigureRestart(other, root);
        // 无快照启动后正常关机，再从快照启动。两次均应仅按交接序号恢复一次。
        for (int pass = 0; pass < 2; ++pass) {
            CHECK(other.Run() && other.pack_handoff_.WaitProcessed() == ErrorCode::SUCCESS);
            {
                std::lock_guard<std::mutex> lock(other.pending_disc_mutex_);
                const auto& entries = other.pending_disc_entries_;
                CHECK(entries.size() == 2 && entries[0].volume_id == 87 && entries[1].volume_id == 6);
                CHECK(other.pending_disc_data_bytes_ == 49152 && other.pending_disc_index_.size() == 2);
            }
            CHECK(other.ListArchiveTasks().empty() && !fs::exists(root / "meta/pending_disc_meta"));
            CHECK(!fs::exists(root / "meta/disc_1_meta") && payload_read.load() == 0);
            struct stat after {};
            CHECK(::stat((root / "meta/pack_87.result").c_str(), &after) == 0 && before.st_ino == after.st_ino);
            if (!pass) CHECK(other.Shutdown());
        }
        CHECK(other.SendArchiveMetadata({18, {}, true}) == ErrorCode::SUCCESS);
        CHECK(WaitUntil([&] {
            return other.ListArchivedImages().size() == 2 && !other.task_map_->HasActiveDiscBurn();
        }));
        const auto images = other.ListArchivedImages();
        CHECK(images[0].location.disk_id == "1" && images[1].location.disk_id == "1");
        CHECK(images[1].location.offset_in_disc < images[0].location.offset_in_disc);
        CHECK(other.cd_manager_->UsedDiscCount() == 1 && payload_read.load() == 4);
        CHECK(!fs::exists(tmp) && !fs::exists(root / "meta/pending_disc_meta"));
        CHECK(other.Shutdown());
    }

    enum class Scenario { Source, Simulator, Recovery, Retry, Unsealed };
    void Stream(Scenario scenario = Scenario::Source) {
        using optical_test::Form;
        Scan();
        const auto size = node.volume_options_.volume_size;
        CHECK(node.pack_handoff_.Open(*node.space_manager_, node.temp_dir_, node.meta_dir_, size)
              == ErrorCode::SUCCESS);
        const auto first = optical_test::Publish(root / "temp", size, 87, Form::MultiFrame);
        const auto second = optical_test::Publish(root / "temp", size, 6, Form::Empty);
        CHECK(::stat((root / "temp/87/0.zst").c_str(), &tracked_source) == 0);
        payload_read.store(0);
        CHECK(node.OnPackFinished(first) == ErrorCode::SUCCESS);
        CHECK(node.OnPackFinished(second) == ErrorCode::SUCCESS);
        std::thread worker([this] { node.ProcessPackResults(); });
        const auto ret = node.pack_handoff_.WaitProcessed();
        node.pack_handoff_.Close();
        worker.join();
        CHECK(ret == ErrorCode::SUCCESS && node.pending_disc_entries_.size() == 2);
        if (scenario == Scenario::Unsealed) return RecoverUnsealed();
        CHECK(node.SealPendingDiscAndSubmitBurn() == ErrorCode::SUCCESS);
        const auto tasks = node.task_map_->SnapshotAll();
        CHECK(tasks.size() == 1);
        if (scenario == Scenario::Retry) return RetryStart(tasks.front());
        const auto request = node.MakeBurnRequest(tasks.front());
        CHECK(request.stream && request.image_size_bytes && payload_read.load() == 0);
        CHECK(!fs::exists(request.image_path) && node.space_manager_->GetWriteImageCount() == 2);

        std::vector<uint8_t> output;
        const auto collect = [&](const uint8_t* bytes, size_t count) {
            output.insert(output.end(), bytes, bytes + count);
            return true;
        };
        CHECK(request.stream(collect));
        CHECK(payload_read.load() == 4);  // 10 字节源文件只读 6..7 和 2..3
        CHECK(output.size() == request.image_size_bytes && !fs::exists(request.image_path));
        DiscSuperblock block;
        CHECK(DiscSuperblock::Parse(output, block) && block.image_count == 2 && block.format_version == 2);
        const auto zero = [&](uint64_t begin, uint64_t end) {
            CHECK(begin <= end && end <= output.size());
            CHECK(std::all_of(output.begin() + begin, output.begin() + end, [](uint8_t b) { return !b; }));
        };
        zero(DISC_SUPERBLOCK_SIZE, block.metadata_offset);
        zero(block.metadata_offset + DiscMetaAreaSize(2), block.data_offset);
        uint64_t pos = block.data_offset;
        size_t record = block.metadata_offset + DISC_META_HEADER_SIZE;
        for (const auto* report : {&first, &second}) {
            DiscImageEntry entry;
            CHECK(DiscImageEntry::Parse(output.data() + record, DISC_IMAGE_RECORD_SIZE, entry));
            CHECK(entry.sha256_hex.empty() && entry.volume_id == report->volume_id && entry.offset_in_disc == pos);
            const auto bundle = root / "image" / ("volume_" + std::to_string(entry.volume_id) + ".bundle");
            std::ifstream meta(bundle / "volume.meta", std::ios::binary);
            std::vector<uint8_t> expected((std::istreambuf_iterator<char>(meta)), std::istreambuf_iterator<char>());
            if (report == &first) expected.insert(expected.end(), {'d', 'a', 't', 'a'});
            CHECK(expected.size() == entry.image_size_bytes && expected.size() == report->image_size);
            CHECK(std::equal(expected.begin(), expected.end(), output.begin() + pos));
            Sha256 sha;
            sha.Update(expected.data(), expected.size());
            const auto digest = sha.FinalHex();
            const auto tail = pos + expected.size();
            CHECK(digest.size() == 64 && std::equal(digest.begin(), digest.end(), output.begin() + tail));
            pos += entry.aligned_size_bytes;
            zero(tail + 64, pos);
            record += DISC_IMAGE_RECORD_SIZE;
        }
        CHECK(pos == output.size() && node.space_manager_->GetWriteImageCount() == 2);

        if (scenario == Scenario::Recovery) {
            Recover(tasks.front(), output);
            return;
        }
        if (scenario == Scenario::Simulator) {
            Simulate(tasks.front(), output);
            return;
        }

        // 拒写、异常和停机均应中止。源卷仍在，可从盘头重试。
        unsigned calls = 0;
        CHECK(!request.stream([&](const uint8_t*, size_t) { return ++calls < 2; }));
        CHECK(calls == 2 && payload_read.load() == 4);
        CHECK(!request.stream([](const uint8_t*, size_t) -> bool { throw std::runtime_error("sink"); }));
        node.stop_requested_.store(true);
        CHECK(!request.stream(collect));
        node.stop_requested_.store(false);
        auto wrong = tasks.front();
        std::reverse(wrong.volume_ids.begin(), wrong.volume_ids.end());
        CHECK(!node.MakeBurnRequest(wrong).stream(collect));
        CHECK(payload_read.load() == 4 && output.size() == request.image_size_bytes);
        auto good = std::move(output);
        output.clear();
        CHECK(request.stream(collect) && output == good && payload_read.load() == 8);

        fs::resize_file(root / "image/volume_87.bundle/0.zst", 1);
        output.clear();
        CHECK(!request.stream(collect) && output.size() < request.image_size_bytes);
        cd_manager_sim::BurnCompleteEvent timer_only;
        timer_only.task_id = request.task_id;
        timer_only.disk_id = request.disk_id;
        timer_only.image_path = request.image_path;
        CHECK(node.MarkTaskState(request.task_id, WR_task::WRTaskState::CD_BURNING));
        node.OnCDBurnComplete(timer_only);
        CHECK(node.task_map_->Get(request.task_id)->state == WR_task::WRTaskState::FAILED);
        CHECK(node.space_manager_->GetWriteImageCount() == 2 && !fs::exists(request.image_path));
        CHECK(fs::exists(root / "meta/disc_1_meta") && !fs::exists(root / "meta/node_discs_meta"));
        CHECK(!fs::exists(root / "meta/disc_1_burned") && node.burn_results_.empty());
    }

    // 使用独立的节点、空间表和队列，只共享上一次运行留下的磁盘状态。
    void Reopen(const OpticalNodeManager& previous, bool snapshot = false) {
        node.meta_dir_ = previous.meta_dir_;
        node.log_dir_ = previous.log_dir_;
        node.image_dir_ = previous.image_dir_;
        node.temp_dir_ = previous.temp_dir_;
        node.disc_sim_dir_ = previous.disc_sim_dir_;
        node.space_manager_ = std::make_unique<space_manager::SpaceManager>(
            node.image_dir_, space_manager::SpaceManager::ReadImageCallbacks{});
        Scan();
        CHECK(node.OpenPackHandoff(*node.space_manager_) == ErrorCode::SUCCESS);
        CHECK(node.pack_handoff_.PendingCount(true) == 0);
        CHECK(node.pack_handoff_.WaitProcessed() == ErrorCode::SUCCESS);
        node.RebuildDiscImageIndex();
        OpticalNodeManager::RecoveryIds reserved;
        CHECK(node.DiscoverRecoveryFiles(reserved));
        const auto loaded = node.LoadRuntimeState(std::move(reserved));
        if (snapshot) CHECK(loaded == RuntimeStateLoadResult::kLoaded);
        CHECK(node.ReconcileAndReplay());
    }

    void CheckReleased(const OpticalNodeManager& owner) {
        CHECK(owner.space_manager_->GetWriteBytes() == 0 && owner.sealed_volume_sizes_.empty());
        CHECK(fs::is_empty(root / "image"));
        for (const auto* name : {"disc_1_meta", "disc_1_header", "disc_1_burned",
                                 "pack_87.state", "pack_6.state", "pack_87.result", "pack_6.result"})
            CHECK(!fs::exists(root / "meta" / name));
        CHECK(fs::file_size(root / "meta/node_discs_meta") == DISC_INDEX_HEADER_SIZE + 2 * DISC_IMAGE_RECORD_SIZE);
        CHECK(fs::exists(root / "disc/disc_1.vdisc"));
        CHECK(payload_read.load() == 4);
    }

    void Recover(const WR_task::WRTask& task, const std::vector<uint8_t>& bytes) {
        using State = WR_task::WRTaskState;
        std::ofstream(task.file_path, std::ios::binary).write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
        DiscAssemblyTest unconfirmed;
        unconfirmed.Reopen(node);
        CHECK(unconfirmed.node.cd_burn_task_queue_->Size() == 1 && unconfirmed.node.burn_results_.empty());

        cd_manager_sim::BurnCompleteEvent success{task.task_id, task.disk_id, task.volume_id, task.file_path, true};
        node.OnCDBurnComplete(success);  // 还没有提交
        CHECK(node.MarkTaskState(task.task_id, State::CD_BURNING));
        auto wrong = success;
        wrong.image_path += ".other";
        node.OnCDBurnComplete(wrong);
        auto reversed = *node.task_map_->Get(task.task_id);
        std::reverse(reversed.volume_ids.begin(), reversed.volume_ids.end());
        CHECK(node.task_map_->Update(reversed));
        node.OnCDBurnComplete(success);
        CHECK(node.burn_results_.empty() && !fs::exists(root / "meta/disc_1_burned"));
        std::reverse(reversed.volume_ids.begin(), reversed.volume_ids.end());
        CHECK(node.task_map_->Update(reversed));
        node.OnCDBurnComplete(success);
        node.OnCDBurnComplete(success);  // 重复通知
        CHECK(node.burn_results_.size() == 1 && fs::exists(root / "meta/disc_1_burned"));
        CHECK(node.task_map_->Get(task.task_id)->state == State::BURN_FINALIZING);

        int calls = 0;
        const auto report = [&](const std::string& id, const std::vector<DiscImageEntry>& entries) {
            CHECK(id == "1" && entries.size() == 2 && entries[0].volume_id == 87 && entries[1].volume_id == 6);
            return ++calls > 1;
        };
        const auto index = root / "meta/node_discs_meta";
        fs::create_directory(index);
        auto& result = node.burn_results_.begin()->second;
        CHECK(!node.FinalizeBurn(result, report) && !calls);
        CHECK(node.ListArchivedImages().empty() && node.space_manager_->GetWriteImageCount() == 2);
        fs::remove(index);
        CHECK(!node.FinalizeBurn(result, report) && calls == 1 && !result.reported);
        CHECK(node.ListArchivedImages().size() == 2 && node.space_manager_->GetWriteImageCount() == 2);
        CHECK(node.PersistRuntimeState());

        // 损坏的回执不能推进。保留原件并模拟一次索引只写到块中间的重启。
        const auto receipt = root / "meta/disc_1_burned";
        fs::copy_file(receipt, root / "meta/backup");
        fs::resize_file(receipt, fs::file_size(receipt) - 1);
        OpticalNodeManager::BurnResult corrupt;
        CHECK(!node.LoadBurnResult(1, corrupt));
        fs::rename(root / "meta/backup", receipt);
        fs::resize_file(index, DISC_INDEX_HEADER_SIZE + 11);
        DiscAssemblyTest restored;
        restored.Reopen(node, true);
        auto& other = restored.node;
        CHECK(other.cd_burn_task_queue_->Empty() && other.burn_results_.size() == 1);
        CHECK(!other.ArchiveIndexReady() && other.task_map_->SnapshotAll().size() == 1);
        auto& pending = other.burn_results_.begin()->second;
        CHECK(!pending.reported && pending.task_id == task.task_id);
        // 第一卷已删除，第二卷因未知文件拒绝释放。已确认的上报不应再次发送。
        const auto obstacle = root / "image/volume_6.bundle/keep";
        std::ofstream(obstacle) << "keep";
        CHECK(!other.FinalizeBurn(pending, report) && calls == 2 && pending.reported);
        CHECK(other.ArchiveIndexReady() && other.space_manager_->GetWriteImageCount() == 1);
        CHECK(!fs::exists(root / "meta/pack_87.state") && fs::exists(root / "meta/pack_6.state"));
        CHECK(fs::exists(receipt) && fs::exists(obstacle));
        fs::remove(obstacle);
        // 在 rmdir 完成、删除交接回执之前中断。
        CHECK(other.space_manager_->ReleaseWriteBundle(6) == ErrorCode::SUCCESS);
        DiscAssemblyTest cleanup;
        cleanup.Reopen(other);
        auto& last = cleanup.node;
        CHECK(last.cd_burn_task_queue_->Empty() && last.burn_results_.size() == 1);
        auto& released = last.burn_results_.begin()->second;
        CHECK(released.reported && last.FinalizeBurn(released, report) && calls == 2);
        CHECK(last.task_map_->Get(released.task_id)->state == State::FINISH);
        CheckReleased(last);
    }

    void Simulate(const WR_task::WRTask& task, const std::vector<uint8_t>& expected) {
        using namespace std::chrono_literals;
        using Clock = std::chrono::steady_clock;
        cd_manager_sim::CDManagerConfig config;
        config.workspace_root = node.disc_sim_dir_;
        config.rack_rows = config.rack_cols = config.rack_depth = 1;
        config.num_drives = config.num_arms = 1;
        config.time_grasp_seconds = config.time_drive_eject_seconds = 0;
        config.time_drive_load_seconds = 0.5;
        config.time_burn_fixed_seconds = 0.5;
        config.burn_bandwidth_mbps = 1.0;
        auto done = std::make_shared<std::promise<Clock::time_point>>();
        auto completed = done->get_future();
        node.cd_manager_ = std::make_unique<cd_manager_sim::CDManager>(config);
        node.cd_manager_->SetBurnCompleteCallback([this, done](const auto& event) {
            const auto timestamp = Clock::now();
            node.OnCDBurnComplete(event);
            done->set_value(timestamp);
        });
        node.cd_manager_->Start();
        CHECK(node.MarkTaskState(task.task_id, WR_task::WRTaskState::CD_BURNING));
        payload_read.store(0);
        const auto start = Clock::now();
        CHECK(node.SubmitCDBurnTaskToCDManager(task));

        // 真实拉流在受理时启动。盘文件已经原子发布，模拟装载、刻录尚未完成。
        while (!fs::exists(task.file_path) && Clock::now() < start + 900ms)
            std::this_thread::sleep_for(2ms);
        CHECK(fs::exists(task.file_path) && payload_read.load() == 4);
        CHECK(completed.wait_for(0ms) == std::future_status::timeout);
        CHECK(node.cd_manager_->UsedDiscCount() == 0 && !fs::exists(root / "meta/node_discs_meta"));
        std::ifstream in(task.file_path, std::ios::binary);
        std::vector<uint8_t> actual((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
        CHECK(actual == expected);
        CHECK(completed.wait_for(5s) == std::future_status::ready);
        const auto transfer = std::chrono::duration<double>(expected.size() / (1024.0 * 1024.0));
        CHECK(completed.get() - start >= 1s + transfer);
        node.cd_manager_->Stop();
        CHECK(node.cd_manager_->UsedDiscCount() == 1 && payload_read.load() == 4);
        CHECK(node.task_map_->Get(task.task_id)->state == WR_task::WRTaskState::BURN_FINALIZING);
        CHECK(node.space_manager_->GetWriteImageCount() == 2 && fs::exists(root / "meta/disc_1_burned"));

        // 上报、释放在独立线程完成，最后一个 WRITE 被释放时下载线程应被唤醒。
        node.max_write_bytes_ = 1;
        auto download = std::async(std::launch::async, [this] { return node.WaitIfArchiveDownloadThrottled(); });
        const bool blocked = download.wait_for(30ms) == std::future_status::timeout;
        node.burn_result_thread_ = std::thread([this] { node.BurnResultProcessor(); });
        const bool woke = download.wait_for(3s) == std::future_status::ready;
        const auto deadline = Clock::now() + 3s;
        while (Clock::now() < deadline && !node.task_map_->Get(task.task_id)->isTaskFinish())
            std::this_thread::sleep_for(2ms);
        node.StopBackgroundWorkers();
        CHECK(blocked && woke && download.get());
        CHECK(node.task_map_->Get(task.task_id)->state == WR_task::WRTaskState::FINISH);
        CheckReleased(node);
        DiscAssemblyTest restored;
        restored.Reopen(node);
        CHECK(restored.node.task_map_->SnapshotAll().empty() && restored.node.burn_results_.empty());
        CHECK(restored.node.disc_image_index_.size() == 2);
        for (const auto& item : restored.node.disc_image_index_) {
            const auto& loc = item.second;
            const auto tail = loc.offset_in_disc + loc.image_size_bytes;
            CHECK(loc.disk_id == "1" && loc.sha256_hex.size() == DISC_VOLUME_TRAILER_BYTES);
            CHECK(std::equal(loc.sha256_hex.begin(), loc.sha256_hex.end(), expected.begin() + tail));
        }
    }

    void Rollover() {
        Bundle(7);
        Bundle(8);
        Scan();
        CHECK(Add(7, 900) == ErrorCode::SUCCESS);
        CHECK(Add(8, 900) == ErrorCode::SUCCESS);
        const auto tasks = node.task_map_->SnapshotAll();
        CHECK(tasks.size() == 1 && tasks.front().volume_ids == std::vector<std::string>{"7"});
        CHECK(tasks.front().expected_image_size_bytes == 5632);
        CHECK(node.pending_disc_entries_.size() == 1 && node.pending_disc_entries_[0].volume_id == 8);
        CHECK(Add(7, 900) == ErrorCode::SUCCESS && node.pending_disc_entries_.size() == 1);
        CHECK(fs::is_empty(root / "disc") && node.space_manager_->GetWriteImageCount() == 2);
    }
};

}  // namespace optical_node_manager

int main() try {
    using optical_node_manager::DiscAssemblyTest;
    DiscAssemblyTest().Layout();
    DiscAssemblyTest(6656).MetadataGrowth();
    DiscAssemblyTest(6144).Rollover();
    std::cout << "Disc accumulation passed\n";
    DiscAssemblyTest(5120).Seal();
    DiscAssemblyTest().SealFailure();
    DiscAssemblyTest().Pressure();
    DiscAssemblyTest().MountedDrive();
    std::cout << "Mounted drive yielded, burn completed, range retried with a new ID\n";
    DiscAssemblyTest().StopDuringReads();
    std::cout << "Shutdown during transfer, space wait and queued read passed\n";
    DiscAssemblyTest().ReadImageEviction();
    std::cout << "Read image busy protection, wakeup and eviction passed\n";
    std::cout << "Disc sealing and pressure passed\n";
    DiscAssemblyTest(131072, 8192).Tail();
    for (auto exit : {DiscAssemblyTest::PressureExit::Soft, DiscAssemblyTest::PressureExit::Release,
                      DiscAssemblyTest::PressureExit::Stop, DiscAssemblyTest::PressureExit::Failure})
        DiscAssemblyTest(131072, 8192).BlockedHandoff(exit);
    std::cout << "Archive tail ordering, blocked handoff, wakeup and shutdown passed\n";
    DiscAssemblyTest(131072, 8192).Stream();
    std::cout << "Disc stream passed (payload pread 0 before burn, 4 bytes per successful stream)\n";
    DiscAssemblyTest(131072, 8192).Stream(DiscAssemblyTest::Scenario::Recovery);
    std::cout << "Burn receipt, index, report and interrupted release recovery passed\n";
    DiscAssemblyTest(131072, 8192).Stream(DiscAssemblyTest::Scenario::Unsealed);
    std::cout << "In-memory accumulation and unsealed disc replay passed\n";
    DiscAssemblyTest(131072, 8192).RecoverPublished();
    DiscAssemblyTest(131072, 8192).Stream(DiscAssemblyTest::Scenario::Retry);
    std::cout << "Published volume, interrupted flush, snapshot CRC and startup retry passed\n";
    DiscAssemblyTest(131072, 8192).Stream(DiscAssemblyTest::Scenario::Simulator);
    std::cout << "Simulator disc bytes, predicted deadline and completion passed\n";
    return 0;
} catch (const std::exception& ex) {
    std::cerr << ex.what() << '\n';
    return 1;
}
