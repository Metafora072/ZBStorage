#include "OpticalStorageServiceImpl.h"

#include <cctype>
#include <chrono>
#include <mutex>
#include "common/rpc/HandoffFiles.h"

#include <butil/iobuf.h>

#include "optical_node.pb.h"

namespace zb::optical_node {

namespace {

// 取上层标识的尾部序号：disk_id 形如 "optical-disk-<seq>"、image_id 形如 "img-<seq>"，
// optical_node_manager 只使用其中的 <seq>（纯十进制数字串）。
bool ExtractTrailingSeq(const std::string& value, std::string* seq) {
    if (seq == nullptr || value.empty()) {
        return false;
    }
    size_t end = value.size();
    size_t begin = end;
    while (begin > 0 && std::isdigit(static_cast<unsigned char>(value[begin - 1])) != 0) {
        --begin;
    }
    if (begin == end) {
        return false;
    }
    *seq = value.substr(begin, end - begin);
    return true;
}

volumemanager::VolumeManagerOptions BuildVolumeManagerOptions(const OpticalNodeConfig& cfg) {
    volumemanager::VolumeManagerOptions options;
    options.volume_size = cfg.volume_size_bytes;
    options.pack_factor = cfg.pack_factor;
    options.max_raw_cache_bytes = cfg.max_raw_cache_bytes;
    options.slices.slice_bytes = cfg.slice_bytes;
    options.slices.threshold_bytes = cfg.slice_threshold_bytes;
    options.write_worker_thread_count = cfg.write_worker_thread_count;
    options.read_worker_thread_count = cfg.read_worker_thread_count;
    options.read_slice_window = cfg.read_slice_window;
    options.read_processing_bytes = cfg.read_processing_bytes;
    options.read_index_cache_bytes = cfg.read_index_cache_bytes;
    return options;
}

// 从节点配置逐项构建光盘库/模拟参数（原 cd_manager 内写死的常量现全部外部化）。
// workspace_root 不在此设置——由 OpticalNodeManager::InitializeDir 按 disc_sim_dir_ 覆盖。
cd_manager_sim::CDManagerConfig BuildCDManagerConfig(const OpticalNodeConfig& cfg) {
    cd_manager_sim::CDManagerConfig out;
    out.num_drives = static_cast<int>(cfg.drive_count);
    out.num_arms = static_cast<int>(cfg.arm_count);
    out.total_disc_count = cfg.total_disc_count;
    out.slot_count = cfg.slot_count;
    out.volume_size = cfg.volume_size_bytes;
    out.burn_image_size = cfg.burn_image_size_bytes;
    out.burn_bandwidth_mbps = cfg.burn_bandwidth_mbps;
    out.time_burn_fixed_seconds = cfg.burn_fixed_seconds;
    out.read_bandwidth_mbps = cfg.read_bandwidth_mbps;
    out.time_read_fixed_seconds = cfg.read_fixed_seconds;
    out.time_drive_load_seconds = cfg.drive_load_seconds;
    out.time_drive_eject_seconds = cfg.drive_eject_seconds;
    out.time_grasp_seconds = cfg.grasp_seconds;
    out.arm_speed_x = cfg.arm_speed_x;
    out.arm_speed_y = cfg.arm_speed_y;
    out.arm_speed_z = cfg.arm_speed_z;
    out.rack_rows = cfg.rack_rows;
    out.rack_cols = cfg.rack_cols;
    out.rack_depth = cfg.rack_depth;
    out.slot_width = cfg.slot_width;
    out.slot_height = cfg.slot_height;
    out.slot_depth = cfg.slot_depth;
    return out;
}

}  // namespace

void OpticalStorageServiceImpl::ResetHandoffEngine() {
    const auto& config = engine_config_;
    // 与进程重启一致地创建新引擎，再走既有 Run 重建。不能在已 Shutdown
    // 的旧引擎上直接 Run：其消费者队列已 Close，会静默丢弃新准备任务。
    optical_node_manager_ = std::make_unique<optical_node_manager::OpticalNodeManager>(
        BuildVolumeManagerOptions(config), config.archive_root,
        config.capacity_in_images, config.available_id_count, config.disc_capacity_bytes,
        config.standard_images_per_disc, config.disc_block_size_bytes, config.max_write_images,
        config.scheduler_addr, BuildCDManagerConfig(config),
        std::chrono::seconds(config.read_session_idle_timeout_seconds));
    if (config.simple_archive_mds_enabled)
        optical_node_manager_->ConfigureArchiveMds(config.mds_address, config.node_id, config.node_address);
    optical_node_manager_->SetPreparedFileReadyCallback(
        [this](const optical_node_manager::PreparedFileReadyEvent& ev) { SendReadReady(ev); });
    optical_node_manager_->SetMetricsCollectors(&metrics_cache_hit_, &metrics_disc_);
}

OpticalStorageServiceImpl::OpticalStorageServiceImpl(const OpticalNodeConfig& config)
    : engine_config_(config),
      archive_root_(std::filesystem::path(config.archive_root).lexically_normal().string()),
      mds_address_(config.mds_address),
      format_signature_(std::to_string(config.volume_size_bytes) + ":" +
          std::to_string(config.disc_capacity_bytes) + ":" +
          std::to_string(config.disc_block_size_bytes) + ":" +
          std::to_string(config.total_disc_count) + ":" +
          std::to_string(config.capacity_in_images) + ":" +
          std::to_string(config.standard_images_per_disc)),
      instance_generation_(config.instance_generation) {
    ResetHandoffEngine();
    LoadHandoff();
    if (handoff_.phase().empty() || handoff_.phase() == "ACTIVE" || handoff_.phase() == "FREEZING")
        optical_node_manager_->Run();
}

void OpticalStorageServiceImpl::ConfigureReplication(const std::string& node_id,
                                                     const std::string& group_id,
                                                     bool replication_enabled,
                                                     bool is_primary,
                                                     const std::string& peer_node_id,
                                                     const std::string& peer_address,
                                                     uint32_t replication_timeout_ms) {
    std::lock_guard<std::mutex> lock(repl_mu_);
    repl_.node_id = node_id;
    repl_.group_id = group_id;
    repl_.replication_enabled = replication_enabled;
    repl_.is_primary = is_primary;
    repl_.peer_node_id = peer_node_id;
    repl_.peer_address = peer_address;
    repl_.epoch = 1;
    repl_.primary_node_id = is_primary ? node_id : peer_node_id;
    repl_.primary_address = is_primary ? "" : peer_address;
    repl_.secondary_node_id = is_primary ? peer_node_id : node_id;
    repl_.secondary_address = is_primary ? peer_address : "";
    replication_timeout_ms_ = replication_timeout_ms > 0 ? replication_timeout_ms : 2000;
}

void OpticalStorageServiceImpl::ApplySchedulerAssignment(bool is_primary,
                                                         uint64_t epoch,
                                                         const std::string& group_id,
                                                         const std::string& primary_node_id,
                                                         const std::string& primary_address,
                                                         const std::string& secondary_node_id,
                                                         const std::string& secondary_address) {
    std::lock_guard<std::mutex> lock(repl_mu_);
    repl_.is_primary = is_primary;
    repl_.epoch = epoch > 0 ? epoch : repl_.epoch;
    if (!group_id.empty()) {
        repl_.group_id = group_id;
    }
    repl_.primary_node_id = primary_node_id;
    repl_.primary_address = primary_address;
    repl_.secondary_node_id = secondary_node_id;
    repl_.secondary_address = secondary_address;
    if (repl_.node_id == primary_node_id) {
        repl_.peer_node_id = secondary_node_id;
        repl_.peer_address = secondary_address;
    } else if (repl_.node_id == secondary_node_id) {
        repl_.peer_node_id = primary_node_id;
        repl_.peer_address = primary_address;
    }
}

ReplicationStatusSnapshot OpticalStorageServiceImpl::GetReplicationStatus() const {
    std::lock_guard<std::mutex> lock(repl_mu_);
    return repl_;
}

volumemanager::ErrorCode OpticalStorageServiceImpl::SendArchiveMetadata(
    const optical_node_manager::SendArchiveMetadataRequest& request) {
    std::shared_lock<zb::rpc_support::FiberSharedMutex> gate(handoff_mu_);
    if (HandoffBlocksAdmission()) return volumemanager::ErrorCode::MANAGER_NOT_READY;
    return optical_node_manager_->SendArchiveMetadata(request);
}

volumemanager::ErrorCode OpticalStorageServiceImpl::PrepareRead(const PrepareReadParams& params,
                                                                uint64_t* task_id) {
    std::shared_lock<zb::rpc_support::FiberSharedMutex> gate(handoff_mu_);
    if (HandoffBlocksAdmission()) return volumemanager::ErrorCode::MANAGER_NOT_READY;
    // 上层 disk_id / image_id 带前缀，manager 只用尾部 <seq>。
    std::string volume_id;
    if (!ExtractTrailingSeq(params.image_id, &volume_id)) {
        return volumemanager::ErrorCode::INVALID_PARAMETER;
    }
    std::string disk_seq;
    if (!params.disk_id.empty() && !ExtractTrailingSeq(params.disk_id, &disk_seq)) {
        return volumemanager::ErrorCode::INVALID_PARAMETER;
    }

    optical_node_manager::PrepareReadParams manager_params;
    manager_params.disk_id = disk_seq;
    manager_params.volume_id = volume_id;
    manager_params.inode_id = params.inode_id;
    manager_params.request_id = params.request_id;
    manager_params.session_id = params.session_id;
    manager_params.expected_file_size = params.file_size;
    manager_params.has_file_version = params.has_file_version;
    manager_params.file_version = params.file_version;
    return optical_node_manager_->SubmitPrepareTask(manager_params, task_id);
}

volumemanager::ErrorCode OpticalStorageServiceImpl::AcquireReadSession(
        uint64_t task_id, optical_node_manager::AcquireReadSessionResult* out) {
    std::shared_lock<zb::rpc_support::FiberSharedMutex> gate(handoff_mu_);
    if (HandoffBlocksAdmission()) return volumemanager::ErrorCode::MANAGER_NOT_READY;
    return optical_node_manager_->AcquireReadSession(task_id, out);
}

volumemanager::ErrorCode OpticalStorageServiceImpl::ReadPreparedFile(
        uint64_t read_handle, uint64_t offset, uint64_t size, std::string* out,
        optical_node_manager::ReadPreparedFileResult* result) {
    std::shared_lock<zb::rpc_support::FiberSharedMutex> gate(handoff_mu_);
    // 区间读累计 PreparedFile 实际返回字节。调卷由 FinishCDRead 单独计入光驱。
    auto operation = metrics_cache_hit_.Start(zb::metrics::OperationKind::kRead);
    const volumemanager::ErrorCode ret =
        optical_node_manager_->ReadPreparedFile(read_handle, offset, size, out, result);
    if (ret == volumemanager::ErrorCode::SUCCESS && result != nullptr) {
        operation.SetBytes(result->bytes_read);
    }
    return ret;
}

volumemanager::ErrorCode OpticalStorageServiceImpl::ReleaseReadSession(uint64_t read_handle) {
    std::shared_lock<zb::rpc_support::FiberSharedMutex> gate(handoff_mu_);
    return optical_node_manager_->ReleaseReadSession(read_handle);
}

volumemanager::ErrorCode OpticalStorageServiceImpl::ReleasePreparedRead(uint64_t task_id) {
    std::shared_lock<zb::rpc_support::FiberSharedMutex> gate(handoff_mu_);
    return optical_node_manager_->ReleasePreparedRead(task_id);
}

uint64_t OpticalStorageServiceImpl::SubscribeReadEvents(const std::string& client_id,
                                                        brpc::StreamId server_stream) {
    return read_event_sessions_.RegisterSession(client_id, server_stream);
}

void OpticalStorageServiceImpl::SendReadReady(
        const optical_node_manager::PreparedFileReadyEvent& ev) {
    zb::rpc::ReadReadyEvent msg;
    msg.set_request_id(ev.request_id);
    msg.set_task_id(ev.task_id);
    msg.set_inode_id(ev.inode_id);
    msg.set_file_size(ev.file_size);
    if (ev.has_file_version) {
        msg.set_has_file_version(true);
        msg.set_file_version(ev.file_version);
    }

    std::string bytes;
    if (!msg.SerializeToString(&bytes)) {
        // 序列化失败：本阶段仅忽略，不重试。
        return;
    }
    butil::IOBuf buf;
    buf.append(bytes);
    // 会话可能已被对端关闭：SendMessage 返回 false，本阶段仅忽略，不重试。
    read_event_sessions_.SendMessage(ev.session_id, buf);
}

bool OpticalStorageServiceImpl::IsArchiveEngineReady() const {
    std::shared_lock<zb::rpc_support::FiberSharedMutex> gate(handoff_mu_);
    return optical_node_manager_->IsReady();
}
bool OpticalStorageServiceImpl::IsHandoffSuspended() const {
    std::shared_lock<zb::rpc_support::FiberSharedMutex> gate(handoff_mu_);
    return HandoffBlocksAdmission() && handoff_.phase() != "CORRUPT";
}

bool OpticalStorageServiceImpl::Shutdown() {
    // 先关闭通知会话，停止向客户端推送后再停归档引擎。
    read_event_sessions_.CloseAll();
    return optical_node_manager_->Shutdown();
}

std::string OpticalStorageServiceImpl::GetArchiveStatusDetail() const {
    return optical_node_manager_->GetStatusDetail();
}

optical_node_manager::OpticalLibraryInventory OpticalStorageServiceImpl::GetLibraryInventory() const {
    std::shared_lock<zb::rpc_support::FiberSharedMutex> gate(handoff_mu_);
    if (handoff_.phase() == "RELEASED") {
        // 这是已提交并隔离全部本地产物的退役收据，不是通过配置 0 伪造空盘。
        optical_node_manager::OpticalLibraryInventory result;
        result.observed_at_ms = WR_task::NowMs();
        result.inventory_valid = result.staging_valid = result.background_valid = true;
        result.metadata_ready = true;
        result.collection_error = "library handoff RELEASED; archive admission permanently closed";
        return result;
    }
    return optical_node_manager_->GetInventory();
}

} // namespace zb::optical_node
