// Tiny functional peer: real optical engine and RPC, fixture source/scheduler.
#include "data_node/optical_node/service/BrpcOpticalNodeService.h"
#include "volume_manager/volume_bundle.h"
#include "volume_manager/volume_manager.h"
#include "scheduler.pb.h"
#include "real_node.pb.h"
#include <brpc/server.h>
#include <brpc/closure_guard.h>
#include <butil/endpoint.h>
#include <stdexcept>
#include <iostream>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <vector>
using namespace zb;
class Source final : public rpc::RealNodeService {
public:
    uint64_t nonempty = 0;
    void ResolveFileRead(google::protobuf::RpcController*, const rpc::ResolveFileReadRequest* r,
        rpc::ResolveFileReadReply* out, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); out->mutable_status()->set_code(rpc::STATUS_OK);
        auto* meta = out->mutable_meta(); meta->set_inode_id(r->inode_id());
        const uint64_t size = r->inode_id() == nonempty ? 12345 : 0;
        meta->set_file_size(size); meta->set_object_unit_size(4194304); meta->set_version(1);
        if (size) { auto* s = out->add_slices(); s->set_object_id("fixture");
            s->set_disk_id("disk-01"); s->set_length(size); }
    }
    void ReadObject(google::protobuf::RpcController*, const rpc::ReadObjectRequest* r,
        rpc::ReadObjectReply* out, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); out->mutable_status()->set_code(rpc::STATUS_OK);
        out->set_bytes(r->size()); out->set_data(std::string(r->size(), 'x'));
    }
};
class Scheduler final : public rpc::SchedulerService {
public:
    std::string address;
    void GetClusterView(google::protobuf::RpcController*, const rpc::GetClusterViewRequest*,
        rpc::GetClusterViewReply* out, google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done); out->mutable_status()->set_code(rpc::SCHED_OK);
        auto* n = out->add_nodes(); n->set_node_id("node-real-01"); n->set_address(address);
        n->set_node_type(rpc::NODE_REAL); n->set_health_state(rpc::NODE_HEALTH_HEALTHY);
        n->set_admin_state(rpc::NODE_ADMIN_ENABLED);
    }
};
static void Start(brpc::Server& s, google::protobuf::Service* service, int port) {
    if (s.AddService(service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0 || s.Start(port, nullptr) != 0)
        throw std::runtime_error("start peer failed");
}
namespace {
using volumemanager::ErrorCode;

struct PackingReporter final : volumemanager::IPackReporter {
    uint64_t next_id = 100;
    std::vector<volumemanager::PackReport> reports;

    ErrorCode RequestVolumeId(uint64_t& id) override {
        id = next_id++;
        return ErrorCode::SUCCESS;
    }
    ErrorCode OnPackFinished(const volumemanager::PackReport& report) override {
        if (report.result == ErrorCode::SUCCESS) reports.push_back(report);
        return report.result;
    }
};

void CheckPacking(ErrorCode result, const char* step) {
    if (result != ErrorCode::SUCCESS)
        throw std::runtime_error(std::string(step) + ": " + volumemanager::GetErrorMessage(result));
}

// Each file fits alone, but their compressed payloads cannot share one volume.
// Verify both bundles after the last handoff so reuse of the first ID cannot go unnoticed.
void CheckOverflow(const std::filesystem::path& packing) {
    constexpr uint64_t capacity = 4096;
    std::filesystem::create_directories(packing / "read");
    PackingReporter reporter;
    volumemanager::VolumeManager vm(capacity);
    vm.SetPackReporter(&reporter);
    CheckPacking(vm.SetInputFileDir(packing.string()), "set input directory");
    CheckPacking(vm.SetTempDir((packing / "temp").string()), "set temporary directory");
    CheckPacking(vm.SetReadDir((packing / "read").string()), "set read directory");
    std::mt19937 random(42);
    std::map<uint64_t, std::string> expected;
    for (uint64_t inode : {11, 12}) {
        auto& data = expected[inode];
        data.resize(2560);
        for (char& byte : data) byte = static_cast<char>(random() & 0xff);
        const auto name = std::to_string(inode);
        std::ofstream file(packing / name, std::ios::binary);
        file.write(data.data(), data.size());
        file.close();
        if (!file) throw std::runtime_error("cannot write overflow fixture");
        CheckPacking(vm.AddFileToCollect(name, inode), "collect overflow file");
    }
    CheckPacking(vm.ForceSeal(), "seal overflow volumes");
    if (reporter.next_id != 102 || reporter.reports.size() != 2 ||
        reporter.reports[0].volume_id != 100 || reporter.reports[1].volume_id != 101 ||
        reporter.reports[0].user_data_size + reporter.reports[1].user_data_size <= capacity)
        throw std::runtime_error("overflow must produce two separately allocated volumes");

    for (const auto& report : reporter.reports) {
        if (report.file_count != 1 || report.inode_ids.size() != 1 || report.image_size > capacity)
            throw std::runtime_error("expected one complete file per overflow volume");
        const auto inode = report.inode_ids.front();
        const auto image = packing / ("volume_" + std::to_string(report.volume_id) + ".vimg");
        std::ofstream out(image, std::ios::binary);
        CheckPacking(volumemanager::StreamVolumeBundle(report.volume_path, report.volume_id,
            [&](const uint8_t* data, size_t size) {
                out.write(reinterpret_cast<const char*>(data), size);
                return out ? ErrorCode::SUCCESS : ErrorCode::IO_ERROR;
            }), "stream overflow bundle");
        out.close();
        if (!out || std::filesystem::file_size(image) != report.image_size)
            throw std::runtime_error("incomplete overflow volume");
        CheckPacking(vm.RegisterReadImage(report.volume_id, image.string()), "register overflow image");
        std::string path, bytes;
        CheckPacking(vm.ReadFile(report.volume_id, inode, path), "restore overflow file");
        volumemanager::PreparedFile file;
        CheckPacking(file.Open(path), "open restored file");
        CheckPacking(file.ReadRange(0, file.total_file_size(), bytes), "read restored file");
        const auto source = expected.find(inode);
        if (source == expected.end() || bytes != source->second)
            throw std::runtime_error("overflow file missing, duplicated or overwritten");
        expected.erase(source);
    }
}
} // namespace

int main(int argc, char** argv) try {
    if (argc != 5) throw std::runtime_error("port mds_address work_dir nonempty_inode");
    CheckOverflow(std::filesystem::path(argv[3]) / "packing_fixture");
    Source source; source.nonempty = std::stoull(argv[4]); brpc::Server data;
    Start(data, &source, 0);
    Scheduler scheduler; scheduler.address = "127.0.0.1:" + std::to_string(data.listen_address().port);
    brpc::Server sched; Start(sched, &scheduler, 0);
    optical_node::OpticalNodeConfig cfg;
    cfg.node_id = "optical-simple"; cfg.node_address = "127.0.0.1:" + std::string(argv[1]);
    cfg.simple_archive_mds_enabled = true; cfg.mds_address = argv[2]; cfg.archive_root = argv[3];
    cfg.scheduler_addr = "127.0.0.1:" + std::to_string(sched.listen_address().port);
    // Both files fit in one volume. The end marker seals the partial volume.
    cfg.volume_size_bytes = 65536; cfg.disc_capacity_bytes = 1048576;
    cfg.standard_images_per_disc = 1; cfg.capacity_in_images = 64; cfg.max_write_images = 32;
    cfg.total_disc_count = 4; cfg.slot_count = 4; cfg.available_id_count = 1;
    cfg.drive_count = 1; cfg.arm_count = 1; cfg.burn_bandwidth_mbps = 10000;
    cfg.burn_fixed_seconds = 0.001; cfg.drive_load_seconds = 0.001;
    cfg.drive_eject_seconds = 0.001; cfg.grasp_seconds = 0.001;
    cfg.arm_speed_x = cfg.arm_speed_y = cfg.arm_speed_z = 10000;
    optical_node::OpticalStorageServiceImpl service(cfg);
    service.ConfigureReplication(cfg.node_id, "simple", false, true, "", "", 2000);
    optical_node::BrpcOpticalNodeService rpc_service(&service);
    brpc::Server optical; Start(optical, &rpc_service, std::stoi(argv[1]));
    optical.RunUntilAskedToQuit(); service.Shutdown();
    sched.Stop(0); sched.Join(); data.Stop(0); data.Join(); return 0;
} catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
