#include "fake_services.h"

#include <stdexcept>

#include <brpc/controller.h>
#include <butil/endpoint.h>

#include <utility>

namespace zb::optical_node::test {

void FakeRealNodeService::ResolveFileRead(google::protobuf::RpcController* controller,
                                          const zb::rpc::ResolveFileReadRequest* request,
                                          zb::rpc::ResolveFileReadReply* response,
                                          google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    (void)controller;
    ++resolve_calls;
    if (response == nullptr) {
        return;
    }
    const CorpusFile* file =
        (corpus_ != nullptr && request != nullptr) ? corpus_->Find(request->inode_id()) : nullptr;
    if (file == nullptr) {
        response->mutable_status()->set_code(zb::rpc::STATUS_NOT_FOUND);
        response->mutable_status()->set_message("unknown inode");
        return;
    }

    // 一次性返回整份文件的分片布局：被测节点按 object_index*object_unit_size+object_offset
    // 校验连续性，并要求各分片 length 之和等于文件大小。
    response->mutable_status()->set_code(zb::rpc::STATUS_OK);
    zb::rpc::FileMeta* meta = response->mutable_meta();
    meta->set_inode_id(file->inode_id);
    meta->set_file_size(file->file_size);
    meta->set_object_unit_size(file->object_unit_size);
    meta->set_version(1);
    for (const ObjectInfo& object : file->objects) {
        zb::rpc::FileObjectSlice* slice = response->add_slices();
        slice->set_object_index(static_cast<uint32_t>(object.object_index));
        slice->set_object_id(object.object_id);
        slice->set_disk_id(file->disk_id);
        slice->set_object_offset(0);
        slice->set_length(object.length);
    }
}

void FakeRealNodeService::ReadObject(google::protobuf::RpcController* controller,
                                     const zb::rpc::ReadObjectRequest* request,
                                     zb::rpc::ReadObjectReply* response,
                                     google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    (void)controller;
    ++read_calls;
    if (response == nullptr) {
        return;
    }
    const ObjectInfo* object =
        (corpus_ != nullptr && request != nullptr) ? corpus_->FindObject(request->object_id()) : nullptr;
    if (object == nullptr) {
        response->mutable_status()->set_code(zb::rpc::STATUS_NOT_FOUND);
        response->mutable_status()->set_message("unknown object");
        return;
    }

    const auto& file = *corpus_->Find(object->inode_id);
    if (request->offset() > object->length || request->size() > object->length - request->offset()) {
        response->mutable_status()->set_code(zb::rpc::STATUS_IO_ERROR);
        response->mutable_status()->set_message("range exceeds object");
        return;
    }
    auto data = corpus_->Range(object->inode_id,
                               object->object_index * file.object_unit_size + request->offset(),
                               request->size());
    read_bytes += data.size();
    response->mutable_status()->set_code(zb::rpc::STATUS_OK);
    response->set_bytes(static_cast<uint64_t>(data.size()));
    response->set_data(std::move(data));
}

FakeMdsService::Reports FakeMdsService::Snapshot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return reports_;
}

void FakeMdsService::AllocateAvailableImageId(google::protobuf::RpcController*,
    const zb::rpc::AllocateAvailableImageIdRequest*, zb::rpc::AllocateAvailableImageIdReply* reply,
    google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    reply->set_image_id("img-" + std::to_string(++image_id_));
    reply->mutable_status()->set_code(zb::rpc::MDS_OK);
}

void FakeMdsService::AllocateAvailableDiscId(google::protobuf::RpcController*,
    const zb::rpc::AllocateAvailableDiscIdRequest*, zb::rpc::AllocateAvailableDiscIdReply* reply,
    google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    reply->set_disc_id("disc-" + std::to_string(++disc_id_));
    reply->mutable_status()->set_code(zb::rpc::MDS_OK);
}

void FakeMdsService::ReportFilesPackedToImage(google::protobuf::RpcController*,
    const zb::rpc::ReportFilesPackedToImageRequest* request, zb::rpc::SimpleArchiveReportReply* reply,
    google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    std::lock_guard<std::mutex> lock(mutex_);
    reports_.packs.push_back(*request);
    reply->set_updated_files(request->inode_ids_size());
    reply->mutable_status()->set_code(zb::rpc::MDS_OK);
}

void FakeMdsService::ReportImagesBurnedToDisc(google::protobuf::RpcController*,
    const zb::rpc::ReportImagesBurnedToDiscRequest* request, zb::rpc::SimpleArchiveReportReply* reply,
    google::protobuf::Closure* done) {
    brpc::ClosureGuard guard(done);
    std::lock_guard<std::mutex> lock(mutex_);
    if (reject_burns) {
        reports_.rejected.push_back(*request);
        reply->mutable_status()->set_code(zb::rpc::MDS_UNAVAILABLE);
        return;
    }
    reports_.burns.push_back(*request);
    uint64_t files = 0;
    for (const auto& id : request->image_ids())
        for (const auto& pack : reports_.packs)
            if (pack.image_id() == id) files += pack.inode_ids_size();
    reply->set_updated_files(files);
    reply->mutable_status()->set_code(zb::rpc::MDS_OK);
}

void FakeSchedulerService::GetClusterView(google::protobuf::RpcController* controller,
                                          const zb::rpc::GetClusterViewRequest* request,
                                          zb::rpc::GetClusterViewReply* response,
                                          google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    (void)controller;
    (void)request;
    ++get_cluster_view_calls;
    if (response == nullptr) {
        return;
    }
    response->mutable_status()->set_code(zb::rpc::SCHED_OK);
    response->set_generation(1);
    zb::rpc::NodeView* node = response->add_nodes();
    node->set_node_id(node_id);
    node->set_node_type(zb::rpc::NODE_REAL);
    node->set_address(node_address);
    node->set_health_state(zb::rpc::NODE_HEALTH_HEALTHY);
    node->set_admin_state(zb::rpc::NODE_ADMIN_ENABLED);
    node->set_weight(1);
    node->set_virtual_node_count(1);
}

void FakeSchedulerService::ReportHeartbeat(google::protobuf::RpcController* controller,
                                           const zb::rpc::HeartbeatRequest* request,
                                           zb::rpc::HeartbeatReply* response,
                                           google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    (void)controller;
    ++heartbeat_calls;
    if (request != nullptr) {
        std::lock_guard<std::mutex> lock(capture_mu_);
        last_heartbeat_ = *request;
    }
    if (response == nullptr) {
        return;
    }
    response->mutable_status()->set_code(zb::rpc::SCHED_OK);
    response->set_generation(1);
}

void FakeSchedulerService::RegisterManagedNode(google::protobuf::RpcController* controller,
                                               const zb::rpc::RegisterManagedNodeRequest* request,
                                               zb::rpc::ManagedNodeReply* response,
                                               google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    (void)controller;
    ++register_calls;
    if (request != nullptr) {
        std::lock_guard<std::mutex> lock(capture_mu_);
        last_register_ = *request;
    }
    if (response == nullptr) {
        return;
    }
    response->mutable_status()->set_code(zb::rpc::SCHED_OK);
    response->set_generation(1);
    // 回显客户端提交的 spec：让节点侧的 profile 一致性校验走“一致”分支（避免告警噪声），
    // 也便于测试从 reply 侧交叉核对注册内容。
    if (request != nullptr) {
        response->mutable_node()->mutable_spec()->CopyFrom(request->spec());
    }
}

void FakeSchedulerService::ReportOpticalLibraryStatus(
    google::protobuf::RpcController* controller,
    const zb::rpc::ReportOpticalLibraryStatusRequest* request,
    zb::rpc::ManagedNodeReply* response,
    google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    (void)controller;
    ++optical_status_calls;
    if (request != nullptr) {
        std::lock_guard<std::mutex> lock(capture_mu_);
        last_library_status_ = *request;
    }
    if (response == nullptr) {
        return;
    }
    response->mutable_status()->set_code(zb::rpc::SCHED_OK);
    response->set_generation(1);
}

void FakeSchedulerService::ReportNodeMetrics(google::protobuf::RpcController* controller,
                                             const zb::rpc::ReportNodeMetricsRequest* request,
                                             zb::rpc::ManagedNodeReply* response,
                                             google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    (void)controller;
    (void)request;
    ++node_metrics_calls;
    if (response == nullptr) {
        return;
    }
    response->mutable_status()->set_code(zb::rpc::SCHED_OK);
    response->set_generation(1);
}

zb::rpc::RegisterManagedNodeRequest FakeSchedulerService::RegisterSnapshot() const {
    std::lock_guard<std::mutex> lock(capture_mu_);
    return last_register_;
}

zb::rpc::HeartbeatRequest FakeSchedulerService::HeartbeatSnapshot() const {
    std::lock_guard<std::mutex> lock(capture_mu_);
    return last_heartbeat_;
}

zb::rpc::ReportOpticalLibraryStatusRequest FakeSchedulerService::LibraryStatusSnapshot() const {
    std::lock_guard<std::mutex> lock(capture_mu_);
    return last_library_status_;
}

LocalServer::LocalServer(google::protobuf::Service* service) {
    if (server_.AddService(service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0 ||
        server_.Start("127.0.0.1:0", nullptr) != 0)
        throw std::runtime_error("cannot start loopback brpc service");
    address_ = butil::endpoint2str(server_.listen_address()).c_str();
}

LocalServer::~LocalServer() {
    server_.Stop(0);
    server_.Join();
}

}  // namespace zb::optical_node::test
