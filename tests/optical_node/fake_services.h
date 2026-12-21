#pragma once

// 仿真上层所需的假服务：热节点、MDS 与 Scheduler。
// 使用 brpc server，监听 127.0.0.1 的临时端口。

#include "fake_real_node_data.h"

#include <brpc/server.h>
#include <mds.pb.h>
#include <real_node.pb.h>
#include <scheduler.pb.h>

#include <atomic>
#include <mutex>
#include <string>
#include <vector>

namespace zb::optical_node::test {

// 假 real_node：按测试语料的分片布局答复 ResolveFileRead / ReadObject。
// 按偏移生成数据，不在内存驻留整份语料。
class FakeRealNodeService : public zb::rpc::RealNodeService {
public:
    explicit FakeRealNodeService(const Corpus* corpus) : corpus_(corpus) {}

    void ResolveFileRead(google::protobuf::RpcController* controller,
                         const zb::rpc::ResolveFileReadRequest* request,
                         zb::rpc::ResolveFileReadReply* response,
                         google::protobuf::Closure* done) override;

    void ReadObject(google::protobuf::RpcController* controller,
                    const zb::rpc::ReadObjectRequest* request,
                    zb::rpc::ReadObjectReply* response,
                    google::protobuf::Closure* done) override;

    // 调用计数：用于断言下载链路确实按分片走完全程（非竞态可观测量）。
    std::atomic<int> resolve_calls{0};
    std::atomic<int> read_calls{0};
    std::atomic<uint64_t> read_bytes{0};

private:
    const Corpus* corpus_{nullptr};
};

// 只分配编号和记录 RPC，不实现 MDS 的存储逻辑。故障期间保留每次重试的原始请求。
class FakeMdsService : public zb::rpc::MdsService {
public:
    struct Reports {
        std::vector<zb::rpc::ReportFilesPackedToImageRequest> packs;
        std::vector<zb::rpc::ReportImagesBurnedToDiscRequest> burns;
        std::vector<zb::rpc::ReportImagesBurnedToDiscRequest> rejected;
    };
    Reports Snapshot() const;
    std::atomic<bool> reject_burns{false};

    void AllocateAvailableImageId(google::protobuf::RpcController*,
        const zb::rpc::AllocateAvailableImageIdRequest*, zb::rpc::AllocateAvailableImageIdReply*,
        google::protobuf::Closure*) override;
    void AllocateAvailableDiscId(google::protobuf::RpcController*,
        const zb::rpc::AllocateAvailableDiscIdRequest*, zb::rpc::AllocateAvailableDiscIdReply*,
        google::protobuf::Closure*) override;
    void ReportFilesPackedToImage(google::protobuf::RpcController*,
        const zb::rpc::ReportFilesPackedToImageRequest*, zb::rpc::SimpleArchiveReportReply*,
        google::protobuf::Closure*) override;
    void ReportImagesBurnedToDisc(google::protobuf::RpcController*,
        const zb::rpc::ReportImagesBurnedToDiscRequest*, zb::rpc::SimpleArchiveReportReply*,
        google::protobuf::Closure*) override;

private:
    mutable std::mutex mutex_;
    Reports reports_;
    std::atomic<uint64_t> image_id_{1000}, disc_id_{500};
};

// 假 scheduler：GetClusterView 返回单个 NODE_REAL 节点，地址指向假 real_node；
// 同时接收光盘节点的注册/心跳/光盘库状态/数据面指标上报，记录调用次数与最近一次请求，
// 供测试对上报内容做断言。
class FakeSchedulerService : public zb::rpc::SchedulerService {
public:
    std::string node_id{"real-1"};
    std::string node_address;

    std::atomic<int> get_cluster_view_calls{0};
    std::atomic<int> heartbeat_calls{0};
    std::atomic<int> register_calls{0};
    std::atomic<int> optical_status_calls{0};
    std::atomic<int> node_metrics_calls{0};

    void GetClusterView(google::protobuf::RpcController* controller,
                        const zb::rpc::GetClusterViewRequest* request,
                        zb::rpc::GetClusterViewReply* response,
                        google::protobuf::Closure* done) override;

    void ReportHeartbeat(google::protobuf::RpcController* controller,
                         const zb::rpc::HeartbeatRequest* request,
                         zb::rpc::HeartbeatReply* response,
                         google::protobuf::Closure* done) override;

    void RegisterManagedNode(google::protobuf::RpcController* controller,
                             const zb::rpc::RegisterManagedNodeRequest* request,
                             zb::rpc::ManagedNodeReply* response,
                             google::protobuf::Closure* done) override;

    void ReportOpticalLibraryStatus(google::protobuf::RpcController* controller,
                                    const zb::rpc::ReportOpticalLibraryStatusRequest* request,
                                    zb::rpc::ManagedNodeReply* response,
                                    google::protobuf::Closure* done) override;

    void ReportNodeMetrics(google::protobuf::RpcController* controller,
                           const zb::rpc::ReportNodeMetricsRequest* request,
                           zb::rpc::ManagedNodeReply* response,
                           google::protobuf::Closure* done) override;

    // 最近一次上报内容的快照（按值返回，与 RPC 线程隔离）；未收到过时返回默认构造对象。
    zb::rpc::RegisterManagedNodeRequest RegisterSnapshot() const;
    zb::rpc::HeartbeatRequest HeartbeatSnapshot() const;
    zb::rpc::ReportOpticalLibraryStatusRequest LibraryStatusSnapshot() const;

private:
    mutable std::mutex capture_mu_;
    zb::rpc::RegisterManagedNodeRequest last_register_;
    zb::rpc::HeartbeatRequest last_heartbeat_;
    zb::rpc::ReportOpticalLibraryStatusRequest last_library_status_;
};

// loopback 临时端口上的 brpc server；端口取 0 由内核分配，避免端口冲突。
class LocalServer {
public:
    explicit LocalServer(google::protobuf::Service* service);
    ~LocalServer();

    LocalServer(const LocalServer&) = delete;
    LocalServer& operator=(const LocalServer&) = delete;

    const std::string& Address() const { return address_; }

private:
    brpc::Server server_;
    std::string address_;
};

}  // namespace zb::optical_node::test
