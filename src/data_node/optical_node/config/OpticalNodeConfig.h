#pragma once

#include <cstdint>
#include <string>

namespace zb::optical_node {

struct OpticalNodeConfig {
    // OPTICAL_NODE_* 节点身份与网络
    std::string node_id;
    std::string node_address;
    std::string scheduler_addr;
    bool simple_archive_mds_enabled{false}; // OPTICAL_ARCHIVE_SIMPLE_MDS_ENABLED
    // 归档回调与交接确认共用的权威 MDS 地址。
    std::string mds_address{"127.0.0.1:9000"};
    std::string group_id;
    std::string node_role;

    // OPTICAL_REPLICATION_* 副本复制
    std::string peer_node_id;
    std::string peer_address;
    bool replication_enabled{false};
    uint32_t replication_timeout_ms{2000};

    // OPTICAL_NODE_* 心跳上报
    uint32_t node_weight{1};
    uint32_t virtual_node_count{1};
    uint32_t heartbeat_interval_ms{2000};

    // 单个读句柄从打开或最后一次区间读结束开始计算空闲时间。
    uint32_t read_session_idle_timeout_seconds{1800};

    // OPTICAL_ARCHIVE_ROOT 归档引擎数据根目录（Run 的 root_dir）
    std::string archive_root{"/tmp/zb_optical"};

    // OPTICAL_VOLUME_* 卷镜像管理器。临时盘预算为单卷容量乘以 pack_factor。
    uint64_t volume_size_bytes{10ull * 1024 * 1024 * 1024};
    uint64_t pack_factor{3};
    uint64_t max_raw_cache_bytes{256ULL << 20};  // 写缓存常开，0 使用默认上限
    uint64_t slice_bytes{64ULL << 20};
    uint64_t slice_threshold_bytes{256ULL << 20};  // 文件超过该大小时分片
    uint32_t write_worker_thread_count{16};  // 0 按硬件并发数选择
    uint32_t read_worker_thread_count{16};
    uint32_t read_slice_window{4};  // 单文件并行解码帧数
    uint64_t read_processing_bytes{0};  // 0 按读池大小确定解码缓冲预算
    uint64_t read_index_cache_bytes{256ULL << 20};  // 0 关闭索引缓存

    // OPTICAL_SPACE_CAPACITY_IN_IMAGES 为 image_dir 可容纳的镜像数上限（硬上限，READ + WRITE 共用；默认盘 1TiB / 卷 10GiB
    // 下单盘约 113 个镜像，故取值需远大于单盘镜像数）。
    uint64_t capacity_in_images{1000};
    // 可用 ID 池的容量上限（OPTICAL_ARCHIVE_AVAILABLE_ID_COUNT）：volume_id（MDS image_id）与
    // disk_id（MDS disc_id）两个池共用同一容量，取用时按需向各自计数器补齐。
    uint8_t available_id_count{5};

    // OPTICAL_DISC_* 单张光盘容量上限（字节）与单张光盘标准镜像数。
    // 标准镜像数为基线口径，实际单张光盘按容量可能容纳更多镜像。
    uint64_t disc_capacity_bytes{1099511627776ULL};
    uint32_t standard_images_per_disc{100};
    // OPTICAL_LIBRARY_TOTAL_DISC_COUNT 库内光盘数量（对应 Scheduler 的 local_disc_count）：库位按此数量装载盘片，
    // 其状态（空白/在刻/已刻）随刻录变化，但盘片数量保持不变。当前模型不支持 0，显式报错。
    uint64_t total_disc_count{1000};
    // OPTICAL_LIBRARY_SLOT_COUNT 光盘库槽位数（对应 Scheduler 的 total_slots）。须 >= 光盘数量；
    // 0 或非法值按 100000 生效，小于光盘数量时抬升到光盘数量。
    uint64_t slot_count{100000};
    // OPTICAL_DISC_BLOCK_SIZE_BYTES 光盘数据块大小（字节）：超级块、元数据区与每个 vimg 均按此对齐。
    uint64_t disc_block_size_bytes{2048};

    // 最大写镜像数：image_dir 中允许同时存在的写（WRITE）镜像数上限，用于下载侧背压
    // ——超过该值即暂停下载原始文件，等 Zip 压缩 / 刻录释放把写镜像数降下来。
    // 配置约束：单盘镜像数 < OPTICAL_ARCHIVE_MAX_WRITE_IMAGES < OPTICAL_SPACE_CAPACITY_IN_IMAGES。
    //   下限侧：必须大于单盘镜像数，否则永远攒不满一张盘（永不封印 → 永不释放 → 活锁）；
    //   上限侧：必须小于 image_dir 硬上限，否则背压来不及生效、先撞上 VOLUME_FULL_NO_READABLE。
    // 下限为 1（配置为 0 或负数时按 1 生效）。
    uint32_t max_write_images{128};

    // OPTICAL_LIBRARY_* 光盘库硬件和模拟参数，逐项传给 cd_manager。
    // 光驱数与机械臂数。
    uint32_t drive_count{20};
    uint32_t arm_count{4};
    // 刻录 / 读盘参数。
    uint64_t burn_image_size_bytes{10ull * 1024 * 1024 * 1024};
    double burn_bandwidth_mbps{20.0};
    double burn_fixed_seconds{1.0};
    double read_bandwidth_mbps{100.0};
    double read_fixed_seconds{0.5};
    // 光驱 / 机械臂动作耗时（秒）。
    double drive_load_seconds{12.0};
    double drive_eject_seconds{3.0};
    double grasp_seconds{2.0};
    // 机械臂移动速度（米/秒）。
    double arm_speed_x{2.0};
    double arm_speed_y{1.0};
    double arm_speed_z{1.0};
    // 货架几何（行/列/深度）与单个盘位尺寸（米）。
    double rack_rows{50.0};
    double rack_cols{200.0};
    double rack_depth{10.0};
    double slot_width{0.015};
    double slot_height{0.15};
    double slot_depth{0.3};

    // OPTICAL_PROFILE_* 注册 ManagedNodeSpec 时上报的静态属性。
    uint64_t external_network_bandwidth_bytes_per_sec{10000000000ull};
    uint64_t fixed_access_latency_us{500};
    uint64_t optical_load_latency_us{60000000ull};
    uint64_t optical_seek_latency_us{500000};
    // hdd-cache 设备组（image_dir 缓存）读/写带宽。
    uint64_t cache_read_bytes_per_sec{200000000ull};
    uint64_t cache_write_bytes_per_sec{200000000ull};
    // 光驱设备组读/写带宽。
    uint64_t drive_read_bytes_per_sec{100000000ull};
    uint64_t drive_write_bytes_per_sec{20000000ull};
    // 功率（毫瓦）：峰/中/待机/关。
    uint64_t power_peak_milliwatts{400000};
    uint64_t power_medium_milliwatts{200000};
    uint64_t power_standby_milliwatts{50000};
    uint64_t power_off_milliwatts{0};
    // 可靠性：寿命均值 / 标准差 / 最小值（毫秒）。
    uint64_t reliability_mean_lifetime_ms{315360000000ull};
    uint64_t reliability_lifetime_stddev_ms{63072000000ull};
    uint64_t reliability_minimum_lifetime_ms{31536000000ull};
    // 技术代际与实例代际。
    uint32_t technology_generation{1};
    uint64_t instance_generation{1};

    static OpticalNodeConfig LoadFromFile(const std::string& path, std::string* error);
};

} // namespace zb::optical_node
