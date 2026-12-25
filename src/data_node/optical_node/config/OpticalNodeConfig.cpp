#include "OpticalNodeConfig.h"

#include <algorithm>
#include <charconv>
#include <cctype>
#include <cmath>
#include <fstream>
#include <limits>
#include <stdexcept>

namespace zb::optical_node {

namespace {

std::string Trim(std::string value) {
    value.erase(value.begin(), std::find_if(value.begin(), value.end(), [](unsigned char ch) {
        return !std::isspace(ch);
    }));
    value.erase(std::find_if(value.rbegin(), value.rend(), [](unsigned char ch) {
        return !std::isspace(ch);
    }).base(), value.end());
    return value;
}

bool ParseUint32(const std::string& text, uint32_t* out) {
    if (!out || text.empty()) {
        return false;
    }
    try {
        *out = static_cast<uint32_t>(std::stoul(text));
        return true;
    } catch (const std::exception&) {
        return false;
    }
}

bool ParseBool(const std::string& value, bool* out) {
    if (!out) {
        return false;
    }
    std::string lowered = value;
    std::transform(lowered.begin(), lowered.end(), lowered.begin(), [](unsigned char ch) {
        return static_cast<char>(std::tolower(ch));
    });
    if (lowered == "1" || lowered == "true" || lowered == "yes" || lowered == "on") {
        *out = true;
        return true;
    }
    if (lowered == "0" || lowered == "false" || lowered == "no" || lowered == "off") {
        *out = false;
        return true;
    }
    return false;
}

bool ParseUint64(const std::string& text, uint64_t* out) {
    if (!out || text.empty()) {
        return false;
    }
    try {
        *out = static_cast<uint64_t>(std::stoull(text));
        return true;
    } catch (const std::exception&) {
        return false;
    }
}

bool ParseDouble(const std::string& text, double* out) {
    if (!out || text.empty()) {
        return false;
    }
    try {
        *out = std::stod(text);
        return true;
    } catch (const std::exception&) {
        return false;
    }
}

} // namespace

OpticalNodeConfig OpticalNodeConfig::LoadFromFile(const std::string& path, std::string* error) {
    OpticalNodeConfig cfg;
    std::ifstream input(path);
    if (!input) {
        if (error) {
            *error = "Failed to open config file: " + path;
        }
        return cfg;
    }

    std::string line;
    bool drive_read_configured = false;
    bool drive_write_configured = false;
    size_t line_no = 0;
    while (std::getline(input, line)) {
        ++line_no;
        std::string trimmed = Trim(line);
        if (trimmed.empty() || trimmed[0] == '#') {
            continue;
        }

        size_t eq = trimmed.find('=');
        if (eq == std::string::npos) {
            if (error) {
                *error = "Invalid config line " + std::to_string(line_no) + ": " + line;
            }
            return {};
        }

        std::string key = Trim(trimmed.substr(0, eq));
        std::string value = Trim(trimmed.substr(eq + 1));
        // 配置模板只写带作用域的名称。兼容已部署的旧文件，按键精确匹配。
        auto matches = [&key](const char* name, const char* legacy) {
            return key == name || key == legacy;
        };
        auto invalid = [&]() -> OpticalNodeConfig {
            if (error) *error = "Invalid " + key + " at line " + std::to_string(line_no);
            return {};
        };
        // 配额和线程数只接受完整的无符号十进制整数，避免负数回绕或截断。
        auto parse_volume_setting = [&](auto& field) {
            const char* end = value.data() + value.size();
            const auto parsed = std::from_chars(value.data(), end, field);
            return parsed.ec == std::errc{} && parsed.ptr == end;
        };
        if (matches("OPTICAL_NODE_ID", "NODE_ID")) {
            cfg.node_id = value;
        } else if (matches("OPTICAL_NODE_ADDRESS", "NODE_ADDRESS")) {
            cfg.node_address = value;
        } else if (matches("OPTICAL_NODE_GROUP_ID", "GROUP_ID")) {
            cfg.group_id = value;
        } else if (matches("OPTICAL_NODE_ROLE", "NODE_ROLE")) {
            cfg.node_role = value;
        } else if (matches("OPTICAL_NODE_WEIGHT", "NODE_WEIGHT")) {
            if (!ParseUint32(value, &cfg.node_weight)) return invalid();
        } else if (matches("OPTICAL_NODE_VIRTUAL_COUNT", "VIRTUAL_NODE_COUNT")) {
            if (!ParseUint32(value, &cfg.virtual_node_count)) return invalid();
        } else if (matches("OPTICAL_NODE_HEARTBEAT_INTERVAL_MS", "HEARTBEAT_INTERVAL_MS")) {
            if (!ParseUint32(value, &cfg.heartbeat_interval_ms)) return invalid();
        } else if (key == "OPTICAL_READ_SESSION_IDLE_TIMEOUT_SECONDS") {
            if (!parse_volume_setting(cfg.read_session_idle_timeout_seconds) ||
                !cfg.read_session_idle_timeout_seconds) return invalid();
        } else if (matches("OPTICAL_NODE_SCHEDULER_ADDRESS", "SCHEDULER_ADDR")) {
            cfg.scheduler_addr = value;
        } else if (matches("OPTICAL_NODE_MDS_ADDRESS", "MDS_ADDRESS")) {
            cfg.mds_address = value;
        } else if (matches("OPTICAL_REPLICATION_ENABLED", "REPLICATION_ENABLED")) {
            if (!ParseBool(value, &cfg.replication_enabled)) return invalid();
        } else if (matches("OPTICAL_REPLICATION_TIMEOUT_MS", "REPLICATION_TIMEOUT_MS")) {
            if (!ParseUint32(value, &cfg.replication_timeout_ms)) return invalid();
        } else if (matches("OPTICAL_REPLICATION_PEER_NODE_ID", "PEER_NODE_ID")) {
            cfg.peer_node_id = value;
        } else if (matches("OPTICAL_REPLICATION_PEER_ADDRESS", "PEER_ADDRESS")) {
            cfg.peer_address = value;
        } else if (matches("OPTICAL_ARCHIVE_ROOT", "ARCHIVE_ROOT")) {
            cfg.archive_root = value;
        } else if (matches("OPTICAL_ARCHIVE_SIMPLE_MDS_ENABLED", "SIMPLE_ARCHIVE_MDS_ENABLED")) {
            if (value != "true" && value != "false") {
                if (error) *error = key + " must be true or false";
                return {};
            }
            cfg.simple_archive_mds_enabled = value == "true";
        } else if (matches("OPTICAL_ARCHIVE_AVAILABLE_ID_COUNT", "AVAILABLE_ID_COUNT")) {
            uint32_t count = 0;
            if (!ParseUint32(value, &count) || count > 255) return invalid();
            cfg.available_id_count = static_cast<uint8_t>(count);
        } else if (matches("OPTICAL_ARCHIVE_MAX_WRITE_IMAGES", "MAX_WRITE_IMAGES")) {
            if (!ParseUint32(value, &cfg.max_write_images)) return invalid();
        } else if (matches("OPTICAL_VOLUME_SIZE_BYTES", "VOLUME_SIZE_BYTES")) {
            if (!parse_volume_setting(cfg.volume_size_bytes)) return invalid();
        } else if (matches("OPTICAL_VOLUME_PACK_FACTOR", "PACK_FACTOR")) {
            if (!parse_volume_setting(cfg.pack_factor)) return invalid();
        } else if (matches("OPTICAL_VOLUME_MAX_RAW_CACHE_BYTES", "MAX_RAW_CACHE_BYTES")) {
            if (!parse_volume_setting(cfg.max_raw_cache_bytes)) return invalid();
        } else if (matches("OPTICAL_VOLUME_SLICE_BYTES", "SLICE_BYTES")) {
            if (!parse_volume_setting(cfg.slice_bytes)) return invalid();
            if (cfg.slice_bytes == 0) {
                if (error) *error = key + " must be positive at line " + std::to_string(line_no);
                return {};
            }
        } else if (matches("OPTICAL_VOLUME_SLICE_THRESHOLD_BYTES", "SLICE_THRESHOLD_BYTES")) {
            if (!parse_volume_setting(cfg.slice_threshold_bytes)) return invalid();
        } else if (key == "OPTICAL_VOLUME_WRITE_WORKER_THREAD_COUNT") {
            if (!parse_volume_setting(cfg.write_worker_thread_count)) return invalid();
        } else if (key == "OPTICAL_VOLUME_READ_WORKER_THREAD_COUNT") {
            if (!parse_volume_setting(cfg.read_worker_thread_count)) return invalid();
        } else if (key == "OPTICAL_VOLUME_READ_SLICE_WINDOW") {
            if (!parse_volume_setting(cfg.read_slice_window)) return invalid();
        } else if (key == "OPTICAL_VOLUME_READ_PROCESSING_BYTES") {
            if (!parse_volume_setting(cfg.read_processing_bytes)) return invalid();
        } else if (key == "OPTICAL_VOLUME_READ_INDEX_CACHE_BYTES") {
            if (!parse_volume_setting(cfg.read_index_cache_bytes)) return invalid();
        } else if (matches("OPTICAL_SPACE_CAPACITY_IN_IMAGES", "CAPACITY_IN_IMAGES")) {
            if (!ParseUint64(value, &cfg.capacity_in_images)) return invalid();
        } else if (matches("OPTICAL_DISC_CAPACITY_BYTES", "DISC_CAPACITY_BYTES")) {
            if (!ParseUint64(value, &cfg.disc_capacity_bytes)) return invalid();
        } else if (matches("OPTICAL_DISC_STANDARD_IMAGE_COUNT", "STANDARD_IMAGES_PER_DISC")) {
            if (!ParseUint32(value, &cfg.standard_images_per_disc)) return invalid();
        } else if (matches("OPTICAL_DISC_BLOCK_SIZE_BYTES", "DISC_BLOCK_SIZE_BYTES")) {
            if (!ParseUint64(value, &cfg.disc_block_size_bytes)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_TOTAL_DISC_COUNT", "TOTAL_DISC_COUNT")) {
            if (!ParseUint64(value, &cfg.total_disc_count)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_SLOT_COUNT", "SLOT_COUNT")) {
            if (!ParseUint64(value, &cfg.slot_count)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_DRIVE_COUNT", "DRIVE_COUNT")) {
            if (!ParseUint32(value, &cfg.drive_count)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_ARM_COUNT", "ARM_COUNT")) {
            if (!ParseUint32(value, &cfg.arm_count)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_BURN_IMAGE_SIZE_BYTES", "BURN_IMAGE_SIZE_BYTES")) {
            if (!ParseUint64(value, &cfg.burn_image_size_bytes)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_BURN_BANDWIDTH_MBPS", "BURN_BANDWIDTH_MBPS")) {
            if (!ParseDouble(value, &cfg.burn_bandwidth_mbps)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_BURN_FIXED_SECONDS", "BURN_FIXED_SECONDS")) {
            if (!ParseDouble(value, &cfg.burn_fixed_seconds)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_READ_BANDWIDTH_MBPS", "READ_BANDWIDTH_MBPS")) {
            if (!ParseDouble(value, &cfg.read_bandwidth_mbps)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_READ_FIXED_SECONDS", "READ_FIXED_SECONDS")) {
            if (!ParseDouble(value, &cfg.read_fixed_seconds)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_DRIVE_LOAD_SECONDS", "DRIVE_LOAD_SECONDS")) {
            if (!ParseDouble(value, &cfg.drive_load_seconds)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_DRIVE_EJECT_SECONDS", "DRIVE_EJECT_SECONDS")) {
            if (!ParseDouble(value, &cfg.drive_eject_seconds)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_GRASP_SECONDS", "GRASP_SECONDS")) {
            if (!ParseDouble(value, &cfg.grasp_seconds)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_ARM_SPEED_X", "ARM_SPEED_X")) {
            if (!ParseDouble(value, &cfg.arm_speed_x)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_ARM_SPEED_Y", "ARM_SPEED_Y")) {
            if (!ParseDouble(value, &cfg.arm_speed_y)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_ARM_SPEED_Z", "ARM_SPEED_Z")) {
            if (!ParseDouble(value, &cfg.arm_speed_z)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_RACK_ROWS", "RACK_ROWS")) {
            if (!ParseDouble(value, &cfg.rack_rows)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_RACK_COLS", "RACK_COLS")) {
            if (!ParseDouble(value, &cfg.rack_cols)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_RACK_DEPTH", "RACK_DEPTH")) {
            if (!ParseDouble(value, &cfg.rack_depth)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_SLOT_WIDTH", "SLOT_WIDTH")) {
            if (!ParseDouble(value, &cfg.slot_width)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_SLOT_HEIGHT", "SLOT_HEIGHT")) {
            if (!ParseDouble(value, &cfg.slot_height)) return invalid();
        } else if (matches("OPTICAL_LIBRARY_SLOT_DEPTH", "SLOT_DEPTH")) {
            if (!ParseDouble(value, &cfg.slot_depth)) return invalid();
        } else if (matches("OPTICAL_PROFILE_EXTERNAL_NETWORK_BANDWIDTH_BYTES_PER_SEC",
                           "EXTERNAL_NETWORK_BANDWIDTH_BYTES_PER_SEC")) {
            if (!ParseUint64(value, &cfg.external_network_bandwidth_bytes_per_sec)) return invalid();
        } else if (matches("OPTICAL_PROFILE_FIXED_ACCESS_LATENCY_US", "FIXED_ACCESS_LATENCY_US")) {
            if (!ParseUint64(value, &cfg.fixed_access_latency_us)) return invalid();
        } else if (matches("OPTICAL_PROFILE_LOAD_LATENCY_US", "OPTICAL_LOAD_LATENCY_US")) {
            if (!ParseUint64(value, &cfg.optical_load_latency_us)) return invalid();
        } else if (matches("OPTICAL_PROFILE_SEEK_LATENCY_US", "OPTICAL_SEEK_LATENCY_US")) {
            if (!ParseUint64(value, &cfg.optical_seek_latency_us)) return invalid();
        } else if (matches("OPTICAL_PROFILE_CACHE_READ_BYTES_PER_SEC", "CACHE_READ_BYTES_PER_SEC")) {
            if (!ParseUint64(value, &cfg.cache_read_bytes_per_sec)) return invalid();
        } else if (matches("OPTICAL_PROFILE_CACHE_WRITE_BYTES_PER_SEC", "CACHE_WRITE_BYTES_PER_SEC")) {
            if (!ParseUint64(value, &cfg.cache_write_bytes_per_sec)) return invalid();
        } else if (matches("OPTICAL_PROFILE_DRIVE_READ_BYTES_PER_SEC", "DRIVE_READ_BYTES_PER_SEC")) {
            drive_read_configured = true;
            if (!ParseUint64(value, &cfg.drive_read_bytes_per_sec)) return invalid();
        } else if (matches("OPTICAL_PROFILE_DRIVE_WRITE_BYTES_PER_SEC", "DRIVE_WRITE_BYTES_PER_SEC")) {
            drive_write_configured = true;
            if (!ParseUint64(value, &cfg.drive_write_bytes_per_sec)) return invalid();
        } else if (matches("OPTICAL_PROFILE_POWER_PEAK_MILLIWATTS", "POWER_PEAK_MILLIWATTS")) {
            if (!ParseUint64(value, &cfg.power_peak_milliwatts)) return invalid();
        } else if (matches("OPTICAL_PROFILE_POWER_MEDIUM_MILLIWATTS", "POWER_MEDIUM_MILLIWATTS")) {
            if (!ParseUint64(value, &cfg.power_medium_milliwatts)) return invalid();
        } else if (matches("OPTICAL_PROFILE_POWER_STANDBY_MILLIWATTS", "POWER_STANDBY_MILLIWATTS")) {
            if (!ParseUint64(value, &cfg.power_standby_milliwatts)) return invalid();
        } else if (matches("OPTICAL_PROFILE_POWER_OFF_MILLIWATTS", "POWER_OFF_MILLIWATTS")) {
            if (!ParseUint64(value, &cfg.power_off_milliwatts)) return invalid();
        } else if (matches("OPTICAL_PROFILE_RELIABILITY_MEAN_LIFETIME_MS", "RELIABILITY_MEAN_LIFETIME_MS")) {
            if (!ParseUint64(value, &cfg.reliability_mean_lifetime_ms)) return invalid();
        } else if (matches("OPTICAL_PROFILE_RELIABILITY_LIFETIME_STDDEV_MS", "RELIABILITY_LIFETIME_STDDEV_MS")) {
            if (!ParseUint64(value, &cfg.reliability_lifetime_stddev_ms)) return invalid();
        } else if (matches("OPTICAL_PROFILE_RELIABILITY_MINIMUM_LIFETIME_MS", "RELIABILITY_MINIMUM_LIFETIME_MS")) {
            if (!ParseUint64(value, &cfg.reliability_minimum_lifetime_ms)) return invalid();
        } else if (matches("OPTICAL_PROFILE_TECHNOLOGY_GENERATION", "TECHNOLOGY_GENERATION")) {
            if (!ParseUint32(value, &cfg.technology_generation)) return invalid();
        } else if (matches("OPTICAL_PROFILE_INSTANCE_GENERATION", "INSTANCE_GENERATION")) {
            if (!ParseUint64(value, &cfg.instance_generation)) return invalid();
        }
    }

    if (cfg.node_weight == 0) {
        cfg.node_weight = 1;
    }
    if (cfg.node_role.empty()) {
        cfg.node_role = "PRIMARY";
    }
    if (cfg.virtual_node_count == 0) {
        cfg.virtual_node_count = 1;
    }
    if (cfg.heartbeat_interval_ms == 0) {
        cfg.heartbeat_interval_ms = 2000;
    }
    if (cfg.archive_root.empty()) {
        cfg.archive_root = "/tmp/zb_optical";
    }
    if (cfg.volume_size_bytes == 0) {
        cfg.volume_size_bytes = 10ull * 1024 * 1024 * 1024;
    }
    if (cfg.pack_factor == 0) {
        cfg.pack_factor = 3;
    }
    if (cfg.max_raw_cache_bytes == 0) {
        cfg.max_raw_cache_bytes = OpticalNodeConfig{}.max_raw_cache_bytes;
    }
    if (cfg.capacity_in_images == 0) {
        cfg.capacity_in_images = 1000;
    }
    if (cfg.available_id_count == 0) {
        cfg.available_id_count = 5;
    }
    if (cfg.disc_capacity_bytes == 0) {
        cfg.disc_capacity_bytes = 1099511627776ULL;
    }
    if (cfg.standard_images_per_disc == 0) {
        cfg.standard_images_per_disc = 100;
    }
    if (cfg.total_disc_count == 0) {
        // 现有 cd_manager_sim 不支持零盘，不能把请求的零盘伪报成 1000 片。
        // 这里只校验上报配置，不修改内部装盘/迁出算法。
        if (error) {
            *error = "OPTICAL_LIBRARY_TOTAL_DISC_COUNT=0 is unsupported by cd_manager_sim; "
                     "cannot claim an observed empty physical library";
        }
        return {};
    }
    // 槽位数须 >= 光盘数量，否则 local_disc_count > total_slots 会被服务端校验拒绝。
    if (cfg.slot_count == 0) {
        cfg.slot_count = 100000;
    }
    if (cfg.slot_count < cfg.total_disc_count) {
        cfg.slot_count = cfg.total_disc_count;
    }
    if (cfg.disc_block_size_bytes == 0) {
        cfg.disc_block_size_bytes = 2048;
    }
    // 背压阈值下限为 1：为 0 会让下载侧永久暂停，无法自恢复。
    if (cfg.max_write_images < 1) {
        cfg.max_write_images = 1;
    }
    // 光盘库硬件 / 模拟参数兜底：零或非法值回落到安全默认，避免除零 / 负区间 / 非法设备组。
    if (cfg.drive_count == 0) {
        cfg.drive_count = 20;
    }
    if (cfg.arm_count == 0) {
        cfg.arm_count = 4;
    }
    if (cfg.burn_image_size_bytes == 0) {
        cfg.burn_image_size_bytes = 10ull * 1024 * 1024 * 1024;
    }
    if (cfg.burn_bandwidth_mbps <= 0.0) {
        cfg.burn_bandwidth_mbps = 20.0;
    }
    if (cfg.read_bandwidth_mbps <= 0.0) {
        cfg.read_bandwidth_mbps = 100.0;
    }
    if (cfg.arm_speed_x <= 0.0) {
        cfg.arm_speed_x = 2.0;
    }
    if (cfg.arm_speed_y <= 0.0) {
        cfg.arm_speed_y = 1.0;
    }
    if (cfg.arm_speed_z <= 0.0) {
        cfg.arm_speed_z = 1.0;
    }
    if (cfg.rack_rows < 1.0) {
        cfg.rack_rows = 1.0;
    }
    if (cfg.rack_cols < 1.0) {
        cfg.rack_cols = 1.0;
    }
    if (cfg.rack_depth < 1.0) {
        cfg.rack_depth = 1.0;
    }
    if (cfg.external_network_bandwidth_bytes_per_sec == 0) {
        cfg.external_network_bandwidth_bytes_per_sec = 10000000000ull;
    }
    // 功率档位必须满足 peak >= medium >= standby >= off；违反时整体回落到默认模板，
    // 避免注册被服务端校验持续拒绝。
    if (!(cfg.power_peak_milliwatts >= cfg.power_medium_milliwatts &&
          cfg.power_medium_milliwatts >= cfg.power_standby_milliwatts &&
          cfg.power_standby_milliwatts >= cfg.power_off_milliwatts)) {
        cfg.power_peak_milliwatts = 400000;
        cfg.power_medium_milliwatts = 200000;
        cfg.power_standby_milliwatts = 50000;
        cfg.power_off_milliwatts = 0;
    }
    if (cfg.technology_generation == 0) {
        cfg.technology_generation = 1;
    }
    if (cfg.instance_generation == 0) {
        cfg.instance_generation = 1;
    }
    // 寿命均值 / 最小值必须大于 0，否则注册会被服务端 profile 校验拒绝。
    if (cfg.reliability_mean_lifetime_ms == 0) {
        cfg.reliability_mean_lifetime_ms = 315360000000ull;
    }
    if (cfg.reliability_minimum_lifetime_ms == 0) {
        cfg.reliability_minimum_lifetime_ms = 31536000000ull;
    }
    // 设备组带宽必须大于 0（hdd-cache 组要求读写至少一项 >0；光驱组要求读写都 >0），
    // 否则注册会被服务端 profile 校验拒绝 → registrar 判定为明确拒绝 → 退化为默认模板。
    if (cfg.cache_read_bytes_per_sec == 0) {
        cfg.cache_read_bytes_per_sec = 200000000ull;
    }
    if (cfg.cache_write_bytes_per_sec == 0) {
        cfg.cache_write_bytes_per_sec = 200000000ull;
    }
    // 未显式设置上报额定带宽时，从现有模拟参数派生；显式额定上限保持原值。
    const auto rate = [&](double mbps, uint64_t* bytes) {
        const long double value = static_cast<long double>(mbps) * 1000000.0L;
        if (!std::isfinite(mbps) || value < 1 ||
            value > std::numeric_limits<uint64_t>::max()) return false;
        *bytes = static_cast<uint64_t>(value);
        return true;
    };
    if ((!drive_read_configured || cfg.drive_read_bytes_per_sec == 0) &&
        !rate(cfg.read_bandwidth_mbps, &cfg.drive_read_bytes_per_sec)) {
        if (error) *error = "OPTICAL_LIBRARY_READ_BANDWIDTH_MBPS cannot be represented in reported bytes/sec";
        return {};
    }
    if ((!drive_write_configured || cfg.drive_write_bytes_per_sec == 0) &&
        !rate(cfg.burn_bandwidth_mbps, &cfg.drive_write_bytes_per_sec)) {
        if (error) *error = "OPTICAL_LIBRARY_BURN_BANDWIDTH_MBPS cannot be represented in reported bytes/sec";
        return {};
    }
    return cfg;
}

} // namespace zb::optical_node
