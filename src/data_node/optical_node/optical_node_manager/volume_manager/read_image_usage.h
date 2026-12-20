#pragma once

#include <cstdint>
#include <unordered_set>

namespace volumemanager {

// 索引数组和跨卷表的字节数，包含构建中的预留。镜像登记信息与读任务另计。
struct ReadIndexCacheStats {
    uint64_t limit_bytes = 0;
    uint64_t reserved_bytes = 0;
    uint64_t peak_bytes = 0;
    uint64_t cached_images = 0;
    uint64_t evictions = 0;
    uint64_t rebuilds = 0;
    uint64_t bypasses = 0; // 单卷过大或可用额度不足，改用顺序查找的次数
};

// 同一时刻的卷使用快照。前两类禁止逐出，required 仅影响候选优先级。
struct ReadImageUsageSnapshot {
    std::unordered_set<uint64_t> busy;
    std::unordered_set<uint64_t> first_read_protected;
    std::unordered_set<uint64_t> required;
};

} // namespace volumemanager
