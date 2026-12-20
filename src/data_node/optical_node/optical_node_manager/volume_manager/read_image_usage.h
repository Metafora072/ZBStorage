#pragma once

#include <cstdint>
#include <unordered_set>

namespace volumemanager {

// 两个集合取自同一时刻。required 仅影响逐出优先级，busy 必须跳过。
struct ReadImageUsageSnapshot {
    std::unordered_set<uint64_t> required;
    std::unordered_set<uint64_t> busy;
};

} // namespace volumemanager
