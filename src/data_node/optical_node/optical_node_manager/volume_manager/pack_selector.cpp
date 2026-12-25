#include "pack_selector.h"

#include <algorithm>
#include <tuple>
#include <unordered_map>
#include <utility>

namespace volumemanager {

Batch SelectUniqueBatch(std::vector<Candidate> items, uint64_t capacity, uint64_t header) {
    Batch batch;
    if (items.empty() || capacity <= header || header > UINT32_MAX) return batch;

    // 整条候选一起排序，id 仍指向调用方原始快照中的位置。
    std::sort(items.begin(), items.end(), [](const Candidate& a, const Candidate& b) {
        if (a.first_round != b.first_round) return a.first_round < b.first_round;
        if (a.cost != b.cost) return a.cost > b.cost;
        if (a.seq != b.seq) return a.seq < b.seq;
        return a.id < b.id;
    });

    // 两项余量都只会减少。放不下的条目跳过，继续尝试后续条目，无需再次扫描。
    const uint64_t payload = capacity - header;
    const uint64_t meta_limit = UINT32_MAX - header;
    for (const auto& item : items) {
        if (item.cost > payload - batch.bytes || item.meta > meta_limit - batch.meta_bytes)
            continue;
        batch.ids.push_back(item.id);
        batch.bytes += item.cost;
        batch.meta_bytes += item.meta;
    }
    return batch;
}

Batch SelectBatch(const std::vector<Candidate>& candidates,
                  uint64_t capacity,
                  uint64_t header,
                  uint32_t /*patch_rounds*/) {
    if (candidates.empty() || capacity <= header || header > UINT32_MAX) return {};

    // 通用入口先按入池轮次和序号去重，避免同一 ID 较晚的大条目抢占优先级。
    std::vector<Candidate> unique;
    unique.reserve(candidates.size());
    std::unordered_map<uint64_t, size_t> index;
    index.reserve(candidates.size());
    for (const auto& c : candidates) {
        auto [it, inserted] = index.emplace(c.id, unique.size());
        if (inserted) {
            unique.push_back(c);
        } else {
            auto& previous = unique[it->second];
            if (std::tie(c.first_round, c.seq) < std::tie(previous.first_round, previous.seq))
                previous = c;
        }
    }
    return SelectUniqueBatch(std::move(unique), capacity, header);
}

} // namespace volumemanager
