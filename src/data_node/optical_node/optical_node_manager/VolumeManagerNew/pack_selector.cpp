#include "pack_selector.h"

#include <algorithm>
#include <numeric>
#include <unordered_set>
#include <utility>

namespace volumemanager {
namespace {

// 先关闭 best_pair，待填充率实测后再开启
constexpr bool kEnableBestPair = false;
constexpr uint64_t kUint32Max = static_cast<uint64_t>(UINT32_MAX);

struct Limits {
    uint64_t free_bytes;   // capacity - header
    uint64_t max_meta;     // UINT32_MAX - header
};

bool CanAdd(const Candidate& c, const Limits& limits, const Batch& batch) {
    return batch.bytes + c.cost <= limits.free_bytes &&
           batch.meta_bytes + c.meta <= limits.max_meta;
}

void AddItem(const Candidate& c, Batch& batch) {
    batch.ids.push_back(c.id);
    batch.bytes += c.cost;
    batch.meta_bytes += c.meta;
}

// 组内按 cost 降序贪心：放不下就跳过，继续尝试更小的条目
void FillGreedy(const std::vector<Candidate>& items,
                const std::vector<size_t>& order,
                const Limits& limits,
                std::vector<uint8_t>& picked,
                Batch& batch) {
    for (size_t idx : order) {
        if (picked[idx] != 0 || !CanAdd(items[idx], limits, batch)) {
            continue;
        }
        picked[idx] = 1;
        AddItem(items[idx], batch);
    }
}

// 双指针找“和最大且不超剩余空间”的一对；asc 为按 cost 升序的待选下标
bool FindBestPair(const std::vector<Candidate>& items,
                  const std::vector<size_t>& asc,
                  const Limits& limits,
                  const std::vector<uint8_t>& picked,
                  const Batch& batch,
                  size_t& out_a,
                  size_t& out_b) {
    std::vector<size_t> avail;
    avail.reserve(asc.size());
    for (size_t idx : asc) {
        if (picked[idx] == 0) {
            avail.push_back(idx);
        }
    }
    if (avail.size() < 2) {
        return false;
    }

    const uint64_t remaining = limits.free_bytes - batch.bytes;
    size_t l = 0;
    size_t r = avail.size() - 1;
    bool found = false;
    uint64_t best = 0;

    while (l < r) {
        const Candidate& a = items[avail[l]];
        const Candidate& b = items[avail[r]];
        const uint64_t sum = a.cost + b.cost;
        if (sum > remaining) {
            --r;
            continue;
        }
        if (batch.meta_bytes + a.meta + b.meta <= limits.max_meta && sum > best) {
            best = sum;
            out_a = avail[l];
            out_b = avail[r];
            found = true;
        }
        ++l;
    }
    return found;
}

} // namespace

Batch SelectBatch(const std::vector<Candidate>& candidates,
                  uint64_t capacity,
                  uint64_t header,
                  uint32_t patch_rounds) {
    Batch batch;
    if (candidates.empty() || capacity <= header) {
        return batch;
    }

    // 按 (first_round, seq) 排序，使结果与输入顺序无关；同 id 只保留最先出现的
    std::vector<Candidate> items = candidates;
    std::sort(items.begin(), items.end(), [](const Candidate& a, const Candidate& b) {
        if (a.first_round != b.first_round) return a.first_round < b.first_round;
        if (a.seq != b.seq) return a.seq < b.seq;
        return a.id < b.id;
    });
    std::vector<Candidate> unique;
    unique.reserve(items.size());
    std::unordered_set<uint64_t> seen;
    for (const auto& c : items) {
        if (seen.insert(c.id).second) {
            unique.push_back(c);
        }
    }
    items.swap(unique);

    // 按 first_round 分组（items 已按轮次升序）
    std::vector<std::pair<size_t, size_t>> groups;
    for (size_t i = 0; i < items.size();) {
        size_t j = i;
        while (j < items.size() && items[j].first_round == items[i].first_round) {
            ++j;
        }
        groups.emplace_back(i, j);
        i = j;
    }

    auto cost_desc = [&items](size_t a, size_t b) {
        if (items[a].cost != items[b].cost) return items[a].cost > items[b].cost;
        if (items[a].first_round != items[b].first_round) {
            return items[a].first_round < items[b].first_round;
        }
        return items[a].seq < items[b].seq;
    };

    const Limits limits{capacity - header, kUint32Max - header};
    std::vector<uint8_t> picked(items.size(), 0);

    for (const auto& group : groups) {
        std::vector<size_t> order;
        order.reserve(group.second - group.first);
        for (size_t i = group.first; i < group.second; ++i) {
            order.push_back(i);
        }
        std::sort(order.begin(), order.end(), cost_desc);

        // 组内贪心
        FillGreedy(items, order, limits, picked, batch);

        if (kEnableBestPair) {
            // 先钉住“和最大且不超剩余”的一对，再贪心；与纯贪心比大小取优
            std::vector<uint8_t> alt_picked = picked;
            Batch alt = batch;
            std::vector<size_t> asc(order.rbegin(), order.rend());
            size_t a = 0;
            size_t b = 0;
            if (FindBestPair(items, asc, limits, alt_picked, alt, a, b)) {
                alt_picked[a] = 1;
                alt_picked[b] = 1;
                AddItem(items[a], alt);
                AddItem(items[b], alt);
                FillGreedy(items, order, limits, alt_picked, alt);
                if (alt.bytes > batch.bytes) {
                    picked.swap(alt_picked);
                    batch = alt;
                }
            }
        }
    }

    // 收尾补洞：只从未选中项里挑，按 cost 降序多轮扫描
    std::vector<size_t> global_desc(items.size());
    std::iota(global_desc.begin(), global_desc.end(), 0);
    std::sort(global_desc.begin(), global_desc.end(), cost_desc);

    for (uint32_t round = 0; round < patch_rounds; ++round) {
        bool added = false;
        for (size_t idx : global_desc) {
            if (picked[idx] != 0 || !CanAdd(items[idx], limits, batch)) {
                continue;
            }
            picked[idx] = 1;
            AddItem(items[idx], batch);
            added = true;
        }
        if (!added) {
            break;
        }
    }

    return batch;
}

} // namespace volumemanager
