// 独立的 C++17 选批对照程序。只依赖标准库，模拟一次选卷，不创建镜像。
// c++ -std=c++17 -O2 pack_selector_compare.cpp -o compare
// ./compare                 正确性检查和计时，标准输出为 CSV
// ./compare --check         检查正确性并演示快照前提失效时的差异
// ./compare --one current mixed 500000    单独执行一次，供外部测量进程峰值内存
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <numeric>
#include <random>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace {
using Clock = std::chrono::steady_clock;
constexpr uint64_t KiB = 1024, MiB = 1024 * KiB, GiB = 1024 * MiB;
constexpr uint64_t header = 64, baseMeta = 67, capacity = 10 * GiB;
constexpr uint64_t metaLimit = UINT32_MAX - header;
constexpr uint64_t seed = 20261215;

struct Candidate {
    uint64_t id, cost, meta;  // cost 已包含 meta
    uint32_t round;
    uint64_t seq;
};
using Items = std::vector<Candidate>;
struct Batch {
    std::vector<uint64_t> ids;
    uint64_t bytes = 0, meta = 0;
    size_t patched = 0;

    void add(const Candidate& c) {
        ids.push_back(c.id);
        bytes += c.cost;
        meta += c.meta;
    }
};

bool earlier(const Candidate& a, const Candidate& b) {
    if (a.round != b.round) return a.round < b.round;
    if (a.seq != b.seq) return a.seq < b.seq;
    return a.id < b.id;
}

// A. 独立复现本次对照时的有效路径。best_pair 关闭，补洞最多两轮。
Batch current(const Items& input, uint64_t cap) {
    Batch out;
    if (input.empty() || cap <= header) return out;
    Items items = input;
    std::sort(items.begin(), items.end(), earlier);
    Items unique;
    unique.reserve(items.size());
    std::unordered_set<uint64_t> seen;
    for (const auto& c : items)
        if (seen.insert(c.id).second) unique.push_back(c);
    items.swap(unique);

    std::vector<std::pair<size_t, size_t>> groups;
    for (size_t start = 0; start < items.size();) {
        size_t end = start + 1;
        while (end < items.size() && items[end].round == items[start].round) ++end;
        groups.emplace_back(start, end);
        start = end;
    }
    std::vector<uint8_t> picked(items.size());
    auto larger = [&](size_t i, size_t j) {
        const auto& a = items[i];
        const auto& b = items[j];
        if (a.cost != b.cost) return a.cost > b.cost;
        if (a.round != b.round) return a.round < b.round;
        return a.seq < b.seq;
    };
    auto scan = [&](const std::vector<size_t>& order) {
        for (size_t i : order) {
            const auto& c = items[i];
            if (picked[i] || out.bytes + c.cost > cap - header || out.meta + c.meta > metaLimit)
                continue;
            picked[i] = 1;
            out.add(c);
        }
    };
    for (const auto& group : groups) {
        std::vector<size_t> order(group.second - group.first);
        std::iota(order.begin(), order.end(), group.first);
        std::sort(order.begin(), order.end(), larger);
        scan(order);
    }
    std::vector<size_t> all(items.size());
    std::iota(all.begin(), all.end(), size_t{0});
    std::sort(all.begin(), all.end(), larger);
    for (int pass = 0; pass < 2; ++pass) {
        const size_t before = out.ids.size();
        scan(all);
        if (out.ids.size() == before) break;
        out.patched += out.ids.size() - before;
    }
    return out;
}

// B. 池快照的 ID 和入池序号各自唯一。通用输入须先按原语义保留最早的记录。
Batch simplified(const Items& input, uint64_t cap, bool deduplicate) {
    Batch out;
    if (input.empty() || cap <= header) return out;
    Items items;
    if (deduplicate) {
        std::unordered_map<uint64_t, size_t> index;
        index.reserve(input.size());
        items.reserve(input.size());
        for (const auto& c : input) {
            auto [it, inserted] = index.emplace(c.id, items.size());
            if (inserted) items.push_back(c);
            else if (earlier(c, items[it->second])) items[it->second] = c;
        }
    } else {
        items = input;
    }
    std::sort(items.begin(), items.end(), [](const Candidate& a, const Candidate& b) {
        if (a.round != b.round) return a.round < b.round;
        if (a.cost != b.cost) return a.cost > b.cost;
        return a.seq < b.seq;
    });
    // 两项剩余额度单调不增。跳过放不下的候选，但必须继续尝试后面的条目。
    for (const auto& c : items)
        if (c.cost <= cap - header - out.bytes && c.meta <= metaLimit - out.meta) out.add(c);
    return out;
}

void require(bool ok, const std::string& message) {
    if (!ok) throw std::runtime_error(message);
}

void compare(const Batch& expected, const Batch& actual, const std::string& label) {
    if (expected.ids != actual.ids) {
        const auto diff = std::mismatch(expected.ids.begin(), expected.ids.end(),
                                        actual.ids.begin(), actual.ids.end());
        throw std::runtime_error(label + " 选中 ID 序列不同，首个差异下标 " +
                                 std::to_string(diff.first - expected.ids.begin()));
    }
    require(expected.bytes == actual.bytes && expected.meta == actual.meta, label + " 成本或元数据不一致");
    require(!expected.patched && !actual.patched, label + " 补洞产生了新增条目");
}

// 计时外独立核对容量、元数据上限、重复 ID 和所有遗漏候选能否继续装入。
void audit(const Items& input, uint64_t cap, const Batch& batch) {
    std::unordered_map<uint64_t, const Candidate*> remaining;
    for (const auto& c : input) {
        auto& best = remaining[c.id];
        if (!best || earlier(c, *best)) best = &c;
    }
    const uint64_t payload = cap > header ? cap - header : 0;
    uint64_t bytes = 0, meta = 0;
    for (auto id : batch.ids) {
        auto it = remaining.find(id);
        require(it != remaining.end(), "重复或未知 ID");
        const auto& c = *it->second;
        require(c.cost <= payload - bytes && c.meta <= metaLimit - meta, "超出预算");
        bytes += c.cost;
        meta += c.meta;
        remaining.erase(it);
    }
    require(bytes == batch.bytes && meta == batch.meta, "累计字节数错误");
    for (const auto& kv : remaining) {
        const auto& c = *kv.second;
        require(c.cost > payload - bytes || c.meta > metaLimit - meta, "遗漏仍可装入的候选");
    }
}

// 数据生成和洗牌均在计时外。模拟快照顺序与入池顺序不同，seq 始终唯一。
Items generate(const std::string& profile, size_t count) {
    std::mt19937_64 rng(seed + count);
    Items input;
    input.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        uint64_t meta = baseMeta, data = 4 * KiB;
        uint32_t round = static_cast<uint32_t>(i * 8 / count);
        if (profile == "equal") {
            round = 0;
        } else if (profile == "metadata") {
            meta += 512 * KiB + rng() % (512 * KiB);
        } else if (profile == "mixed" || profile == "duplicates") {
            meta += rng() % 513;
            const auto bucket = rng() % 100;
            if (bucket < 80) data = 1 + rng() % (64 * KiB);
            else if (bucket < 95) data = 64 * KiB + rng() % (MiB - 64 * KiB);
            else data = MiB + rng() % (63 * MiB);
        } else {
            throw std::invalid_argument("未知数据集 " + profile);
        }
        input.push_back({i, data + meta, meta, round, i});
    }
    std::shuffle(input.begin(), input.end(), rng);
    for (size_t i = 0; i < count; ++i)
        input[i].id = profile == "duplicates" && i % 10 == 9 ? i - 1 : i;
    return input;
}

void check() {
    size_t cases = 0;
    auto test = [&](const Items& input, uint64_t cap, bool duplicates) {
        ++cases;
        auto a = current(input, cap);
        compare(a, simplified(input, cap, duplicates), "用例 " + std::to_string(cases));
        audit(input, cap, a);
        return a;
    };
    test({}, capacity, false);
    const Items small{{3, 300, 67, 1, 3}, {2, 400, 67, 0, 2}, {1, 800, 67, 0, 1}};
    test(small, 0, false);
    test(small, header, false);
    test(small, header + 299, false);
    require(test(small, header + 1100, false).ids == std::vector<uint64_t>{1, 3}, "跳过大条目后应精确填满");
    const Items tie{{1, 600, 67, 1, 3}, {2, 300, 67, 0, 2}, {3, 300, 67, 0, 1}};
    require(test(tie, header + 1200, false).ids == std::vector<uint64_t>{3, 2, 1}, "轮次或序号错误");
    const Items dup{{7, 900, 75, 1, 2}, {7, 400, 67, 0, 1}, {9, 500, 68, 1, 3}};
    require(test(dup, header + 900, true).ids == std::vector<uint64_t>{7, 9}, "重复 ID 未保留最早条目");
    const Items limit{{1, metaLimit, metaLimit - 67, 0, 1}, {2, 100, 68, 0, 2}, {3, 67, 67, 0, 3}};
    require(test(limit, capacity, false).meta == metaLimit, "元数据边界不符");
    // 两者都是贪心。选中 600 后余下 400，无法改选 500 + 500。
    const Items greedy{{1, 600, 67, 0, 1}, {2, 500, 67, 0, 2}, {3, 500, 67, 0, 3}};
    require(test(greedy, header + 1000, false).bytes == 600, "贪心语义改变");
    std::mt19937_64 rng(seed);
    for (size_t run = 0; run < 20000; ++run) {
        const size_t n = rng() % 128;
        const bool duplicates = run % 2;
        Items input;
        for (size_t i = 0; i < n; ++i) {
            const uint64_t meta = baseMeta + (run % 5 ? rng() % 8 : rng() % (256 * MiB));
            const uint64_t data = (rng() % 16) * KiB;
            input.push_back({duplicates ? rng() % (n / 2 + 1) : i, data + meta, meta,
                             static_cast<uint32_t>(rng() % 8), i});
        }
        std::shuffle(input.begin(), input.end(), rng);
        test(input, run % 5 ? rng() % MiB : capacity, duplicates);
    }
    std::cerr << "PASS " << cases << " 组边界和随机用例，补洞新增 0 条\n";
}

// 额外展示两种不满足池内约束的输入，避免把唯一候选的性能结论用于任意输入。
void showLimits() {
    auto print = [](const char* name, const Batch& b) {
        std::cerr << name << " [";
        for (size_t i = 0; i < b.ids.size(); ++i) std::cerr << (i ? "," : "") << b.ids[i];
        std::cerr << "]  ";
    };
    const Items repeated{{7, 400, 67, 0, 1}, {7, 900, 67, 1, 2}, {9, 500, 67, 1, 3}};
    const auto expected = current(repeated, header + 1300);
    const auto safe = simplified(repeated, header + 1300, true);
    compare(expected, safe, "重复 ID 演示");
    print("重复 ID，当前算法", expected);
    print("保留去重", safe);
    print("错误地跳过去重", simplified(repeated, header + 1300, false));
    std::cerr << '\n';
    // 两个比较键完全相等时 std::sort 没有稳定性保证，只展示本次结果。
    const Items tied{{2, 400, 67, 0, 0}, {1, 400, 67, 0, 0}};
    print("同轮同成本且序号重复，当前算法", current(tied, header + 400));
    print("简化算法", simplified(tied, header + 400, false));
    std::cerr << '\n';
}

double median(std::vector<double> samples) {
    std::sort(samples.begin(), samples.end());
    return (samples[(samples.size() - 1) / 2] + samples[samples.size() / 2]) / 2;
}

void benchmark(const std::string& profile, size_t n, int repeats) {
    const auto input = generate(profile, n);
    const bool deduplicate = profile == "duplicates";
    const std::string label = profile + "/" + std::to_string(n);
    auto run = [&](bool simple) {
        return simple ? simplified(input, capacity, deduplicate) : current(input, capacity);
    };
    const Batch reference = run(false);
    compare(reference, run(true), label);
    audit(input, capacity, reference);
    std::vector<double> times[2];
    for (int i = 0; i < repeats; ++i) {
        for (int k = 0; k < 2; ++k) {
            const int which = (i + k) % 2;
            const auto start = Clock::now();
            const Batch result = run(which);
            const auto stop = Clock::now();
            compare(reference, result, label);
            times[which].push_back(std::chrono::duration<double, std::milli>(stop - start).count());
        }
    }
    const double a = median(times[0]), b = median(times[1]);
    std::cout << std::fixed << std::setprecision(4) << profile << ',' << n << ',' << repeats << ','
              << reference.ids.size() << ',' << reference.bytes << ',' << reference.meta << ','
              << 100.0 * (header + reference.bytes) / capacity << ',' << reference.patched << ','
              << a << ',' << b << ',' << 100.0 * (a - b) / a << ",PASS" << std::endl;
}
} // namespace

int main(int argc, char** argv) try {
    if (argc == 5 && std::string(argv[1]) == "--one") {
        const std::string mode = argv[2], profile = argv[3];
        const auto n = std::stoull(argv[4]);
        require(n && n <= 10000000 && (mode == "current" || mode == "simple"), "单次测试参数错误");
        const auto input = generate(profile, n);
        const auto result = mode == "current" ? current(input, capacity)
                                              : simplified(input, capacity, profile == "duplicates");
        std::cout << result.ids.size() << ' ' << result.bytes << ' ' << result.meta << '\n';
        return 0;
    }
    const bool onlyCheck = argc == 2 && std::string(argv[1]) == "--check";
    const bool custom = argc == 3 && std::string(argv[1]) == "--repeat";
    require(argc == 1 || onlyCheck || custom,
            "用法 compare [--check | --repeat N | --one current|simple equal|mixed|metadata|duplicates N]");
    const int repeats = custom ? std::stoi(argv[2]) : 8;
    require(repeats >= 1 && repeats <= 1000, "重复次数须在 1 到 1000 之间");
    check();
    if (onlyCheck) {
        showLimits();
        return 0;
    }
    std::cout << "profile,candidates,repeats,selected,cost_bytes,meta_bytes,fill_pct,patch_added,"
                 "current_ms,simple_ms,saving_pct,ordered_result\n";
    for (size_t n : {10000, 50000, 100000, 250000, 500000})
        for (const auto* profile : {"mixed", "equal", "metadata", "duplicates"})
            benchmark(profile, n, repeats);
    return 0;
} catch (const std::exception& e) {
    std::cerr << "FAIL " << e.what() << '\n';
    return 1;
}
