#pragma once

#include <cstdint>
#include <vector>

/**
 * @file pack_selector.h
 * @brief 选批纯函数：不持锁、不做 I/O、不依赖 VolumeManager
 */

namespace volumemanager {

/**
 * @brief 选批候选条目
 */
struct Candidate {
    uint64_t id = 0;            // 调用方提供的标识，池内选批使用快照下标
    uint64_t cost = 0;          // 压缩后大小 + 序列化元数据大小
    uint64_t meta = 0;          // 其中元数据部分，用于 32 位元数据区校验
    uint32_t first_round = 0;   // 入池轮次，决定组间优先级
    uint64_t seq = 0;           // 入池序号，保证确定性
};

/**
 * @brief 选批结果
 */
struct Batch {
    std::vector<uint64_t> ids;   // 选中条目，顺序即卷内元数据顺序
    uint64_t bytes = 0;          // Σcost
    uint64_t meta_bytes = 0;     // Σmeta
};

/**
 * @brief 从 ID 唯一的候选中选一卷，按轮次升序、成本降序、入池序号升序贪心选取。
 * @param items 按值传递，排序不改变调用方保留的快照。排序键相同时按 ID 升序。
 */
Batch SelectUniqueBatch(std::vector<Candidate> items, uint64_t capacity, uint64_t header);

/**
 * @brief 支持重复 ID 的通用选批入口
 * @param candidates 同一 ID 保留 (first_round, seq) 最早的记录，两者相同时保留输入首条
 * @param capacity 单卷容量
 * @param header 卷头大小（每个卷只计一次）
 * @param patch_rounds 兼容旧调用，单次扫描已覆盖所有候选，此参数不再影响结果
 * @return 满足 bytes + header <= capacity、id 不重复的批次；无可行条目时返回空批
 */
Batch SelectBatch(const std::vector<Candidate>& candidates,
                  uint64_t capacity,
                  uint64_t header,
                  uint32_t patch_rounds);

} // namespace volumemanager
