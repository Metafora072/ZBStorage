## 已完成

### 10GB支持
1.偏移和文件大小均改为uint_64以支持10GB镜像（ZB系统默认镜像大小），镜像内单文件也可能超过4GB，所以文件大小也需要一并修改



### 其他

1.打包改成逐文件流式读写以降低内存占用

2.移除“已采集但未打包”文件的读取，ZB系统的MDS保证文件在被刻录到光盘前不会将访问请求路由到光盘节点；同时删除缓存条目的压缩副本、pending 元数据登记与相关死字段，去重改由 pending_inode_ids_ 承担

3.FlushCache 增加 flush_mutex_ 串行化（锁序 pack→flush→state），压缩结果改为锁外收齐、持锁仅做提交

## 未完成

### 超大文件压缩方案一

1.文件先流式压缩为单个*.compress（单个zstd帧，帧头只在流首），然后测算其压缩后能不能被放入单个镜像中，临时盘问题先不做考虑，后续并入ZB系统光盘节点时会一并优化

2.若不能（按压缩后大小计），即大于单镜像大小，则执行分片。分片规则以及顺序为：直接通过压缩后大小计算需要切为几片，切点必须落在压缩流的块边界（压缩时用flush对齐），不能按字节切；大片为单镜像大小减去卷元数据区并预留一个块的余量，小片为剩余部分，先根据计算得来的分片规划切小片再切大片。因此分片的情况是n*单镜像大小+剩余小于单镜像的内容，排序为先小剩余部分做头部（帧头在首片），再大分片

3.分片细则：先通过总压缩文件的大小，直接计算出小片的大致大小（可略微多一些做冗余，保证大片能放下，比如8MB），然后顺序遍历，取得超过小片大致大小的块，整合即为小片，后续内容只需单遍贪心切分成大片即可。如果这样大片放完了，还残留了几块，则再重复一次，调大首片冗余，由于这种情况很少发生，所有可以接受两遍。上述计算过程只记录切分点，在确认切分方案后再执行切分

4.切下的分片采用相同inode，但放到不同的卷镜像中，现在文件元数据区不再存放next_inode_id，因为都一样

5.首片的元数据区采用和file_name相似的变长存储，以存储包含所有分片所在volume_id的全表，仅首片存储，无需考虑首片出错问题

6.由于后续分片都是几乎等同于单卷镜像大小的大分片，所以每分片可以直接被打包为一卷，所以在打包到一个小片时，直接连带打包其后续分片，每大片独占一卷。当然，这时打包需要暂停，上报optical_node_manager让它与MDS沟通以准备好所需的volume_id在打包，这一步需串行同步执行，目前optical_node_manager默认预分配5个，低于预分配数可不用暂停直接使用即可。一次性打包多个卷镜像也可能导致超过image文件夹的容量限制，所以在打包时只预分配volume_id，以存储到首片的全表中，实际打包与刻录等交由上层optical_node_manager控制

6.读取时，依然是上层访问首片后得到所有所需卷，按顺序逐个读取卷镜像并流式解压。帧头只在首片，后续片不重新启动解码，而是沿用同一个解码器状态：片尾暂停、状态保留在内存，下一片到达后继续喂入。若卷不是依序到达，则只缓存该片的压缩数据，等前面的片解压完再喂，不能提前解压。每片喂完即可释放该片的压缩数据和解压产物，只保留窗口状态；中途片缺失或损坏无法回退重试，只能从首片重新开始，临时空间占用属于可接受代价

### 超大文件压缩方案二

1.设置一个阈值X，先暂定为256MB，超过该阈值的文件将被分片，每片为Y，暂定为64MB

2.每个分片将被独立（可并行）压缩，压缩后的文件名将被加上_chunk_[index]_[count]的后缀，index代表这是该文件的第几个分片，count共几个分片

3.所有分片被压缩后，统计累加一次所有压缩文件的总大小，若小于单镜像大小，则打包机制保证这些分片被放到同一卷镜像中，并被聚合为一个文件

4.若压缩后总大小依然超过单卷镜像大小，则需要跨卷存储分片，具体是，从后往前遍历分片，选取多个分片以

### 打包机制更新

为尽可能使用每个卷的空间，现对打包机制做出如下更改

1.在压缩时，不为压缩的文件固定卷，只是将其加入pending_files中

2.设置一个数值倍率Z，代表pending_files可容纳的总大小（按压缩后实际大小计算）为Z*单卷容量大小

3.当超过该阈值时，自动触发封装打包，使用选择算法，在pending_files中选取合适的文件进行打包，以最大化利用每卷空间，一次只封装一卷

4.选择算法采用本节末尾伪代码

5.由分片机制（暂未实现）保证单文件大小不超过单卷镜像大小，且现在默认所有文件都为小于64MB的小文件，之后大文件支持将在分片机制实现时一并调整

6.打包流程改为「锁内选批、锁外写卷、锁内提交」：锁内基于pending快照完成选择，选中项立即从pending摘除并标记in-flight；写卷、临时文件拷贝等耗时操作全部在锁外执行；完成后锁内提交卷元数据和文件映射，失败时pending与映射保持不变（以选中副本打包）；回调在全部锁释放后执行，成功和失败都要上报

7.缓存：FlushCache将压缩结果写入temp_<inode>.zst后立即移除缓存条目并释放内存；pending文件不提供读取（刻盘前不可读），pending占用Z*单卷容量大小的临时盘属于可接受的代价

8.光盘节点存在强制封卷机制，由上层手动触发，此模式下需要将所有pending文件全部打包，无视小盘问题

9.在本次修改的范围中，所提到的文件大小，均以元数据+压缩后大小计算

```cpp
const auto C = 10_GB, limit = 5 * C;
// 条目的卷内占用 = 压缩后大小 + 该条目的序列化元数据大小（固定段 + 两个文件名长度前缀）
auto cost = [](const File& f) { return f.compressed_size + meta_bytes(f); };
const auto HEADER = VOLUME_METADATA_SIZE;   // 卷头每个卷只计一次

uint64_t next_seq = 0;
int round = 0;
FileSet pool;                                // 只在 state_mutex_ 内增删

// 一次封装一卷：锁内选批 → 锁外写卷 → 锁内提交。
// 选不出任何条目时返回 false（并发下 pool 可能已被其它线程降到阈值以下），不写空卷。
bool pack(PackTrigger trigger) {
    Batch batch;
    // ① 锁内：取快照、选批、摘除并标记 in-flight
    {
        lock_guard lock(state_mutex_);
        if (pool.empty()) return false;
        auto groups = groups_by_round(pool); // 副本；组间按 first_round 升序，年龄只决定组间优先级
        for (auto& g : groups) {
            auto free = C - HEADER - batch.bytes();
            if (free < min_cost(g)) continue;        // 本组放不下，交给后面更小的组，别浪费剩余空间
            auto a = fill(g, free);                   // 组内按 cost 降序贪心，O(n log n)
            auto b = fill(g, free, best_pair(g, free)); // 先钉住“和最大且不超 free”的一对（双指针 O(n)）再贪心
            batch.add_all(bytes(a) >= bytes(b) ? a : b);
        }
        batch.add_all(patch_holes(groups, C - HEADER - batch.bytes(), 2)); // 收尾补洞，最多两轮
        if (batch.empty()) return false;
        for (auto& f : batch.items) {
            pool.erase(f.id);                     // 按唯一 id 摘除，保留 first_round / seq
            inflight_[f.id] = f;                  // in-flight 必须进快照，否则崩溃窗口丢索引
        }
    }
    // ② 锁外：写卷。成功失败都不动 pool、不动文件映射、不删临时文件
    auto result = write_volume(batch);

    // ③ 锁内：提交或原样返还
    {
        lock_guard lock(state_mutex_);
        if (result.ok) {
            commit_volume(result.volume_id, batch);   // 卷元数据 + 文件映射 + 上报用的 inode 列表
            for (auto& f : batch.items) inflight_.erase(f.id);
            ++round;
        } else {
            for (auto& f : batch.items) { pool.insert(f); inflight_.erase(f.id); } // 年龄不变，避免饥饿
        }
    }
    report(result, batch, trigger);               // 双锁都已释放后上报，成功和失败都要报
    return result.ok;
}

for (auto f : input) {
    if (cost(f) + HEADER > C) return VOLUME_FULL; // 单条目超单卷：入池前拒绝，别让选择器每轮都选它
    f.first_round = round;
    f.seq = next_seq++;
    pool.insert(f);
    while (pool_bytes() > limit) {                // 阈值判断在锁内重算，避免并发多封一卷
        if (!pack(PackTrigger::PoolHighWater)) break;
    }
}
while (!pool.empty()) {                           // 强制封卷：全部打完，允许末卷不满
    if (!pack(PackTrigger::ForceSeal)) break;
}
```

## 后续考量，目前不考虑

1.超大文件压缩成的*.compress在打包前临时存储占用问题，可以采用刻录时在写入光盘的方式，打包只占用一次image_dir_镜像计数和元数据的修改

2.打包过程中的重启重建问题