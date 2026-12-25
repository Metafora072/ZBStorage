# optical_node module

## Role
`optical_node` is the cold-archive data node. It downloads files from hot data nodes, packs them into
volume images, packs those images onto optical discs, burns the discs, and serves data-plane reads
(including re-loading a volume image from its burned disc when it is no longer cached).

## Core responsibilities
- Manage the capacity of `image/`, its READ/WRITE entries and the available `volume_id` pool.
  SpaceManager skips busy READ images and prefers images with no pending demand. Within each
  group it picks the smallest image that covers the shortfall, or the largest if none suffice.
  It breaks ties by LRU and unregisters each image before deleting it.
- Stage compressed files under a temporary storage budget of `OPTICAL_VOLUME_PACK_FACTOR × OPTICAL_VOLUME_SIZE_BYTES`.
  The volume manager selects files for each volume based on available space and pool usage.
- Keep compressed frames in WRITE bundles under `image/`. Sealing a disc freezes its layout
  in `meta/disc_<id>_header` and `meta/disc_<id>_meta` and queues a `DISC_BURN` task.
  The node streams volumes in layout order and appends each SHA-256 digest at the volume tail.
  The simulator starts writing `disc_sim/disc_<id>.vdisc` when it accepts the request.
  Successful completion requires both file publication and the predicted completion time.
- Save the burn receipt in `meta/disc_<id>_burned`. The result worker appends the volume
  locations and digests to `meta/node_discs_meta`, reports the disc to MDS, then releases
  the WRITE bundles and removes temporary receipts. A pending report can resume after restart.
- Persist and restore runtime state: `Shutdown()` writes a snapshot of the whole in-memory state to
  `log/runtime_state_snapshot`, and the next `Run()` reads it back (combining it with the real
  directory contents) so unfinished work keeps progressing across a restart.
- Rebuild the volume-image management table from **snapshot + directory**: the directory decides
  existence, the snapshot supplies the READ/WRITE category and the LRU order (neither can be derived
  from the flat `volume_<id>.vimg` naming).
- Apply the download watermark to allocated WRITE bytes, counting hard-linked files once.
  At `OPTICAL_ARCHIVE_MAX_WRITE_IMAGES × OPTICAL_VOLUME_SIZE_BYTES`, pause new files and
  frames while a burn can free space. Otherwise keep filling the disc within the directory
  capacity. A blocked handoff waits for queued volumes to be placed and for active burns to
  release space. Pressure seals a partial disc only when no burn can free space and evicting
  every READ image would still leave too little room. The volume manager reserves raw cache
  space separately before each file or frame.
- Simulate optical library scheduling (read / pack / burn) through `cd_manager_sim`. Configure
  drive, arm and timing parameters with `OPTICAL_LIBRARY_*` in the node config file.
- Serve the brpc service `OpticalNodeService`: the archive entry (`SendArchiveMetadata`) plus the
  data-plane read chain (`SubscribeReadEvents` → `PrepareRead` → `ReadReady` push → `AcquireReadSession`
  → `ReadPreparedFile` → `ReleaseReadSession` / `ReleasePreparedRead`).

## Implementation status
- The storage service starts the node manager during construction. The manager creates
  `input/` `temp/` `image/` `read/` `disc_sim/` `meta/` `log/` under the archive root, restores pending work and starts the download, volume ID,
  pack result, read, burn, burn result and cleanup workers.
- Within each archive batch, `ArchiveDownloads` schedules asynchronous layout and read RPCs.
  The limits are 16 outstanding RPCs per optical node, 8 per hot-node address and 4 per file.
  Each read covers at most 4 MiB and stays within one object and one compression frame.
  The archive thread writes replies to raw cache by offset, so replies may arrive out of order.
  It submits each complete file or frame immediately. Ordinary files can overlap with one active
  sliced file. Downloads bypass `input/` and `WRTaskType::WRITE`.
- An `end_of_batch` request may carry files or arrive as a separate marker. The archive
  thread runs `ARCHIVE_FLUSH` before consuming the next request. It calls `ForceSeal()`,
  waits for all handed-off volumes to be reported and placed, then submits a nonempty
  tail disc for burning. The burn completes asynchronously. Ordinary requests without
  a marker can share a disc. The runtime snapshot preserves queued end markers.
- With an archive MDS configured, the node obtains volume and disc IDs from MDS and calls
  `ReportFilesPackedToImage` and `ReportImagesBurnedToDisc`. Standalone mode uses local
  IDs and logs both reports.
- Graceful shutdown saves queues, download positions, tasks, IDs and image inventory in
  `log/runtime_state_snapshot`. On startup the node reconciles these records with local
  manifests, burn receipts and the disc index before starting the workers. A simulator
  file alone cannot confirm a burn. Raw download buffers and simulator operations are
  in memory and must be restarted if interrupted. Runtime recovery accepts V3 snapshots only.
  The node reopens validated prepared files and resubmits pending reads with their original
  task IDs. Read handles and notification streams expire on restart.
- Terminal task summaries and details share one `log/task_done_YYYYMMDD.log` per local calendar day. The node
  keeps today's log and the preceding 29 days. Cleanup runs at startup and every ten
  minutes. It skips snapshots, symbolic links, directories and files with invalid dates.
- Scheduler heartbeat reports readiness from `IsArchiveEngineReady()` and now carries a device
  inventory aligned with the profile's three groups: one `hdd-cache` (`OPTICAL_SPACE_CAPACITY_IN_IMAGES ×
  OPTICAL_VOLUME_SIZE_BYTES`, free space accounts for allocated blocks and active read reservations),
  one aggregated `disc` (`OPTICAL_DISC_CAPACITY_BYTES × disc_count`, free from `disc_count − disc_used`),
  and one `optical-drive` per drive (`optical-drive-<i>`, per-drive read/write bandwidth).
  Accumulated write bytes are reported only via `ReportNodeMetrics` (`write_bytes`, archive-file
  sizes at compression time), matching the real node; the heartbeat does not carry
  `accumulated_write_bytes`. With a non-empty inventory the scheduler derives
  `inventory_ready = true`, so the node leaves `JOINING`. Disc classification counts, staging
  pressure, background tasks and busy drives are reported on the same cadence via
   `ReportOpticalLibraryStatus` (`total_slots = OPTICAL_LIBRARY_SLOT_COUNT`, `local_disc_count = OPTICAL_LIBRARY_TOTAL_DISC_COUNT`,
   `recorded = used discs`, `recording = active burn tasks`, `blank = local − recorded − recording`).
   Data-plane reads and archive downloads (hot node → optical node) are additionally reported
   via `ReportNodeMetrics`, split by access path into two collectors: the client cache-hit range
   reads carry `access_path = MANAGED_ACCESS_OPTICAL_CACHE_HIT`, while the archive-download write and
   the image read-back from the optical disc (a DISC miss) carry `MANAGED_ACCESS_OPTICAL_DISC`.
- Before reporting, the node confirms `RegisterManagedNode`
  (`kind = MANAGED_KIND_OPTICAL_LIBRARY`, `MANAGED_EXECUTION_PHYSICAL`, `participates_in_placement =
  false`, `activate_immediately = false`) so the scheduler keeps it in `JOINING` until inventory
  arrives. Each registration round has bounded retries; an unconfirmed request is retained for
  another round, never replaced by heartbeat auto-registration. Once confirmed, registration is
  not repeated unless a heartbeat rejection requires reconfirmation. `SCHED_ALREADY_EXISTS`
  requires a matching profile and instance generation, not just an existing ID.
  The spec's device groups (hdd-cache / disc / optical-drive), four-level power, reliability and
  optical latencies are built from the node config (see the config table below), not from the
  scheduler defaults. A mismatch requires operator reconciliation; existing CMS identities are not overwritten.
- Scheduler 上报 v1 由受托的只读采集适配补齐，不改变归档/刻录/读写算法。每轮共用一次库存采样，
  附带分项有效性、采样时间/有效期限、错误、来源、在途归档批次和全部非终态任务。
  镜像空间按保留额度上报，盘片/光驱来自 `cd_manager_sim`；`health_source` 区分软件/模型可用性，
  `physical_health_observed=false` 明确没有硬件健康观测，不能把坏盘数 0 当作硬件无故障证明。
  本地运行快照恢复失败时 `metadata_ready=false`，不以引擎降级运行代替恢复成功。
  `accepts_archive_writes` 独立于普通副本放置开关，最终准入仍由 CMS 决定。
  心跳、库状态、指标均携带实例代际；缓存/光盘窗口独立去重。具体字段见
  [Scheduler 上报契约](../../scheduler/api/README.md#光盘上报-v1)。
- The data-plane read chain is wired end to end. `SubscribeReadEvents` accepts a client brpc Stream and
  registers it in `ReadEventSessionRegistry` (`session_id → server Stream`); `PrepareRead` registers a
  READ task with its `request_id` / `session_id` **before** enqueueing, so completion can never race the
  registration; when the prepared artifact is READY the manager invokes `PreparedFileReadyCallback`,
  which serializes a `ReadReadyEvent` and pushes it onto that session's Stream. `AcquireReadSession`
  opens one independent read session per open (`read_handle → task_id`) and takes a read reference,
  `ReadPreparedFile` returns file ranges with `bytes_read` / `eof` (no implicit cursor; EOF does not
  release anything), and `ReleaseReadSession` / `ReleasePreparedRead` drop the read / prepare
  references — the extracted artifact is unlinked only when both reach zero. Notification sessions and
  read sessions are **process-local and not persisted**: after a restart the client re-subscribes, and a
  recovered task (whose `session_id` was not persisted) is never sent `ReadReady`.
- 每个读句柄独立计算空闲时间，默认 30 分钟。从打开或最后一次区间读结束开始计时，读取进行中不会超时。
  超时后再读返回 `OPTICAL_NOT_FOUND`。清理线程按空闲期限和 60 秒中的较小值扫描句柄，撤销对应的读取引用。
  若准备引用仍有效，可重新调用 `AcquireReadSession`。准备任务在 READY 两小时后停止接受新打开，已有活跃句柄仍可继续读取。
  显式释放准备引用后，最后一个句柄关闭或被回收时触发产物清理。共享产物还需等其他准备任务和正在执行的读取全部释放。
- The optical node does not register `RealNodeService`; data-plane reads are served by
  `OpticalNodeService` via the 6 read RPCs (`SubscribeReadEvents` / `PrepareRead` /
  `AcquireReadSession` / `ReadPreparedFile` / `ReleaseReadSession` / `ReleasePreparedRead`) plus the
  server-pushed `ReadReady` event. Optical nodes are excluded from normal replica placement by default.

## 状态查询与终态任务保留

`GetStatusDetail()` 一次读取节点状态、进入该状态的原因、最近的请求或任务错误（`last_failure`）和附加错误（`sidecar`）。普通请求不会覆盖启动或停机原因。归档、刻录、打包错误和背压数据由各组件分别提供。

任务表按任务类型分别管理 FINISH 和 FAILED，两种终态互不占用额度。心跳读取在途任务计数。停机快照排除两种终态，重启后不恢复历史。补刻所需的源卷、封盘记录和回执独立保留。

| 任务类型 | 每种终态的条数上限 | FINISH 到期时间 | FAILED 到期时间 | 日志方式 |
| --- | ---: | --- | --- | --- |
| 业务读 `READ` | 10,000 | 60 秒 | 30 分钟 | 按终态汇总 |
| 调卷 `CD_READ` | 1,000 | 30 秒 | 30 分钟 | 按终态汇总 |
| `WRITE` | 1,000 | 10 分钟 | 24 小时 | 按终态汇总 |
| `DISC_BURN`、`CD_BURN`、`ARCHIVE_FLUSH` | 各 1,000 | 10 分钟 | 24 小时 | 逐条记录 |

每组超限时立即淘汰最早进入该终态的记录。清理线程使用单调时钟，每秒每组最多回收 256 条到期记录。六种类型合计最多保留 30,000 条终态历史。每条任务的动态字段长度各异，条数上限只约束历史记录数量。

读任务完成时即清除会话释放标记。历史保留期间，管理器的 `AcquireReadSession` 对 FINISH 返回 `TASK_ALREADY_FINISH`，对 FAILED 返回原始错误码。回收后返回 `TASK_NOT_FOUND`。归档查询只返回仍保留的历史。每次调卷沿用独立任务号，重新排队时立即移除本次尝试。读错误最多重试 32 次，等待空间引起的重排单独计数。

### 终态日志

任务首次进入终态时独立登记日志，历史回收不会导致重记或漏记。节点每 10 分钟及正常关机时批量追加到 `log/task_done_YYYYMMDD.log`。高频任务记录新增数量、最近任务号、重试次数和错误码。刻录及批尾明细包含任务号、终态时间、盘号、错误码等字段。

明细估算占用达到 1 MiB 时，清理线程提前批量写入明细，高频任务仍按原周期汇总。若写入滞后或目录不可用，超出 4 MiB 待写预算的新增明细转为同类型、同终态的汇总，并附加 `detail_overflow=1`。日志打开失败时保留待写记录，写入错误通过 `sidecar` 报告。日志用于排障，异常退出或写盘失败可能丢失尚未写完的记录。

## 归档重启恢复

未封盘的卷只在内存中按交接顺序积累。每次加入一卷，节点更新包含卷尾和块填充的累计字节数，按新条目数计算盘元数据预留空间。封盘时一次确定各卷偏移，先同步盘头，再原子发布 `disc_<盘号>_meta`。元数据发布前中断时，重启按卷交接记录重新组盘。发布后按已固化的布局恢复刻录。旧版本留下的 `pending_disc_meta` 不参与恢复。

光盘节点启动时先核对磁盘上的卷目录、交接记录、封盘记录和刻录索引，再恢复任务与预取编号。正常关机生成的 `log/runtime_state_snapshot` 在核对通过后改名为 `runtime_state_snapshot.loaded`。快照格式为 V3，读取时先校验魔数、格式版本和整个段区的 CRC32，只接受当前版本；缺失的段按空状态处理。校验失败时保留原快照，节点依靠磁盘记录恢复，库存上报标记 `metadata_ready=false`。

| 重启时的磁盘记录 | 节点处理 |
| --- | --- |
| `temp/<卷号>/` 已发布，尚无交接记录 | 读取卷元数据和清单重建回调，在新下载之前交接。单个打包令牌最多留下一个这样的目录，发现多个时停止启动以保留现场。 |
| `pack_<卷号>.preparing` 或 `.state` | 补齐中断的移动，按交接序号恢复未封盘卷。已封盘卷由刻录任务接管。 |
| `pack_<卷号>.result` | 校验回执和卷信息，已确认的上报直接跳过，结果不确定时暂停顺序处理。未封盘卷的回执须按交接顺序连续，发现中间缺失或孤立回执时拒绝启动。 |
| `archive_flush` | 批尾刷新尚未完成。等待交接队列重放完成后提交尾盘。缺少批尾标记时仍按正常封盘条件处理。 |
| `disc_<盘号>_meta`，无成功回执或完整索引 | 根据盘头与原布局重新提交刻录。仿真器可能提前写完 `.vdisc`，该文件单独出现时只保留盘号。 |
| `disc_<盘号>_burned` 或已登记的完整盘索引 | 继续未完成的索引登记、上报和释放，跳过刻录。按盘号去重恢复已用盘数。 |

索引尾部只写入部分字节时，节点仅在残块与成功回执的对应前缀逐字节一致时续写。缺少匹配回执、卷归属冲突或盘头损坏时，启动失败并保留未消费的快照和源卷。排障时应先核对状态详情中的盘号、卷号及对应元数据。

自动恢复从卷目录原子发布开始。内存中的原始数据、未发布的 `.building.*` 目录和独立压缩帧无法仅凭文件名还原打包顺序。

## MDS 只读清单适配

`OpticalNodeService.ListArchiveImages` 列出全部已刻录镜像，重启后从持久索引恢复。`GetArchiveImageFiles` 按文件读取入口分页，返回 inode 和完整文件的逻辑大小。跨卷文件仅在尾卷列出，独占前卷的文件清单为空。请求携带 CMS 节点 ID 和非零实例代际，分页令牌变化时重查。真实卷没有业务版本，响应标记未知。

默认查询只读索引和卷元数据，单卷元数据最多 64 MiB。显式指定 `digest_inode_id` 时，节点只对当前页匹配的文件计算 `payload_sha256`。跨卷文件按尾卷表的顺序定位各卷，从仿真盘 `.vdisc` 流式读取并解压，核对分片范围与字节总数后返回整文件摘要。缺卷或分片不连续时查询失败。该过程不生成解压文件，不更新 MDS，也不清理源副本。

这是受托的信息暴露适配，不改变原引擎业务或库存格式，不是客户端写会话或盘片搬运引擎。详见 [MDS 调用契约](../../scheduler/api/README.md#mds-归档清单接口)。

## Config

Use `OPTICAL_<SCOPE>_<SETTING>=VALUE` in `optical_node.conf`. Lines beginning with `#` are comments.
Both deployment templates use these names. `OpticalNodeConfig::LoadFromFile` also accepts the
previous key names for existing deployments. If both names occur, the last assignment wins.

The volume manager uses separate write and read pools. Configure each pool independently
with the scoped keys below. The former shared worker count has been removed.
Setting either pool size to zero selects hardware concurrency for that pool, with a fallback of four.

`NODE` covers identity, endpoints and heartbeats. `REPLICATION` configures the peer.
`ARCHIVE` controls archive processing, `VOLUME` controls image packing and slicing,
`SPACE` limits cached images and `DISC` describes one disc. `LIBRARY` configures the library
model and `PROFILE` describes the capabilities reported to the scheduler.

| key | default | meaning |
| --- | --- | --- |
| `OPTICAL_NODE_ID` | `optical-node-<port>` | node id |
| `OPTICAL_NODE_ADDRESS` | `127.0.0.1:<port>` | advertised address |
| `OPTICAL_NODE_GROUP_ID` | `OPTICAL_NODE_ID` | replication group |
| `OPTICAL_NODE_ROLE` | `PRIMARY` | `PRIMARY` / `SECONDARY` |
| `OPTICAL_NODE_SCHEDULER_ADDRESS` | empty | heartbeat is started only when non-empty |
| `OPTICAL_NODE_WEIGHT` | `1` | heartbeat weight |
| `OPTICAL_NODE_VIRTUAL_COUNT` | `1` | heartbeat virtual node count |
| `OPTICAL_NODE_HEARTBEAT_INTERVAL_MS` | `2000` | heartbeat interval |
| `OPTICAL_NODE_MDS_ADDRESS` | `127.0.0.1:9000` | authoritative MDS endpoint for library handoff and archive callbacks |
| `OPTICAL_REPLICATION_PEER_NODE_ID` / `OPTICAL_REPLICATION_PEER_ADDRESS` | empty | peer replica node |
| `OPTICAL_REPLICATION_ENABLED` | `false` | replication toggle |
| `OPTICAL_REPLICATION_TIMEOUT_MS` | `2000` | replication timeout |
| `OPTICAL_ARCHIVE_ROOT` | `/tmp/zb_optical` | archive working root |
| `OPTICAL_ARCHIVE_AVAILABLE_ID_COUNT` | `5` | capacity of the `volume_id` / `disk_id` pools (shared) |
| `OPTICAL_ARCHIVE_MAX_WRITE_IMAGES` | `128` | max concurrent WRITE images; download back-pressure threshold |
| `OPTICAL_ARCHIVE_SIMPLE_MDS_ENABLED` | `false` | use MDS for image and disc ID allocation and archive callbacks |
| `OPTICAL_VOLUME_SIZE_BYTES` | 10 GiB | max size of one volume image |
| `OPTICAL_VOLUME_PACK_FACTOR` | `3` | temporary storage budget in multiples of the volume size. Zero restores the default. Sliced writes need at least two volumes of budget. |
| `OPTICAL_VOLUME_MAX_RAW_CACHE_BYTES` | 256 MiB | The raw write cache is always enabled. Zero restores the default limit. |
| `OPTICAL_VOLUME_SLICE_BYTES` | 64 MiB | positive slice size. The default shrinks automatically for small volumes or processing budgets. |
| `OPTICAL_VOLUME_SLICE_THRESHOLD_BYTES` | 256 MiB | files larger than this use slices. A smaller enabled write cache also lowers this threshold. Zero selects all nonempty files. |
| `OPTICAL_VOLUME_WRITE_WORKER_THREAD_COUNT` | `16` | workers for archive input, compression and staging |
| `OPTICAL_VOLUME_READ_WORKER_THREAD_COUNT` | `16` | workers for volume image reads and decompression |
| `OPTICAL_VOLUME_READ_PROCESSING_BYTES` | `0` | streaming decode buffer budget in bytes. Zero selects a budget based on the volume read pool size. |
| `OPTICAL_VOLUME_READ_INDEX_CACHE_BYTES` | `268435456` | in-memory volume index budget in bytes. Zero enables sequential lookups without caching. |
| `OPTICAL_VOLUME_READ_SLICE_WINDOW` | `4` | maximum concurrent frames per file, capped at the read pool size. Zero restores the default. |
| `OPTICAL_READ_SESSION_IDLE_TIMEOUT_SECONDS` | `1800` | 单个读句柄的空闲期限，单位为秒，须为正整数。 |
| `OPTICAL_SPACE_CAPACITY_IN_IMAGES` | `1000` | max images kept in `image/` (READ + WRITE share the cap) |
| `OPTICAL_DISC_CAPACITY_BYTES` | `1099511627776` | max size of one optical disc (bytes, 1 TiB) |
| `OPTICAL_DISC_STANDARD_IMAGE_COUNT` | `100` | baseline number of images per disc (actual disc may hold more, bounded by capacity) |
| `OPTICAL_DISC_BLOCK_SIZE_BYTES` | `2048` | disc block size; superblock, metadata area and every image are aligned to it |

### Optical library model

| key | default | meaning |
| --- | --- | --- |
| `OPTICAL_LIBRARY_TOTAL_DISC_COUNT` | `1000` | configured model disc count; zero is explicitly rejected because the current model cannot represent an empty physical library |
| `OPTICAL_LIBRARY_SLOT_COUNT` | `100000` | rack slot count; reported as `total_slots` (raised to ≥ `OPTICAL_LIBRARY_TOTAL_DISC_COUNT`) |
| `OPTICAL_LIBRARY_DRIVE_COUNT` | `20` | number of shared drives. The streaming read and burn pools each use one worker per drive. |
| `OPTICAL_LIBRARY_ARM_COUNT` | `4` | number of mechanical arms |
| `OPTICAL_LIBRARY_BURN_IMAGE_SIZE_BYTES` | `10737418240` | fallback burn size when the real image size is unknown |
| `OPTICAL_LIBRARY_BURN_BANDWIDTH_MBPS` | `20.0` | burn bandwidth (MB/s) |
| `OPTICAL_LIBRARY_BURN_FIXED_SECONDS` | `1.0` | fixed burn latency (s) |
| `OPTICAL_LIBRARY_READ_BANDWIDTH_MBPS` | `100.0` | disc read bandwidth (MB/s) |
| `OPTICAL_LIBRARY_READ_FIXED_SECONDS` | `0.5` | fixed disc read latency (s) |
| `OPTICAL_LIBRARY_DRIVE_LOAD_SECONDS` / `OPTICAL_LIBRARY_DRIVE_EJECT_SECONDS` | `12.0` / `3.0` | drive load / eject time (s) |
| `OPTICAL_LIBRARY_GRASP_SECONDS` | `2.0` | arm grasp time (s) |
| `OPTICAL_LIBRARY_ARM_SPEED_X` / `OPTICAL_LIBRARY_ARM_SPEED_Y` / `OPTICAL_LIBRARY_ARM_SPEED_Z` | `2.0` / `1.0` / `1.0` | arm speed per axis (m/s) |
| `OPTICAL_LIBRARY_RACK_ROWS` / `OPTICAL_LIBRARY_RACK_COLS` / `OPTICAL_LIBRARY_RACK_DEPTH` | `50` / `200` / `10` | rack geometry (random slot placement) |
| `OPTICAL_LIBRARY_SLOT_WIDTH` / `OPTICAL_LIBRARY_SLOT_HEIGHT` / `OPTICAL_LIBRARY_SLOT_DEPTH` | `0.015` / `0.15` / `0.3` | single slot size (m) |

### Scheduler registration profile

The library model uses MB/s. The profile reports bytes/s. If a drive rate is omitted or zero,
the node converts the corresponding library rate using 1 MB = 1,000,000 bytes.
Both templates explicitly set `OPTICAL_PROFILE_DRIVE_WRITE_BYTES_PER_SEC=10000000` (10 MB/s)
and `OPTICAL_LIBRARY_BURN_BANDWIDTH_MBPS=20.0` (20 MB/s).

| key | default | meaning |
| --- | --- | --- |
| `OPTICAL_PROFILE_EXTERNAL_NETWORK_BANDWIDTH_BYTES_PER_SEC` | `10000000000` | node external network cap |
| `OPTICAL_PROFILE_FIXED_ACCESS_LATENCY_US` | `500` | fixed (cache-hit) access latency |
| `OPTICAL_PROFILE_LOAD_LATENCY_US` / `OPTICAL_PROFILE_SEEK_LATENCY_US` | `60000000` / `500000` | disc load / seek latency |
| `OPTICAL_PROFILE_CACHE_READ_BYTES_PER_SEC` / `OPTICAL_PROFILE_CACHE_WRITE_BYTES_PER_SEC` | `200000000` | hdd-cache group read/write bandwidth |
| `OPTICAL_PROFILE_DRIVE_READ_BYTES_PER_SEC` / `OPTICAL_PROFILE_DRIVE_WRITE_BYTES_PER_SEC` | derived from read/burn MB/s, normally `100000000` / `20000000` | reported nominal bandwidth; explicit values override derivation and should be aligned with intended model parameters |
| `OPTICAL_PROFILE_POWER_PEAK_MILLIWATTS` / `OPTICAL_PROFILE_POWER_MEDIUM_MILLIWATTS` / `OPTICAL_PROFILE_POWER_STANDBY_MILLIWATTS` / `OPTICAL_PROFILE_POWER_OFF_MILLIWATTS` | `400000` / `200000` / `50000` / `0` | four power levels (mW); must be non-increasing |
| `OPTICAL_PROFILE_RELIABILITY_MEAN_LIFETIME_MS` / `OPTICAL_PROFILE_RELIABILITY_LIFETIME_STDDEV_MS` / `OPTICAL_PROFILE_RELIABILITY_MINIMUM_LIFETIME_MS` | 10 / 2 / 1 years | node lifetime model (ms) |
| `OPTICAL_PROFILE_TECHNOLOGY_GENERATION` / `OPTICAL_PROFILE_INSTANCE_GENERATION` | `1` / `1` | hardware technology generation / service instance generation |

The `hdd-cache` device group capacity is derived from `OPTICAL_SPACE_CAPACITY_IN_IMAGES × OPTICAL_VOLUME_SIZE_BYTES`
(the `image/` total size); the `disc` group uses `OPTICAL_DISC_CAPACITY_BYTES × OPTICAL_LIBRARY_TOTAL_DISC_COUNT`; the
`optical-drive` group uses `OPTICAL_LIBRARY_DRIVE_COUNT`.

Constraint across `OPTICAL_DISC_STANDARD_IMAGE_COUNT`, `OPTICAL_ARCHIVE_MAX_WRITE_IMAGES` and `OPTICAL_SPACE_CAPACITY_IN_IMAGES`:
**images per disc < `OPTICAL_ARCHIVE_MAX_WRITE_IMAGES` < `OPTICAL_SPACE_CAPACITY_IN_IMAGES`**.
A too small `OPTICAL_ARCHIVE_MAX_WRITE_IMAGES` means the disc never fills (no seal, no release, downloads stuck);
a too large one means back pressure reacts too late and `MoveFrom(WRITE)` hits
`VOLUME_FULL_NO_READABLE`.

Cluster deployment renders `deploy/multi_host/templates/optical_node.conf.tpl`; the demo stack
(`scripts/start_demo_stack.sh`, `START_OPTICAL=true`) renders a ready-to-run `optical_node.conf` into
`${RUN_DIR}/config/`.

## Run

Scheduler 整库退役适配使用 `ManageLibraryHandoff`：持久准入栅栏、实际产物清单与分块传输、接收校验、复用重启重建、MDS 确认后的源隔离。需配置 `OPTICAL_NODE_MDS_ADDRESS` 为部署中的权威 MDS；目标必须是相同介质几何的空白库。`library_handoff.pb` 的 EXPORTED/RECEIVING/INSTALLING/RELEASED 阶段重启只提供管理服务，不启动空归档引擎覆盖数据；ACTIVE 恢复正常服务。原下载、压缩、封盘与刻录算法未改。具体契约见 [Scheduler API](../../scheduler/api/README.md#真实文件化光盘库带数据退役)。
```bash
# via the demo stack (renders config + starts the node on OPTICAL_PORT, default 39080)
START_OPTICAL=true scripts/start_demo_stack.sh

# or directly with a config file
./build/optical_node_server --config=<path>/optical_node.conf --port=39080
```

### 正常停机

`optical_node_server` 默认通过 brpc 处理 SIGTERM 和 SIGINT。停止接收 RPC 并等待在途请求结束后，节点依次停止心跳上报、关闭归档服务、刷出待写任务日志并保存运行快照。停机通知会唤醒心跳间隔和注册重试中的等待。直接运行时可用 `kill -TERM <pid>` 请求停机。

演示和多机部署脚本对光盘节点显式启用 `--graceful_quit_on_sigterm=true`。停止脚本默认等待 30 秒，每 0.1 秒检查一次进程。可在调用停止脚本时用环境变量 `OPTICAL_NODE_STOP_TIMEOUT_SEC` 调整等待秒数。有慢盘或在途刻录时应按实际收尾耗时留出余量。

```bash
# 单机演示环境
OPTICAL_NODE_STOP_TIMEOUT_SEC=120 bash scripts/start_demo_stack.sh stop

# 多机部署的数据节点主机
OPTICAL_NODE_STOP_TIMEOUT_SEC=120 bash scripts/deploy/stop_data_nodes.sh
```

脚本通过 Linux `/proc` 核对进程。超时会保留 PID 文件，返回非零状态并中断后续步骤，包括演示环境的自动重启。脚本不会自动发送 SIGKILL。检查 `logs/optical_node.log` 中的 `stop_reporter`、`stop_storage` 和 `finished` 阶段，确认进程退出后可再次执行停止命令。脚本确认进程已经退出，写盘结果还需核对最终状态、当次任务日志和 `OPTICAL_ARCHIVE_ROOT/log/runtime_state_snapshot`。

## Tests

The manual `optical_node_full_test` target exercises the node with 1 GiB discs and
102.4 MiB volumes. It uses the production read client, simulated media and loopback
brpc peers for the hot node, MDS and Scheduler. A separate server process verifies
registration, heartbeat and graceful SIGTERM/SIGINT exit after recovery. The start and
stop shell scripts have their own manual regression, `tests/optical_node/check_stop_scripts.py`.
See the [test instructions](../../../tests/optical_node/README.md) for the build commands,
capacity scaling and fault scenarios.
