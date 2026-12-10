# 第 2 章：`mito2` 存储引擎内幕：LSM-Tree、MemTable、WAL 与 Parquet SST

## 2.1 `mito2` 的核心设计哲学：云原生时序 LSM-Tree

如果说第 1 章的 `Frontend / Metasrv / Datanode` 是 GreptimeDB 的骨架，那么 `src/mito2/` 就是整座数据库的引擎心脏。`mito2`（GreptimeDB 第二代时序存储引擎）的设计目标非常明确：**用经典 LSM-Tree（日志结构合并树）吸收极高并发的乱序时序写入，同时把落盘后的不可变文件直接存成云原生标准格式——Apache Parquet（放上 S3/OSS 或本地磁盘），让分析查询能够零拷贝对接 Arrow 与 DataFusion 生态。**

为了在多线程环境下避免锁竞争失控，`mito2` 采用了极具代表性的 **分片 Actor（WorkerGroup）+ 写时复制快照（VersionControl）** 架构：

1. **按 `RegionId` 静态路由的 Worker Actor 池**：整个 `MitoEngine` 维护固定数量的 `RegionWorker`（默认与 CPU 核数相关）。每个 `Region` 永久绑定到某一个 `RegionWorkerLoop`。所有针对该 Region 的写入、DDL、Flush 完成通知、Compaction 提交都通过 `tokio::sync::mpsc` 通道串行投递给这个唯一的 Worker 协程。于是，**单个 Region 的状态变更完全无锁串行化**，天然杜绝了多线程并发修改 Region 状态引发的死锁与竞态，同时还把多条并发写入在一次循环里攒批（Group Commit）写入 WAL，极大摊薄了刷盘开销。
2. **读写分离的 Copy-on-Write 快照（`VersionControl`）**：查询不需要经过 Worker 队列排队！读路径只需加一次极短的读锁，从 `VersionControl` 克隆一个轻量级的 `Arc<Version>` 快照（里面包含当前 Schema、活跃/冻结 MemTable 引用、以及当前可见的 SST 列表），就可以立刻在读线程上无阻塞地并发扫描 MemTable 和 Parquet 文件。

完整的一条数据写入链路如下：

```text
RegionPutRequest / BulkInsertRequest
       │ (按 RegionId 取模路由)
       ▼
RegionWorkerLoop (mpsc 批量拉取 -> Group Commit 攒批)
       │
       ├── 1. 分配单调递增 SequenceNumber & 编码 WAL Entry
       ├── 2. 批量追加写入 WAL (RaftEngine / Kafka / ObjectStore WAL)
       ├── 3. 写入活跃 MemTable (TimePartitions -> TimeSeries / Bulk Memtable)
       │         └─> 超过 WriteBufferManager 软限? 触发冻结 (Mutable -> Immutable)
       ▼
后台 FlushScheduler 线程池
       │
       ├── 4. 扫描 Immutable MemTable -> 排序/去重 -> 写入 Parquet SST (经 AccessLayer 上云)
       ├── 5. 等待 WAL DurabilityBarrier 确保 Watermark 安全
       └── 6. 提交 RegionEdit 到 Manifest (追加版本文件) -> 通知 Worker 切换 Version
```

---

## 2.2 三种 MemTable 与时间分片包装

在传统 KV 引擎（如 RocksDB）中，MemTable 通常是一个按字节序排列的 SkipList。但时序数据的写入特征与普通 KV 截然不同：**同一时间线（相同 Tag 组合）的数据会源源不断地按时间追加，而查询往往只需要某几个列。**

为此，`mito2` 在内存层做了两级精巧设计：

1. **外层时间分片容器 `TimePartitions`**：在把数据塞进具体 MemTable 之前，先按时间戳把内存缓冲区切分成多个时间桶（默认对齐 Compaction 时间窗口，如 1 小时）。这样做的好处立竿见影——当后台刷盘时，每个时间桶刷出来的 Parquet SST 天然时间范围不重叠，大幅减轻后续 Compaction 的读写放大。
2. **内层两种核心 MemTable 实现**：
   - **`TimeSeriesMemtable`（行组/时间线聚合型）**：内部用 `BTreeMap`（`SeriesMap`）把编码后的主键字节串映射到对应的 `Series` 结构，同一条时间线的多个时间戳和字段值紧挨着存在一起，非常适合传统的逐行写入（Row-based Put）与按时间线快速聚合。
   - **`BulkMemtable`（列式/扁平 Arrow 批量型）**：直接接收已经编码为 Arrow `RecordBatch` 的批量数据（`BulkPart`），省去行转列的反复拆装开销，甚至在内存里就可以异步触发轻量级小合并与 Parquet 预编码，特别适合日志、OTLP 批量上报以及高吞吐 Arrow Flight 导入。

全局内存水位由借鉴 RocksDB 设计的 `WriteBufferManagerImpl` 统一看管：
- **软水位（`mutable_limit`，默认为全局写缓冲的 50%）**：一旦所有活跃 MemTable 占用内存之和超过软水位，立刻触发 `should_flush_engine()`，挑出占用内存最大的 Region 冻结并异步刷盘。
- **硬水位（`global_write_buffer_size`）**：如果刷盘速度跟不上写入洪峰、活跃加冻结 MemTable 总内存顶到硬水位，`should_stall()` 变为 `true`，Worker 暂停接纳新写入并挂起等待，直到某次 Flush 释放内存并通过 `watch::Sender` 唤醒 Worker，从而保护进程不发生 OOM。

---

## 2.3 WAL 抽象：本地 RaftEngine、分布式 Kafka 与对象存储 WAL

为了做到“写入落盘即持久、进程崩溃不丢数据”，数据在进入 MemTable 之前必须先写 WAL（Write-Ahead Log）。`mito2` 通过 `store_api::logstore::LogStore` trait 将 WAL 实现彻底解耦，在 `src/log-store/src/lib.rs` 中提供三种生产级后端：

| WAL 后端 | 源码路径 | 核心依赖 | 适用场景与特点 |
| :--- | :--- | :--- | :--- |
| **本地 RaftEngine** | `src/log-store/src/raft_engine/` | `raft-engine`（TiKV 开源日志引擎） | 单机模式与本地盘部署默认选项；顺序追加写极快，支持按 Region 精准清理已刷盘日志 |
| **分布式 Kafka WAL** | `src/log-store/src/kafka/` | `rskafka` | 分布式高可用部署首选；多 Region 共享 Topic 分区，Datanode 宕机后新节点可直接从 Kafka 回放未刷盘日志实现秒级 Failover |
| **对象存储 WAL** | `src/log-store/src/object_store_wal/` | `opendal` | 极致存算分离无盘化部署；无需独立维护 Kafka 集群，配合 `DurabilityBarrier` 与 `PendingTail` 实现安全跨节点接管 |

值得注意的是 `DurabilityBarrier`（持久性屏障）：对于异步确认上传的远端 WAL，Flush 任务在把 `flushed_entry_id` 写入 Manifest 之前，**必须先等待 `DurabilityBarrier::wait(entry_id)` 返回**，确保该水位之前的日志已经真正持久化，否则一旦崩溃重启，Manifest 记录了“已刷盘”但 WAL 序号回退，会导致新写入的数据被错误跳过。

---

## 2.4 Parquet SST 刷盘与 Manifest 版本演进

当冻结的 Immutable MemTable 被后台 `FlushScheduler` 接手后，它会走完以下闭环：

1. **列式转换与去重**：扫描冻结 MemTable，按 `(primary_key, timestamp, sequence desc)` 排序；如果是非追加模式（`append_mode = false`），按配置的 `MergeMode`（`LastRow` 或 `LastNonNull`）折叠重复行，同时给文件打上 `greptimedb.deduped` 标记。
2. **固定 RowGroup 写入 Parquet**：通过 `AccessLayer` 把 Arrow `RecordBatch` 写成标准 Parquet 文件，并在文件 Footer 写入统计信息与主键范围（`min/max primary_key`）。每个 RowGroup 保持固定行数（最后一个除外），以便第 3 章的倒排/全文索引精准用 `row_id` 定位。
3. **Manifest 原子提交**：文件上传对象存储后，**此时查询还看不到它**。直到后台任务构造一个 `RegionEdit`（包含 `files_to_add`、`flushed_entry_id`、`flushed_sequence`），通过 `RegionManifestManager` 追加写入一个新的递增 JSON 版本文件（如 `00000000000000000042.json`），再由 Worker 把新 SST 安装进 `VersionControl` 生成新 `Version`，数据才对外原子可见。每隔一定版本数，Manifest 会生成一次全量 `Checkpoint` 快照并清理旧的增量文件，加快重启恢复速度。

---

## 2.5 核心源码导读

### 2.5.1 `RegionWorkerLoop::run`：单 Region 无锁 Actor 主循环

打开 `src/mito2/src/worker.rs:1416-1510`，可以看到一个典型的 Rust `tokio::select!` 事件驱动 Actor 循环。它把普通写入、批量写入、DDL、全局内存刷盘广播、WAL 压力刷盘通知以及周期性巡检全部收敛到同一个异步循环中：

```rust
// src/mito2/src/worker.rs:1416-1483
    async fn run(&mut self) {
        let init_check_delay = worker_init_check_delay();
        info!(
            "Start region worker thread {}, init_check_delay: {:?}",
            self.id, init_check_delay
        );
        self.last_periodical_check_millis += init_check_delay.as_millis() as i64;

        // 复用请求缓冲区，避免每次循环重复堆分配
        let mut write_req_buffer: Vec<SenderWriteRequest> =
            Vec::with_capacity(self.config.worker_request_batch_size);
        let mut bulk_req_buffer: Vec<SenderBulkRequest> =
            Vec::with_capacity(self.config.worker_request_batch_size);
        let mut ddl_req_buffer: Vec<SenderDdlRequest> =
            Vec::with_capacity(self.config.worker_request_batch_size);
        let mut general_req_buffer: Vec<WorkerRequest> =
            RequestBuffer::with_capacity(self.config.worker_request_batch_size);

        while self.running.load(Ordering::Relaxed) {
            write_req_buffer.clear();
            ddl_req_buffer.clear();
            general_req_buffer.clear();
            let mut bulk_insert_req_num = 0;

            let max_wait_time = self.time_provider.wait_duration(CHECK_REGION_INTERVAL);
            let sleep = tokio::time::sleep(max_wait_time);
            tokio::pin!(sleep);

            tokio::select! {
                // 分支 1：接收发往本 Worker 托管 Region 的读写/DDL/后台完成通知
                request_opt = self.receiver.recv() => {
                    match request_opt {
                        Some(request_with_time) => {
                            let wait_time = request_with_time.created_at.elapsed();
                            self.request_wait_time.observe(wait_time.as_secs_f64());

                            match request_with_time.request {
                                WorkerRequest::Write(sender_req) => write_req_buffer.push(sender_req),
                                WorkerRequest::BatchWrite(sender_reqs) => write_req_buffer.extend(sender_reqs),
                                WorkerRequest::Ddl(sender_req) => ddl_req_buffer.push(sender_req),
                                WorkerRequest::BulkInserts(bulk_insert) => {
                                    bulk_insert_req_num += 1;
                                    self.buffer_bulk_insert_request(bulk_insert, &mut bulk_req_buffer)
                                        .await;
                                }
                                req => general_req_buffer.push(req),
                            }
                        },
                        None => break, // 通道关闭，优雅退出
                    }
                }
                // 分支 2：全局写缓冲触发刷盘或释放内存时，唤醒本 Worker 参与刷盘并恢复被限流的写入
                recv_res = self.flush_receiver.changed() => {
                    if recv_res.is_err() {
                        break;
                    } else {
                        self.maybe_flush_worker();
                        self.handle_stalled_requests().await;
                        continue;
                    }
                }
```

### 2.5.2 `VersionControl` 与不可变 `Version` 快照

在 `src/mito2/src/region/version.rs:50-79` 与 `380-411`，`VersionControl` 用 `RwLock<VersionControlData>` 包裹不可变快照 `Arc<Version>`。注意源码注释里强调的读取顺序：**必须先拿 `Version` 再读 `last_sequence`**，避免在这两步之间发生 Flush/Compaction 导致旧序号数据不可见：

```rust
// src/mito2/src/region/version.rs:50-79
#[derive(Debug)]
pub(crate) struct VersionControl {
    data: RwLock<VersionControlData>,
}

impl VersionControl {
    pub(crate) fn new(version: Version) -> VersionControl {
        let (flushed_sequence, flushed_entry_id) =
            (version.flushed_sequence, version.flushed_entry_id);
        VersionControl {
            data: RwLock::new(VersionControlData {
                version: Arc::new(version),
                last_sequence: flushed_sequence,
                committed_sequence: flushed_sequence,
                last_entry_id: flushed_entry_id,
                is_dropped: false,
            }),
        }
    }

    /// Returns current copy of data.
    pub(crate) fn current(&self) -> VersionControlData {
        self.data.read().unwrap().clone() // 仅增加 Arc 引用计数，微秒级返回快照
    }
}
```

```rust
// src/mito2/src/region/version.rs:380-411
#[derive(Clone, Debug)]
pub(crate) struct Version {
    pub(crate) metadata: RegionMetadataRef,      // Region 当前 Schema（Arc 共享）
    pub(crate) memtables: MemtableVersionRef,    // 活跃 Mutable + 冻结 Immutable MemTable 集合
    pub(crate) ssts: SstVersionRef,              // 按 LSM Level 组织的所有 Parquet SST 文件视图
    pub(crate) flushed_entry_id: EntryId,        // 已刷盘的最大 WAL 条目 ID
    pub(crate) flushed_sequence: SequenceNumber, // 已刷盘的最大序列号
    pub(crate) truncated_entry_id: Option<EntryId>,
    pub(crate) compaction_time_window: Option<Duration>, // TWCS 时间窗口大小
    pub(crate) series_window_seconds: Option<i64>,
    pub(crate) options: RegionOptions,
    pub(crate) pending_tails: Vec<PendingTail>,  // 跨节点接管后尚未异步回放完的 WAL 尾段
}
```

### 2.5.3 `TimeSeriesMemtable` 与 `BulkMemtable` 结构对比

对比 `src/mito2/src/memtable/time_series.rs:215-229` 与 `src/mito2/src/memtable/bulk.rs:462-490`，可以直观看出两种内存缓冲的设计取舍：

```rust
// src/mito2/src/memtable/time_series.rs:215-229
/// Memtable implementation that groups rows by their primary key.
pub struct TimeSeriesMemtable {
    id: MemtableId,
    region_metadata: RegionMetadataRef,
    row_codec: Arc<DensePrimaryKeyCodec>,
    series_set: SeriesSet,          // 内部 RwLock<BTreeMap<Vec<u8>, Arc<RwLock<Series>>>> 按主键聚合时间线
    alloc_tracker: AllocTracker,    // 向全局 WriteBufferManager 精确记账
    max_timestamp: AtomicI64,
    min_timestamp: AtomicI64,
    max_sequence: AtomicU64,
    min_sequence: AtomicU64,
    dedup: bool,
    merge_mode: MergeMode,
    num_rows: AtomicUsize,
}
```

```rust
// src/mito2/src/memtable/bulk.rs:462-490
/// Memtable that ingests and scans parts directly.
pub struct BulkMemtable {
    id: MemtableId,
    config: BulkMemtableConfig,
    parts: Arc<RwLock<BulkParts>>,  // 直接保存 Arrow RecordBatch 形式的 BulkPart / EncodedBulkPart
    metadata: RegionMetadataRef,
    alloc_tracker: Arc<AllocTracker>,
    max_timestamp: AtomicI64,
    min_timestamp: AtomicI64,
    max_sequence: AtomicU64,
    min_sequence: AtomicU64,
    num_rows: AtomicUsize,
    written_bytes: AtomicUsize,
    compactor: Arc<Mutex<MemtableCompactor>>,       // 支持内存内轻量合并，减少小 Part 数量
    compact_dispatcher: Option<Arc<CompactDispatcher>>,
    compacting: Arc<AtomicBool>,
    append_mode: bool,
    merge_mode: MergeMode,
    row_group_size: usize,
    float_field_encoding: FloatFieldEncoding,
}
```

### 2.5.4 `WriteBufferManagerImpl` 内存水位控制与 `RegionEdit` 原子提交

`src/mito2/src/flush.rs:127-169` 展示了全局写缓冲管理器的软/硬双水位设计：

```rust
// src/mito2/src/flush.rs:127-169
#[derive(Debug)]
pub struct WriteBufferManagerImpl {
    /// Write buffer size for the engine.
    global_write_buffer_size: usize,  // 硬水位：超过则 stall 写入
    /// Mutable memtable memory size limit.
    mutable_limit: usize,             // 软水位：默认 global_write_buffer_size / 2，超过即触发异步刷盘
    /// Memory in used (e.g. used by mutable and immutable memtables).
    memory_used: AtomicUsize,
    /// Memory that hasn't been scheduled to free (e.g. used by mutable memtables).
    memory_active: AtomicUsize,
    /// Optional notifier.
    notifier: Option<watch::Sender<()>>, // 刷盘释放内存后广播唤醒所有等待中的 Worker
}
```

而当 Parquet SST 成功写入对象存储后，变更通过 `src/mito2/src/manifest/action.rs:38-50, 87-105` 中的 `RegionMetaAction::Edit(RegionEdit)` 原子持久化到 Manifest：

```rust
// src/mito2/src/manifest/action.rs:38-50
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, Display)]
pub enum RegionMetaAction {
    /// Change region's metadata for request like ALTER
    Change(RegionChange),
    /// Change only region partition expression metadata.
    PartitionExprChange(RegionPartitionExprChange),
    /// Edit region's state for changing options or file list.
    Edit(RegionEdit),
    /// Remove the region.
    Remove(RegionRemove),
    /// Truncate the region.
    Truncate(RegionTruncate),
}
```

```rust
// src/mito2/src/manifest/action.rs:87-105
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct RegionEdit {
    pub files_to_add: Vec<FileMeta>,             // 本次 Flush/Compaction 新增的 SST 元数据
    pub files_to_remove: Vec<FileMeta>,          // 本次 Compaction/TTL 淘汰的旧 SST
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub series_indexes_to_add: Vec<FileMeta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub series_indexes_to_remove: Vec<file::RegionFileId>,
    #[serde(default)]
    pub timestamp_ms: Option<i64>,
    #[serde(with = "humantime_serde")]
    pub compaction_time_window: Option<Duration>,
    pub flushed_entry_id: Option<EntryId>,       // 推进已刷盘 WAL 水位，允许 WAL 安全裁剪
    pub flushed_sequence: Option<SequenceNumber>,
    pub committed_sequence: Option<SequenceNumber>,
    #[serde(flatten)]
    pub wal_recovery: WalRecoveryEdit,
}
```

---

## 2.6 本章小结

- `mito2` 用 **Worker Actor 串行写 + `VersionControl` 无锁快照读**，优雅地解决了多线程高并发时序写入与分析查询的锁冲突问题。
- 外层 `TimePartitions` 配合内层 `TimeSeriesMemtable` / `BulkMemtable`，既能兼容传统逐行写，又能以 Arrow 列式零拷贝吞吐日志与批量遥测流。
- 可插拔的 `LogStore`（RaftEngine / Kafka / ObjectStore WAL）与递增版本号的 Manifest（`RegionEdit` + Checkpoint），让对象存储上的 Parquet SST 具备了完整的 ACID 崩溃恢复能力。

然而，持续刷盘会产生越来越多零散的 Parquet 文件，全表扫描也会越来越慢。下一章我们来看 `mito2` 如何通过 **TWCS 压缩、倒排/全文/布隆过滤索引与 TTL 淘汰** 把 PB 级查询压到亚秒级：[第 3 章：TWCS 压缩、Puffin 多级索引与 TTL 淘汰](./03-compaction-indexing-and-inverted-fulltext.md)。
