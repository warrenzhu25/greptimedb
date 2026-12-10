# 第 1 章：分布式三层架构（Frontend / Datanode / Metasrv）与统一表模型

## 1.1 为什么可观测性需要三层分离架构？

在传统监控体系中，指标存在 Prometheus，日志存在 Elasticsearch，链路存在 Jaeger/Tempo。每套系统都有自己独立的接入协议、分片路由与存储格式。当业务规模扩大到每天数十 TB 的遥测数据时，运维团队不仅要维护三套完全不同的集群，还无法把“某台机器的 CPU 飙升（Metrics）”、“同一秒的错误日志（Logs）”和“慢请求的调用链（Traces）”放在同一条 SQL 里做关联分析。

GreptimeDB 选择了一条彻底的云原生数据库路线：**所有可观测性数据在逻辑上都是带时间索引的二维表，在物理上切分为独立的 `Region`，并由三类职责单一的节点协同工作**：

1. **Frontend（无状态协议网关与查询协调器）**：直接面向客户端，承接 MySQL、PostgreSQL、HTTP、gRPC、Prometheus Remote Write、InfluxDB Line Protocol、OTLP 等十余种协议。它不持久化任何业务数据，只负责鉴权、SQL/PromQL 解析、查询优化、写入路由，以及向 Datanode 下发读写请求。因为无状态，流量洪峰时可以秒级水平扩容。
2. **Datanode（有状态存储与局部计算节点）**：真正掌管数据的节点。每个 Datanode 上运行着一个 `RegionServer`，托管成百上千个 `Region`（分片）。它一方面通过 `mito2` 或 `metric-engine` 将数据写入 WAL、MemTable 并异步刷盘到 S3/OSS 上的 Parquet SST 文件；另一方面内置了轻量级 DataFusion 执行器，能够直接执行 Frontend 下推的过滤、投影与局部聚合，大幅减少网络传输量。
3. **Metasrv（分布式元数据与集群大脑）**：负责集群拓扑管理、表与 Region 的元数据持久化（底层可插拔 Etcd、PostgreSQL 或 MySQL）、Leader 选主、通过双向心跳流给 Datanode 颁发 **Region 租约（Lease）**，以及用可崩溃恢复的分布式 `Procedure` 状态机编排建表、扩缩容、Region 迁移与故障自动切换（Failover）。

除此之外，GreptimeDB 还有一个可选的 **Flownode**（流计算节点，负责持续物化视图与实时聚合），并且所有角色都打包在**同一个二进制 `greptime`** 中。在单机开发或中小规模场景下，直接运行 `greptime standalone start`，它就会在同一个进程里把 Frontend 和嵌入式 Datanode 的 `RegionServer` 直连起来，省去跨网络 RPC 与外部 Etcd 依赖，同时复用 95% 以上的核心代码路径。

```text
                       客户端 (SQL / PromQL / OTLP / InfluxDB / Prometheus)
                                              │
                                              ▼
                       ┌──────────────────────────────────────────────┐
                       │         Frontend (无状态协议网关与协调器)       │
                       │  src/servers (协议解析) + src/frontend (路由)  │
                       └───────────┬───────────────────────┬──────────┘
                                   │ 查表路由 / DDL         │ 读写 RPC / Arrow Flight
                                   ▼                       ▼
              ┌─────────────────────────────────┐  ┌──────────────────────────────────┐
              │   Metasrv (控制面与元数据大脑)   │  │     Datanode (有状态存储与计算)   │
              │  Etcd/PG/MySQL + 心跳租约 + DDL  │◄─┤  RegionServer -> mito2 / metric  │
              └─────────────────────────────────┘  │  WAL + MemTable -> S3 Parquet    │
                         双向心跳 & 租约续期         └──────────────────────────────────┘
```

---

## 1.2 64 位 RegionId：把分片拓扑压进一个整数

在分布式数据库里，一张表的数据通常按时间或主键（如 `host`、`region`、`service_name`）水平切分成多个分片，GreptimeDB 将这种最小调度与存储单元称为 **Region**。

为了避免每次 RPC 或内存索引查询都拼接冗长的字符串路径，GreptimeDB 把 Region 的全局唯一标识设计成了一个紧凑的 64 位无符号整数 `RegionId`：

- **高 32 位：`TableId`** — 全局唯一的表编号（由 Metasrv 的序列分配器单调递增生成），单集群最多支持约 42 亿张表。
- **低 32 位：`RegionNumber`** — 表内的分片编号，它又被进一步拆成两段：
  - **高 8 位：`RegionGroup`** — 区域组编号。这个巧妙的设计专门为复合存储引擎预留：例如 `MetricEngine` 会把同一张物理表的“数据 Region”和“元数据 Region”分别放在不同的 `RegionGroup` 中，通过位运算就能瞬间互相转换，无需额外查表。
  - **低 24 位：`RegionSeq`** — 同组内的分片序号，单表同组最多支持 16,777,215（约 1677 万）个分片。

---

## 1.3 统一数据模型：Metrics、Logs 与 Traces 如何共用一张表？

GreptimeDB 能用同一套底层引擎处理三类截然不同的可观测性数据，秘密在于 `store-api` 定义的**三语义列模型（`SemanticType`）**：

| 语义类型 | 英文名 | 角色定位 | 物理存储与索引行为 |
| :--- | :--- | :--- | :--- |
| **时间索引列** | `Timestamp` | 每张表**必须有且仅有一列**的时间戳 | 作为 LSM-Tree 排序键的最后一维，也是 TWCS 时间窗口分桶与 TTL 淘汰的唯一依据 |
| **主键 / 标签列** | `Tag` | 标识一条时间线或实体的维度属性（如 `host`、`service`） | 组成表的 `primary_key`，写入时按主键 + 时间戳排序并支持去重；默认极适合建立倒排索引 |
| **指标 / 载荷列** | `Field` | 具体的观测值、日志正文或 Span 属性（如 `cpu_usage`、`message`、`duration_ns`） | 不参与主键排序，按 Parquet 列式压缩存储；文本类 Field 可挂载 Tantivy 全文索引或 Bloom Filter |

基于这三种列语义，三类可观测性数据的映射一目了然：
- **Metrics**：`Tag` 存指标标签（如 `job`、`instance`），`Timestamp` 存采集时间，`Field` 存浮点数值或原生直方图（Native Histogram）。面对成千上万指标名时，交由第 5 章介绍的 `MetricEngine` 复用到共享物理表。
- **Logs**：`Timestamp` 存日志时间，`Tag` 存高频过滤维度（如 `service`、`level`），`Field` 存日志原文 `message`（开启全文索引）与 JSON 结构化扩展字段；开启 `append_mode = true` 跳过主键去重，最大化吞吐。
- **Traces**：遵循 OpenTelemetry Span 模型，`Timestamp` 存 Span 开始时间，`Tag` 存 `service_name`、`trace_id` 等，`Field` 存 `span_id`、`parent_span_id`、`duration_nano` 及属性 JSON，同样以只追加（Append-Only）模式高速落盘。

---

## 1.4 核心源码导读

### 1.4.1 单二进制多角色启动入口

打开 `src/cmd/src/bin/greptime.rs:40-74`，可以看到所有节点形态都由同一个 `SubCommand` 枚举分发，并在非 Windows 平台默认启用 `tikv_jemallocator::Jemalloc` 以降低多线程高频分配时的内存碎片：

```rust
// src/cmd/src/bin/greptime.rs:40-74
#[derive(Subcommand)]
enum SubCommand {
    /// Start datanode service.
    #[clap(name = "datanode")]
    Datanode(datanode::Command),       // 启动有状态数据节点

    /// Start flownode service.
    #[clap(name = "flownode")]
    Flownode(flownode::Command),       // 启动流式持续聚合节点

    /// Start frontend service.
    #[clap(name = "frontend")]
    Frontend(frontend::Command),       // 启动无状态多协议前端

    /// Start metasrv service.
    #[clap(name = "metasrv")]
    Metasrv(metasrv::Command),         // 启动元数据与集群协调服务

    /// Start service in standalone mode.
    #[clap(name = "standalone")]
    Standalone(standalone::Command),   // 单机一体模式（Frontend + 内嵌 Datanode）

    /// Execute the cli tools.
    #[clap(name = "cli")]
    Cli(cli::Command),

    /// Manage user credentials.
    #[clap(name = "user")]
    User(user::Command),
}

#[cfg(not(windows))]
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
```

### 1.4.2 Frontend：无状态业务编排容器 `Instance`

在 `src/frontend/src/instance.rs:139-170`，`Instance` 结构体把前端所需的所有无状态组件聚合在一起：查询引擎、语句执行器、写入器、日志 Pipeline 算子、表元数据缓存管理器以及内存限流器。它本身实现了 `servers` crate 定义的各类协议 Handler trait，做到“协议编解码在 `servers`，业务逻辑在 `frontend`”的清晰解耦：

```rust
// src/frontend/src/instance.rs:139-170
#[derive(Clone)]
pub struct Instance {
    server_memory_limiter: ServerMemoryLimiter, // 协议接入与批量转换共享的内存准入池
    frontend_peer_addr: String,
    catalog_manager: CatalogManagerRef,         // 目录与表元数据缓存视图
    pipeline_operator: Arc<PipelineOperator>,   // 日志 Pipeline 执行算子
    statement_executor: Arc<StatementExecutor>, // DDL / DML 语句执行器
    query_engine: QueryEngineRef,               // 嵌入式 DataFusion 查询引擎
    plugins: Plugins,                           // 鉴权、拦截器等可扩展插件容器
    inserter: InserterRef,                      // 写入路由器（分片计算 + 转发 Datanode）
    logical_batcher: Arc<OnceLock<Option<Arc<LogicalTablePendingRowsBatcher>>>>,
    deleter: DeleterRef,
    table_metadata_manager: TableMetadataManagerRef,
    event_recorder: EventRecorderRef,
    slow_query_recorder: EventRecorderRef,
    process_manager: ProcessManagerRef,         // 活跃查询追踪与取消管理
    slow_query_options: SlowQueryOptions,
    influxdb_default_merge_mode: InfluxdbMergeMode,
    trace_ingest_chunk_size: usize,
    trace_aux_cache: otlp::TraceAuxCache,
    trace_aux_limiter: Option<RequestLimiter>,
    otlp_resource_info: bool,
    otlp_store_exemplars: bool,
    suspend: Arc<AtomicBool>,
    promql_rollup_cache: Option<Arc<PromqlRollupCache>>, // 可选的 PromQL 范围查询结果缓存
}
```

### 1.4.3 Datanode：`RegionServer` 与统一的 `RegionEngine` 契约

每个 Datanode 的核心是 `src/datanode/src/region_server.rs:117-128` 中的 `RegionServer`，它按 `RegionId` 路由到对应的存储引擎（如 `mito2`、`metric`、`file`）：

```rust
// src/datanode/src/region_server.rs:117-128
#[derive(Clone)]
pub struct RegionServer {
    inner: Arc<RegionServerInner>,        // 内部维护 engines 注册表、region 映射与并发查询信号量
    flight_compression: FlightCompression,// Arrow Flight 流传输压缩策略
    suspend: Arc<AtomicBool>,             // 维护态挂起标志
}

pub struct RegionStat {
    pub region_id: RegionId,
    pub engine: String,                   // 引擎名，如 "mito" 或 "metric"
    pub role: RegionRole,                 // Leader / Follower / DowngradingLeader / StagingLeader
}
```

所有存储引擎都必须实现 `src/store-api/src/region_engine.rs:1588-1680` 中定义的 `RegionEngine` trait。这种面向接口的抽象让 Datanode 可以无缝同时托管 `MitoEngine`（通用时序/日志/链路）、`MetricEngine`（高基数指标复用）和 `FileEngine`（外部文件表）：

```rust
// src/store-api/src/region_engine.rs:1587-1631
#[async_trait]
pub trait RegionEngine: Send + Sync {
    /// Name of this engine
    fn name(&self) -> &str;

    /// Captures a local view of an open region and its persisted indexes.
    fn index_snapshot(
        &self,
        region_id: RegionId,
    ) -> Result<Box<dyn crate::index_snapshot::RegionIndexSnapshot>, BoxedError> {
        // ... 默认返回 Unsupported
    }

    /// Handles batch open region requests.
    async fn handle_batch_open_requests(
        &self,
        parallelism: usize,
        requests: Vec<(RegionId, RegionOpenRequest)>,
    ) -> Result<BatchResponses, BoxedError> {
        let semaphore = Arc::new(Semaphore::new(parallelism)); // 限制批量打开 Region 时的并发度，防止打爆 I/O
        let mut tasks = Vec::with_capacity(requests.len());

        for (region_id, request) in requests {
            let semaphore_moved = semaphore.clone();

            tasks.push(async move {
                let _permit = semaphore_moved.acquire().await.unwrap();
                let result = self
                    .handle_request(region_id, RegionRequest::Open(request))
                    .await;
                (region_id, result)
            });
        }

        Ok(join_all(tasks).await)
    }
```

### 1.4.4 Metasrv：可插拔后端与集群协调中枢

`Metasrv` 本身并不实现 Raft 存储，而是将持久化委托给支持强一致性的 `KvBackend`（生产默认 Etcd，也支持 PostgreSQL 和 MySQL），并在 Leader 节点上叠加一层 `LeaderCachedKvBackend` 缓存加速读取。详见 `src/meta-srv/src/metasrv.rs:99-113` 与 `593-639`：

```rust
// src/meta-srv/src/metasrv.rs:99-113
#[derive(Clone, Debug, PartialEq, Serialize, Default, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum BackendImpl {
    // Etcd as metadata storage.
    #[default]
    EtcdStore,       // 生产默认：基于 Etcd Raft 保证强一致与选主
    // In memory metadata storage - mostly used for testing.
    MemoryStore,     // 内存后端：用于单测与开发
    #[cfg(feature = "pg_kvbackend")]
    PostgresStore,   // 可选 PostgreSQL 后端，降低已有 PG 团队的运维成本
    #[cfg(feature = "mysql_kvbackend")]
    MysqlStore,      // 可选 MySQL 后端
}
```

```rust
// src/meta-srv/src/metasrv.rs:593-639
pub struct Metasrv {
    node_expiry_listener: Arc<NodeExpiryListener>,
    state: StateRef,                                    // Leader / Follower 状态机
    started: Arc<AtomicBool>,
    start_time_ms: u64,
    options: MetasrvOptions,
    in_memory: ResettableKvBackendRef,                  // 仅 Leader 内存态（心跳统计与临时租约），切主即清空
    kv_backend: KvBackendRef,                           // 持久化元数据后端（Etcd / PG / MySQL）
    leader_cached_kv_backend: Arc<LeaderCachedKvBackend>,
    meta_peer_client: MetaPeerClientRef,
    selector: SelectorRef,                              // Datanode 调度选择器（轮询 / 负载均衡 / 租约感知）
    selector_ctx: SelectorContext,
    flow_selector: SelectorRef,
    handler_group: RwLock<Option<HeartbeatHandlerGroupRef>>, // 心跳处理责任链
    handler_group_builder: Mutex<Option<HeartbeatHandlerGroupBuilder>>,
    leadership_change_notifier: Mutex<Option<LeadershipChangeNotifier>>,
    election: Option<ElectionRef>,                      // 选主组件
    procedure_manager: ProcedureManagerRef,             // 持久化分布式状态机引擎（建表/迁移/扩缩容）
    mailbox: MailboxRef,                                // 向 Datanode/Frontend 下发指令的双向邮箱
    ddl_manager: DdlManagerRef,
    wal_provider: WalProviderRef,
    table_metadata_manager: TableMetadataManagerRef,
    // ... 以及 region_migration_manager、region_supervisor_ticker、cache_invalidator、gc_ticker 等后台守护器
}
```

### 1.4.5 `RegionId` 位编码与 `RegionMetadata` 统一表定义

最后来看贯穿整个系统的两个核心数据结构：`src/store-api/src/storage/descriptors.rs:41-94` 中的 `RegionId`，以及 `src/store-api/src/metadata.rs:53-61, 154-194` 中的 `ColumnMetadata` / `RegionMetadata`：

```rust
// src/store-api/src/storage/descriptors.rs:41-94
/// ```plaintext
/// 63                                  31         23                  0
/// ┌────────────────────────────────────┬──────────┬──────────────────┐
/// │          Table Id(32)              │ Group(8) │   Sequence(24)   │
/// └────────────────────────────────────┴──────────┴──────────────────┘
///                                         Region Number(32)
/// ```
#[derive(Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RegionId(#[serde(deserialize_with = "str_or_u64")] u64);

impl RegionId {
    /// Construct a new [RegionId] from table id and region number.
    pub const fn new(table_id: TableId, region_number: RegionNumber) -> RegionId {
        RegionId(((table_id as u64) << 32) | region_number as u64)
    }

    pub const fn table_id(&self) -> TableId {
        (self.0 >> 32) as TableId
    }

    pub const fn region_group(&self) -> RegionGroup {
        ((self.region_number() & REGION_GROUP_MASK) >> 24) as RegionGroup
    }

    pub const fn region_sequence(&self) -> RegionSeq {
        self.region_number() & REGION_SEQ_MASK
    }
}
```

```rust
// src/store-api/src/metadata.rs:53-61
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ColumnMetadata {
    /// Schema of this column. Is the same as `column_schema` in [SchemaRef].
    pub column_schema: ColumnSchema,   // 列名、Arrow 数据类型、是否可空、索引选项等
    /// Semantic type of this column (e.g. tag or timestamp).
    pub semantic_type: SemanticType,   // Tag / Field / Timestamp 三语义之一
    /// Immutable and unique id of a region.
    pub column_id: ColumnId,           // 列在 Region 内的不可变数字 ID，支持无痛改名与 Schema 演进
}
```

```rust
// src/store-api/src/metadata.rs:154-194
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct RegionMetadata {
    #[serde(skip)]
    pub schema: SchemaRef,
    #[serde(skip)]
    time_index: ColumnId,                       // 唯一的时间索引列 ID
    #[serde(skip)]
    id_to_index: HashMap<ColumnId, usize>,
    pub column_metadatas: Vec<ColumnMetadata>,  // 与 schema 一一对应的列元数据
    pub primary_key: Vec<ColumnId>,             // Tag 主键列 ID 列表（决定 LSM 排序顺序）
    pub region_id: RegionId,
    pub schema_version: u64,                    // 每次 ALTER 递增的版本号
    pub primary_key_encoding: PrimaryKeyEncoding, // Dense（稠密）或 Sparse（稀疏，MetricEngine 默认）
    pub partition_expr: Option<String>,         // 分区表达式 JSON，用于分区裁剪与 Repartition
    #[serde(skip)]
    pub partition_expr_version: u64,
}
```

---

## 1.5 本章小结

- GreptimeDB 通过 **Frontend（无状态协议与路由）+ Datanode（有状态 Region 存储与局部计算）+ Metasrv（强一致控制面与租约管理）** 的三层分工，同时兼顾了写入扩展性、存算分离成本优势与强一致元数据语义。
- 64 位 `RegionId` 用一次位运算就能编码表 ID、区域组与分片序号，为 `MetricEngine` 等复合引擎打下基础。
- 基于 `Timestamp / Tag / Field` 三种 `SemanticType`，Metrics、Logs、Traces 全部统一在标准关系表模型之下。

下一章，我们将深入 Datanode 的心脏——[第 2 章：`mito2` 存储引擎内幕：LSM-Tree、MemTable、WAL 与 Parquet SST](./02-mito2-storage-engine-lsm-and-parquet.md)。
