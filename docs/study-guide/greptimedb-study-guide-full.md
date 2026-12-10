# GreptimeDB 原理与源码导读（完整单页版）

> 本文件由分章文档自动汇总，方便在 GitHub 浏览器中一页到底连续阅读。需要离线或 Kindle 阅读可下载 [greptimedb-study-guide-zh-CN.epub](greptimedb-study-guide-zh-CN.epub)。

## 目录

- [GreptimeDB 深度解析：原理博客、核心源码导读与术语表](#part-0)
- [第 1 章：分布式三层架构（Frontend / Datanode / Metasrv）与统一表模型](#part-1)
- [第 2 章：`mito2` 存储引擎内幕：LSM-Tree、MemTable、WAL 与 Parquet SST](#part-2)
- [第 3 章：TWCS 压缩、Puffin 多级索引与 TTL 淘汰](#part-3)
- [第 4 章：嵌入式 DataFusion 查询引擎、原生 PromQL 算子与分布式执行](#part-4)
- [第 5 章：多协议接入、日志 Pipeline 与 MetricEngine 宽表复用](#part-5)
- [第 6 章：GreptimeDB vs. OpenObserve 深度架构对比与 Rust 工程启示](#part-6)
- [附录：GreptimeDB 核心术语大白话词典（Glossary）](#part-7)

---

<a id="part-0"></a>

## GreptimeDB 深度解析：原理博客、核心源码导读与术语表

这是一套面向后端工程师、可观测性与时序数据库开发者以及 Rust 系统学习者的 **GreptimeDB 深度研读指南**。全书基于克隆到本地的 GreptimeDB `v1.4.0-alpha.0`（commit `5949d8c`，Rust Edition 2024，77 个 Cargo workspace crate）真实源码编写，每一处架构论断、文件路径、行号与核心代码片段都与仓库源码一一对应。

GreptimeDB 的核心命题可以用一句话概括：**以自研的云原生 LSM-Parquet 存储引擎 `mito2` 为基石，配合无状态多协议网关 `Frontend`、分布式元数据协调层 `Metasrv` 与嵌入式 `Apache DataFusion` 查询引擎，用“万物皆表（Time-Series Table）”的统一数据模型，把 Metrics（指标）、Logs（日志）与 Traces（链路追踪）收敛进同一套支持 SQL 与原生 PromQL 的云原生可观测性数据库。**

---

## 阅读路线图

建议按顺序通读。每一章均遵循“**先用通俗中文讲透设计动机与完整原理，再结合真实源码逐行导读**”的结构：

| 章节 | 文件 | 核心主题 | 建议前置知识 |
| :--- | :--- | :--- | :--- |
| 第 1 章 | [01-architecture-frontend-datanode-metasrv.md](./01-architecture-frontend-datanode-metasrv.md) | 分布式三层架构（Frontend / Datanode / Metasrv）、64 位 RegionId 分片模型与统一指标/日志/链路表模型 | 基础分布式系统概念 |
| 第 2 章 | [02-mito2-storage-engine-lsm-and-parquet.md](./02-mito2-storage-engine-lsm-and-parquet.md) | `mito2` 存储引擎内幕：Region Worker Actor 循环、MemTable、WAL（RaftEngine / Kafka）、Parquet SST 刷盘与 Manifest 版本演进 | 了解 LSM-Tree 与 WAL |
| 第 3 章 | [03-compaction-indexing-and-inverted-fulltext.md](./03-compaction-indexing-and-inverted-fulltext.md) | 时间窗口压缩策略（TWCS）、倒排索引（FST + RoaringBitmap）、Tantivy 全文索引、Puffin 布隆过滤跳数索引与 TTL 淘汰 | 倒排索引与布隆过滤器基础 |
| 第 4 章 | [04-query-engine-datafusion-and-promql.md](./04-query-engine-datafusion-and-promql.md) | 嵌入式 DataFusion 查询引擎、原生 PromQL 规划器与自定义算子（`InstantManipulate` / `RangeManipulate` / `SeriesDivide`）、Substrait + Arrow Flight 分布式执行 | SQL 执行计划与 PromQL 基础 |
| 第 5 章 | [05-ingestion-protocols-logs-pipelines-and-traces.md](./05-ingestion-protocols-logs-pipelines-and-traces.md) | 多协议写入网关（Prometheus / InfluxDB / OTLP / MySQL / PostgreSQL）、日志 Pipeline 预处理引擎与高基数指标宽表引擎 `MetricEngine` | OpenTelemetry 与时序建模基础 |
| 第 6 章 | [06-greptimedb-vs-openobserve-and-lessons.md](./06-greptimedb-vs-openobserve-and-lessons.md) | 深度横向架构对比：**GreptimeDB vs. OpenObserve**，以及可复用的大规模 Rust 数据库工程实践 | 读完前 5 章 |
| 附录 | [glossary.md](./glossary.md) | TSDB / LSM / Region / TWCS / Puffin / DataFusion / Rust 异步工程大白话术语表 | 随时查阅 |

---

## 仓库目录全景图

GreptimeDB 采用高度模块化的 Cargo Workspace（定义在根目录 `Cargo.toml:1-85`），核心 crate 位于 `src/` 下，按职责清晰分层：

| 目录 / Crate | 核心职责 | 对应章节 |
| :--- | :--- | :--- |
| `src/cmd/` | 单一二进制总入口 `greptime`：支持 `standalone` / `frontend` / `datanode` / `metasrv` / `flownode` 子命令与 Jemalloc 全局分配器 | 第 1 章 |
| `src/frontend/` | 无状态协调与路由层 `Instance`：鉴权、SQL/PromQL 解析入口、写入路由与分布式查询发起 | 第 1、5 章 |
| `src/servers/` | 协议网关与网络 I/O：HTTP、gRPC/Arrow Flight、MySQL、PostgreSQL、Prometheus Remote Write、InfluxDB、OTLP | 第 1、5 章 |
| `src/datanode/` | 有状态数据节点 `RegionServer`：托管 Region 引擎、执行局部读/写与接收下推的 Substrait 执行计划 | 第 1、4 章 |
| `src/meta-srv/` & `src/common/meta/` | 分布式控制面 `Metasrv`：元数据持久化（Etcd/PG/MySQL）、选主、心跳租约与分布式 Procedure 状态机 | 第 1 章 |
| `src/store-api/` | 存储引擎契约层：`RegionEngine` trait、`RegionId` 位编码、`RegionMetadata` 与 `SemanticType` 定义 | 第 1、2 章 |
| `src/mito2/` & `src/mito-codec/` | 核心云原生时序存储引擎：Worker Actor、MemTable、WAL、Parquet SST、TWCS Compaction 与 Manifest 版本管理 | 第 2、3 章 |
| `src/log-store/` | WAL 抽象与实现：本地 `RaftEngine`（`raft-engine`）与分布式 Kafka（`rskafka`） | 第 2 章 |
| `src/index/` & `src/puffin/` | 旁路索引库与容器：FST 倒排索引、Tantivy 全文索引、Bloom Filter 跳数索引与 Iceberg Puffin 打包格式 | 第 3 章 |
| `src/query/` & `src/promql/` | 查询引擎：嵌入式 `DataFusion 55.1`、`MergeScan` 分布式计划、`PromqlPlanner` 与 PromQL 自定义物理算子 | 第 4 章 |
| `src/common/substrait/` | 逻辑计划跨节点序列化：将含自定义扩展算子的 DataFusion `LogicalPlan` 编码为 Substrait 发往 Datanode | 第 4 章 |
| `src/pipeline/` | 声明式日志预处理引擎：YAML Pipeline、Dissect/Grok/Date/VRL 处理器与动态建表映射 | 第 5 章 |
| `src/metric-engine/` | 高基数指标物理复用引擎：将成千上万逻辑指标表复用到同一对物理 Mito2 Region（Data + Metadata） | 第 5 章 |
| `src/flow/` & `src/standalone/` | `flow` 负责持续物化视图流计算；`standalone` 将 Frontend 与本地 Datanode 零网络开销直连为单机模式 | 第 1 章 |

---

## GreptimeDB 与主流开源方案对比

在深入源码前，先从存储介质、物理布局、查询语言与运维模型几个维度，给 GreptimeDB 标出清晰的技术坐标：

| 维度 | GreptimeDB | OpenObserve | Prometheus | VictoriaMetrics | ClickHouse | Rudis（内存型 KV） |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **核心定位** | 统一可观测性数据库（Metrics/Logs/Traces） | 统一可观测性平台（Logs/Metrics/Traces/Profiles） | 云原生指标监控与告警引擎 | 高性能指标时序数据库 | 通用实时 OLAP 分析引擎 | 内存键值/缓存引擎 |
| **存储引擎架构** | 有状态 Region LSM（`mito2`）+ S3 Parquet + RaftEngine/Kafka WAL | 无状态 Ingester 缓冲 + S3 Parquet/Vortex + 元数据表 | 本地单机 TSDB（2 小时 Block + 内存 Head） | 自研 MergeTree 变体（按月分区列存） | MergeTree 家族（本地 NVMe / 分层 S3） | 纯内存数据结构（Hash/Skiplist） |
| **元数据协调** | 独立 `Metasrv`（Etcd/PG/MySQL + 心跳租约 + Procedure） | 元数据 DB（PG/SQLite）+ NATS/gRPC 集群发现 | 无（单机自治；集群需配 Thanos/Mimir） | vmstorage 独立分片 + vminsert/vmselect 无状态路由 | ClickHouse Keeper（Raft）+ ZooKeeper 协议 | 单机或主从/哨兵 |
| **查询语言** | 标准 SQL + 原生 PromQL（嵌入 DataFusion 算子）+ TQL | 标准 SQL + 原生 PromQL | PromQL | MetricsQL（PromQL 超集） | ClickHouse SQL | Redis 协议命令 |
| **索引体系** | Puffin 容器统一封装：倒排（FST）+ 全文（Tantivy）+ Bloom Filter | Tantivy Puffin 倒排 + 独立 SBBF（`.bf`） | 内存倒排索引（Posting List） | 倒排索引（Tag → TSID） | 主键稀疏索引 + 跳数索引（Bloom/MinMax/Ngram） | 内存哈希表 O(1) |
| **典型写放大与延迟** | 低延迟（本地/Kafka WAL 落盘即确认，异步刷 S3 Parquet） | 低延迟（本地 WAL + 周期刷 S3 Parquet） | 极低（内存 Head + 本地 WAL） | 极低（本地盘顺序写） | 中等（依赖客户端批量写入避免过多 Part） | 亚毫秒级（纯内存） |
| **多模态统一程度** | 极高（一套表模型 + `MetricEngine` + Log Pipeline） | 极高（统一 Stream + VRL Pipeline） | 仅 Metrics | 仅 Metrics（日志另起 VictoriaLogs） | 需用户自行建表与维护 Schema/TTL | 仅 KV 缓存 |

> 抓住这张对比表中的关键差异，就能理解 GreptimeDB 独特的架构位置：**它没有走 Prometheus/VictoriaMetrics 的“纯本地盘专有指标格式”老路，也没有完全退化为“纯无状态扫描对象存储文件”的数据湖查询层，而是在对象存储 Parquet 之上完整构建了一套具备 Region 租约、LSM 合并、多级索引与原生 PromQL DataFusion 算子的分布式数据库内核。**

准备好之后，请翻开 [第 1 章：分布式三层架构与统一表模型](./01-architecture-frontend-datanode-metasrv.md)。


---

<a id="part-1"></a>

## 第 1 章：分布式三层架构（Frontend / Datanode / Metasrv）与统一表模型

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


---

<a id="part-2"></a>

## 第 2 章：`mito2` 存储引擎内幕：LSM-Tree、MemTable、WAL 与 Parquet SST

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


---

<a id="part-3"></a>

## 第 3 章：TWCS 压缩、Puffin 多级索引与 TTL 淘汰

## 3.1 为什么时序引擎必须使用 TWCS，而不是普通 Leveled Compaction？

在通用 KV 存储（如 RocksDB）中，默认采用 **Leveled Compaction（分层压缩）**：L0 刷盘文件不断与 L1、L2、L3 的键范围合并重写。然而在时序场景下，数据是按时间源源不断追加、且按时间成批过期（TTL）的：

- 如果把昨天的数据和今天的数据混在同一个大文件里，**TTL 到期时就无法直接删除整个文件**，必须读取重写来剔除过期行，造成灾难性的写放大。
- 历史冷数据写入完成后几乎不再变动，却会因为新数据不断下推而被反复重写。

GreptimeDB 在 `mito2` 中默认采用源自 Cassandra 的 **TWCS（Time-Window Compaction Strategy，时间窗口压缩策略）**，并针对云原生 Parquet 做出了精细增强：

1. **按时间窗口分桶**：把所有 SST 文件按照时间索引归入互不重叠的固定时间窗口（例如 1 小时或 1 天；若用户未显式配置，`mito2` 会根据写入跨度自动推断 `infer_time_bucket`）。**窗口之间绝不跨窗口合并**。
2. **区分“活跃窗口”与“非活跃历史窗口”**：
   - **活跃窗口（Active Window）**：当前正在持续写入的最新时间窗口。刚刷盘的小文件落在 L0，当数量达到阈值时优先触发 `L0Merge` 合并到 L1；当 L1 文件数继续增长则触发 `FileReduction` 控制文件碎片数，且支持 `max_output_file_size` 限制单文件大小，防止生成几 GB 的巨型 Parquet 影响并行读取。
   - **非活跃窗口（Inactive Window）**：已经封口的历史时间窗口。如果存在乱序迟到数据（Late Data）落入旧窗口，TWCS 会通过 `OverlapResolution` 将重叠区间合并消解，合并完成后该历史窗口便彻底“冻结”，再也不会产生任何写放大。
3. **零写放大的整文件 TTL 淘汰**：当一个 SST 文件的最大时间戳都早于 `now - ttl` 时，Compaction Picker 只需把它放进 `expired_ssts` 列表，通过一次 Manifest `RegionEdit` 从元数据中摘除，再由后台 GC 异步删除对象存储文件——**整个淘汰过程零磁盘读取、零文件重写**。

> **工程细节**：当表开启了 `MergeMode::LastNonNull`（相同主键+时间戳时保留每个列的最新非空值）时，跨越多个窗口的文件可能互相影响最终字段值。因此 `src/mito2/src/compaction/picker.rs` 会用 `LastNonNullPicker` 包装 `TwcsPicker`，确保跨窗口合并语义的绝对正确。

---

## 3.2 Puffin 统一索引容器：告别“小文件风暴”

如果为每个 Parquet SST 的每一列都单独在 S3 上存一个倒排索引文件、一个全文索引文件和一个布隆过滤器文件，对象存储的 `PUT/GET/LIST` 请求数会瞬间爆炸（即云原生数据库最忌讳的“小文件风暴”）。

GreptimeDB 采纳了 **Apache Iceberg Puffin 文件规范**（实现在 `src/puffin/`），为每个 Parquet SST 文件配套生成**唯一一个 `.puffin` 旁路索引容器文件**：

```text
一个 Parquet SST (file_id.parquet)  <== 1 : 1 ==>  一个 Puffin 索引容器 (file_id.puffin)
                                                    ┌──────────────────────────────────┐
                                                    │ Magic Header ("PFA1")            │
                                                    ├──────────────────────────────────┤
                                                    │ Blob 0: Inverted Index (FST+BM)  │
                                                    │ Blob 1: Fulltext Index (Tantivy) │
                                                    │ Blob 2: Bloom Filter (fastbloom) │
                                                    │ ...                              │
                                                    ├──────────────────────────────────┤
                                                    │ Footer (JSON BlobMetadata 列表)  │
                                                    │  - blob_type / offset / length   │
                                                    │  - compression_codec (LZ4/Zstd)  │
                                                    │  - properties (如分词器配置)      │
                                                    └──────────────────────────────────┘
```

查询引擎只需发起一次 Range GET 读取 Puffin Footer，就能拿到所有索引 Blob 的精确偏移量与长度，按需局部拉取对应的索引段（并支持 LZ4/Zstd 压缩和本地文件缓存）。

---

## 3.3 三驾马车：倒排索引、Tantivy 全文索引与 Bloom Filter 跳数索引

GreptimeDB 在 `src/index/` 中为不同基数与查询形态提供了三种互补的索引引擎，全部封装在 Puffin 容器内：

| 索引类型 | 源码路径 | 核心数据结构 | 最适用场景 | 剪枝粒度 |
| :--- | :--- | :--- | :--- | :--- |
| **倒排索引（Inverted Index）** | `src/index/src/inverted_index/` | **FST**（有限状态转换器）+ **RoaringBitmap** + `null_bitmap` | 中低基数 Tag 列（如 `host`、`status_code`、`service`）的等值、范围、正则与 `IN` 过滤 | 按固定大小 Segment（对应 Parquet RowGroup 切片）精准定位行号 |
| **全文索引（Fulltext Index）** | `src/index/src/fulltext_index/` | **Tantivy** 倒排库（内置英文 `SimpleTokenizer` 与中文 `JiebaTokenizer`） | 日志正文 `message`、异常堆栈等非结构化长文本的关键词检索与短语匹配 | 精准返回命中的文档/行号，跳过绝大部分不相关 RowGroup |
| **布隆过滤器（Skipping Bloom Filter）** | `src/index/src/bloom_filter/` | **`fastbloom`**（512 位分块，`SEED = 42`，支持预哈希 `PrehashedBloomFilter`） | 超高基数列（如 `trace_id`、`user_id`、`request_id`），建倒排索引膨胀太大但点查极多 | 块级快速否定（判定“绝对不存在”则整块跳过） |

为什么倒排索引选择 **FST（`fst::Map`）** 而不是普通的 HashMap？因为 FST 是前缀和后缀都高度压缩的确定性有限状态自动机：
1. 相同前缀的标签值（如 `pod-us-east-1-001`、`pod-us-east-1-002`）共享路径，内存与磁盘体积压缩数倍；
2. 天然有序，因此不仅支持 O(L) 等值查找，还直接支持前缀查询、范围查询和正则表达式自动机交集（`regex-automata`）查询！

---

## 3.4 核心源码导读

### 3.4.1 TWCS 调度优先级与候选窗口物化

打开 `src/mito2/src/compaction/twcs.rs:53-89, 110-160`，可以看到 TWCS 如何把每个时间窗口内的合并任务按优先级划分为 `L0Merge -> FileReduction -> OverlapResolution` 三类，并在后台线程池（`spawn_blocking_compact`）里判断是否可以安全物理清除已删除的墓碑行（`filter_deleted`）：

```rust
// src/mito2/src/compaction/twcs.rs:53-82
/// Scheduling priority of a window's pick. Earlier classes are scheduled first,
/// and newer windows first within a class.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) enum PickClass {
    /// Merges L0 files, which also absorbs late data of inactive windows.
    L0Merge,            // 最高优先级：合并刚刷盘的 L0 碎片，并吸收历史窗口的迟到数据
    /// Merges files to reduce the window's file count.
    FileReduction,      // 次优先级：控制单个窗口内 L1 文件总数
    /// Merges files of an inactive window to resolve their overlaps.
    OverlapResolution,  // 第三优先级：消解非活跃历史窗口内的主键/时间重叠
}

/// Compaction inputs picked for one window.
#[derive(Clone, Debug)]
pub(crate) struct WindowPick {
    pub(crate) class: PickClass,
    branch: &'static str,
    pub(crate) inputs: Vec<FileHandle>,
    found_runs: usize,
}
```

```rust
// src/mito2/src/compaction/twcs.rs:113-158
    pub(crate) async fn finish(self) -> Result<PickerOutput> {
        common_runtime::spawn_blocking_compact(move || {
            let outputs = self
                .candidates
                .into_iter()
                .rev()
                .map(|candidate| {
                    let WindowCandidate { window, pick } = candidate;
                    let files = &self.windows[&window];
                    // 仅当非追加模式、且当前选中文件与其他窗口/同窗口未选中文件均无重叠时，
                    // 才允许物理丢弃 Delete 墓碑，避免历史版本“复活”
                    let filter_deleted = !self.append_mode
                        && !window_has_overlap(files, &self.windows)
                        && !selected_overlaps_unselected(
                            &pick.inputs,
                            files,
                            &self.primary_key_mapper,
                        );
                    CompactionOutput {
                        output_level: LEVEL_COMPACTED,
                        inputs: pick.inputs,
                        filter_deleted,
                        output_time_range: None,
                    }
                })
                .collect();
            PickerOutput {
                outputs,
                expired_ssts: self.expired_ssts, // 同时携带本轮巡检发现的 TTL 过期文件
                time_window_size: self.time_window_size,
                max_file_size: self
                    .max_output_file_size
                    .filter(|size| *size > 0)
                    .map(|size| size as usize),
            }
        })
        .await
        .context(JoinSnafu)
    }
```

### 3.4.2 零重写 TTL 过期文件筛选与 Picker 选择

在 `src/mito2/src/compaction/picker.rs:126-152, 180-193`，`get_expired_ssts` 仅检查每个 SST 的元数据时间范围即可完成整文件过期判定；而 `new_picker` 则负责在 `StrictWindow`、`TWCS` 以及 `LastNonNullPicker` 之间做装配：

```rust
// src/mito2/src/compaction/picker.rs:126-152
pub fn new_picker(
    compact_request_options: &compact_request::Options,
    region_options: &RegionOptions,
    max_background_tasks: Option<usize>,
    time_range: Option<TimestampRange>,
    manual: bool,
) -> Arc<dyn Picker> {
    if let compact_request::Options::StrictWindow(window) = compact_request_options {
        let window = if window.window_seconds == 0 {
            None
        } else {
            Some(window.window_seconds)
        };
        Arc::new(WindowedCompactionPicker::new(window).with_time_range(time_range)) as Arc<_>
    } else {
        let picker = new_twcs_picker(region_options, max_background_tasks, time_range, manual);
        if region_options.merge_mode() == MergeMode::LastNonNull {
            // LastNonNull 语义可能跨窗口/跨层级生效，因此用专用 Picker 包裹 TWCS
            Arc::new(LastNonNullPicker::new(picker))
        } else {
            Arc::new(picker)
        }
    }
}
```

```rust
// src/mito2/src/compaction/picker.rs:180-193
/// Finds all expired SSTs across levels.
pub(super) fn get_expired_ssts(
    levels: &[LevelMeta],
    ttl: Option<TimeToLive>,
    now: Timestamp,
) -> Vec<FileHandle> {
    let Some(ttl) = ttl else {
        return vec![];
    };

    levels
        .iter()
        .flat_map(|l| l.get_expired_files(&now, &ttl).into_iter())
        .collect()
}
```

### 3.4.3 倒排索引、Tantivy 全文索引与 `fastbloom` 跳数索引实现

1. **倒排索引布局**（`src/index/src/inverted_index.rs:20` 与 `src/index/src/inverted_index/format.rs:15-45`）：
每个列的倒排索引按 `null_bitmap | bitmap_0 ... bitmap_n | fst` 顺序紧凑排列，末尾紧跟 Protobuf 编码的 `InvertedIndexMetas` Footer，词典类型为 `pub type FstMap = fst::Map<Vec<u8>>;`。

2. **Tantivy 全文索引分词配置**（`src/index/src/fulltext_index.rs:33-66`）：
支持英文 `SimpleTokenizer` 与中文结巴分词 `JiebaTokenizer`，并通过 Puffin `BlobMetadata.properties` 持久化分词配置，保证写入与查询的分词规则绝对一致：

```rust
// src/index/src/fulltext_index.rs:33-66
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Config {
    pub analyzer: Analyzer,
    pub case_sensitive: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum Analyzer {
    #[default]
    English,
    Chinese,
}

impl Config {
    fn build_tantivy_tokenizer(&self) -> TokenizerManager {
        let mut builder = match self.analyzer {
            Analyzer::English => TextAnalyzer::builder(SimpleTokenizer::default()).dynamic(),
            Analyzer::Chinese => TextAnalyzer::builder(JiebaTokenizer::new()).dynamic(),
        };

        if !self.case_sensitive {
            builder = builder.filter_dynamic(LowerCaser); // 默认忽略大小写
        }

        let tokenizer = builder.build();
        let tokenizer_manager = TokenizerManager::new();
        tokenizer_manager.register("default", tokenizer);
        tokenizer_manager
    }
}
```

3. **预哈希分块布隆过滤器**（`src/index/src/bloom_filter.rs:23-60`）：
通过固定种子 `SEED = 42` 与 `PrehashedBloomFilter`（512 位块大小，对齐 CPU 缓存行），让写入构建路径只需算一次哈希即可填充多个块级过滤器，同时保证与读取端按原始字节探测的位图 100% 一致：

```rust
// src/index/src/bloom_filter.rs:23-60
/// The seed used for the Bloom filter.
pub const SEED: u128 = 42;

static ELEMENT_HASHER: LazyLock<fastbloom::DefaultHasher> =
    LazyLock::new(|| fastbloom::DefaultHasher::seeded(&SEED.to_be_bytes()));

pub fn element_hash(elem: &[u8]) -> u64 {
    ELEMENT_HASHER.hash_one(elem)
}

/// A persisted bloom filter probed by [`element_hash`] values.
pub type PrehashedBloomFilter = fastbloom::BloomFilter<512, PrehashedBuildHasher>;
```

4. **Puffin Blob 元数据与统一打包**（`src/puffin/src/blob_metadata.rs:22-69` 与 `src/mito2/src/sst/index.rs:103-106`）：
所有索引在 `mito2` 中共享同一套 Puffin 生命周期管理，并以统一的 `blob_type` 区分（`inverted` / `fulltext` / `bloom` / `extension`）：

```rust
// src/puffin/src/blob_metadata.rs:22-69
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Builder)]
#[serde(rename_all = "kebab-case")]
pub struct BlobMetadata {
    #[serde(rename = "type")]
    pub blob_type: String,                            // 索引类型标识
    #[builder(default)]
    #[serde(default, rename = "fields")]
    pub input_fields: Vec<i32>,
    #[builder(default)]
    #[serde(default)]
    pub snapshot_id: i64,
    #[builder(default)]
    #[serde(default)]
    pub sequence_number: i64,
    pub offset: i64,                                  // Blob 在 .puffin 文件中的起始字节偏移
    pub length: i64,                                  // Blob 压缩后的字节长度
    #[builder(default)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression_codec: Option<CompressionCodec>,  // LZ4 或 Zstd
    #[builder(default)]
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub properties: HashMap<String, String>,          // 携带分词器、JSON 路径等扩展属性
}
```

---

## 3.5 本章小结

- **TWCS** 用“按时间窗口分桶 + 永不跨窗合并”的方式，把历史冷数据彻底冻结，并让 **TTL 淘汰退化为纯粹的元数据摘除与整文件删除**。
- **Puffin 容器** 将倒排索引、Tantivy 全文索引与 Bloom Filter 打包进同一个随 SST 共生共灭的旁路文件，既消灭了对象存储小文件风暴，又支持按列按需 Range 读取。
- **FST 倒排（低中基数 Tag）+ Tantivy 全文（日志正文，含中文结巴分词）+ 512 位分块 Bloom Filter（超高基数 ID）** 三者精准覆盖了 Metrics、Logs、Traces 的全部过滤需求。

数据已经井然有序地存进带索引的 Parquet 文件里了。下一章我们来看上层查询引擎如何把 SQL 和原生 PromQL 编译成高效的分布式执行计划：[第 4 章：嵌入式 DataFusion 查询引擎、原生 PromQL 算子与分布式执行](./04-query-engine-datafusion-and-promql.md)。


---

<a id="part-4"></a>

## 第 4 章：嵌入式 DataFusion 查询引擎、原生 PromQL 算子与分布式执行

## 4.1 深度嵌入 DataFusion：为什么不只是“套一层 SQL 解析器”？

很多现代 Rust 数据库都会引入 Apache DataFusion（GreptimeDB 当前基于 `datafusion 55.1.0` 维护的官方分支），但用法差异很大：浅层用法仅仅把 DataFusion 当作单机 SQL 解释器；而 GreptimeDB 在 `src/query/` 与 `src/promql/` 中对 DataFusion 做了**全链路深度嵌入与扩展**——SQL、PromQL、TQL（Time Query Language）以及日志查询，最终都会被编译成**同一棵 DataFusion `LogicalPlan` 逻辑计划树**，共享同一套优化器、内存池、矢量化算子以及分布式下推框架。

一条查询在 GreptimeDB 内的完整旅程如下：

```text
SQL / PromQL / TQL 查询
       │
       ├── SQL   --> sqlparser -> DfLogicalPlanner ──────────────┐
       └── PromQL -> promql-parser -> PromPlanner (含扩展节点) ──┤
                                                                 ▼
                                                统一 DataFusion LogicalPlan
                                                                 │
                                        ┌────────────────────────┴────────────────────────┐
                                        ▼ (自定义 Optimizer + 分布式重写 Analyzer)          │
                               插入 MergeScanLogicalPlan (切分 Frontend 阶段与 Datanode 阶段)
                                        │
                      ┌─────────────────┴─────────────────┐
                      ▼                                   ▼
            Frontend 物理计划                    Datanode 下推子计划
      MergeScanExec (Scatter-Gather)       Substrait 序列化 (含 PromQL 扩展算子)
      + 最终聚合/排序/Join                          │ (Arrow Flight gRPC 流)
                      ▲                            ▼
                      └─────────── Datanode 反序列化 -> RegionScanExec -> mito2 SST/MemTable
```

这种设计带来两个巨大红利：
1. **PromQL 也能享受关系型查询优化器**：谓词下推（Filter Pushdown）、投影裁剪（Projection Pushdown）、分区裁剪（Region Pruning）、公共子表达式消除等 DataFusion 优化规则，对 PromQL 查询开箱即用。
2. **PromQL 算子可直接下推到 Datanode 并行执行**：只要满足交换律/分区隔离条件，像 `rate()`、`increase()` 这样的时间线计算会直接被序列化下推到各个 Datanode 本地算完，只把聚合后的小结果集通过 Arrow Flight 流回 Frontend，避免把海量原始采样点拉过网络。

---

## 4.2 原生 PromQL 如何编译进 DataFusion？

PromQL 的语义与标准 SQL 有本质区别：SQL 面对的是离散的关系行，而 PromQL 面对的是**按时间线分组、按固定步长（`step`）网格对齐、带回看窗口（`lookback_delta`，默认 5 分钟）与滑动范围窗口（`[5m]`）的连续时间序列**。

如果硬把 PromQL 翻译成等价的复杂 SQL 窗口函数，不仅生成的代码极其丑陋，性能也会非常糟糕。GreptimeDB 的解法非常漂亮——在 `src/promql/src/extension_plan/` 中实现了**一组原生 DataFusion 扩展逻辑/物理算子**，由 `PromPlanner` 拼装成逻辑计划，再由 `PromExtensionPlanner` 翻译为自定义 `ExecutionPlan`：

| 自定义算子 | 源码文件 | 核心职责 | 典型对应 PromQL 语义 |
| :--- | :--- | :--- | :--- |
| **`SeriesDivide`** | `series_divide.rs` | 要求输入按 `(tags, timestamp)` 有序，并把连续的 Arrow `RecordBatch` 按时间线边界（相同 Tag 组合或单列 `UInt64` `__tsid`）切分成“每条时间线一个独立 Batch” | 为后续逐时间线求值铺路，避免下游反复做哈希分组 |
| **`InstantManipulate`** | `instant_manipulate.rs` | 在每条时间线上，按 `[start, end]` 与步长 `interval` 生成对齐的时间网格；若某格点无精确样本，则在 `lookback_delta` 回看窗口内寻找最近有效点，同时处理 Prometheus 僵死标记（Stale NaN） | 即时向量选择器与所有步长对齐求值 |
| **`RangeManipulate`** | `range_manipulate.rs` | 把时间线上的时间戳和数值列“折叠”成嵌套的 `RangeArray`（每个对齐时间点对应一个窗口切片数组），直接喂给下游的矢量化范围函数 | `rate(m[5m])`、`increase(m[1h])`、`avg_over_time(m[5m])` 等所有范围向量函数 |
| **`SeriesNormalize`** | `normalize.rs` | 过滤 `NaN`/空值、按时间排序与去重，统一上游输出形态 | 对齐 Prometheus 边界语义 |
| **`HistogramFold` / `Absent` / `EmptyMetric`** | `histogram_fold.rs` 等 | 分别处理直方图分桶折叠、缺失指标补全与空指标时间网格生成 | `histogram_quantile()`、`absent()` |
| **`FusedSeries`（实验性原生路径）** | `fused_series.rs` & `native/` | 跳过逐行 Arrow 拆装，直接在紧凑的时间线帧（`RawSeriesSource`）上融合执行多个 PromQL 节点 | 极致性能优化的新一代原生求值路径 |

以 `rate(http_requests_total{job="api"}[5m])` 为例，它的物理执行流水线非常直观：
`RegionScanExec`（利用倒排索引过滤 `job="api"` 与时间范围） → `SeriesDivide`（按时间线切块） → `RangeManipulate`（把每 5 分钟窗口折叠成 `RangeArray`） → `ProjectionExec(prom_rate(...))`（矢量化计算斜率与计数器重置） → `MergeScanExec` 汇总返回。

---

## 4.3 分布式查询执行：`MergeScan`、Substrait 与 Arrow Flight

在分布式模式下，一张表的多个 Region 分散在不同的 Datanode 上。GreptimeDB 的分布式查询框架（`src/query/src/dist_plan/`）采用清晰的两阶段 **Scatter-Gather（分发-汇聚）** 模式：

1. **逻辑计划切分（`DistPlannerAnalyzer`）**：分布式重写器自底向上遍历逻辑计划，结合 `commutativity.rs` 判断哪些算子可以安全下推到每个 Region 本地执行（例如 `Filter`、`Projection`、部分 `Aggregate`、以及按时间线独立计算的 PromQL 算子），然后在可下推子树的顶部插入一个 **`MergeScanLogicalPlan`** 边界节点。
2. **分区裁剪（Region Pruning）**：在物理规划阶段，Frontend 根据查询的 `WHERE` 条件和表的 `PartitionRule` 剔除不相关的 Region，只保留真正命中的 `regions: Vec<RegionId>` 列表塞进 **`MergeScanExec`**。
3. **Substrait 跨节点序列化**：Frontend 将 `MergeScanExec` 下方的整个逻辑子计划序列化为 **Substrait** 二进制协议（包括通过 `ExtensionSerializer` 编码的自定义 PromQL 算子），连同动态过滤条件（Remote Dynamic Filter，如 Join 或 TopK 产生的运行时过滤边界）一起发往对应的 Datanode。
4. **Arrow Flight 零拷贝流式回传**：Datanode 收到 Substrait 计划后，在本地的 `DatafusionQueryEngine` 中反序列化并执行，将产出的 Arrow `RecordBatch` 通过 **Arrow Flight（gRPC 流式协议）** 按流式批次推回 Frontend 的 `MergeScanExec`，最后在 Frontend 完成全局汇总聚合或排序，返回给客户端。

---

## 4.4 核心源码导读

### 4.4.1 `DatafusionQueryEngine` 与 `PromPlanner`

在 `src/query/src/datafusion.rs:163-190`，`DatafusionQueryEngine` 持有共享的 `QueryEngineState`（注册了所有自定义函数、优化器与扩展规划器），每次查询动态构建轻量级 `QueryEngineContext`：

```rust
// src/query/src/datafusion.rs:163-190
pub struct DatafusionQueryEngine {
    state: Arc<QueryEngineState>,
    plugins: Plugins,
}

impl DatafusionQueryEngine {
    pub fn new(state: Arc<QueryEngineState>, plugins: Plugins) -> Self {
        Self { state, plugins }
    }

    #[tracing::instrument(skip_all)]
    async fn exec_query_plan(
        &self,
        plan: LogicalPlan,
        query_ctx: QueryContextRef,
    ) -> Result<Output> {
        let mut ctx = self.engine_context(query_ctx)?;
        let query_ctx = ctx.query_ctx();
        // ... 后续经过优化器、物理规划并在独立查询运行时流式执行
```

PromQL 的逻辑规划入口位于 `src/query/src/promql/planner.rs:339-374`。可以看到它同时支持经典的 DataFusion 算子路径与实验性的 `native_fused` 融合路径：

```rust
// src/query/src/promql/planner.rs:339-374
pub struct PromPlanner {
    table_provider: DfTableSourceProvider,
    ctx: PromPlannerContext, // 保存 start / end / step / lookback_delta 等求值上下文
    promql_annotations: Option<PromqlAnnotationCollector>,
    /// Whether a statement is first offered to the native fused-series compiler.
    native_fused: bool,
    native_binary_offer: bool,
}

impl PromPlanner {
    pub async fn stmt_to_plan(
        table_provider: DfTableSourceProvider,
        stmt: &EvalStmt,
        query_engine_state: &QueryEngineState,
    ) -> Result<LogicalPlan> {
        Self::stmt_to_plan_with_annotations(table_provider, stmt, query_engine_state, None, false)
            .await
    }
}
```

### 4.4.2 `PromExtensionPlanner`：把 PromQL 逻辑节点翻译为 DataFusion 物理算子

打开 `src/promql/src/extension_plan/planner.rs:41-98`，可以看到 DataFusion 官方预留的 `ExtensionPlanner` trait 如何被 GreptimeDB 用来无缝对接 12 种 PromQL 自定义算子：

```rust
// src/promql/src/extension_plan/planner.rs:41-98
pub struct PromExtensionPlanner;

#[async_trait]
impl ExtensionPlanner for PromExtensionPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        planning_ctx: &PhysicalPlanningContext,
    ) -> DfResult<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(node) = node.as_any().downcast_ref::<SeriesNormalize>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<InstantManipulate>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<RangeManipulate>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<SeriesDivide>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<EmptyMetric>() {
            Ok(Some(node.to_execution_plan(session, planner, planning_ctx)?))
        } else if let Some(node) = node.as_any().downcast_ref::<ScalarCalculate>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())?))
        } else if let Some(node) = node.as_any().downcast_ref::<HistogramFold>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<UnionDistinctOn>() {
            Ok(Some(node.to_execution_plan(
                physical_inputs[0].clone(),
                physical_inputs[1].clone(),
            )))
        } else if let Some(node) = node.as_any().downcast_ref::<Absent>() {
            Ok(Some(node.to_execution_plan(physical_inputs[0].clone())))
        } else if let Some(node) = node.as_any().downcast_ref::<FusedSeries>() {
            plan_fused_series(
                node,
                physical_inputs,
                session.config_options().execution.target_partitions,
            )
        } else if let Some(node) = node.as_any().downcast_ref::<RawSeriesSource>() {
            plan_raw_series_source(
                node,
                physical_inputs,
                session.config_options().execution.target_partitions,
            )
            .map(Some)
        } else if let Some(node) = node.as_any().downcast_ref::<RowSeriesSource>() {
            node.to_execution_plan(physical_inputs[0].clone()).map(Some)
        } else {
            Ok(None)
        }
    }
}
```

### 4.4.3 三大核心算子定义：`SeriesDivide`、`InstantManipulate` 与 `RangeManipulate`

1. **`SeriesDivide`**（`src/promql/src/extension_plan/series_divide.rs:54-59, 151-161`）：
它非常聪明地为 `MetricEngine` 做了快速路径优化——当分组标签是单列 `UInt64`（即 `__tsid`）时，直接比较 64 位整数边界（`TagIdentifier::Id`），比逐列比较多个字符串 Tag 快一个数量级：

```rust
// src/promql/src/extension_plan/series_divide.rs:54-59
enum TagIdentifier<'a> {
    /// A group of raw string tag columns.
    Raw(Vec<RawTagColumn<'a>>),
    /// A single UInt64 identifier (tsid).
    Id(&'a UInt64Array), // MetricEngine 快速路径：直接按 64 位 TSID 整数划分时间线边界
}
```

```rust
// src/promql/src/extension_plan/series_divide.rs:151-161
#[derive(Debug, PartialEq, Eq, Hash, PartialOrd)]
pub struct SeriesDivide {
    tag_columns: Vec<String>,
    /// 向 DataFusion 声明输入必须按 (tags, time_index) 排序，避免下游 RangeManipulate 重复排序
    time_index_column: String,
    input: LogicalPlan,
    unfix: Option<UnfixIndices>,
}
```

2. **`InstantManipulate`**（`src/promql/src/extension_plan/instant_manipulate.rs:86-100`）：
负责按 `[start, end]`、步长 `interval`、偏移 `offset` 和回看窗口 `lookback_delta` 对齐网格点，并受内存池准入控制：

```rust
// src/promql/src/extension_plan/instant_manipulate.rs:86-100
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct InstantManipulate {
    start: Millisecond,
    end: Millisecond,
    lookback_delta: Millisecond, // 默认 5 分钟回看窗口，处理采样点未精确落到步长网格的情况
    interval: Millisecond,       // 查询步长 step
    offset: Millisecond,         // PromQL offset 修饰符偏移量
    time_index_column: String,
    tag_columns: Vec<String>,
    field_column: Option<String>,
    input: LogicalPlan,
    output_schema: DFSchemaRef,
    unfix: Option<UnfixIndices>,
}
```

3. **`RangeManipulate`**（`src/promql/src/extension_plan/range_manipulate.rs:66-78`）：
相比 `InstantManipulate` 多了一个 `range: Millisecond`（即 `[5m]` 窗口长度），把落入每个窗口的数据点折叠为嵌套 `RangeArray`：

```rust
// src/promql/src/extension_plan/range_manipulate.rs:66-78
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct RangeManipulate {
    start: Millisecond,
    end: Millisecond,
    interval: Millisecond,
    range: Millisecond,          // 范围选择器窗口长度，例如 [5m] 对应 300_000 ms
    offset: Millisecond,
    time_index: String,
    field_columns: Vec<String>,
    input: LogicalPlan,
    output_schema: DFSchemaRef,
    unfix: Option<UnfixIndices>,
}
```

### 4.4.4 `MergeScanExec` 与 Substrait 扩展算子序列化

在 `src/query/src/dist_plan/merge_scan.rs:396-406, 521-545`，`MergeScanLogicalPlan` 在物理化时变成 `MergeScanExec`，后者通过 `region_query_handler` 并发向每个目标 Region 下发 `self.plan`（Substrait 编码）并流式拉取 Arrow Flight 数据流：

```rust
// src/query/src/dist_plan/merge_scan.rs:521-545
#[derive(Clone)]
pub struct MergeScanExec {
    table: TableName,
    regions: Vec<RegionId>,                       // 经分区裁剪后实际需要扫描的目标 Region 列表
    plan: LogicalPlan,                            // 将被序列化为 Substrait 下推到 Datanode 的子计划
    arrow_schema: ArrowSchemaRef,
    remote_schema: ArrowSchemaRef,
    region_query_handler: RegionQueryHandlerRef,  // 分布式走 Arrow Flight RPC，单机直连本地 RegionServer
    metric: ExecutionPlanMetricsSet,
    scan_metric: MergeScanMetric,
    properties: Arc<PlanProperties>,
    sub_stage_metrics: Arc<Mutex<HashMap<RegionId, RecordBatchMetrics>>>,
    partition_metrics: Arc<Mutex<HashMap<usize, PartitionMetrics>>>,
    query_ctx: QueryContextRef,
    remote_dyn_filter_producer_id: Option<RemoteDynFilterProducerId>,
    /// 捕获 Join / TopK / 标量子查询产生的动态过滤器，一并下推到远端 Datanode 提前剪枝
    captured_remote_dyn_filters: Arc<Mutex<[Vec<CapturedDynFilter>; 2]>>,
    target_partition: usize,
    enable_per_region_metrics: bool,
}
```

而在 `src/common/substrait/src/extension_serializer.rs:26-75`，`ExtensionSerializer` 实现了 DataFusion 的 `SerializerRegistry`，把所有自定义 PromQL 扩展节点（`FusedSeries`、`InstantManipulate`、`RangeManipulate`、`SeriesDivide` 等）编码为 Protobuf 字节嵌入 Substrait 计划中，从而让 PromQL 下推在分布式集群中无缝运行：

```rust
// src/common/substrait/src/extension_serializer.rs:26-75
#[derive(Debug)]
pub struct ExtensionSerializer;

impl SerializerRegistry for ExtensionSerializer {
    fn serialize_logical_plan(&self, node: &dyn UserDefinedLogicalNode) -> Result<Vec<u8>> {
        match node.name() {
            name if name == FusedSeries::name() => {
                let fused = node.as_any().downcast_ref::<FusedSeries>().expect("...");
                fused.serialize()
            }
            name if name == InstantManipulate::name() => {
                let instant_manipulate = node.as_any().downcast_ref::<InstantManipulate>().expect("...");
                Ok(instant_manipulate.serialize())
            }
            name if name == SeriesNormalize::name() => {
                let series_normalize = node.as_any().downcast_ref::<SeriesNormalize>().expect("...");
                Ok(series_normalize.serialize())
            }
            name if name == RangeManipulate::name() => {
                let range_manipulate = node.as_any().downcast_ref::<RangeManipulate>().expect("...");
                Ok(range_manipulate.serialize())
            }
            name if name == ScalarCalculate::name() => {
                let scalar_calculate = node.as_any().downcast_ref::<ScalarCalculate>().expect("...");
                Ok(scalar_calculate.serialize())
            }
            name if name == SeriesDivide::name() => {
                let series_divide = node.as_any().downcast_ref::<SeriesDivide>().expect("...");
                Ok(series_divide.serialize())
            }
            // ... Absent / HistogramFold / UnionDistinctOn 等其余扩展算子
```

---

## 4.5 本章小结

- GreptimeDB 将 SQL 与 PromQL 统一编译为同一棵 DataFusion 逻辑计划树，通过 `SeriesDivide`、`InstantManipulate`、`RangeManipulate` 等自定义扩展算子原生支持 PromQL 的时间网格对齐、回看窗口与范围折叠语义。
- 在分布式模式下，`MergeScanExec` 结合 Substrait（含 `ExtensionSerializer`）和 Arrow Flight 流式传输，实现了包括 PromQL 算子和动态过滤器在内的深度计算下推。

理解了查询侧之后，下一章我们回到写入入口：看看 GreptimeDB 如何承接十余种异构监控协议、用 Log Pipeline 实时清洗非结构化日志，并用 `MetricEngine` 解决 Prometheus 场景下“十万张指标表”的元数据与小文件难题：[第 5 章：多协议接入、日志 Pipeline 与 MetricEngine 宽表复用](./05-ingestion-protocols-logs-pipelines-and-traces.md)。


---

<a id="part-5"></a>

## 第 5 章：多协议接入、日志 Pipeline 与 MetricEngine 宽表复用

## 5.1 “协议在 `servers`，业务在 `frontend`”的多协议接入层

在真实的可观测性生产环境中，数据采集端（Prometheus、Vector、FluentBit、OpenTelemetry Collector、Telegraf、业务 SDK）早已五花八门，不可能要求所有业务方统一改写客户端。

GreptimeDB 在 `src/servers/` 与 `src/frontend/` 之间划出了一道非常干净的边界：
- **`src/servers/` 专注网络与协议翻译**：只管监听端口、TLS 握手、内存准入限流（`ServerMemoryLimiter`），以及把外部报文解码为统一的内部行/列批（`RowInsertRequests` 或 Arrow `RecordBatch`）。
- **`src/frontend/` 实现 Handler Trait**：所有的权限校验、自动建表/加列（Schema-on-Write）、表级攒批（`LogicalTablePendingRowsBatcher` / `TablePendingRowsBatcher`）、分片路由与 RPC 转发全部复用同一套逻辑。

下表汇总了 GreptimeDB 原生兼容的主流写入与查询协议：

| 协议类别 | 支持协议 | `servers` 源码入口 | 目标数据模型与特性 |
| :--- | :--- | :--- | :--- |
| **指标协议** | Prometheus Remote Write (v1/v2) & Remote Read | `src/servers/src/prom_remote_write/` | 默认路由至 `MetricEngine`，支持原生直方图与 Exemplars |
| **时序协议** | InfluxDB Line Protocol (v1/v2)、OpenTSDB | `src/servers/src/influxdb.rs`、`opentsdb/` | 自动提取 Measurement 为表名、Tag/Field 自动推导建表 |
| **统一遥测** | OTLP/gRPC & OTLP/HTTP（Metrics / Logs / Traces）及 OTel Arrow | `src/servers/src/otlp/`、`otel_arrow.rs` | 指标走 `MetricEngine`；日志和链路可无缝挂载 Log Pipeline；Trace 自动维护服务/操作辅助索引表 |
| **SQL 线协议** | MySQL Wire Protocol、PostgreSQL Wire Protocol（含 Arrow `COPY IN`） | `src/servers/src/mysql/`、`postgres/` | 兼容 `mysql`/`psql` 客户端与各类 BI 工具；PG Arrow COPY 直接复用 Flight 批量写入快路径 |
| **高性能 RPC** | GreptimeDB gRPC & Arrow Flight | `src/servers/src/grpc/` | 最低序列化开销的列式流写入通道 |

---

## 5.2 日志预处理引擎：声明式 YAML Pipeline 与内嵌 VRL

原始日志（Nginx 访问日志、Java 堆栈、JSON 嵌套事件、带 ANSI 颜色码的终端输出）如果直接一整坨塞进单个字符串列，后续分析就会非常吃力。传统做法需要在数据库前面额外搭一套 Logstash / Vector 集群来做 ETL 清洗。

GreptimeDB 在 `src/pipeline/` 中直接内置了一套轻量级的 **Log Pipeline 预处理引擎**。用户只需通过 HTTP API 上传一段声明式 YAML 配置（持久化在数据库内部系统表中并支持多版本管理），之后在写入日志（HTTP JSON / Loki / OTLP Logs / OTLP Traces）时指定 `pipeline_name`，Frontend 就会在入库前自动完成字段提取、清洗、时间解析、表路由与类型转换：

```text
原始日志 (JSON / OTLP / 纯文本)
       │
       ▼
  Processors 链 (按顺序串行执行，使用 enum_dispatch 静态分发避免虚表开销)
   ├── dissect / regex / json_parse / logfmt / csv  (结构化拆解)
   ├── date / epoch                                 (时间戳解析)
   ├── gsub / decolorize / urlencoding / filter     (脱敏、去色、过滤)
   └── vrl (内嵌 Vector Remap Language 0.33)         (任意复杂脚本逻辑)
       │
       ▼
  Dispatcher / TableSuffix (可选：按字段值动态分表路由，如按日志级别或业务线路由)
       │
       ▼
  Transform / AutoTransform (映射为 GreptimeDB 列语义：Tag / Field / Timestamp + 索引选项)
       │
       ▼
  RowInsertRequests -> Inserter -> Datanode (mito2 append_mode)
```

一个非常贴心的设计是 **AutoTransform 模式**：当用户只写了 `processors`（且其中包含唯一一个时间戳解析器如 `date` 或 `epoch`）而省略繁琐的 `transform` 映射表时，Pipeline 会自动把提取出的全部字段按实际类型推导为目标表的列，极大降低了日志接入的 YAML 编写门槛。

---

## 5.3 高基数指标的终极解法：`MetricEngine` 宽表复用架构

Prometheus 生态有一个经典的数据库难题：**指标名数量极其庞大，但单个指标的数据量往往很小**。一个中等规模的 Kubernetes 集群轻松就能产生 5,000 到 50,000 个不同的指标名（如 `node_cpu_seconds_total`、`kube_pod_status_phase` 等）。

如果在关系型/时序数据库里“一个指标名建一张物理表（每个表至少 1 个 Mito2 Region）”：
- Metasrv 要维护数万张表的元数据与 Region 租约；
- Datanode 内存中要常驻数万个 MemTable，哪怕每个只有几 KB 也会迅速吃光内存或频繁触发微小的 Parquet SST 刷盘；
- 对象存储瞬间产生海量几十 KB 的小文件，Compaction 与查询彻底瘫痪。

GreptimeDB 给出的原创架构答案就是 **`src/metric-engine/`（`MetricEngine`）**——它本身不重写任何底层文件读写，而是作为一个**多路复用代理引擎（Multiplexer）**套在 `MitoEngine` 之上：

1. **多逻辑表映射到一对物理 Region**：数万张逻辑指标表（`LogicalRegion`）在底层共享**同一张宽物理表**，由一对 `MitoEngine` 物理 Region 承载（利用第 1 章的 `RegionId` 高 8 位 `RegionGroup` 一键互转）：
   - **Physical Data Region**：真正存放所有指标行数据。它包含所有逻辑表标签列的并集，以及默认两个值列 `greptime_value`（浮点值）和 `greptime_native_histogram`（原生直方图 Struct）。
   - **Physical Metadata Region**：本质也是一张 Mito2 KV 表，专门持久化记录“物理表下挂了哪些逻辑表、每张逻辑表拥有哪些列”（内存中配有 LRU 缓存）。
2. **两个内部识别列与 Sparse（稀疏）主键编码**：
   - 写入时，`MetricEngine` 的 `RowModifier` 会给每一行计算两个内部列：**`__table_id`**（所属逻辑表 ID，用来区分不同指标）和 **`__tsid`**（把该行所有排序后的 Tag 名和 Tag 值哈希成一个 64 位整数，唯一标识一条时间线）。
   - **为什么默认采用 Sparse（稀疏）主键编码？** 因为一张共享物理宽表可能汇总了来自几千个指标的 500 个不同标签列，但某一条具体指标（比如 `cpu_usage`）只用到了其中 4 个标签，其余 496 个列全是 `NULL`！如果用传统 Dense（稠密）编码，每行都要写 496 个空值标记，空间和编解码开销极大。Sparse 编码把 `__table_id`、`__tsid` 连同**仅有的非空 `(column_id, value)` 键值对**紧凑打包进唯一一个二进制主键列 `__primary_key` 中，彻底消除了宽表稀疏空洞。
3. **透明查询改写**：当用户查询某张逻辑指标表（如 `SELECT * FROM http_requests_total`）时，`MetricEngine::handle_query` 会自动给扫描请求注入过滤条件 `__table_id == <logical_table_id>`，转发给底层物理 Data Region 的 `MitoEngine`，利用主键有序性和倒排索引瞬间定位该指标的数据段。

---

## 5.4 核心源码导读

### 5.4.1 `OpenTelemetryProtocolHandler` 与 `PipelineHandler` 契约

在 `src/servers/src/query_handler.rs:205-236`，可以看到 OTLP 的 Metrics、Traces、Logs 三大信号入口如何优雅地与 `PipelineHandler` 和内存限流器集成在一起：

```rust
// src/servers/src/query_handler.rs:205-236
#[async_trait]
pub trait OpenTelemetryProtocolHandler: PipelineHandler {
    /// Handles metrics, reserving row expansion against the transport's limiter.
    async fn metrics(
        &self,
        request: ExportMetricsServiceRequest,
        ctx: QueryContextRef,
        memory_limiter: Option<(ServerMemoryLimiter, u64)>, // 防止单次大请求展开成数百万行撑爆内存
    ) -> Result<MetricsIngestOutcome>;

    /// Handling opentelemetry traces request
    async fn traces(
        &self,
        pipeline_handler: PipelineHandlerRef,
        request: ExportTraceServiceRequest,
        pipeline: PipelineWay,                 // 支持对 Trace 也应用自定义 Pipeline
        pipeline_params: GreptimePipelineParams,
        table_name: String,
        ctx: QueryContextRef,
    ) -> Result<TraceIngestOutcome>;

    async fn logs(
        &self,
        pipeline_handler: PipelineHandlerRef,
        request: ExportLogsServiceRequest,
        pipeline: PipelineWay,                 // 支持内置或自定义 YAML/VRL 日志流水线
        pipeline_params: GreptimePipelineParams,
        table_name: String,
        ctx: QueryContextRef,
    ) -> Result<Vec<Output>>;
}
```

### 5.4.2 Log Pipeline：`enum_dispatch` 零开销处理器与 VRL 集成

打开 `src/pipeline/src/etl/processor.rs:121-163`，可以看到 GreptimeDB 在日志热路径上使用 `enum_dispatch` 替代 `Box<dyn Processor>` 动态分发——省去了堆分配与虚函数表跳转，并且将 `VrlProcessor` 作为一等公民无缝嵌入处理器枚举中：

```rust
// src/pipeline/src/etl/processor.rs:121-163
#[enum_dispatch(ProcessorKind)]
pub trait Processor: std::fmt::Debug + Send + Sync + 'static {
    /// Get the processor's kind
    fn kind(&self) -> &str;

    /// Whether to ignore missing
    fn ignore_missing(&self) -> bool;

    /// Execute the processor on a vector which be preprocessed by the pipeline
    fn exec_mut(&self, val: VrlValue) -> Result<VrlValue>; // 统一在 VRL Value 内存表示上就地变换
}

#[derive(Debug)]
#[enum_dispatch]
pub enum ProcessorKind {
    Cmcd(CmcdProcessor),
    Csv(CsvProcessor),
    Dissect(DissectProcessor),       // 高性能定界符模板拆分（比正则快数倍）
    Gsub(GsubProcessor),
    Join(JoinProcessor),
    Letter(LetterProcessor),
    Regex(RegexProcessor),
    UrlEncoding(UrlEncodingProcessor),
    Epoch(EpochProcessor),           // 纪元时间戳解析
    Date(DateProcessor),             // 字符串日期解析
    JsonPath(JsonPathProcessor),
    JsonParse(JsonParseProcessor),
    Logfmt(LogfmtProcessor),
    SimpleJsonPath(SimpleExtractProcessor),
    Decolorize(DecolorizeProcessor), // 剥离终端 ANSI 颜色控制符
    Digest(DigestProcessor),
    Select(SelectProcessor),
    Vrl(VrlProcessor),               // 嵌入式 Vector Remap Language 通用脚本处理器
    Filter(FilterProcessor),
}

#[derive(Debug, Default)]
pub struct Processors {
    pub processors: Vec<ProcessorKind>,
}
```

### 5.4.3 `MetricEngine` 与 `RowModifier` 稀疏主键改写

在 `src/metric-engine/src/row_modifier.rs:33-112`，可以看到 `RowModifier` 如何将逻辑表写入的普通 `Rows` 透明改写为物理表的稀疏主键格式（把 `__table_id`、`__tsid` 与非空 Tag 列编码进单个 `__primary_key` 列）：

```rust
// src/metric-engine/src/row_modifier.rs:33-42, 68-110
/// A row modifier modifies [`Rows`].
///
/// - For [`PrimaryKeyEncoding::Sparse`] encoding,
///   it replaces the primary key columns with the encoded primary key column(`__primary_key`).
///
/// - For [`PrimaryKeyEncoding::Dense`] encoding,
///   it adds two columns(`__table_id`, `__tsid`) to the row.
pub struct RowModifier {
    codec: SparsePrimaryKeyCodec,
}

impl RowModifier {
    pub(crate) fn modify_rows(
        &self,
        iter: RowsIter,
        table_ids: TableIdInput<'_>,
        encoding: PrimaryKeyEncoding,
    ) -> Result<Rows> {
        let row_count = iter.rows.rows.len();
        Self::validate_table_id_count(table_ids, row_count)?;
        match encoding {
            PrimaryKeyEncoding::Sparse => self.modify_rows_sparse(iter, table_ids),
            PrimaryKeyEncoding::Dense => self.modify_rows_dense(iter, table_ids),
        }
    }

    fn modify_rows_sparse(&self, mut iter: RowsIter, table_ids: TableIdInput<'_>) -> Result<Rows> {
        let num_column = iter.rows.schema.len();
        let num_primary_key_column = iter.index.num_primary_key_column;
        // 输出列数 = 字段列 + 时间戳列 + 1 个紧凑编码的 __primary_key 列
        let num_output_column = num_column - num_primary_key_column + 1;

        let mut buffer = vec![];

        for (row_index, mut row_iter) in iter.iter_mut().enumerate() {
            let table_id = table_ids.table_id_for_row(row_index);
            // 基于逻辑 table_id 与所有排序后的非空 Tag 计算稳定 64 位 __tsid
            let (table_id_value, tsid) = Self::fill_internal_columns(table_id, &row_iter);
            let mut values = Vec::with_capacity(num_output_column);
            buffer.clear();
            let internal_columns = [
                (
                    ReservedColumnId::table_id(),
                    api::helper::pb_value_to_value_ref(&table_id_value, None),
                ),
                (
                    ReservedColumnId::tsid(),
                    api::helper::pb_value_to_value_ref(&tsid, None),
                ),
            ];
            // 先把 __table_id 和 __tsid 编入稀疏主键前缀，随后仅追加当前行非空的 Tag 列
            self.codec
                .encode_to_vec(internal_columns.into_iter(), &mut buffer)?;
```

---

## 5.5 本章小结

- `servers` 与 `frontend` 的清晰分层让 GreptimeDB 用极低维护成本兼容了 Prometheus、InfluxDB、OTLP、MySQL、PostgreSQL 与 Arrow Flight 等十余种协议，并统一受控于 `ServerMemoryLimiter` 内存准入池。
- 内置的 `pipeline` crate 利用 `enum_dispatch` 静态分发与嵌入式 VRL 引擎，让数据库原生具备了替代 Logstash 的实时日志结构化清洗与动态分表能力。
- `MetricEngine` 通过“多逻辑 Region 复用到一对物理 Mito2 Region（Data + Metadata）+ `__table_id`/`__tsid` 稀疏主键编码”，彻底根治了 Prometheus 高指标数场景下的元数据膨胀与小文件风暴。

至此，GreptimeDB 的全链路内核已经彻底打通。在最后一章，我们将跳出单项目视角，把它和同为 Rust + DataFusion + Parquet 阵营的 **OpenObserve** 做一次硬核横向架构对决，并提炼最值得复用的 Rust 数据库工程经验：[第 6 章：GreptimeDB vs. OpenObserve 深度架构对比与 Rust 工程启示](./06-greptimedb-vs-openobserve-and-lessons.md)。


---

<a id="part-6"></a>

## 第 6 章：GreptimeDB vs. OpenObserve 深度架构对比与 Rust 工程启示

## 6.1 殊途同归，还是截然不同的两条路线？

在 Rust 云原生可观测性赛道上，**GreptimeDB** 与 **OpenObserve** 是最具代表性的两个开源明星项目。乍一看，两者的技术栈几乎一模一样：
- 同样用 **Rust（Edition 2024）** 编写，单一二进制即可单机或分布式运行；
- 同样以 **对象存储（S3/GCS/OSS）+ Apache Arrow / Parquet** 为核心持久化格式；
- 同样深度嵌入 **Apache DataFusion** 作为统一 SQL 查询底座，并支持 **PromQL**；
- 同样使用 **Tantivy + Iceberg Puffin + 分块布隆过滤器** 加速日志与高基数检索，并内置 **VRL** 流水线。

但当你像本系列指南一样剥开两者的源码后，会发现它们在底层架构哲学上走出了**两条完全不同的路**：
- **GreptimeDB 是“云原生分布式数据库（Database-first）”路线**：强调严格的 Region 状态机、LSM-Tree 主键有序性与去重、可插拔强一致元数据服务 `Metasrv`（租约 + 分布式 Procedure），以及把 PromQL 深度编织进 DataFusion 物理算子和 Substrait 下推。
- **OpenObserve 是“对象存储数据湖平台（Lakehouse/Platform-first）”路线**：强调极致的无状态与低运维门槛——写入由无状态 Ingester 本地 WAL 攒批后直接刷成 S3 Parquet/Vortex，文件目录记在普通 PostgreSQL/SQLite 里，查询由无状态 Querier 集群直接按时间分区和索引并发拉取 S3 文件执行。

---

## 6.2 六大核心维度硬核对比

| 架构维度 | GreptimeDB (`v1.4.0-alpha.0`) | OpenObserve (`v0.93.0`) | 架构取舍解析 |
| :--- | :--- | :--- | :--- |
| **1. 存储引擎与状态模型** | **有状态 Region LSM（`mito2`）**：每个 Datanode 持有 Region 租约，独立维护 WAL（RaftEngine/Kafka/ObjectStore WAL）、时间分片 MemTable、Manifest 版本链与 TWCS 压缩 | **无状态 Ingester + 对象存储**：Ingester 收到数据写本地 Snappy WAL 与 Arrow MemTable，周期刷盘到 S3 并把文件记录写进元数据 DB，无复杂 Region 租约状态机 | GreptimeDB 支持主键去重（`LastRow` / `LastNonNull`）、精确快照隔离、局部更新/删除与事务级 Manifest 演进；OpenObserve 写入扩容更轻盈，天生面向 Append-Only 日志/遥测流 |
| **2. 元数据与控制面** | 独立 **`Metasrv`**（Etcd/PG/MySQL + 心跳租约 + `common-procedure` 持久化状态机），支持 Region 自动迁移、故障转移与在线 Repartition | 轻量级 **PostgreSQL / SQLite 文件目录表 + NATS/gRPC 集群发现**，Compactor 和 Querier 直接查表领任务 | GreptimeDB 的控制面具备完整分布式数据库治理能力（适合严格分片与多租户隔离）；OpenObserve 省去了独立控制面组件的运维复杂度 |
| **3. PromQL 引擎实现** | **深度嵌入 DataFusion 扩展算子**：`PromPlanner` 生成 `SeriesDivide` / `InstantManipulate` / `RangeManipulate` / `FusedSeries`，并可通过 **Substrait** 直接下推到 Datanode 并行算完 | **独立原生 PromQL 求值引擎**（`src/promql/`），与 DataFusion SQL 引擎并列，复用底层 Parquet 列存与标签索引 | GreptimeDB 的 PromQL 能直接复用 DataFusion 的所有优化规则与跨节点下推，且天然支持在 SQL 中通过 TQL 混写 PromQL；OpenObserve 的独立求值器代码路径更短、迭代更灵活 |
| **4. 高基数指标物理布局** | **`MetricEngine` 宽表多路复用**：数万张逻辑指标表共享一对物理 Mito2 Region（Data + Metadata），通过 `__table_id` + `__tsid` + **Sparse 稀疏主键编码**彻底消灭小文件 | **按 Stream 分区 + 独立指标标签索引**：同一指标流按时间桶写入 Parquet，配合 `metrics_index` 与 Compactor 合并与降采样 | GreptimeDB 的 `MetricEngine` 在“数万张不同指标名 + 极稀疏标签集合”的典型 Prometheus 集群下优势巨大，显著降低元数据与 MemTable 内存开销 |
| **5. 索引打包与剪枝体系** | 统一 **Iceberg Puffin 容器**打包三大索引：FST+Bitmap 倒排（Tag）+ Tantivy 全文（含中文 Jieba）+ `fastbloom` 512 位分块布隆过滤器 | **Tantivy Puffin 容器**（全文倒排）+ 独立 **32 字节转置 SBBF（`.bf`）**布隆过滤器文件 | 两者都不约而同选择了 Puffin 解决 S3 小文件问题；GreptimeDB 额外自研了轻量级 FST 倒排索引，专门服务中低基数 Tag 列的等值/范围/正则过滤 |
| **6. 分布式查询模式** | **`MergeScanExec` + Substrait + Arrow Flight**：Frontend 下推完整逻辑子计划（含 PromQL 和动态过滤器）到对应 Region 所在的 Datanode 执行局部计算 | **无状态 Querier Scatter-Gather + Arrow Flight**：Leader 查元数据 DB 切分文件列表，分发给多个无状态 Querier 并发从 S3 拉取 Parquet 扫描 | GreptimeDB 利用 Datanode 的数据亲和性与本地缓存（WriteCache/PageCache）减少 S3 流量并支持深度算子下推；OpenObserve 的无状态 Querier 弹性极佳，扩容几乎零预热 |

---

## 6.3 什么时候选 GreptimeDB？什么时候选 OpenObserve？

没有银弹，选型取决于你的核心负载与团队定位：

- **优先选择 GreptimeDB 的场景**：
  1. **强数据库诉求**：需要标准的 MySQL/PostgreSQL 生态接入、精细的表/列 Schema 治理、主键去重更新（`LastRow` / `LastNonNull`）、流式物化视图（`Flownode`）或车联网/工业物联网（IoT）海量设备时序数据。
  2. **超大规模 Prometheus 监控**：集群存在数万级指标名且标签高度稀疏，`MetricEngine` 的稀疏宽表复用与原生 PromQL 下推能显著压低内存和查询延迟。
  3. **需要 SQL 与 PromQL 深度融合**：希望在同一条查询或 BI 看板里把指标、日志、链路和业务维度表做复杂 Join 与分析。
- **优先选择 OpenObserve 的场景**：
  1. **日志为主、开箱即用的全栈可观测性平台**：希望一套工具直接替代 ELK + Grafana + Alertmanager，内置完整的 Web UI、告警中心、RUM 与 Profiling 体验。
  2. **极致极简运维与弹性**：偏好无状态计算节点直接读写 S3 的数据湖模式，不希望维护 Region 租约、Kafka WAL 或独立控制面。

---

## 6.4 值得复用的大规模 Rust 数据库工程实践

通读 GreptimeDB 77 个 crate 的源码，有六条极具含金量的 Rust 工程经验，几乎适用于任何中大型系统项目：

1. **用 Actor 模式（`mpsc` + `tokio::select!`）替代细粒度共享锁**：
   在 `mito2` 中，与其给 `MitoRegion` 的 MemTable、Manifest、WAL 指针套上层层 `Arc<Mutex<...>>` 然后在死锁中挣扎，不如像 `RegionWorkerLoop` 一样按 `RegionId` 哈希把状态变更收敛到单协程串行处理，再配合 `VersionControl` 的 Copy-on-Write 快照放行无锁并发读。这是 Rust 异步系统里最稳健的并发范式。
2. **用 `enum_dispatch` 消灭热路径虚表开销**：
   在 `src/pipeline/src/etl/processor.rs` 中，每条日志每秒可能要经过十几个处理器。相比 `Vec<Box<dyn Processor>>`，使用 `#[enum_dispatch]` 宏把已知的处理器类型收敛为枚举，既保留了 trait 的代码整洁度，又实现了零堆分配与编译器内联优化。
3. **显式内存准入池（Memory Limiter / WriteBufferManager）是防 OOM 的生命线**：
   无论是协议层的 `ServerMemoryLimiter`、写入层的 `WriteBufferManagerImpl`（软水位刷盘 + 硬水位 Stall），还是查询层 `InstantManipulate` 的 `MemoryReservation`，GreptimeDB 在每一个可能发生内存膨胀的关口都做了显式记账与背压，而不是寄希望于操作系统 OOM Killer。
4. **用位编码与 Interning 压缩高频元数据**：
   64 位 `RegionId`（`TableId` + `RegionGroup` + `RegionSeq`）让物理/逻辑 Region 转换变成一条位运算；`mito2` 中的 `FileMetadataInterner` 和 `metric-engine` 中的 `ColumnMetadataInterner` 在多 Region 共享相同 Schema/分区表达式时大幅削减内存占用。
5. **通过 `AGENTS.md` 与架构不变量文档固化系统边界**：
   GreptimeDB 在根目录和各核心子 crate 维护了精炼的 `AGENTS.md` 与 `.agents/architecture-invariants.md`，把锁顺序（先 Manifest 锁再 `version_control`）、滚动升级顺序（`metasrv -> datanode -> frontend`）、持久化兼容规则等“踩坑成本极高”的隐性知识显性化，这对人类工程师和 AI 协作都是极佳的工程习惯。
6. **严控依赖裁剪与全局分配器**：
   在根目录 `Cargo.toml` 统一关闭 `default-features` 按需开启特性，默认启用 `tikv-jemallocator::Jemalloc` 并在 Release Profile 保留 `debug = 1` 以便线上用 `pprof` 抓取火焰图，兼顾了二进制体积、性能与线上可调试性。

---

## 6.5 结语

从第 1 章的三层分布式架构，到 `mito2` 的云原生 LSM-Parquet 内核、TWCS 与 Puffin 多级索引，再到深度嵌入 DataFusion 的原生 PromQL 算子与 `MetricEngine` 宽表复用，GreptimeDB 展示了如何用现代 Rust 生态从零构建一座兼具“时序极致压缩、日志全文检索、OLAP 复杂分析”的统一可观测性数据库。

如果你在阅读过程中遇到任何不熟悉的专有名词，欢迎随时查阅最后的 [附录：大白话术语表](./glossary.md)。


---

<a id="part-7"></a>

## 附录：GreptimeDB 核心术语大白话词典（Glossary）

本词典按主题分组，用最直白的中文解释全书反复出现的时序数据库、存储引擎、查询引擎与 Rust 工程术语。

---

## 一、分布式架构与数据模型

| 术语 | 英文 / 源码符号 | 大白话解释 |
| :--- | :--- | :--- |
| **前端节点** | `Frontend` (`src/frontend/`) | 无状态的“迎宾大堂与调度员”。负责接收 MySQL/PG/HTTP/PromQL/OTLP 请求、鉴权、解析 SQL 和路由转发，自己不存任何业务数据。 |
| **数据节点** | `Datanode` (`src/datanode/`) | 真正干活的“仓库管理员”。内部跑着 `RegionServer`，负责管辖一批 Region 的写入、刷盘、压缩和局部计算。 |
| **元数据服务** | `Metasrv` (`src/meta-srv/`) | 分布式集群的“大脑”。管着建表 DDL、节点心跳、Region 租约分发以及故障自动迁移，底层把元数据存在 Etcd/PG/MySQL 里。 |
| **分片 / 区域** | `Region` / `RegionId` | 表的最小物理切分与调度单元。用 64 位整数编码：高 32 位是表 ID，低 32 位拆成 8 位组号（Group）+ 24 位分片号（Sequence）。 |
| **租约** | `Region Lease` | Metasrv 定期通过心跳发给 Datanode 的“临时营业执照”。只有拿到有效租约的 Leader Datanode 才能接受写入，防止网络分区产生脑裂双写。 |
| **分布式过程** | `Procedure` (`common-procedure`) | 可持久化、支持崩溃恢复的多步分布式状态机（例如建表、Region 迁移）。就算 Metasrv 做到一半重启，也能从断点接着跑完或安全回滚。 |
| **三语义列模型** | `SemanticType` | GreptimeDB 统一 Metrics/Logs/Traces 的秘诀：每列只能是 `Timestamp`（时间索引，每表必有且唯一）、`Tag`（主键标签）或 `Field`（指标值/日志正文）三者之一。 |
| **指标多路复用引擎** | `MetricEngine` (`src/metric-engine/`) | 专门治 Prometheus “几万张小指标表”难题的代理引擎。把成千上万张逻辑指标表装进同一对物理 Mito2 Region（数据 + 元数据），用 `__table_id` 和 `__tsid` 区分归属。 |
| **稀疏主键编码** | `PrimaryKeyEncoding::Sparse` | `MetricEngine` 默认的主键编码方式。宽表有几百个标签列但某行只填了 4 个时，只把非空的 `(列ID, 值)` 紧凑打进单个 `__primary_key` 字节列，消灭空值浪费。 |

---

## 二、存储引擎（`mito2` / LSM-Tree / WAL / Manifest）

| 术语 | 英文 / 源码符号 | 大白话解释 |
| :--- | :--- | :--- |
| **日志结构合并树** | `LSM-Tree` | 专为高并发写设计的存储结构：新数据先顺序追加到内存（MemTable）和日志（WAL），满了之后整块刷成不可变文件（SST），后台再慢慢合并去重。 |
| **预写日志** | `WAL` (`src/log-store/`) | 数据进内存前先写一份顺序日志保底，防止机器断电丢数据。GreptimeDB 支持本地 `RaftEngine`、分布式 `Kafka` 和 `ObjectStore WAL` 三种实现。 |
| **持久性屏障** | `DurabilityBarrier` | 刷盘提交 Manifest 前必须等待的一道闸门，确保对应 WAL 条目已经真正落盘/上传，避免崩溃重启后水位错乱丢数据。 |
| **内存表** | `MemTable` (`TimeSeriesMemtable` / `BulkMemtable`) | 数据落盘前的内存缓冲层。`TimeSeriesMemtable` 用 `BTreeMap` 按时间线聚合；`BulkMemtable` 直接收存 Arrow `RecordBatch` 列批。 |
| **时间分片内存容器** | `TimePartitions` | 套在 MemTable 外层的时间桶划分器，让不同时间段的数据在内存里就分桶存放，刷出来的 Parquet SST 天然时间不重叠。 |
| **写缓冲管理器** | `WriteBufferManagerImpl` | 借鉴 RocksDB 的全局内存“水表”。活跃内存超 50%（软水位）立刻触发刷盘；总内存顶到 100%（硬水位）则暂停写入（Stall）防 OOM。 |
| **排序字符串表** | `SST` (Sorted String Table) | MemTable 冻结刷盘后生成的不可变数据文件。在 `mito2` 中物理格式就是标准的 **Apache Parquet**。 |
| **清单文件** | `Manifest` / `RegionEdit` | 记录一个 Region 当前“哪些 SST 有效、Schema 是第几版、WAL 刷到了哪里”的递增版本账本，是实现原子提交与崩溃恢复的核心。 |
| **写时复制版本快照** | `VersionControl` / `Version` | 每次刷盘或压缩都会生成一个不可变的新 `Version`（`Arc` 包装）。查询只需极短读锁克隆 `Arc`，就能无阻塞地并发扫描，彻底实现读写分离。 |
| **去重合并模式** | `MergeMode` (`LastRow` / `LastNonNull`) | 当同一主键+时间戳写入多条记录时的冲突解决规则：`LastRow` 整行覆盖；`LastNonNull` 按列保留最新非空值。日志表通常开启 `append_mode` 跳过合并。 |

---

## 三、压缩（Compaction）、索引与 Puffin

| 术语 | 英文 / 源码符号 | 大白话解释 |
| :--- | :--- | :--- |
| **时间窗口压缩策略** | `TWCS` (Time-Window Compaction Strategy) | 时序专用的 LSM 压缩策略：把 SST 按固定时间窗口分桶，只合并同窗口内的文件，绝不跨窗合并。历史窗口一旦封口就彻底冻结，零写放大。 |
| **存活时间淘汰** | `TTL` (Time To Live) | 数据过期自动清理机制。得益于 TWCS，只要某个 SST 的最大时间戳早于 `now - ttl`，直接把整文件从 Manifest 摘除即可，零重写开销。 |
| **Puffin 索引容器** | `Puffin` (`src/puffin/`) | 源自 Apache Iceberg 规范的旁路打包格式。把一个 Parquet SST 配套的倒排、全文、布隆过滤索引全打包进唯一一个 `.puffin` 文件，避免对象存储小文件风暴。 |
| **有限状态转换器** | `FST` (`fst::Map`) | 倒排索引的词典数据结构。把有序字符串集合压成共享前后缀的状态机，体积小且原生支持等值、前缀、范围和正则表达式查询。 |
| **咆哮位图** | `RoaringBitmap` | 倒排索引里用来记录“某个 Tag 值出现在哪些行组/切片”的高压缩比位图，支持极速的交集（`AND`）与并集（`OR`）运算。 |
| **全文索引** | `Tantivy` (`src/index/src/fulltext_index/`) | Rust 生态的“Lucene”，用来给日志长文本分词建索引。GreptimeDB 内置英文 `SimpleTokenizer` 和中文结巴分词 `JiebaTokenizer`。 |
| **布隆过滤器** | `Bloom Filter` (`fastbloom`) | 极省空间的概率型跳数索引，专门对付 `trace_id` 等超高基数列：说“不存在”就 100% 不存在（直接整块跳过），说“存在”则需回源精查。 |

---

## 四、查询引擎（DataFusion / PromQL / 分布式）

| 术语 | 英文 / 源码符号 | 大白话解释 |
| :--- | :--- | :--- |
| **逻辑计划 / 物理计划** | `LogicalPlan` / `ExecutionPlan` | DataFusion 查询编译的两个阶段：逻辑计划描述“要算什么”（过滤、聚合、Join），经优化器改写后变成物理计划，描述“怎么多线程流式执行”。 |
| **时间线切分算子** | `SeriesDivide` | GreptimeDB 自定义的 PromQL 物理算子。把按 `(tags, timestamp)` 排好序的数据流按时间线边界切块，支持按 64 位 `__tsid` 极速切分。 |
| **即时向量对齐算子** | `InstantManipulate` | 按 PromQL 的 `[start, end]` 和步长 `step` 生成对齐时间网格，并在 `lookback_delta`（默认 5 分钟）内向前回看找最近的有效样本。 |
| **范围向量折叠算子** | `RangeManipulate` | 把 `[5m]` 等时间窗口内的多个样本折叠成嵌套的 `RangeArray`，直接喂给 `rate()`、`increase()`、`avg_over_time()` 等矢量化函数计算。 |
| **分布式合并扫描** | `MergeScanLogicalPlan` / `MergeScanExec` | 分布式查询的分水岭：把逻辑计划切成 Frontend 阶段和 Datanode 阶段，执行时负责并发向各个命中的 Region 下发子计划并汇聚结果流。 |
| **跨节点计划序列化** | `Substrait` (`src/common/substrait/`) | 跨语言/跨进程的查询计划二进制编码协议。GreptimeDB 通过 `ExtensionSerializer` 连自定义的 PromQL 算子也能编码发往 Datanode 下推执行。 |
| **列式流传输协议** | `Arrow Flight` | 基于 gRPC 的高性能 Arrow 列式数据流传输协议，Frontend 与 Datanode 之间靠它零拷贝回传查询结果的 `RecordBatch`。 |
| **远程动态过滤器** | `RemoteDynFilter` | 运行时由 Join 或 TopK 算子动态生成的过滤边界（例如前 10 名的当前最小值），实时下推给远端 Datanode 提前裁剪无用数据。 |

---

## 五、Rust 异步与系统工程术语

| 术语 | 英文 / 源码符号 | 大白话解释 |
| :--- | :--- | :--- |
| **Actor 事件循环** | `RegionWorkerLoop` + `tokio::select!` | 一个独立协程通过消息队列（`mpsc`）独占管理一组状态，外部只能发消息不能直接改内存，从根源上消灭多线程锁竞争与死锁。 |
| **静态枚举分发** | `enum_dispatch` | Rust 过程宏，把一组实现同一 Trait 的具体类型包进枚举里用 `match` 分发，既享受面向接口的抽象，又避免了 `Box<dyn Trait>` 的堆分配和虚表跳转。 |
| **向量重映射语言** | `VRL` (Vector Remap Language) | 专为可观测性日志/事件清洗设计的高性能安全脚本语言，被 GreptimeDB 直接内嵌进 Log Pipeline 的 `VrlProcessor` 中。 |
| **全局内存分配器** | `Jemalloc` (`tikv_jemallocator`) | 替代系统默认 `glibc malloc` 的多线程高性能内存分配器，能显著减少高并发 Rust 服务长期运行后的内存碎片与锁争抢。 |

