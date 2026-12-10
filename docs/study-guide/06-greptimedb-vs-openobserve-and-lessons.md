# 第 6 章：GreptimeDB vs. OpenObserve 深度架构对比与 Rust 工程启示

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
