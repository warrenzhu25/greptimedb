> **零门槛先修**：如果直接读源码较吃力，建议先读 [原理与架构设计博客系列（通俗入门版）](../blog-zh-CN/README.md) · [原理博客单页版](../blog-zh-CN/greptimedb-blog-full.md) · [原理博客 EPUB](../blog-zh-CN/greptimedb-blog-zh-CN.epub)

> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](greptimedb-study-guide-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](greptimedb-study-guide-zh-CN.epub)

# GreptimeDB 深度解析：原理博客、核心源码导读与术语表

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
