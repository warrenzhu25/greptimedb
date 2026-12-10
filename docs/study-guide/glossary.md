# 附录：GreptimeDB 核心术语大白话词典（Glossary）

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
