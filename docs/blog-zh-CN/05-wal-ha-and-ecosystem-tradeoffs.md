# 第 5 篇：WAL/Kafka 高可用、边云协同与选型对比：GreptimeDB vs VictoriaMetrics vs OpenObserve

前面四篇我们把 GreptimeDB 的三层分布式架构、Mito2 存储引擎、多级索引与双语查询引擎拆解完毕。但任何数据库要真正上生产，架构师最后一定会追问三个最现实的问题：

1. **机器突然断电或机房丢了一台 Datanode，内存里还没刷成 Parquet 的数据会不会丢**？
2. **如果我的业务在物联网、车联网或边缘机房，断网了怎么办？怎么同步回云端**？
3. **市面上开源方案这么多，我到底该选 GreptimeDB、VictoriaMetrics、ClickHouse 还是 OpenObserve**？

这一篇我们把高可用机制、边云协同场景和诚实的选型指南一次讲透。

---

## 一、前置背景知识（零门槛）

### 1. 什么是 WAL（预写日志）与 RPO=0

前面提到，数据写入 Mito2 时先进入内存（MemTable），攒够一批才刷成 Parquet 上传 S3。如果机器在“进内存之后、传 S3 之前”突然断电，内存瞬间清空，这几秒钟的数据岂不是丢了？

**WAL**（Write-Ahead Log，预写日志）就是防止丢数的安全绳：任何写入在进入内存之前，必须先顺序追加到持久化的日志存储里并确认落盘。机器重启后，只要从 WAL 里把最后那几秒未刷盘的日志重放一遍，内存状态就能 100% 还原。在容灾术语里，不丢失任何已确认写入的数据，叫做 **RPO = 0**（零数据丢失）。

### 2. 本地 WAL 与远程共享 WAL 的区别

- **本地 WAL**：日志写在 Datanode 自己的本地硬盘上。速度快、部署极简，但如果这台机器的整块硬盘彻底物理损坏，还没刷到 S3 的最后几秒数据就无法从别的机器恢复。
- **远程共享 WAL**（如 Kafka）：Datanode 把 WAL 写进一个高可用的分布式消息队列（如多副本 Kafka 集群）。就算某台 Datanode 整机报废，Metasrv 把它的 Region 调度到另一台健康 Datanode 后，新节点直接去 Kafka 拉取最后几秒的日志就能无损恢复，实现真正意义上的计算节点无状态高可用。

### 3. 什么是边云协同（Edge-Cloud Collaboration）

在车联网、智能制造工厂或边缘基站场景里，设备端往往网络不稳定、带宽昂贵且硬件资源有限。如果每条传感器数据都实时走 4G/5G 传回云端，不仅流量费惊人，一进隧道断网数据就全丢。**边云协同** 的模式是在边缘设备或车机端跑一个极轻量的单机数据库，本地缓存、离线分析、压缩汇总，等连上 Wi-Fi 或网络通畅时，再批量增量同步到云端大数据集群。

---

## 二、现有方案的痛点 & 竞品对比

在高可用架构与边缘场景适配上，各家开源方案走向了截然不同的路线：

1. **VictoriaMetrics**：主打极致的单机与集群性能、超低内存与磁盘占用，运维门槛极低。但在原生日志检索、复杂 SQL 关联以及开放数据湖格式（Parquet/S3 原生）上不是它的设计目标——它的哲学是“指标用 VictoriaMetrics，日志另起 VictoriaLogs”。
2. **OpenObserve**：主打极致的云原生无状态与低成本，把 Logs、Metrics、Traces 全部统一在 S3 Parquet 上，开箱自带漂亮的一体化 Web UI（对标 Kibana/Grafana）。但在底层存储引擎形态上，它更偏无状态流式落盘与批量检索，不像 GreptimeDB 那样拥有具备完整 Region 租约、LSM 多版本更新合并与边缘单机嵌入式能力的数据库内核。
3. **ClickHouse**：OLAP 吞吐性能王者，但重度依赖专业 DBA 维护表引擎、分片副本与写入批处理，原生不支持 PromQL，也较难裁剪塞进资源受限的车机或工业边缘网关里。

| 选型维度 | GreptimeDB | VictoriaMetrics | OpenObserve | ClickHouse |
| :--- | :--- | :--- | :--- | :--- |
| 核心基因 | 云原生分布式时序与可观测数据库 | 极致高效的指标监控时序库 | 轻量一体化可观测性平台（偏替代 ELK） | 通用高性能列存 OLAP 引擎 |
| 数据模型与生态 | 统一表模型 + 开放 Parquet + SQL/PromQL | 专有指标格式 + MetricsQL | 统一 Stream + Parquet + SQL/PromQL | 宽表 MergeTree + ClickHouse SQL |
| 高可用 WAL 机制 | 可插拔（本地 RaftEngine 或远程 Kafka） | 本地盘复制副本（Replication Factor） | 本地 WAL 或外部消息队列 + S3 | ClickHouse Keeper + 多副本表 |
| 多协议写入与日志 Pipeline | 内置多协议网关 + YAML/VRL 日志预处理 | 丰富指标协议（无内置日志 Pipeline） | 内置多协议 + VRL 转换 + Web UI | 需配合 Vector/FluentBit 等外部采集器 |
| 边云协同 / 车联网适配 | 极强（单二进制低占用，原生支持车端/边缘） | 较强（单机轻量，但偏纯指标） | 一般（侧重云端可观测集群） | 弱（资源开销偏重） |
| 开箱即用可视化 UI | 基础管理台（推荐配合 Grafana） | 基础 UI（推荐配合 Grafana） | 极强（自带完整日志/指标/链路仪表盘） | 需配合 Grafana 或外部 BI |

---

## 三、核心设计原理与架构权衡

### 1. 可插拔 WAL：在部署极简与零丢数高可用之间自由切换

GreptimeDB 没有把用户绑死在单一 WAL 方案上，而是抽象出统一的 `LogStore` 接口，提供两种后端：

```text
  模式 A：本地 RaftEngine（单机 / 边缘 / 轻量化部署）
  [ Datanode ] ---> 本地 SSD 顺序写 RaftEngine WAL ---> 异步刷 Parquet 到本地盘或 S3
  优点：零外部依赖，延迟极低；代价：整机磁盘损毁时可能丢失未刷盘的数秒热数据。

  模式 B：分布式 Kafka WAL（云端核心生产高可用部署）
  [ Datanode #1 ] ---> 多副本 Kafka 集群 (共享 WAL) ---> 异步刷 Parquet 到 S3
                             |
                   (若 Datanode #1 宕机)
                             v
  [ Datanode #2 ] <--- 从 Kafka 重放最后几秒日志 + 读 S3 Manifest，秒级无损接管
  优点：RPO = 0，计算节点宕机秒级无缝切换；代价：需要运维一套 Kafka 集群。
```

这种设计非常务实：测试环境、边缘网关、中小规模单机直接用内置的 **RaftEngine**（一个轻量高效的 Rust 嵌入式日志引擎），开箱即用；等到核心生产集群需要跨可用区容灾、秒级无损故障转移时，只需改配置切换为 **Kafka WAL**，上层存储引擎与业务代码零改动。

### 2. MetricEngine：破解“十万张小指标表”的元数据爆炸

Prometheus 生态里，一个中大型 Kubernetes 集群轻轻松松就能产生几千上万个不同的指标名（Metric Name）。如果按传统数据库思路，给每个指标名单独建一张物理表、单独开一个 Region，Metasrv 的元数据和 Datanode 的 MemTable 会瞬间被几万个稀疏小表撑爆。

GreptimeDB 为此专门设计了 **MetricEngine** 物理复用层：对用户而言，每个指标看起来依然是一张独立的逻辑表（方便 SQL 和 PromQL 查询）；但在底层，成千上万张逻辑指标表会被透明地复用到同一对共享的物理 Mito2 Region（一张物理数据表 + 一张物理元数据表）里。这既保留了关系表的清晰语义，又彻底消除了海量小表带来的元数据与小文件碎片开销。

### 3. 边云协同与多模态接入

因为 GreptimeDB 使用 Rust 编写、无 JVM GC 停顿且内存占用可控，它的同一个二进制可以以 Standalone 模式直接运行在车载计算单元、工业网关或边缘服务器上：

- **边缘侧**：本地接收 CAN 总线、MQTT、OTLP 或传感器数据，借助内置的日志 Pipeline 做字段清洗与结构化，本地存 Parquet 并可用 Flow 引擎做实时告警与降采样。
- **云端侧**：网络恢复后，边缘端将聚合结果或压缩后的时间块批量同步到云端分布式 GreptimeDB 集群，云端既能用 SQL/PromQL 跨车队全局分析，又能让数据湖直接消费 S3 上的标准 Parquet 文件用于 AI 模型训练。

---

## 四、性能/成本收益与适用边界：一张诚实的选型决策表

没有哪款数据库适合所有场景。结合前五篇的原理剖析，你可以按下面四条决策线快速对号入座：

- **优先选择 GreptimeDB 的场景**：
  - 你想用 **一套云原生数据库** 统一承接 Metrics、Logs、Events/Traces，并且同时需要 **标准 SQL 与原生 PromQL**。
  - 你看重 **对象存储 S3 低成本** 与 **开放 Apache Parquet 数据湖生态**，不想被封闭格式绑定。
  - 你有 **车联网、物联网、边缘计算** 场景，需要从资源受限的单机平滑演进到云端分布式集群。
- **优先选择 VictoriaMetrics 的场景**：
  - 你的核心诉求是 **纯粹的高性能 Prometheus 指标监控**，不需要复杂 SQL 和日志全文检索，追求极致的运维简单与单机性价比。
- **优先选择 OpenObserve 的场景**：
  - 你的首要痛点是 **替换昂贵的 ELK 栈**，希望开箱即用自带完整 Web 可视化 UI、告警与仪表盘，且团队不想自己维护一套带协调节点的分布式数据库集群。
- **优先选择 ClickHouse 的场景**：
  - 你的核心负载是 **超大规模宽表 BI 分析、用户行为漏斗、广告归因等通用 OLAP**，不需要原生 PromQL，且团队具备成熟的 ClickHouse 运维能力。

---

## 五、下一步看源码

至此，你已经掌握了 GreptimeDB 从云原生三层架构、Mito2 存储内核、多级索引、DataFusion 双语查询到高可用选型的完整设计蓝图。接下来可以进入源码导读的最后两篇，查看多协议写入网关、日志 Pipeline、`MetricEngine` 以及与 OpenObserve 的源码级横向对比：[第 5 章：多协议写入、日志 Pipeline 与 MetricEngine](../study-guide/05-ingestion-protocols-logs-pipelines-and-traces.md) 和 [第 6 章：GreptimeDB vs OpenObserve 源码级对比与工程启示](../study-guide/06-greptimedb-vs-openobserve-and-lessons.md)。
