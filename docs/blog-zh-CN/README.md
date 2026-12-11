> **在线阅读**：[单页完整版 Markdown（浏览器直接预览）](greptimedb-blog-full.md) · [Kindle EPUB 下载（2:1 等宽字体）](greptimedb-blog-zh-CN.epub) · [进阶：源码导读系列](../study-guide/README.md)

# GreptimeDB 原理与架构设计：零门槛通读指南

这是一套写给普通后端与全栈工程师的 **GreptimeDB** 原理与架构设计系列博客。你不需要提前懂时序数据库内核、LSM-Tree、Apache Parquet、PromQL、DataFusion 或分布式共识协议，也能从零建立起对现代云原生时序与可观测性数据库的完整认知。

GreptimeDB 的核心命题可以用一句话概括：以对象存储 S3 与列式格式 Apache Parquet 为持久化底座，在上面构建自研的云原生 LSM 存储引擎 Mito2、多级旁路索引体系、无状态多协议网关 Frontend 与分布式元数据协调层 Metasrv，用统一的时序表模型把 Metrics（指标）、Logs（日志）与 Events/Traces（事件与链路）收敛进同一套同时支持标准 SQL 与原生 PromQL 的数据库中。

---

## 阅读路线与章节目录

每一章都遵循固定节奏：零门槛前置知识 → 现有方案痛点与竞品对比 → 核心设计原理与架构权衡 → 性能成本与适用边界 → 下一步看源码。

| 章节 | 标题 | 核心问题 | 建议阅读时间 |
| :--- | :--- | :--- | :--- |
| 第 0 篇 | [为什么需要 GreptimeDB：Prometheus 高基数噩梦、多套可观测割裂与新一代云原生时序库](./00-why-greptimedb.md) | 为什么高基数会把 Prometheus 打爆？指标、日志、链路割裂在三套系统里痛在哪里？ | 8 分钟 |
| 第 1 篇 | [云原生分布式架构：Frontend、Metasrv 与 Datanode 如何做到存算分离与弹性扩缩](./01-distributed-architecture-frontend-datanode-metasrv.md) | 三层架构各自管什么？存算分离后，节点故障和扩缩容如何避免漫长的数据拷贝？ | 10 分钟 |
| 第 2 篇 | [Mito2 存储引擎：如何把 LSM-Tree 和 Parquet/S3 融合成高吞吐低成本引擎](./02-mito2-lsm-on-parquet.md) | 对象存储不能随机写，LSM-Tree 如何把高频写入变成对 S3 友好的大块列存文件？ | 10 分钟 |
| 第 3 篇 | [破解高基数与日志检索：倒排索引、跳数索引、全文索引与时间窗口压缩 TWCS](./03-indexing-and-high-cardinality.md) | 百万级时间线与非结构化日志如何兼顾秒级检索与低存储成本？TWCS 为什么适合时序？ | 10 分钟 |
| 第 4 篇 | [一套引擎同时跑 SQL 与 PromQL：DataFusion 扩展、分布式下推与 Flow 实时流计算](./04-sql-promql-and-datafusion-query.md) | 同一套查询引擎如何既跑标准 SQL 又跑原生 PromQL？物化视图 Flow 如何省掉重复扫描？ | 10 分钟 |
| 第 5 篇 | [WAL/Kafka 高可用、边云协同与选型对比：GreptimeDB vs VictoriaMetrics vs OpenObserve](./05-wal-ha-and-ecosystem-tradeoffs.md) | 节点挂了怎么保证零丢数？车联网与边缘端如何同步上云？什么时候不该选 GreptimeDB？ | 10 分钟 |

---

## 与源码导读的配合方式

本系列聚焦于设计动机、核心原理与架构权衡，不堆砌源码符号与逐行代码讲解。建议先按顺序通读完这 6 篇文章建立全局心智模型，再进入 [GreptimeDB 源码深度导读](../study-guide/README.md) 与 [核心术语表](../study-guide/glossary.md)，带着架构地图去对照具体 Rust 模块与实现细节。
