# 第 4 篇：一套引擎同时跑 SQL 与 PromQL：DataFusion 扩展、分布式下推与 Flow 实时流计算

如果你同时做过运维监控和业务开发，一定感受过查询语言的分裂：运维工程师习惯在 Grafana 里写 `rate(http_requests_total[5m])` 这种极其精炼的 **PromQL** 来算 QPS 和 P99 延迟；但一旦要把这张表和业务元数据表做 `JOIN`，或者按多维度统计日志 Top 10 报错原因，PromQL 就立刻捉襟见肘，必须换回 **SQL**。

大多数数据库要么只懂 SQL，要么只懂 PromQL，或者在 SQL 引擎外面套一层脆弱的“PromQL 转 SQL 翻译器”。GreptimeDB 另辟蹊径，基于 **Apache DataFusion** 让 SQL 和原生 PromQL 在同一套向量化执行引擎上并驾齐驱，还顺手引入了 **Flow 持续流计算引擎** 来消除重复扫描。

---

## 一、前置背景知识（零门槛）

### 1. 什么是 SQL 与 PromQL 的本质差异

- **SQL**（结构化查询语言）：面向二维关系表，强项是任意列的过滤、多表关联（JOIN）、分组聚合（GROUP BY）、窗口函数以及复杂业务逻辑表达。但它写“按 15 秒步长对齐时间点、自动处理计数器重置（Counter Reset）并算 5 分钟增长率”会非常啰嗦。
- **PromQL**（Prometheus 查询语言）：专为时序曲线设计的领域语言。它的核心概念是 **步进求值**（Range Eval）和 **回看窗口**（Lookback Delta）——比如从 10:00 到 11:00 每隔 15 秒取一个评估点，往回看 5 分钟的数据，自动处理进程重启导致的计数器归零，一行表达式就能算出平滑的请求速率曲线。

### 2. 什么是向量化查询引擎（Apache DataFusion）

传统数据库执行查询是“一次处理一行（火山模型）”，每行都要经历一连串函数调用，CPU 缓存利用率低。现代分析引擎（包括基于 Apache Arrow 的 **DataFusion**）采用 **向量化执行**（Vectorized Execution）：每次直接从列存里拉出一整批（比如 8192 行）同列数据，放进连续的 Arrow 内存数组里，利用 CPU 的 SIMD 指令一次性批量计算，吞吐量往往比逐行处理高出一个数量级。

### 3. 什么是持续聚合与物化视图（Continuous Aggregation / Flow）

假设你有一个大盘，100 个人同时打开，每 10 秒刷新一次“过去 24 小时各服务的错误数汇总”。如果每次刷新都去扫 24 小时的原始明细表，计算资源会瞬间被重复查询打爆。

**持续流计算**（Flow）的思路是：数据刚写进明细表时，顺手在后台增量算好按分钟汇总的结果，写进一张极小的结果表（物化视图）里。之后大盘直接查这张几千行的结果表，查询耗时从几秒直接降到几毫秒。

---

## 二、现有方案的痛点 & 竞品对比

让不同查询范式共存，业界踩过不少坑：

1. **PromQL 翻译成标准 SQL 的语义失真**：一些系统试图用字符串拼接把 PromQL 翻译成普通 SQL，但 PromQL 的回看空值填充、计数器重置检测、正则标签匹配和隐式时间序列对齐很难用标准 SQL 完整且高效地表达，往往出现边缘语义不兼容或生成的 SQL 极其臃肿缓慢。
2. **Prometheus 缺乏通用 SQL 能力**：面对日志检索、多表关联、高基数去重统计（如 `COUNT(DISTINCT user_id)`），纯 PromQL 引擎无能为力。
3. **ClickHouse 等纯 OLAP 缺少原生 PromQL 与增量降采样**：虽然 ClickHouse 支持物化视图，但想直接接入 Grafana Prometheus 数据源并用标准 PromQL 画图，需要引入第三方代理层，兼容性与性能损耗都较难控制。

| 能力维度 | Prometheus | ClickHouse | OpenObserve | GreptimeDB |
| :--- | :--- | :--- | :--- | :--- |
| 标准 SQL 能力 | 无 | 强（ClickHouse SQL） | 强（DataFusion SQL） | 强（DataFusion 标准 SQL + 时间窗口扩展） |
| 原生 PromQL 兼容度 | 100% 基准参考 | 无原生支持 | 内置 PromQL 执行支持 | 高（DataFusion 自定义原生 PromQL 算子） |
| 分布式计算下推 | 单机（集群靠 Thanos/Mimir） | 原生分布式下推 | 分布式扇出查询 | Substrait 逻辑计划下推 + Arrow Flight 传输 |
| 内置实时流聚合 | Recording Rules（周期轮询重算） | Materialized View | 告警/流处理管道 | 独立 Flow 增量流计算引擎 |

---

## 三、核心设计原理与架构权衡

GreptimeDB 没有自己从零造 SQL 优化器和向量化算子，而是深度拥抱 Apache Arrow 与 DataFusion 生态，在上面长出了三项关键能力：**原生 PromQL 算子扩展、分布式计划下推，以及增量流计算 Flow**。

```text
           SQL 查询                     PromQL 查询 (含 TQL)
              |                                  |
              v                                  v
     [ SQL 语法解析器 ]                [ PromQL 专用规划器 ]
              |                                  |
              +----------------+-----------------+
                               |
                               v
             [ 统一 DataFusion 逻辑计划 LogicalPlan ]
          (标准过滤/聚合算子 + 自定义 PromQL 专用算子)
                               |
                Frontend 拆分为分布式执行计划
                               |
          +--------------------+--------------------+
          | Substrait 序列化下推                     | Substrait 序列化下推
          v                                         v
  +-----------------------+                 +-----------------------+
  |     Datanode #1       |                 |     Datanode #2       |
  | 本地扫描 Parquet + 剪枝 |                 | 本地扫描 Parquet + 剪枝 |
  | 执行局部过滤与预聚合     |                 | 执行局部过滤与预聚合     |
  +-----------------------+                 +-----------------------+
          | Arrow Flight 零拷贝流式回传              | Arrow Flight 零拷贝流式回传
          +--------------------+--------------------+
                               |
                               v
                [ Frontend 汇总归并 & 返回结果 ]
```

### 1. 原生 PromQL 算子：不做脆弱翻译，直接融进引擎

GreptimeDB 解析 PromQL 后，并不是把它硬翻译成 SQL 文本，而是直接生成 DataFusion 的 **逻辑执行计划**，并把 PromQL 独有的语义封装成原生的自定义物理算子（例如负责时间序列分组切割的算子、负责步进采样与回看窗口的算子、负责 `rate`/`increase` 区间计算的算子）。

这样做有两个巨大好处：
- **语义高保真**：完全按照 Prometheus 的数学语义和边界规则执行，兼容绝大多数现成 Grafana 监控大盘。
- **共享全部底层优化**：PromQL 查询自动享受到 DataFusion 的向量化 SIMD 计算、谓词下推、Parquet 行组裁剪和 Puffin 索引加速，甚至可以通过 GreptimeDB 独创的 **TQL**（Time-Series Query Language）语法，把 PromQL 嵌套进 SQL 里做二次聚合或 `EXPLAIN` 性能诊断。

### 2. Substrait + Arrow Flight：把计算推到离数据最近的地方

在存算分离分布式集群里，最忌讳的做法是把 Datanode 上的几百万行原始数据全拉回 Frontend 再做过滤和汇总——网络带宽会立刻被打满。

GreptimeDB 的 Frontend 会在优化阶段识别出哪些过滤（`WHERE`）、列投影和局部聚合（Partial Aggregate）可以在每个分片内部独立完成，然后把这部分子计划用跨语言标准格式 **Substrait** 序列化，直接下推给各个 Datanode。每个 Datanode 本地扫描自己的 Region 数据算完局部结果后，再通过基于 gRPC 的 **Apache Arrow Flight** 协议，把列式 Arrow 数据块以极低序列化开销流式传回 Frontend 做最终汇总。

### 3. Flow 引擎：面向时序的增量持续计算

相比 Prometheus Recording Rules 每隔一分钟暴力重新扫描过去一小时的数据，GreptimeDB 的 **Flow** 组件（基于差分数据流思想）采用真正的 **增量计算**：

- 写入 Frontend 的数据在落入原始表的同时，会异步镜像一份增量变更流发往 Flownode（单机模式下就在本进程内执行）。
- Flow 维护着轻量的状态窗口，只针对新到达的这批增量行更新聚合结果（例如按 1 分钟窗口统计的 `SUM`、`AVG`、`COUNT`），再把更新后的结果自动写入目标汇总表。
- 业务大盘和长期趋势分析直接查这张持续更新的汇总表，彻底摆脱“数据越攒越多、大盘越刷越慢”的怪圈。

---

## 四、性能/成本收益与适用边界

这套统一查询与流计算架构带来了三方面收益：

- **研发与运维语言统一**：一套集群同时承接 Grafana PromQL 大盘、BI 工具 SQL 报表和日志即时排障，减少数据同步链路。
- **网络传输量锐减**：Substrait 下推把 90% 以上的数据过滤和预聚合消化在 Datanode 本地，避免 Frontend 成为单点瓶颈。
- **高频大盘算力成本大幅下降**：通过 Flow 提前做好 1 分钟、1 小时粒度的降采样（Downsampling），把原本每次查询都要扫描数 GB 明细的开销压降到毫秒级。

需要清晰认知的边界：

- **超大规模复杂多表 Shuffle JOIN 并非强项**：虽然 GreptimeDB 支持完整 SQL 和 JOIN，但它本质上是时序与可观测性数据库，而非专门针对 PB 级数仓大宽表星型关联优化的 MPP 数仓（如 Doris、StarRocks 或 Trino）。把几张百亿行大表直接做多路 `JOIN`，很容易耗尽 Coordinator 节点内存。
- **PromQL 极少数冷门特性差异**：虽然核心 PromQL 兼容度极高，但在极复杂的子查询嵌套或特定版本新函数上，上线迁移旧监控大盘前仍建议做一次回归验证。

---

## 五、下一步看源码

如果你想对照源码看看 DataFusion 如何在 GreptimeDB 里被深度定制、PromQL 自定义物理算子如何实现，以及 Substrait 分布式下推的完整链路，请跳转源码导读：[第 4 章：查询引擎（DataFusion 与原生 PromQL）](../study-guide/04-query-engine-datafusion-and-promql.md)。
