# 第 4 章：嵌入式 DataFusion 查询引擎、原生 PromQL 算子与分布式执行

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
