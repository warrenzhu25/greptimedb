# 第 5 章：多协议接入、日志 Pipeline 与 MetricEngine 宽表复用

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
