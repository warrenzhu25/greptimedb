# 第 3 章：TWCS 压缩、Puffin 多级索引与 TTL 淘汰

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
