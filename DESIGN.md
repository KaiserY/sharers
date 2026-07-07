# Sharers Design

Status: draft
Date: 2026-07-01

Sharers is a Rust financial data interface library inspired by AKShare, but with
an Arrow-native table core and optional Polars-powered computation. The goal is
to make Chinese and global market data usable from Rust without forcing callers
through Python, while keeping enough AKShare compatibility that users can map
existing notebooks and research code to Rust APIs predictably.

## Reference Findings

Local references:

- `../akshare` is the Python source-of-truth for endpoint coverage and naming.
  It emphasizes one-line data access and returns pandas tables with Chinese
  column aliases in many endpoints.
- `../akshare-rs` is a pure Rust implementation with async `reqwest` transport,
  feature-gated market modules, mock-server support, and typed `Vec<Struct>`
  returns. It is the strongest reference for provider URLs, Rust parsing, and
  module inventory, but Sharers should not copy its response model as-is.
- `../akquant` shows a Rust core plus Python binding model and uses Polars for
  factor/backtest workloads. It is useful for future Python interop, not for the
  first data API boundary.
- `../borsa` separates connector contracts, routing, middleware, mock
  connectors, and facade APIs. Its provider fallback and deterministic mock
  strategy are good patterns for live market data reliability.
- `../paft` models provider-agnostic financial concepts and optional DataFrame
  export. It is a good interop target, but Sharers should keep its own
  table-first endpoint model because AKShare exposes many broad tabular
  datasets that do not fit only quote/history/fundamental structs.
- `../openbb_akshare` maps AKShare into OpenBB standard models. It is a useful
  example of alias mapping, default date ranges, and provider-specific query
  parameters.

External references:

- AKShare docs list broad data families across stocks, futures, bonds, funds,
  options, forex, macro, crypto, high-frequency data, tools, and HTTP/Docker
  deployment: https://akshare.akfamily.xyz/
- Arrow Rust is the official Rust implementation of Apache Arrow and Parquet.
  It is the primary reference for crate topology, `Buffer`, `RecordBatch`,
  schema, IPC, Parquet, and release cadence:
  https://github.com/apache/arrow-rs
- Arrow Rust `RecordBatch` is a two-dimensional column-oriented batch with a
  schema and equal-length columns, suitable as Sharers' canonical table unit:
  https://docs.rs/arrow/latest/arrow/record_batch/struct.RecordBatch.html
- Arrow `Buffer` can be cloned and sliced without copying underlying data, and
  can be created from `bytes::Bytes` without copying:
  https://docs.rs/arrow/latest/arrow/buffer/struct.Buffer.html
- `bytes::Bytes` is a cheaply cloneable and sliceable contiguous memory type
  designed for zero-copy network programming:
  https://docs.rs/bytes/latest/bytes/struct.Bytes.html
- Polars Rust is a DataFrame library based on Apache Arrow's memory model and
  recommends lazy queries for optimized parallel expression execution:
  https://docs.rs/polars/latest/polars/
- DataFusion is a Rust query engine using Apache Arrow as its in-memory format.
  It is the best reference for Arrow-native execution boundaries, not a direct
  first dependency:
  https://github.com/apache/datafusion
- ConnectorX is a useful reference for high-throughput ingestion into
  DataFrames with memory-efficiency as a first-class constraint:
  https://github.com/sfu-db/connector-x
- ADBC defines Arrow-oriented database connectivity APIs and is relevant for
  future database/provider integration:
  https://github.com/apache/arrow-adbc
- ROAPI shows an Arrow/DataFusion data-serving architecture with query
  frontends, data loading, and response encoding separated cleanly:
  https://github.com/roapi/roapi
- `arrow2` is not the default dependency choice, but is still worth studying
  for transmute-free Arrow API design and stricter low-level ergonomics:
  https://github.com/jorgecarleitao/arrow2
- OpenBB positions itself as a "connect once, consume everywhere" data platform,
  which is relevant for future provider/facade integration:
  https://github.com/OpenBB-finance/OpenBB
- Related Rust crates to track: `arrow`, `polars`, `yfinance-rs`,
  `yahoo_finance_api`, `paft`, `borsa`, `ta`, and `yata`.
- Macro tooling references: `syn`, `quote`, `darling`, `proc-macro-crate`,
  `typed-builder`, `strum`, and `schemars`. `sharers-derive` should use this
  ecosystem instead of hand-parsing attributes.

## Architectural Position

Sharers' first-class abstraction is an Arrow-native table dataset, not a
provider-specific client, not a pandas clone, and not only a typed financial
domain model.

```text
provider wire response
  -> source-specific parser
  -> canonical schema + localized metadata
  -> Arrow RecordBatch dataset
  -> optional Polars, paft, Python, OpenBB, or CLI presentation
```

The core direction is table-first with financial semantics:

- `paft` is the best reference for rigorous financial semantics, provider
  metadata policy, open enum handling, and optional DataFrame integration.
- `borsa` is the best reference for connector contracts, provider routing,
  fallback, middleware, tracing, and mock-driven testing.
- Sharers should not copy `paft` as the primary model because AKShare-style
  coverage includes many broad tabular datasets beyond quotes, candles, and
  fundamentals.
- Sharers should not copy `borsa` as the core model because provider capability
  routing is not the lowest-level abstraction; it belongs above endpoint/schema
  contracts.

The dependency direction should stay strict:

```text
sharers-core
  <- sharers-arrow
  <- sharers-providers
  <- sharers

optional side layers:
sharers-derive  -> generates impls against sharers-core traits
sharers-polars  -> converts sharers-arrow datasets to Polars
sharers-router  -> borsa-style provider selection and fallback, later
sharers-python  -> Python/PyArrow/Polars bridge, later
```

`sharers-core` must be usable without `reqwest`, `polars`, and preferably without
full Arrow array dependencies. Arrow schema types may be optional, but concrete
`RecordBatch` and array builders belong in `sharers-arrow`.

## Goals

- Provide a pure Rust, async-first financial data library with AKShare-style
  endpoint coverage.
- Use Arrow `RecordBatch` and `Schema` as the canonical runtime table
  representation, while keeping `sharers-core` focused on logical contracts.
- Use Polars as an optional compute layer for expressions, joins, resampling,
  indicators, factor calculations, and file IO.
- Preserve established endpoint/interface names and source-specific semantics
  where useful, but expose canonical English column names by default.
- Keep source metadata, original column aliases, units, market, timezone,
  adjustment basis, source URL family, and collection time attached to schemas.
- Treat internationalization as schema metadata, not only documentation text:
  stable field ids remain language-neutral while labels, descriptions, units,
  market names, provider names, and output-view labels can be localized.
- Make live data access testable with fixture and mock transports.
- Make zero-copy and zero-cost design a real engineering constraint: avoid
  intermediate row structs, avoid avoidable string allocation, use borrowed
  slices and column builders on hot paths, and keep abstractions monomorphized
  where endpoint-specific code benefits from static dispatch.

## Non-Goals

- Do not reimplement a full trading engine, portfolio system, or backtester in
  this crate. Those belong in AKQuant-like layers above Sharers.
- Do not require Python, pandas, or AKShare at runtime for the default Rust API.
- Do not normalize every provider result into a small set of typed structs.
  AKShare's value is broad tabular coverage; typed views should be layered on
  top of the table core.
- Do not hide data-source volatility. Provider names, freshness, adjustment
  basis, and partial failures must remain inspectable.
- Do not promise literal zero copies across every boundary. HTTP decompression,
  text decoding, JSON parsing, CSV tokenization, Arrow builder materialization,
  and Polars transformations can require allocation. The rule is no avoidable
  copies and no abstraction tax in the hot path.

## Zero-Copy / Zero-Cost Design

Zero-copy is a design constraint, not marketing text. Sharers should preserve raw
response bytes as long as useful, parse with borrowed views where possible, and
materialize directly into Arrow columns. The canonical hot path is:

```text
reqwest::Response
  -> bytes::Bytes
  -> SourcePayload { body: Bytes, metadata }
  -> parser over &[u8] / &str slices
  -> Arrow builders or Arrow Buffer
  -> RecordBatch
  -> optional Polars DataFrame/LazyFrame
```

Hard rules:

- Fetch provider responses as `Bytes` at the transport boundary by default.
  `response.text()` and `response.json()` are allowed for low-risk endpoints,
  but provider code should not depend on them as the only parsing path.
- Keep raw `Bytes` attached to recorded fixtures and parser diagnostics so live
  responses can be replayed byte-for-byte.
- Avoid `Vec<RowStruct>` as the canonical intermediate representation. Parse
  directly into column builders, or into small borrowed token structs such as
  `RawRow<'a>` only inside parser functions.
- Prefer `&[u8]`, `&str`, `Cow<'a, str>`, typed ids, and enum values over
  allocating `String` during parsing. Allocate canonical strings only when
  Arrow string builders need ownership.
- Separate transport bytes, wire parsing, normalization, and Arrow building so
  the parser can be benchmarked without network and without Polars.
- Use generic endpoint/request traits for compile-time specialization where the
  public API is static. Use trait objects only for router/catalog/fallback
  surfaces where dynamic dispatch is a feature, not on the inner parser loop.
- Do not put Polars in the fetch path. Polars is a consumer of `DataSet`, not
  the representation providers build.

Accepted copies:

- Decompression allocates a decoded body.
- Character-set conversion allocates if the provider is not UTF-8.
- JSON/HTML/CSV parsing may allocate for unescaped strings, normalized names,
  or values that must outlive the source payload.
- Arrow primitive builders own their value buffers. Numeric parsing from text
  still writes new typed values; that is materialization, not avoidable copying.
- Polars operations may rechunk, cast, or transform Arrow buffers depending on
  operation and dtype support.

Core API implications:

```rust
pub struct SourcePayload {
    pub body: bytes::Bytes,
    pub content_type: Option<String>,
    pub charset: Option<String>,
    pub source: SourceMeta,
}

pub trait WireParser {
    type Output;

    fn parse(&self, payload: &SourcePayload) -> Result<Self::Output>;
}
```

Parser implementations should prefer this shape:

```rust
fn parse_ohlcv(payload: &SourcePayload) -> Result<DataSet> {
    let input = std::str::from_utf8(&payload.body)?;
    let mut date = Date32Builder::new();
    let mut open = Float64Builder::new();
    let mut close = Float64Builder::new();

    for row in split_source_rows(input) {
        // Borrow row fields, parse numbers, append directly to Arrow builders.
    }

    build_record_batch(date, open, close)
}
```

For binary or Arrow-compatible payloads, prefer shared buffers:

```rust
let buffer = arrow_buffer::Buffer::from(payload.body.clone());
```

This is the important bridge: `Bytes` can be cheaply cloned/sliced, and Arrow
`Buffer` can be created from `Bytes` without copying. That does not remove
parsing cost for text formats, but it gives Sharers a zero-copy foundation for
fixtures, binary payloads, IPC-like data, and future Arrow-native providers.

Design targets:

- `sharers-core`: no concrete Arrow arrays, no reqwest, no Polars.
- `sharers-providers`: owns `Bytes` transport and source-specific parsers.
- `sharers-arrow`: owns builders, `Buffer`, `ArrayRef`, `RecordBatch`, IPC, and
  schema conversion.
- `sharers-polars`: only converts/consumes Arrow-backed `DataSet`.
- `sharers-derive`: generates request/schema/parser glue so endpoint code stays
  static and small.

Projects worth cloning for this part:

- `apache/arrow-rs`: primary source for `Buffer`, array builders, schema,
  RecordBatch, IPC, Parquet, and crate splitting.
- `pola-rs/polars`: Arrow-backed DataFrame design, lazy engine, chunking,
  conversion, feature discipline, and benchmarks.
- `apache/datafusion`: Arrow-native query/execution boundaries, physical
  planning, schema handling, and object-store/data-source interfaces.
- `sfu-db/connector-x`: high-throughput ingestion into DataFrames, partitioned
  loading, and memory-efficient conversion design.
- `apache/arrow-adbc`: future Arrow-first database/provider interface.
- `roapi/roapi`: API/server layering around Arrow/DataFusion without mixing
  loading, planning, and encoding concerns.
- `jorgecarleitao/arrow2`: low-level Arrow API ergonomics and transmute-free
  safety ideas, even if Sharers defaults to official `arrow-rs`.
- `duckdb/duckdb-rs`: optional later reference for Arrow/Polars/DuckDB
  interop, not for the first core.

## Core Architecture

The public facade should be small:

```rust
let client = sharers::Client::builder().build()?;

let data = client
    .stock_zh_a_hist()
    .symbol("000001")
    .period(Period::Daily)
    .adjust(Adjust::None)
    .date_range("2017-03-01", "2023-10-22")?
    .fetch()
    .await?;

let batch: &arrow_array::RecordBatch = data.first_batch()?;

#[cfg(feature = "polars")]
let df = data.to_polars()?;
```

Internally, each endpoint follows the same pipeline:

```text
request builder
  -> endpoint descriptor
  -> transport client
  -> wire decoder
  -> normalization
  -> Arrow array builders
  -> schema validation
  -> DataSet<RecordBatch>
```

The key distinction from `akshare-rs` is that endpoint implementations should
build columns directly instead of accumulating `Vec<Struct>` as the primary
result. Typed structs are still useful for small domain values and convenience
views, but the canonical return type is tabular.

### Phase 1 Vertical Slice

The first implemented provider slice is Eastmoney K-line and quote table data
because it is representative, stable, UTF-8 JSON, and shared by several AKShare
endpoints. The initial endpoints are:

- `stock_zh_a_hist`: A-share daily/weekly/monthly K-line data.
- `fund_etf_hist_em`: ETF daily/weekly/monthly K-line data.
- `stock_zh_index_daily_em`: stock index daily K-line data whose compatibility
  view already uses English output columns.
- `stock_zh_a_hist_min_em`: A-share 5/15/30/60-minute K-line data. The
  one-minute `trends2/get` variant is intentionally left for a separate schema
  because its wire payload and available history differ from `kline/get`.
- `stock_zh_a_spot_em`: paginated A-share realtime spot quote table from
  Eastmoney `clist/get`.
- `stock_sh_a_spot_em`, `stock_sz_a_spot_em`, and `stock_bj_a_spot_em`:
  Shanghai, Shenzhen, and Beijing A-share realtime spot quote subsets from the
  same `clist/get` source family.
- `stock_cy_a_spot_em`, `stock_kc_a_spot_em`, and `stock_zh_b_spot_em`:
  ChiNext, STAR Market, and B-share realtime spot quote subsets. They use the
  same stock spot schema and parser with endpoint-specific Eastmoney `clist/get`
  host and `fs` filters.
- `stock_new_a_spot_em`: paginated newly listed A-share realtime spot quote
  table from the same `clist/get` family. It has its own schema because AKShare
  inserts `上市日期` into the stock quote output.
- `stock_zh_a_st_em` and `stock_zh_a_stop_em`: paginated special A-share
  realtime quote tables for risk-warning and delisted/legacy A-shares. They use
  the same Eastmoney `clist/get` protocol but a narrower compatibility output.
- `stock_zh_ab_comparison_em`: paginated A/B-share price comparison table from
  Eastmoney `clist/get`, including paired A/B symbols, names, latest prices,
  percent changes, and price ratio.
- `stock_zh_index_spot_em`: paginated China index realtime spot quote table
  with established Chinese index-category parameters.
- `fund_lof_spot_em`: paginated LOF realtime spot quote table from the same
  Eastmoney `clist/get` protocol.
- `fund_etf_spot_em`: paginated ETF realtime spot quote table from Eastmoney
  `push2delay` `clist/get`, including IOPV, discount, date/time, and money-flow
  fields.
- `stock_board_industry_name_em`: paginated China A-share industry board summary
  table from Eastmoney `clist/get`.
- `stock_board_concept_name_em`: paginated China A-share concept board summary
  table from the same board-list `clist/get` projection.
- `stock_board_industry_cons_em` and `stock_board_concept_cons_em`: paginated
  board constituent realtime quote tables for industry and concept boards.
  They accept either an Eastmoney `BK` board code or an AKShare-style Chinese
  board name.

The stock and ETF endpoints share one canonical `eastmoney.kline.ohlcv.v1`
logical schema: `date`, `symbol`, `open`, `close`, `high`, `low`, `volume`,
`amount`, `amplitude`, `pct_change`, `change`, and `turnover`.
`stock_zh_index_daily_em` uses `eastmoney.index.daily_ohlcv.v1`: `date`,
`open`, `close`, `high`, `low`, `volume`, and `amount`. This keeps the Polars
compatibility output aligned with AKShare instead of forcing unused columns into
the high-performance Arrow result.
`stock_zh_a_hist_min_em` uses `eastmoney.kline.minute_ohlcv.v1` with Arrow
`Timestamp(Millisecond)` for `time`, plus OHLCV, percent change, price change,
amplitude, and turnover columns in AKShare output order.
The stock spot quote endpoints share `eastmoney.stock.spot_quote.v1` with
AKShare's spot quote columns: rank, code, name, latest price, change metrics,
OHLC, valuation, market cap, and short-window percent-change fields. They
validate the paginated table path and `clist/get` source-family support without
mixing quote-specific logic into the K-line parser; individual endpoints differ
only by Eastmoney URL hosts, `fs` filters, and endpoint metadata. The parser
matches AKShare's shared `fetch_paginated_data` behavior by sorting merged pages
by percent change before deriving rank, even when the Eastmoney request's
source sort field is code-oriented.
`stock_new_a_spot_em` uses `eastmoney.stock.new_a.spot_quote.v1`, a stock spot
projection with the same quote fields plus `listing_date` in AKShare output
order. Keeping this schema separate avoids widening the common stock spot result
for endpoints whose compatibility view does not contain listing dates.
`stock_zh_a_st_em` and `stock_zh_a_stop_em` share
`eastmoney.stock.special_a.spot_quote.v1`, a narrow 17-column stock quote
projection that matches their compatibility output: rank, code, name, quote
fields, volume/amount, OHLC, volume ratio, turnover, dynamic PE, and PB. These
endpoints use the same borrowed `clist/get` decoder but sort by percent change
before deriving rank, matching the source family's `fid=f3` paginated output.
`stock_zh_ab_comparison_em` uses `eastmoney.stock.ab_comparison.v1`, a compact
comparison schema with B-share code/name/price/change, A-share
code/name/price/change, and price ratio. Its request keeps AKShare's `fltt=1`
wire format, follows the same post-pagination percent-change ordering, and
applies the source-required `/100` scaling while building Arrow columns, not in
Polars or xtask.
`stock_zh_index_spot_em` uses `eastmoney.index.spot_quote.v1`, a narrower
schema with rank, code, name, latest price, change metrics, OHLC, volume,
amount, amplitude, and volume ratio. It reuses the same `clist/get` scalar
decoder and pagination helper but has its own Arrow projection and category
mapping.
`fund_lof_spot_em` uses `eastmoney.fund.lof.spot_quote.v1`, a no-rank fund
quote schema with code, name, latest price, change metrics, volume, amount,
OHLC, previous close, turnover, and market-cap fields. This validates that the
pagination/sorting protocol can feed endpoint-specific projections whose
AKShare compatibility output does not expose a derived rank column.
`fund_etf_spot_em` uses `eastmoney.fund.etf.spot_quote.v1`, a wider no-rank
fund quote schema with code, name, quote fields, IOPV, discount rate, order book
summary fields, capital-flow columns, market-cap fields, data date, and update
time. It intentionally keeps these values as Arrow scalar arrays in the provider
layer; AKShare label translation and dataframe-oriented compatibility stay in
the Polars/xtask boundary.
`stock_board_industry_name_em` and `stock_board_concept_name_em` share
`eastmoney.stock.board.name.v1`, a board-list schema with derived rank, board
name/code, latest price, change metrics, total market cap, turnover,
rising/falling constituent counts, and leading-stock fields. They reuse the
borrowed `clist/get` scalar decoder but keep board-specific column identity out
of the stock quote schemas.
`stock_board_industry_cons_em` and `stock_board_concept_cons_em` share
`eastmoney.stock.board.constituent.v1`, a narrow constituent schema with rank,
code, name, latest price, change metrics, volume/amount, OHLC, turnover,
dynamic PE, and PB. Board-name input is resolved through the corresponding board
name list before the constituent request; direct `BK` code input skips that
lookup. This source-local request preparation does not change the provider
parser hot path, which still materializes the final `clist/get` payload directly
into Arrow builders.

This is intentionally a source-family slice, not an endpoint-count exercise. It
validates the important framework path first:

```text
typed request
  -> validated Eastmoney query
  -> Transport<Body = SourcePayload>
  -> borrowed JSON payload fields
  -> source-required ordering/filtering
  -> direct Arrow builders
  -> DataSet with endpoint descriptor and request key
```

Current design decisions from this slice:

- `sharers-core` stores stable `TextKey` values only; localized strings live in
  `sharers-i18n` resources and are resolved only for display/export.
- `Endpoint` binds its expected transport body through an associated `Body`
  type, keeping provider payloads out of `sharers-core`.
- `Request` carries query/header/body fields as data; transports apply them
  without endpoint code depending on `reqwest`.
- `sharers-arrow` re-exports the small builder set providers need, preserving
  the dependency direction while keeping concrete Arrow construction out of
  `sharers-core`.
- `sharers-arrow` owns the canonical runtime data model and does not implement
  presentation/export formats. Its public surface is Arrow schema conversion,
  `DataSet<RecordBatch>`, schema validation, and zero-copy ownership transfer of
  Arrow batches. JSON, CSV, XLSX, localized labels, and pandas/AKShare
  compatibility stay above this layer.
- Provider parsers stay on the Arrow hot path: they borrow wire JSON string
  fields where possible, parse fixed-format dates/timestamps without a general
  datetime parser, write directly into Arrow builders, and reuse cached
  `SchemaRef` values for static schemas. Per-row structs, localized labels, and
  dataframe conversion are not part of this path.
- Provider numeric parsing is centralized behind provider-local helpers backed
  by `lexical-core` with parse-only features. This keeps string-to-number parsing
  fast without pulling formatting, Polars, or output dependencies into the fetch
  path. `itoa`, `dtoa`, and `ryu` are output-formatting candidates only.
- Eastmoney `clist/get` request construction is data-driven through
  `ClistRequestSpec`, including provider URL, `fs`, field list, sort field,
  `fltt`, optional `ut`, and extra query pairs. This keeps source quirks such as
  AB comparison `fltt=1` localized to endpoint definitions rather than
  transport code.
- Board constituent endpoints build dynamic `fs` filters only after resolving
  the board code. The code path keeps dynamic allocation to the request string
  and, for non-code symbols, the source-required board-name lookup; response
  parsing still uses borrowed JSON cells and column builders.
- Some endpoints require a thin pre-Arrow row buffer to preserve interface
  semantics across pagination before materializing Arrow columns once. Most
  AKShare-compatible `fetch_paginated_data` endpoints sort merged pages by
  percent change (`f3`) and derive rank from that sorted output, even when the
  Eastmoney request uses another `fid` such as `f12` or `f199`. The main-index
  category `沪深重要指数` does not use that helper and preserves source wire
  order. LOF and ETF spot use percent-change ordering but do not expose rank in
  their compatibility views. This exception is source-local and must not leak
  into core or output adapters.
- `sharers-polars` owns the DataFrame compatibility boundary. It converts
  Arrow-backed `DataSet` values into Polars `DataFrame` values with canonical or
  alias column names selected from a source or output-view namespace. The first
  implementation uses safe constructors and may copy; it is an output/testing
  boundary, not a provider hot path.
- `DataSet` construction validates that every `RecordBatch` schema matches the
  dataset schema. Inconsistent batches are rejected at construction time rather
  than leaking into export or compute adapters.
- `xtask compare` performs live parity checks against AKShare through `.venv`
  Python. The Sharers side is converted through `sharers-polars` using the
  AKShare output view before schema-driven row normalization and comparison. It
  does not save fixtures by default.
- Live parity status on 2026-07-07: `stock_zh_index_daily_em` and
  `fund_etf_hist_em` compared successfully in a no-proxy environment with equal
  row counts and `status: ok`. Several Eastmoney stock/clist paths could not be
  validated from this environment: `stock_zh_a_hist` failed on the AKShare side
  with `RemoteDisconnected`; `stock_zh_a_spot_em`, `stock_zh_a_st_em`,
  `stock_zh_a_stop_em`, `fund_lof_spot_em`, and `stock_zh_a_hist_min_em` failed
  before comparison because Eastmoney closed the connection during direct
  access. Default proxy environment also failed for AKShare with `ProxyError`.
  These failures are recorded as environment/upstream access blockers rather
  than schema/parser mismatches.
- Reqwest transport config is explicit and currently only carries provider-level
  protocol choices such as forcing HTTP/1, disabling idle connection reuse, and
  allowing a small fixed retry budget for fragile upstream disconnects. Local
  network environment handling stays outside the library and `xtask`.
- `curl-impersonate` and `wreq` are reserved as diagnostic or optional future
  transports, not default dependencies. The initial `wreq` probe was blocked by
  its BoringSSL/CMake build requirement, and `wreq-util` also brings a GPL-3.0
  license, so the current library stays on plain request construction and keeps
  impersonation out of the core/provider hot path.
- `ColumnSpec` carries aliases and unit metadata. Aliases are namespaced as real
  upstream source aliases, such as Eastmoney `f51`-style wire field ids, or
  output-view aliases, such as AKShare Chinese labels used for parity and
  migration.
  The stock/ETF K-line schema records AKShare-view Chinese labels and Eastmoney
  wire field ids.
  The index daily schema records only Eastmoney wire aliases because AKShare's
  `stock_zh_index_daily_em` output already uses canonical English column names.
  The stock, new-stock, AB comparison, index, fund spot quote, board-name, and
  board-constituent schemas record AKShare-view Chinese labels and Eastmoney
  `f2`/`f3` style wire field ids. Stock, new-stock, AB comparison, index spot,
  and board-constituent schemas expose a derived `rank` column mapped to the
  AKShare-view `序号`; board name schemas expose a derived `rank` mapped to
  `排名`; LOF and ETF spot keep AKShare's no-rank output shape in that view.
  `sharers-arrow` copies this metadata into Arrow fields for inspection by
  output adapters.
- Parser tests use byte fixtures and do not require live HTTP.

Stage close-out reread of local references:

- `../akshare-rs` confirms URL/query inventory and mock-test value, but its
  frequent `serde_json::Value` and typed `Vec<Struct>` returns remain a coverage
  strategy, not Sharers' core data model.
- `../borsa` confirms that provider routing, fallback, quotas, caching, and mock
  connectors should be a later router/middleware layer above endpoint/schema
  contracts.
- `../paft` confirms typed financial semantics and extensible enums are best
  exposed as optional conversion targets after the table core is stable.
- `../akquant` confirms Polars/Python are powerful compute and interop layers but
  too heavy for the first provider-to-Arrow boundary.
- `../openbb_akshare` confirms alias/default-query mapping belongs at
  compatibility boundaries, not in `sharers-core`.

Known follow-up work before broad endpoint expansion:

- Add fixture transport and request assertions for live endpoint tests without
  network dependency.
- Continue separating `clist/get` source-family projections into narrow schemas:
  AH comparison and fund ranking should validate new shapes without weakening
  the Arrow-first provider path.

## Core Layer

`sharers-core` owns stable contracts shared by all other crates. It should be
small, dependency-light, and resistant to provider churn.

Responsibilities:

- endpoint, request, schema, text-key, provider, market, and metadata contracts;
- error taxonomy and contextual error values;
- transport trait and neutral HTTP request/response shapes;
- cache key, request validation, and query serialization traits;
- logical schema model that can be converted to Arrow, docs, CLI output, or
  Python metadata.

Non-responsibilities:

- no concrete provider endpoint implementation;
- no `reqwest` client;
- no Polars API;
- no Arrow array builders;
- no router/fallback orchestration beyond ids and trait contracts;
- no hidden Python/AKShare runtime dependency.

Suggested module layout:

```text
sharers-core/src/
  lib.rs
  error.rs
  endpoint.rs
  request.rs
  schema.rs
  metadata.rs
  text.rs
  provider.rs
  market.rs
  symbol.rs
  transport.rs
  cache.rs
  pagination.rs
  time.rs
```

Essential traits and types:

```rust
pub trait StaticSchema {
    const SCHEMA_ID: &'static str;
    const SCHEMA_VERSION: u16;

    fn columns() -> &'static [ColumnSpec];
}

pub trait EndpointSpec {
    type Request: Validate + RequestMeta + Send + Sync;

    const NAME: &'static str;
    const PROVIDER: ProviderId;
    const MARKET: Option<Market>;
}

pub trait Validate {
    fn validate(&self) -> Result<()>;
}

pub trait RequestMeta {
    fn endpoint_name(&self) -> &'static str;
    fn cache_key(&self) -> String;
}

pub trait ToQueryPairs {
    fn to_query_pairs(&self) -> Vec<(String, String)>;
}
```

The generic endpoint trait should not force Arrow in core:

```rust
pub trait Endpoint {
    type Request: Validate + RequestMeta + Send + Sync;
    type Output;

    fn describe(req: &Self::Request) -> EndpointDescriptor;

    fn fetch<T>(
        &self,
        transport: &T,
        req: Self::Request,
    ) -> impl Future<Output = Result<Self::Output>> + Send
    where
        Self: Sync,
        T: Transport + Send + Sync;
}
```

`sharers-arrow` can then define `ArrowEndpoint` or type aliases that bind
`Output = DataSet`.

Endpoint descriptors should be data, not generated prose:

```rust
pub struct EndpointDescriptor {
    pub name: &'static str,
    pub provider: ProviderId,
    pub market: Option<Market>,
    pub schema_id: &'static str,
    pub schema_version: u16,
    pub title_key: TextKey,
    pub description_key: Option<TextKey>,
    pub freshness: Option<FreshnessSpec>,
}
```

Provider and market should start as static source enums. Output views are static
string identifiers so compatibility labels can be added without making core know
about a specific external project. Sharers can add new provider variants as
source coverage grows; dynamic third-party provider registration is not an MVP
requirement.

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProviderId {
    Eastmoney,
    Sina,
    Tencent,
    Yahoo,
    Cninfo,
    Tushare,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ViewId {
    id: &'static str,
}

pub enum AliasNamespace {
    Source(ProviderId),
    View(ViewId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Market {
    CnA,
    CnB,
    Hk,
    Us,
    FundCn,
    FuturesCn,
    OptionsCn,
    Forex,
    Crypto,
    Macro,
}

pub struct ProviderCatalogEntry {
    pub id: ProviderId,
    pub label_key: TextKey,
    pub homepage: Option<&'static str>,
    pub notes_key: Option<TextKey>,
}

pub struct MarketCatalogEntry {
    pub id: Market,
    pub label_key: TextKey,
    pub timezone: Option<&'static str>,
    pub notes_key: Option<TextKey>,
}
```

This is deliberately simpler than an open provider registry. If external
provider plugins become a real requirement later, `ProviderId` and `Market` can
grow `Other(String)` variants or be replaced by validated string newtypes.

Transport is neutral:

```rust
pub trait Transport {
    fn request(&self, req: HttpRequest) -> impl Future<Output = Result<HttpResponse>> + Send
    where
        Self: Sync;
}

pub struct HttpRequest {
    pub method: HttpMethod,
    pub url: url::Url,
    pub headers: Vec<(String, String)>,
    pub query: Vec<(String, String)>,
    pub body: Option<Vec<u8>>,
    pub timeout: Option<std::time::Duration>,
}
```

`reqwest`, fixture, mock, retry, rate-limit, and cache transports live outside
core and implement this trait.

## Data Model

The logical schema model belongs in `sharers-core`; the Arrow-backed result
container belongs in `sharers-arrow`.

Core schema specs:

```rust
pub struct ColumnSpec {
    pub id: &'static str,
    pub dtype: LogicalType,
    pub nullable: bool,
    pub label_key: TextKey,
    pub description_key: Option<TextKey>,
    pub aliases: &'static [ColumnAlias],
    pub unit: Option<UnitSpec>,
}

pub enum LogicalType {
    Utf8,
    Boolean,
    Int64,
    Float64,
    Decimal { precision: u8, scale: i8 },
    Date,
    DateTime { timezone: Option<&'static str> },
    Json,
}
```

Arrow result type in `sharers-arrow`:

```rust
pub struct DataSet {
    pub descriptor: DataSetDescriptor,
    pub batches: Vec<RecordBatch>,
}
```

`DataSet` constructors must validate the invariant that all batches share the
declared schema. Individual Arrow builders and `RecordBatch::try_new` validate
column lengths; Sharers additionally validates dataset-level schema consistency
before the result can flow into JSON, Polars, IPC, Parquet, or Python adapters.

Dataset descriptor:

```rust
pub struct DataSetDescriptor {
    pub endpoint: EndpointDescriptor,
    pub request: RequestDescriptor,
    pub metadata: DataSetMetadata,
}
```

Recommended metadata:

- `endpoint`: stable endpoint/interface name, such as `stock_zh_a_hist`.
- `provider`: `Eastmoney`, `Sina`, `Tencent`, `Yahoo`, `Cninfo`, etc.
- `market`: `CnA`, `Hk`, `Us`, `FuturesCn`, `FundCn`, etc.
- `symbol`: normalized symbol plus original input.
- `timezone`: exchange or source timezone.
- `adjustment`: raw, qfq, hfq, provider-adjusted, or not applicable.
- `aliases`: map from canonical English names to source aliases and output-view
  aliases.
- `units`: per-column unit hints, for example shares, CNY, percent, lots.
- `fetched_at`: UTC timestamp.
- `source_revision`: optional provider parser revision or fixture hash.

Column naming policy:

- Public schemas use stable snake_case English column names.
- Compatibility-view labels, including Chinese AKShare labels where relevant,
  are retained in schema metadata and optional alias APIs.
- Localized display labels are separate from canonical column names. User code
  should depend on stable ids such as `close`, while UI/CLI/notebook output can
  render labels such as `Close` or `收盘`.
- Provider-only fields are namespaced with `provider.<name>` when exported to
  Polars or nested metadata to avoid collisions.
- Missing upstream values become Arrow nulls, not sentinel strings or zeros.

Type policy:

- Dates use Arrow `Date32` when only a calendar date is available.
- Datetimes use Arrow timestamp arrays with explicit timezone metadata.
- Prices and ratios default to `Float64` for broad compatibility with Polars.
- Exact monetary, face value, and accounting fields may use Arrow `Decimal128`
  when source precision is explicit and downstream support is acceptable.
- Volumes and counts use signed integer arrays unless provider scale requires
  decimal or float.
- Enum-like provider tokens remain UTF-8 columns plus optional typed views.

## Internationalization

Sharers should support English and Simplified Chinese from the beginning, but the
design must allow more locales without changing endpoint code. The rule is:
canonical identifiers are not localized; presentation metadata is localized.

Localized surfaces:

- endpoint title and description;
- column display label, short label, and description;
- provider display name and legal/source notes;
- market and asset-class display names;
- units and unit descriptions;
- enum/value labels where the canonical value is stable;
- error message templates for user-facing errors.

Non-localized surfaces:

- canonical endpoint names, for example `stock_zh_a_hist`;
- canonical column ids, for example `date`, `open`, `close`, `volume`;
- schema ids and schema versions;
- cache keys;
- provider ids and market ids;
- serialized machine-readable metadata keys.

Core metadata should reference localized text indirectly:

```rust
pub struct TextKey(&'static str);

pub struct ColumnSpec {
    pub id: &'static str,
    pub name: &'static str,
    pub label_key: TextKey,
    pub description_key: Option<TextKey>,
}
```

The default translation resources live outside `sharers-core` and are included
by `sharers-i18n` with `include_str!`:

```text
sharers-i18n/i18n/
  en-US/schema.ftl
  en-US/endpoint.ftl
  zh-CN/schema.ftl
  zh-CN/endpoint.ftl
```

This keeps the fetch/parse path free of localization lookups, locks, and
allocation. `sharers-i18n` can later add a Fluent backend behind an optional
feature if parameterized messages or advanced fallback become necessary.

Column specs carry aliases and localized label keys:

```rust
pub struct ColumnAlias {
    pub namespace: AliasNamespace,
    pub name: &'static str,
}
```

Chinese output labels such as `日期`, `开盘`, and `收盘` should be represented as
output-view aliases, not canonical ids and not upstream provider identity.
Wire fields such as Eastmoney `f53` are source aliases. Future global sources
can use the same namespace split for Yahoo's `Close`, a Japanese source label,
or a broker-specific field name.

Locale selection should be a rendering concern:

```rust
let table = dataset.render(RenderOptions::new().locale(Locale::ZhHans));
let df = dataset.to_polars()?; // keeps canonical column ids by default
let df_zh = dataset.to_polars_with_labels(Locale::ZhHans)?;
```

Default API behavior should keep canonical English ids to make code portable.
Localized labels are opt-in for display/export. This avoids breaking joins,
queries, cache keys, and factor code when a user changes locale.

Translations start as external resource files included by `sharers-i18n`. Later,
the same `TextKey` model can support user-provided catalogs for downstream
applications. The schema version should not change for translation-only edits
unless a canonical id, type, or semantic meaning changes.

## Crate Layout

Initial workspace:

```text
sharers/             # facade crate published as sharers
sharers-core/            # errors, endpoint traits, request builders, metadata
sharers-arrow/           # Arrow builders, schema registry, DataSet helpers
sharers-derive/          # schema/request/endpoint derive macros
sharers-i18n/            # optional localization catalogs and lookup helpers
sharers-providers/       # provider modules and transport helpers
sharers-polars/          # optional Polars conversion and compute helpers
sharers-router/          # provider selection/fallback, introduced after MVP
sharers-codegen/         # optional endpoint/schema generation tooling
xtask/                   # local developer tasks, including live AKShare parity
sharers-cli/             # optional future user/developer CLI
```

Feature families:

- `equity`: A-share, HK, US, indexes.
- `funds`: public/private funds, ETF, LOF, QDII, REITs.
- `fixed-income`: bonds, convertibles, repo, yield curves.
- `derivatives`: futures and options.
- `macro`: macroeconomic and rates datasets.
- `fx-commodity`: forex, crypto, commodity, spot data.
- `news`: news, announcements, NLP, events.
- `polars`: DataFrame conversion and lazy compute helpers.
- `python`: future PyO3 bridge, disabled by default.
- `paft`: optional conversion from selected canonical datasets to paft values.
- `derive`: re-export `sharers-derive` macros from the facade for convenience.
- `all`: all endpoint families, excluding heavyweight bindings.

## Endpoint Contracts

Each endpoint should declare:

- Stable endpoint/interface name.
- Provider and provider URL family.
- Request builder with validated parameters.
- Stable schema id and version.
- Column definitions with canonical name, source aliases, output-view aliases,
  Arrow type, nullability, unit, and description.
- Expected freshness and known provider caveats.
- Fixture files for successful, empty, malformed, and provider-error responses.

Endpoint contracts split into `core` descriptors and `arrow` execution:

```rust
// sharers-core
pub trait EndpointSpec { /* constants and request type */ }

// sharers-arrow or sharers-providers
pub trait ArrowEndpoint: Endpoint<Output = DataSet> {}
```

Builder APIs should be ergonomic and explicit. Avoid methods that accept
unvalidated stringly typed parameter bundles when the legal value set is known.

## Derive Layer

AKShare-style coverage creates a large amount of repetitive endpoint, request,
schema, alias, and metadata code. `sharers-derive` should generate that
boilerplate while leaving provider parsing and fetch logic explicit.

Initial derives:

- `SharersSchema`: generate `StaticSchema` from a row/spec struct.
- `SharersRequest`: generate `Validate`, `RequestMeta`, and `ToQueryPairs`.
- `SharersEndpoint`: generate `EndpointSpec` constants and descriptor glue.

Example:

```rust
#[derive(SharersSchema)]
#[sharers(
    schema_id = "stock_zh_a_hist",
    version = 1,
    provider = "eastmoney",
    market = "cn_a"
)]
pub struct StockZhAHistRow {
    #[sharers(
        alias(view = "akshare", name = "日期"),
        alias(source = "eastmoney", name = "f51"),
        label(en = "Date", zh_hans = "日期"),
        dtype = "date"
    )]
    /// Arrow Date32 days since Unix epoch.
    pub date: i32,

    #[sharers(
        alias(view = "akshare", name = "收盘"),
        alias(source = "eastmoney", name = "f53"),
        label(en = "Close", zh_hans = "收盘"),
        unit = "CNY"
    )]
    pub close: f64,
}

#[derive(SharersRequest)]
#[sharers(endpoint = "stock_zh_a_hist")]
pub struct StockZhAHistRequest {
    #[sharers(required, cache_key, query = "symbol")]
    pub symbol: String,

    #[sharers(default, query = "adjust")]
    pub adjust: Adjust,
}

#[derive(SharersEndpoint)]
#[sharers(
    name = "stock_zh_a_hist",
    request = "StockZhAHistRequest",
    row = "StockZhAHistRow",
    provider = "eastmoney",
    market = "cn_a"
)]
pub struct StockZhAHistEndpoint;
```

Do not generate HTTP parsing/fetch bodies in macros. Those should remain
hand-written and reviewable because providers change frequently and failure
handling is source-specific.

Later derives/macros:

- `ArrowRow`: generate Arrow append/builders once the first endpoints prove the
  stable row-to-column pattern.
- `ViewAliases`: generate compatibility-view rename maps.
- `OpenEnum`: generate canonical token parsing with `Other`.

Implementation dependencies:

- `syn` and `quote` for proc-macro parsing and output;
- `darling` for structured `#[sharers(...)]` attribute parsing;
- `proc-macro-crate` so generated paths work when crates are renamed;
- `trybuild` for compile-fail macro tests;
- use `typed-builder` for request builders before inventing a custom builder
  macro.

## Provider Layer

Transport should start with `tokio` plus `reqwest`; the TLS backend is a
provider feature/compatibility choice, with rustls preferred by default and
native TLS available when an upstream's TLS behavior requires it. The provider
layer owns:

- user agent, timeout, retry, and redirect configuration;
- DNS/IP override hooks where Chinese providers are unstable;
- rate-limit and cache middleware;
- fixture and mock transport;
- structured error categories: transport, HTTP status, parse, empty data,
  schema mismatch, unsupported parameter, upstream changed, rate limited.

Provider modules should normalize wire formats only at the boundary into Arrow
builders. Keep parsing helpers source-specific; do not let Eastmoney quirks
leak into Sina or Tencent endpoints.

## Polars Layer

Polars is optional and should not be required to fetch data. With the `polars`
feature enabled, Sharers should provide:

- `DataSet::to_polars() -> PolarsResult<DataFrame>`;
- `DataSet::lazy() -> PolarsResult<LazyFrame>`;
- standard OHLCV resampling helpers;
- technical indicator helpers only where vectorized Polars expressions are a
  clear fit;
- file IO helpers for Parquet, IPC/Feather, CSV, and JSON when enabled by
  Polars features.

Streaming indicators or stateful tick-by-tick indicators can interoperate with
`ta` or `yata`, but batch computations should prefer Polars expressions to keep
the table model consistent.

## AKShare Compatibility

Compatibility means:

- Endpoint names should match AKShare names where practical.
- Request parameters should preserve AKShare terminology as aliases when users
  expect it, for example `qfq` and `hfq`.
- Result schemas should expose canonical English columns first, with AKShare
  Chinese labels in metadata.
- A compatibility layer may provide `akshare_columns()` to rename output to
  AKShare-style labels for migration tests or notebooks.
- Output compatibility should be layered on Arrow. The canonical runtime result
  remains `DataSet<RecordBatch>`; Polars DataFrame, JSON records/JSON Lines,
  Arrow IPC/Feather, Parquet, CSV, XLSX, and future PyArrow outputs are
  presentation or interop adapters. CSV/XLSX-style user exports should live
  above the Arrow core, normally through the Polars/output layer.
- Polars and JSON adapters expose two naming modes: canonical Sharers names for
  stable Rust code, and aliases selected from a source or output-view namespace.
- `xtask compare` is the first parity harness. It calls Sharers and AKShare live,
  converts the Sharers result through the Polars adapter with the AKShare view,
  keeps AKShare's original output column names, uses `ColumnSpec.aliases`
  to normalize both sides into canonical schema rows, then compares row counts,
  string/date/datetime fields, boolean fields, and numeric values with tolerance.
  Snapshot fixture recording is a future explicit mode, not the default.

Compatibility does not mean:

- matching pandas dtypes exactly;
- preserving every incidental column order forever without schema versioning;
- copying Python implementation details when a Rust/Arrow implementation can be
  clearer and safer.

## Coverage Roadmap

Milestone 0: core contracts

- Create workspace with `sharers-core`, `sharers-arrow`, `sharers-derive`,
  `sharers-providers`, and `sharers` facade crates.
- Implement `Error`, `Result`, `ErrorKind`, `ProviderId`, `Market`,
  `EndpointName`, `SchemaId`, `TextKey`, `ColumnSpec`,
  `LogicalType`, `DataSetDescriptor`, and request metadata types.
- Implement traits: `StaticSchema`, `EndpointSpec`, `Validate`, `RequestMeta`,
  `ToQueryPairs`, `Transport`, and generic `Endpoint`.
- Add core unit tests for open ids, text-key stability, cache-key stability, and
  error context formatting.

Milestone 1: derive and Arrow vertical slice

- Implement `SharersSchema`, `SharersRequest`, and `SharersEndpoint`.
- Add `trybuild` tests for good macro errors and path hygiene.
- Implement `sharers-arrow` conversion from `ColumnSpec` to Arrow `Schema`.
- Implement `DataSet<RecordBatch>`, schema registry helpers, and IPC/Parquet
  round-trip tests.
- Build the first endpoint skeleton for `stock_zh_a_hist` with static schema,
  localized labels, compatibility-view aliases, request validation, and fixture
  parsing.

Milestone 2: equity MVP

- A-share historical OHLCV, spot quote, symbol search, trading calendar.
- HK historical OHLCV and quote.
- Index historical and spot data.
- Polars conversion and basic OHLCV resampling.
- AKShare parity tests for selected fixture snapshots.

Milestone 3: broad market data

- Funds: ETF/LOF ranks, holdings, NAV.
- Fixed income: government, corporate, convertible bonds, yield curves.
- Futures/options: daily bars, contracts, inventories, option chains.
- Macro/rates: China and global headline indicators.

Milestone 4: ecosystem integration

- Optional `paft` conversion for instruments, quotes, candles, and history.
- Optional `sharers-router` with borsa-style provider selection, fallback,
  routing policies, middleware, and tracing.
- Optional Python package via PyO3 returning Arrow/PyArrow or Polars objects.
- Optional OpenBB-style provider facade.
- CLI for endpoint discovery, schema inspection, fixture recording, and smoke
  tests.

## Testing Strategy

- Core tests verify stable ids, request validation, cache keys, text-key
  stability, and open enum behavior. Localization fallback belongs in the
  optional `sharers-i18n` crate.
- Derive tests use `trybuild` for compile-pass and compile-fail coverage.
- Unit tests for parsers and Arrow builder nullability/type behavior.
- Schema snapshot tests so column names, types, metadata, and versions change
  intentionally.
- Mock transport tests for all endpoints, following the `akshare-rs` and
  `borsa-mock` pattern.
- Live tests are opt-in and ignored by default because providers rate-limit and
  change responses.
- Parity tests compare selected endpoint outputs against recorded AKShare
  pandas outputs after canonical column normalization.
- Polars tests verify DataFrame conversion, lazy query collection, and
  Parquet/IPC round trips.

## Dependency Strategy

Dependencies should be layered and conservative. The first implementation
should fetch data, build Arrow batches, and run fixture tests without pulling in
Polars, Python bindings, router middleware, cache/rate-limit middleware, or
specialized performance crates.

Core rule:

- `sharers-core` is the smallest stable contract crate.
- `sharers-arrow` owns Arrow runtime objects.
- `sharers-providers` owns network and source parsing.
- `sharers-polars`, `sharers-router`, and `sharers-python` are optional.
- Performance crates stay out of Cargo.toml until benchmarks show a real hot
  path. Track them in the design, but do not feature-gate them prematurely.

`sharers-core` dependencies:

- `serde`: serializable metadata contracts.
- `thiserror`: typed error definitions.
- `url`: neutral HTTP request URLs.
- no async trait helper crate: endpoint and transport traits return
  `impl Future + Send`, avoiding boxed futures in the fetch path.
- Avoid `reqwest`, `tokio`, `polars`, and concrete Arrow arrays.

`sharers-derive` dependencies:

- `syn`, `quote`, `proc-macro2`: procedural macro parsing and token generation.
- `darling`: structured parsing for `#[sharers(...)]` attributes.
- `proc-macro-crate`: path hygiene when users rename `sharers-core`.
- Dev-only `trybuild`: compile-pass and compile-fail macro tests.

`sharers-arrow` dependencies:

- `arrow-array`, `arrow-buffer`, `arrow-schema`: standard Arrow memory model,
  builders, schemas, and zero-copy buffer ownership.
- `thiserror`: typed dataset construction errors.
- `arrow-cast`, `arrow-ipc`, `arrow-csv`, `arrow-json`, and Parquet support
  should live in optional output/interop crates or features, not the default
  high-performance Arrow core.
- `rust_decimal`: only behind a decimal feature for exact Decimal128
  conversion; OHLCV price columns default to `Float64` unless an endpoint has
  accounting-like precision requirements.

`sharers-providers` dependencies:

- `tokio`: async runtime integration with minimal feature selection for library
  usage. Avoid `tokio/full` in library crates.
- `reqwest`: HTTP client with `default-features = false`, `json`, `query`,
  and an explicit TLS backend for the selected reqwest version; add `gzip`,
  `brotli`, `deflate`, `cookies`, `socks`, or async DNS only behind
  provider/features that need them.
- `bytes`: cheap response-body ownership and slicing for parsers. `reqwest`
  already exposes response bodies as `Bytes`; Sharers should prefer
  `response.bytes().await?` as the transport boundary, keep the raw body for
  fixtures and diagnostics, and then decode/parse in source-specific parsers.
  Use `response.json()` or `response.text()` only as endpoint-local shortcuts
  when the endpoint is small, stable, and not on a hot path.
- `serde_json`: source-local borrowed JSON decoder for early provider slices.
  Hot endpoints should deserialize only the envelope needed to reach wire fields,
  then parse field text directly into Arrow builders. Do not use JSON values as
  an intermediate table representation in core paths.
- `lexical-core`: provider-local numeric parsing from borrowed wire `&str`/bytes
  into Arrow primitive builders. Use `default-features = false` with only
  `parse-floats` and `parse-integers`; do not enable write or format support in
  the provider hot path.
- `regex`: acceptable for legacy JS/HTML extraction in early provider code,
  but keep usage source-local and replace with structured parsers when the
  format is stable.

Provider dependencies to add only when endpoints require them:

- `csv`: CSV endpoints.
- `calamine`: Excel endpoints.
- `scraper`: HTML table and DOM scraping where provider APIs require it.
- `tracing`: instrumentation after the first provider slice is stable.

Performance crates to evaluate later:

- `fast-float2` / `fast-float` and `atoi_simd`: possible narrower replacements
  for `lexical-core` float or integer parsing only if Sharers benchmarks show a
  material provider hot-path win.
- `simd-json`: useful only for large JSON endpoints and when mutable input
  buffer constraints fit the parser.
- `memchr`, `bstr`, or `winnow`: evaluate for high-volume text/CSV/JS
  tokenization if handwritten split/parsing logic becomes a bottleneck. Keep
  the first parser slice simple before adding parser-combinator or byte-search
  dependencies.
- `rayon`: useful for bulk CPU parsing/conversion outside Polars. Avoid mixing
  it casually with Tokio tasks.
- `moka`: cache middleware once request semantics and invalidation are clear.
- `governor`: provider rate limiting once live endpoint behavior is measured.
- `ahash`: possible internal hash maps for non-persistent maps. Never use its
  output for stable cache keys because hash values are intentionally not stable
  across machines/versions.
- `smallvec` and `smol_str`: memory/allocation optimization after profiling.

Analysis and ecosystem optional dependencies:

- `polars`: DataFrame conversion, lazy compute, joins, resampling, and file IO.
  Keep behind `polars` and narrower file-format features.
- `paft`: selected typed conversions for instruments, quotes, candles, and
  history.
- `ta` or `yata`: stateful technical-analysis interop. Batch analytics should
  prefer Polars expressions.
- `pyo3`, `pyo3-polars`, PyArrow FFI helpers: future Python binding.

Development-only dependencies:

- `wiremock` or `httpmock`: HTTP fixture/mocking tests.
- `insta`: schema and metadata snapshot tests.
- `criterion`: parser/conversion benchmarks.
- `proptest`: request validation and parser edge cases where useful.

Initial feature recommendation:

```toml
[features]
default = ["http"]
http = ["dep:reqwest", "dep:tokio", "dep:bytes"]
polars = ["dep:polars"]
derive = ["dep:sharers-derive"]
tracing = ["dep:tracing"]
```

Do not expose `csv`, `excel`, `html`, `cache`, `rate-limit`, `fast-json`, or
`fast-parse` features until an endpoint or benchmark needs them. The public
feature surface should grow from real implementation pressure, not from a
predicted dependency map.

## Risks

- Many AKShare providers expose unofficial or undocumented APIs. HTML, JSON
  field names, anti-scraping behavior, and rate limits can change without
  notice.
- Broad endpoint coverage can produce inconsistent schema quality unless every
  endpoint declares a versioned schema and tests it.
- Decimal support across Arrow and Polars is improving but still requires
  careful feature and compatibility choices.
- Some data may be delayed, incomplete, or subject to provider terms. Sharers
  should include clear academic/research-use disclaimers like AKShare.
- Heavy optional features can make compile times painful. Keep default features
  small and split provider families.

## Open Questions

- The public facade package name is `sharers`; confirm crates.io availability
  again immediately before publishing. Should compatibility-view aliases later
  live in the same facade or a separate adapter crate?
- Should default prices be `Float64`, `Decimal128`, or endpoint-specific?
  The current recommendation is `Float64` by default with Decimal128 for exact
  accounting-like fields.
- Should Sharers depend on `paft` by default? The current recommendation is no:
  expose `paft` conversion behind a feature after the table core is stable.
- How much endpoint schema can be generated from AKShare docs and source code,
  versus hand-authored for quality?
- Should Python interop return PyArrow tables, Polars DataFrames, or both?
  PyArrow best preserves the Arrow-native contract; Polars is better for
  compute ergonomics.
