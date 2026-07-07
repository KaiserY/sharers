//! Eastmoney historical K-line endpoints.

use std::{
    borrow::Cow,
    future::Future,
    sync::{Arc, OnceLock},
};

use serde::Deserialize;
use sharers_arrow::{
    ArrayRef, DataSet, DataSetDescriptor, Date32Builder, Float64Builder, Int64Builder, RecordBatch,
    SchemaRef, StringBuilder, TimestampMillisecondBuilder, schema_to_arrow,
};
use sharers_core::{
    ColumnAlias, ColumnSpec, DataTypeSpec, Endpoint, EndpointDescriptor, Error, ErrorKind, Market,
    ProviderId, Request, RequestMeta, Result, SchemaSpec, StaticSchema, TextKey, Transport,
    UnitSpec, Validate, ViewId,
};

use crate::{
    SourcePayload, WireParser,
    number::{parse_f64, parse_i64},
};

const KLINE_URL: &str = "https://push2his.eastmoney.com/api/qt/stock/kline/get";
const EASTMONEY_UT: &str = "7eea3edcaed734bea9cbfc24409ed989";
const AKSHARE_VIEW: ViewId = ViewId::new("akshare");

const UNIT_CNY: UnitSpec = UnitSpec::new("CNY", Some(TextKey::new("unit-cny-label")));
const UNIT_PERCENT: UnitSpec = UnitSpec::new("percent", Some(TextKey::new("unit-percent-label")));
const UNIT_SHARES: UnitSpec = UnitSpec::new("shares", Some(TextKey::new("unit-shares-label")));

const DATE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "日期"),
    ColumnAlias::source(ProviderId::Eastmoney, "f51"),
];
const SYMBOL_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "股票代码"),
    ColumnAlias::view(AKSHARE_VIEW, "代码"),
];
const OPEN_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "开盘"),
    ColumnAlias::source(ProviderId::Eastmoney, "f52"),
];
const CLOSE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "收盘"),
    ColumnAlias::source(ProviderId::Eastmoney, "f53"),
];
const HIGH_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "最高"),
    ColumnAlias::source(ProviderId::Eastmoney, "f54"),
];
const LOW_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "最低"),
    ColumnAlias::source(ProviderId::Eastmoney, "f55"),
];
const VOLUME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "成交量"),
    ColumnAlias::source(ProviderId::Eastmoney, "f56"),
];
const AMOUNT_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "成交额"),
    ColumnAlias::source(ProviderId::Eastmoney, "f57"),
];
const AMPLITUDE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "振幅"),
    ColumnAlias::source(ProviderId::Eastmoney, "f58"),
];
const PCT_CHANGE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "涨跌幅"),
    ColumnAlias::source(ProviderId::Eastmoney, "f59"),
];
const CHANGE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "涨跌额"),
    ColumnAlias::source(ProviderId::Eastmoney, "f60"),
];
const TURNOVER_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "换手率"),
    ColumnAlias::source(ProviderId::Eastmoney, "f61"),
];
const DATE_WIRE_ALIASES: &[ColumnAlias] = &[ColumnAlias::source(ProviderId::Eastmoney, "f51")];
const TIME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "时间"),
    ColumnAlias::source(ProviderId::Eastmoney, "f51"),
];
const OPEN_WIRE_ALIASES: &[ColumnAlias] = &[ColumnAlias::source(ProviderId::Eastmoney, "f52")];
const CLOSE_WIRE_ALIASES: &[ColumnAlias] = &[ColumnAlias::source(ProviderId::Eastmoney, "f53")];
const HIGH_WIRE_ALIASES: &[ColumnAlias] = &[ColumnAlias::source(ProviderId::Eastmoney, "f54")];
const LOW_WIRE_ALIASES: &[ColumnAlias] = &[ColumnAlias::source(ProviderId::Eastmoney, "f55")];
const VOLUME_WIRE_ALIASES: &[ColumnAlias] = &[ColumnAlias::source(ProviderId::Eastmoney, "f56")];
const AMOUNT_WIRE_ALIASES: &[ColumnAlias] = &[ColumnAlias::source(ProviderId::Eastmoney, "f57")];

const KLINE_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        id: "date",
        name: "date",
        dtype: DataTypeSpec::Date,
        label_key: TextKey::new("column-date-label"),
        description_key: None,
        aliases: DATE_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "symbol",
        name: "symbol",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-symbol-label"),
        description_key: None,
        aliases: SYMBOL_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "open",
        name: "open",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-open-label"),
        description_key: None,
        aliases: OPEN_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "close",
        name: "close",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-close-label"),
        description_key: None,
        aliases: CLOSE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "high",
        name: "high",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-high-label"),
        description_key: None,
        aliases: HIGH_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "low",
        name: "low",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-low-label"),
        description_key: None,
        aliases: LOW_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "volume",
        name: "volume",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-volume-label"),
        description_key: None,
        aliases: VOLUME_ALIASES,
        unit: Some(UNIT_SHARES),
        nullable: true,
    },
    ColumnSpec {
        id: "amount",
        name: "amount",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-amount-label"),
        description_key: None,
        aliases: AMOUNT_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "amplitude",
        name: "amplitude",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-amplitude-label"),
        description_key: None,
        aliases: AMPLITUDE_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "pct_change",
        name: "pct_change",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pct-change-label"),
        description_key: None,
        aliases: PCT_CHANGE_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "change",
        name: "change",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-change-label"),
        description_key: None,
        aliases: CHANGE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "turnover",
        name: "turnover",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-turnover-label"),
        description_key: None,
        aliases: TURNOVER_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
];

static KLINE_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.kline.ohlcv.v1",
    version: 1,
    columns: KLINE_COLUMNS,
};
static KLINE_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

const INDEX_DAILY_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        id: "date",
        name: "date",
        dtype: DataTypeSpec::Date,
        label_key: TextKey::new("column-date-label"),
        description_key: None,
        aliases: DATE_WIRE_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "open",
        name: "open",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-open-label"),
        description_key: None,
        aliases: OPEN_WIRE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "close",
        name: "close",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-close-label"),
        description_key: None,
        aliases: CLOSE_WIRE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "high",
        name: "high",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-high-label"),
        description_key: None,
        aliases: HIGH_WIRE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "low",
        name: "low",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-low-label"),
        description_key: None,
        aliases: LOW_WIRE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "volume",
        name: "volume",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-volume-label"),
        description_key: None,
        aliases: VOLUME_WIRE_ALIASES,
        unit: Some(UNIT_SHARES),
        nullable: true,
    },
    ColumnSpec {
        id: "amount",
        name: "amount",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-amount-label"),
        description_key: None,
        aliases: AMOUNT_WIRE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
];

static INDEX_DAILY_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.index.daily_ohlcv.v1",
    version: 1,
    columns: INDEX_DAILY_COLUMNS,
};
static INDEX_DAILY_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

const MINUTE_KLINE_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        id: "time",
        name: "time",
        dtype: DataTypeSpec::DateTime,
        label_key: TextKey::new("column-time-label"),
        description_key: None,
        aliases: TIME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "open",
        name: "open",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-open-label"),
        description_key: None,
        aliases: OPEN_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "close",
        name: "close",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-close-label"),
        description_key: None,
        aliases: CLOSE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "high",
        name: "high",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-high-label"),
        description_key: None,
        aliases: HIGH_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "low",
        name: "low",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-low-label"),
        description_key: None,
        aliases: LOW_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "pct_change",
        name: "pct_change",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pct-change-label"),
        description_key: None,
        aliases: PCT_CHANGE_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "change",
        name: "change",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-change-label"),
        description_key: None,
        aliases: CHANGE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "volume",
        name: "volume",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-volume-label"),
        description_key: None,
        aliases: VOLUME_ALIASES,
        unit: Some(UNIT_SHARES),
        nullable: true,
    },
    ColumnSpec {
        id: "amount",
        name: "amount",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-amount-label"),
        description_key: None,
        aliases: AMOUNT_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "amplitude",
        name: "amplitude",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-amplitude-label"),
        description_key: None,
        aliases: AMPLITUDE_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "turnover",
        name: "turnover",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-turnover-label"),
        description_key: None,
        aliases: TURNOVER_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
];

static MINUTE_KLINE_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.kline.minute_ohlcv.v1",
    version: 1,
    columns: MINUTE_KLINE_COLUMNS,
};
static MINUTE_KLINE_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

fn kline_arrow_schema() -> SchemaRef {
    Arc::clone(KLINE_ARROW_SCHEMA.get_or_init(|| schema_to_arrow(&KLINE_SCHEMA)))
}

fn index_daily_arrow_schema() -> SchemaRef {
    Arc::clone(INDEX_DAILY_ARROW_SCHEMA.get_or_init(|| schema_to_arrow(&INDEX_DAILY_SCHEMA)))
}

fn minute_kline_arrow_schema() -> SchemaRef {
    Arc::clone(MINUTE_KLINE_ARROW_SCHEMA.get_or_init(|| schema_to_arrow(&MINUTE_KLINE_SCHEMA)))
}

const STOCK_ZH_A_HIST_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_zh_a_hist",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: KLINE_SCHEMA.id,
    schema_version: KLINE_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-zh-a-hist-title"),
    description_key: Some(TextKey::new("endpoint-stock-zh-a-hist-description")),
};

const FUND_ETF_HIST_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "fund_etf_hist_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: KLINE_SCHEMA.id,
    schema_version: KLINE_SCHEMA.version,
    title_key: TextKey::new("endpoint-fund-etf-hist-em-title"),
    description_key: Some(TextKey::new("endpoint-fund-etf-hist-em-description")),
};

const STOCK_ZH_INDEX_DAILY_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_zh_index_daily_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: INDEX_DAILY_SCHEMA.id,
    schema_version: INDEX_DAILY_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-zh-index-daily-em-title"),
    description_key: Some(TextKey::new("endpoint-stock-zh-index-daily-em-description")),
};

const STOCK_ZH_A_HIST_MIN_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_zh_a_hist_min_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: MINUTE_KLINE_SCHEMA.id,
    schema_version: MINUTE_KLINE_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-zh-a-hist-min-em-title"),
    description_key: Some(TextKey::new("endpoint-stock-zh-a-hist-min-em-description")),
};

/// Eastmoney K-line period.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Period {
    /// Daily K-line.
    Daily,
    /// Weekly K-line.
    Weekly,
    /// Monthly K-line.
    Monthly,
}

impl Period {
    const fn eastmoney_code(self) -> &'static str {
        match self {
            Self::Daily => "101",
            Self::Weekly => "102",
            Self::Monthly => "103",
        }
    }

    const fn cache_key(self) -> &'static str {
        match self {
            Self::Daily => "daily",
            Self::Weekly => "weekly",
            Self::Monthly => "monthly",
        }
    }
}

/// Eastmoney adjustment basis.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Adjust {
    /// Unadjusted prices.
    None,
    /// Forward-adjusted prices.
    Qfq,
    /// Backward-adjusted prices.
    Hfq,
}

impl Adjust {
    const fn eastmoney_code(self) -> &'static str {
        match self {
            Self::None => "0",
            Self::Qfq => "1",
            Self::Hfq => "2",
        }
    }

    const fn cache_key(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Qfq => "qfq",
            Self::Hfq => "hfq",
        }
    }
}

/// Eastmoney minute K-line period.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MinutePeriod {
    /// 5-minute K-line.
    Five,
    /// 15-minute K-line.
    Fifteen,
    /// 30-minute K-line.
    Thirty,
    /// 60-minute K-line.
    Sixty,
}

impl MinutePeriod {
    const fn eastmoney_code(self) -> &'static str {
        match self {
            Self::Five => "5",
            Self::Fifteen => "15",
            Self::Thirty => "30",
            Self::Sixty => "60",
        }
    }

    const fn cache_key(self) -> &'static str {
        self.eastmoney_code()
    }
}

/// Eastmoney-backed `stock_zh_a_hist` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockZhAHist {
    /// Six-digit stock symbol.
    pub symbol: String,
    /// K-line period.
    pub period: Period,
    /// Inclusive start date, `YYYYMMDD`.
    pub start_date: String,
    /// Inclusive end date, `YYYYMMDD`.
    pub end_date: String,
    /// Adjustment basis.
    pub adjust: Adjust,
}

impl StockZhAHist {
    /// Create a stock historical K-line request with compatibility defaults.
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            period: Period::Daily,
            start_date: "19700101".to_owned(),
            end_date: "20500101".to_owned(),
            adjust: Adjust::None,
        }
    }

    /// Set period.
    pub fn period(mut self, period: Period) -> Self {
        self.period = period;
        self
    }

    /// Set inclusive date range in `YYYYMMDD` format.
    pub fn date_range(
        mut self,
        start_date: impl Into<String>,
        end_date: impl Into<String>,
    ) -> Self {
        self.start_date = start_date.into();
        self.end_date = end_date.into();
        self
    }

    /// Set adjustment basis.
    pub fn adjust(mut self, adjust: Adjust) -> Self {
        self.adjust = adjust;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        STOCK_ZH_A_HIST_DESCRIPTOR
    }

    fn secid(&self) -> String {
        let market_id = if self.symbol.starts_with('6') {
            "1"
        } else {
            "0"
        };
        format!("{market_id}.{}", self.symbol)
    }

    fn request(&self) -> Result<Request> {
        self.validate()?;
        kline_request(
            &self.secid(),
            self.period,
            self.adjust,
            &self.start_date,
            &self.end_date,
        )
    }
}

impl StaticSchema for StockZhAHist {
    const SCHEMA_ID: &'static str = KLINE_SCHEMA.id;
    const SCHEMA_VERSION: u16 = KLINE_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &KLINE_SCHEMA
    }
}

impl Validate for StockZhAHist {
    fn validate(&self) -> Result<()> {
        validate_symbol(&self.symbol)?;
        validate_date(&self.start_date, "start_date")?;
        validate_date(&self.end_date, "end_date")
    }
}

impl RequestMeta for StockZhAHist {
    fn endpoint_name(&self) -> &'static str {
        STOCK_ZH_A_HIST_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!(
            "{}:{}:{}:{}:{}:{}",
            self.endpoint_name(),
            self.symbol,
            self.period.cache_key(),
            self.start_date,
            self.end_date,
            self.adjust.cache_key()
        )
    }
}

impl Endpoint for StockZhAHist {
    type Body = SourcePayload;
    type Output = DataSet;

    fn fetch<T>(&self, transport: &T) -> impl Future<Output = Result<Self::Output>> + Send
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        async move {
            let (_, payload) = transport.send(self.request()?).await?;
            KlineParser {
                descriptor: STOCK_ZH_A_HIST_DESCRIPTOR,
                request_key: self.cache_key(),
                symbol: &self.symbol,
            }
            .parse(&payload)
        }
    }
}

/// Eastmoney-backed `stock_zh_a_hist_min_em` endpoint for 5/15/30/60-minute data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockZhAHistMinEm {
    /// Six-digit stock symbol.
    pub symbol: String,
    /// Minute K-line period.
    pub period: MinutePeriod,
    /// Inclusive start timestamp, `YYYY-MM-DD HH:MM:SS`.
    pub start_date: String,
    /// Inclusive end timestamp, `YYYY-MM-DD HH:MM:SS`.
    pub end_date: String,
    /// Adjustment basis.
    pub adjust: Adjust,
}

impl StockZhAHistMinEm {
    /// Create a stock minute K-line request with compatibility defaults.
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            period: MinutePeriod::Five,
            start_date: "1979-09-01 09:32:00".to_owned(),
            end_date: "2222-01-01 09:32:00".to_owned(),
            adjust: Adjust::None,
        }
    }

    /// Set minute period.
    pub fn period(mut self, period: MinutePeriod) -> Self {
        self.period = period;
        self
    }

    /// Set inclusive timestamp range in `YYYY-MM-DD HH:MM:SS` format.
    pub fn date_range(
        mut self,
        start_date: impl Into<String>,
        end_date: impl Into<String>,
    ) -> Self {
        self.start_date = start_date.into();
        self.end_date = end_date.into();
        self
    }

    /// Set adjustment basis.
    pub fn adjust(mut self, adjust: Adjust) -> Self {
        self.adjust = adjust;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        STOCK_ZH_A_HIST_MIN_EM_DESCRIPTOR
    }

    fn secid(&self) -> String {
        let market_id = if self.symbol.starts_with('6') {
            "1"
        } else {
            "0"
        };
        format!("{market_id}.{}", self.symbol)
    }

    fn request(&self) -> Result<Request> {
        self.validate()?;
        minute_kline_request(&self.secid(), self.period, self.adjust)
    }
}

impl StaticSchema for StockZhAHistMinEm {
    const SCHEMA_ID: &'static str = MINUTE_KLINE_SCHEMA.id;
    const SCHEMA_VERSION: u16 = MINUTE_KLINE_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &MINUTE_KLINE_SCHEMA
    }
}

impl Validate for StockZhAHistMinEm {
    fn validate(&self) -> Result<()> {
        validate_symbol(&self.symbol)?;
        validate_timestamp(&self.start_date, "start_date")?;
        validate_timestamp(&self.end_date, "end_date")
    }
}

impl RequestMeta for StockZhAHistMinEm {
    fn endpoint_name(&self) -> &'static str {
        STOCK_ZH_A_HIST_MIN_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!(
            "{}:{}:{}:{}:{}:{}",
            self.endpoint_name(),
            self.symbol,
            self.period.cache_key(),
            self.start_date,
            self.end_date,
            self.adjust.cache_key()
        )
    }
}

impl Endpoint for StockZhAHistMinEm {
    type Body = SourcePayload;
    type Output = DataSet;

    fn fetch<T>(&self, transport: &T) -> impl Future<Output = Result<Self::Output>> + Send
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        async move {
            let (_, payload) = transport.send(self.request()?).await?;
            MinuteKlineParser {
                descriptor: STOCK_ZH_A_HIST_MIN_EM_DESCRIPTOR,
                request_key: self.cache_key(),
                start_date: &self.start_date,
                end_date: &self.end_date,
            }
            .parse(&payload)
        }
    }
}

/// Eastmoney-backed `fund_etf_hist_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FundEtfHist {
    /// Six-digit ETF symbol.
    pub symbol: String,
    /// K-line period.
    pub period: Period,
    /// Inclusive start date, `YYYYMMDD`.
    pub start_date: String,
    /// Inclusive end date, `YYYYMMDD`.
    pub end_date: String,
    /// Adjustment basis.
    pub adjust: Adjust,
}

impl FundEtfHist {
    /// Create an ETF historical K-line request with compatibility defaults.
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            period: Period::Daily,
            start_date: "19700101".to_owned(),
            end_date: "20500101".to_owned(),
            adjust: Adjust::None,
        }
    }

    /// Set period.
    pub fn period(mut self, period: Period) -> Self {
        self.period = period;
        self
    }

    /// Set inclusive date range in `YYYYMMDD` format.
    pub fn date_range(
        mut self,
        start_date: impl Into<String>,
        end_date: impl Into<String>,
    ) -> Self {
        self.start_date = start_date.into();
        self.end_date = end_date.into();
        self
    }

    /// Set adjustment basis.
    pub fn adjust(mut self, adjust: Adjust) -> Self {
        self.adjust = adjust;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        FUND_ETF_HIST_DESCRIPTOR
    }

    fn secid(&self) -> String {
        let market_id = if self.symbol.starts_with(['5', '6']) {
            "1"
        } else {
            "0"
        };
        format!("{market_id}.{}", self.symbol)
    }

    fn request(&self) -> Result<Request> {
        self.validate()?;
        kline_request(
            &self.secid(),
            self.period,
            self.adjust,
            &self.start_date,
            &self.end_date,
        )
    }
}

impl StaticSchema for FundEtfHist {
    const SCHEMA_ID: &'static str = KLINE_SCHEMA.id;
    const SCHEMA_VERSION: u16 = KLINE_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &KLINE_SCHEMA
    }
}

impl Validate for FundEtfHist {
    fn validate(&self) -> Result<()> {
        validate_symbol(&self.symbol)?;
        validate_date(&self.start_date, "start_date")?;
        validate_date(&self.end_date, "end_date")
    }
}

impl RequestMeta for FundEtfHist {
    fn endpoint_name(&self) -> &'static str {
        FUND_ETF_HIST_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!(
            "{}:{}:{}:{}:{}:{}",
            self.endpoint_name(),
            self.symbol,
            self.period.cache_key(),
            self.start_date,
            self.end_date,
            self.adjust.cache_key()
        )
    }
}

impl Endpoint for FundEtfHist {
    type Body = SourcePayload;
    type Output = DataSet;

    fn fetch<T>(&self, transport: &T) -> impl Future<Output = Result<Self::Output>> + Send
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        async move {
            let (_, payload) = transport.send(self.request()?).await?;
            KlineParser {
                descriptor: FUND_ETF_HIST_DESCRIPTOR,
                request_key: self.cache_key(),
                symbol: &self.symbol,
            }
            .parse(&payload)
        }
    }
}

/// Eastmoney-backed `stock_zh_index_daily_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockZhIndexDailyEm {
    /// Index symbol with market prefix, e.g. `sh000001`, `sz399001`, `csi931151`.
    pub symbol: String,
    /// Inclusive start date, `YYYYMMDD`.
    pub start_date: String,
    /// Inclusive end date, `YYYYMMDD`.
    pub end_date: String,
}

impl StockZhIndexDailyEm {
    /// Create an index daily K-line request with compatibility defaults.
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            start_date: "19900101".to_owned(),
            end_date: "20500101".to_owned(),
        }
    }

    /// Set inclusive date range in `YYYYMMDD` format.
    pub fn date_range(
        mut self,
        start_date: impl Into<String>,
        end_date: impl Into<String>,
    ) -> Self {
        self.start_date = start_date.into();
        self.end_date = end_date.into();
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        STOCK_ZH_INDEX_DAILY_EM_DESCRIPTOR
    }

    fn secid(&self) -> Result<String> {
        prefixed_index_secid(&self.symbol)
    }

    fn request(&self) -> Result<Request> {
        self.validate()?;
        index_daily_request(&self.secid()?, &self.start_date, &self.end_date)
    }
}

impl StaticSchema for StockZhIndexDailyEm {
    const SCHEMA_ID: &'static str = INDEX_DAILY_SCHEMA.id;
    const SCHEMA_VERSION: u16 = INDEX_DAILY_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &INDEX_DAILY_SCHEMA
    }
}

impl Validate for StockZhIndexDailyEm {
    fn validate(&self) -> Result<()> {
        validate_prefixed_index_symbol(&self.symbol)?;
        validate_date(&self.start_date, "start_date")?;
        validate_date(&self.end_date, "end_date")
    }
}

impl RequestMeta for StockZhIndexDailyEm {
    fn endpoint_name(&self) -> &'static str {
        STOCK_ZH_INDEX_DAILY_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!(
            "{}:{}:{}:{}",
            self.endpoint_name(),
            self.symbol,
            self.start_date,
            self.end_date
        )
    }
}

impl Endpoint for StockZhIndexDailyEm {
    type Body = SourcePayload;
    type Output = DataSet;

    fn fetch<T>(&self, transport: &T) -> impl Future<Output = Result<Self::Output>> + Send
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        async move {
            let (_, payload) = transport.send(self.request()?).await?;
            IndexDailyParser {
                descriptor: STOCK_ZH_INDEX_DAILY_EM_DESCRIPTOR,
                request_key: self.cache_key(),
            }
            .parse(&payload)
        }
    }
}

struct KlineParser<'a> {
    descriptor: EndpointDescriptor,
    request_key: String,
    symbol: &'a str,
}

impl WireParser for KlineParser<'_> {
    type Output = DataSet;

    fn parse(&self, payload: &SourcePayload) -> Result<Self::Output> {
        let root: KlineRoot<'_> = serde_json::from_slice(&payload.body)
            .map_err(|err| Error::new(ErrorKind::Parse, err.to_string()))?;
        let klines = root
            .data
            .as_ref()
            .map(|data| data.klines.as_slice())
            .unwrap_or(&[]);

        let mut date = Date32Builder::with_capacity(klines.len());
        let mut symbol =
            StringBuilder::with_capacity(klines.len(), self.symbol.len() * klines.len());
        let mut open = Float64Builder::with_capacity(klines.len());
        let mut close = Float64Builder::with_capacity(klines.len());
        let mut high = Float64Builder::with_capacity(klines.len());
        let mut low = Float64Builder::with_capacity(klines.len());
        let mut volume = Int64Builder::with_capacity(klines.len());
        let mut amount = Float64Builder::with_capacity(klines.len());
        let mut amplitude = Float64Builder::with_capacity(klines.len());
        let mut pct_change = Float64Builder::with_capacity(klines.len());
        let mut change = Float64Builder::with_capacity(klines.len());
        let mut turnover = Float64Builder::with_capacity(klines.len());

        for line in klines {
            let mut fields = line.split(',');
            let raw_date = next_field(&mut fields, "date")?;
            date.append_value(parse_date32(raw_date)?);
            symbol.append_value(self.symbol);
            append_f64(&mut open, next_optional(&mut fields), "open")?;
            append_f64(&mut close, next_optional(&mut fields), "close")?;
            append_f64(&mut high, next_optional(&mut fields), "high")?;
            append_f64(&mut low, next_optional(&mut fields), "low")?;
            append_i64(&mut volume, next_optional(&mut fields), "volume")?;
            append_f64(&mut amount, next_optional(&mut fields), "amount")?;
            append_f64(&mut amplitude, next_optional(&mut fields), "amplitude")?;
            append_f64(&mut pct_change, next_optional(&mut fields), "pct_change")?;
            append_f64(&mut change, next_optional(&mut fields), "change")?;
            append_f64(&mut turnover, next_optional(&mut fields), "turnover")?;
        }

        let schema = kline_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(date.finish()) as ArrayRef,
                Arc::new(symbol.finish()),
                Arc::new(open.finish()),
                Arc::new(close.finish()),
                Arc::new(high.finish()),
                Arc::new(low.finish()),
                Arc::new(volume.finish()),
                Arc::new(amount.finish()),
                Arc::new(amplitude.finish()),
                Arc::new(pct_change.finish()),
                Arc::new(change.finish()),
                Arc::new(turnover.finish()),
            ],
        )
        .map_err(|err| Error::new(ErrorKind::Schema, err.to_string()))?;

        DataSet::with_descriptor(
            DataSetDescriptor {
                endpoint: self.descriptor,
                request_key: self.request_key.clone(),
            },
            schema,
            vec![batch],
        )
        .map_err(|err| Error::new(ErrorKind::Schema, err.to_string()))
    }
}

struct MinuteKlineParser<'a> {
    descriptor: EndpointDescriptor,
    request_key: String,
    start_date: &'a str,
    end_date: &'a str,
}

impl WireParser for MinuteKlineParser<'_> {
    type Output = DataSet;

    fn parse(&self, payload: &SourcePayload) -> Result<Self::Output> {
        let root: KlineRoot<'_> = serde_json::from_slice(&payload.body)
            .map_err(|err| Error::new(ErrorKind::Parse, err.to_string()))?;
        let klines = root
            .data
            .as_ref()
            .map(|data| data.klines.as_slice())
            .unwrap_or(&[]);

        let mut time = TimestampMillisecondBuilder::with_capacity(klines.len());
        let mut open = Float64Builder::with_capacity(klines.len());
        let mut close = Float64Builder::with_capacity(klines.len());
        let mut high = Float64Builder::with_capacity(klines.len());
        let mut low = Float64Builder::with_capacity(klines.len());
        let mut pct_change = Float64Builder::with_capacity(klines.len());
        let mut change = Float64Builder::with_capacity(klines.len());
        let mut volume = Int64Builder::with_capacity(klines.len());
        let mut amount = Float64Builder::with_capacity(klines.len());
        let mut amplitude = Float64Builder::with_capacity(klines.len());
        let mut turnover = Float64Builder::with_capacity(klines.len());

        for line in klines {
            let mut fields = line.split(',');
            let raw_time = next_field(&mut fields, "time")?;
            if raw_time < self.start_date || raw_time > self.end_date {
                continue;
            }

            let raw_open = next_optional(&mut fields);
            let raw_close = next_optional(&mut fields);
            let raw_high = next_optional(&mut fields);
            let raw_low = next_optional(&mut fields);
            let raw_volume = next_optional(&mut fields);
            let raw_amount = next_optional(&mut fields);
            let raw_amplitude = next_optional(&mut fields);
            let raw_pct_change = next_optional(&mut fields);
            let raw_change = next_optional(&mut fields);
            let raw_turnover = next_optional(&mut fields);

            time.append_value(parse_timestamp_millis(raw_time)?);
            append_f64(&mut open, raw_open, "open")?;
            append_f64(&mut close, raw_close, "close")?;
            append_f64(&mut high, raw_high, "high")?;
            append_f64(&mut low, raw_low, "low")?;
            append_f64(&mut pct_change, raw_pct_change, "pct_change")?;
            append_f64(&mut change, raw_change, "change")?;
            append_i64(&mut volume, raw_volume, "volume")?;
            append_f64(&mut amount, raw_amount, "amount")?;
            append_f64(&mut amplitude, raw_amplitude, "amplitude")?;
            append_f64(&mut turnover, raw_turnover, "turnover")?;
        }

        let schema = minute_kline_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(time.finish()) as ArrayRef,
                Arc::new(open.finish()),
                Arc::new(close.finish()),
                Arc::new(high.finish()),
                Arc::new(low.finish()),
                Arc::new(pct_change.finish()),
                Arc::new(change.finish()),
                Arc::new(volume.finish()),
                Arc::new(amount.finish()),
                Arc::new(amplitude.finish()),
                Arc::new(turnover.finish()),
            ],
        )
        .map_err(|err| Error::new(ErrorKind::Schema, err.to_string()))?;

        DataSet::with_descriptor(
            DataSetDescriptor {
                endpoint: self.descriptor,
                request_key: self.request_key.clone(),
            },
            schema,
            vec![batch],
        )
        .map_err(|err| Error::new(ErrorKind::Schema, err.to_string()))
    }
}

struct IndexDailyParser {
    descriptor: EndpointDescriptor,
    request_key: String,
}

impl WireParser for IndexDailyParser {
    type Output = DataSet;

    fn parse(&self, payload: &SourcePayload) -> Result<Self::Output> {
        let root: KlineRoot<'_> = serde_json::from_slice(&payload.body)
            .map_err(|err| Error::new(ErrorKind::Parse, err.to_string()))?;
        let klines = root
            .data
            .as_ref()
            .map(|data| data.klines.as_slice())
            .unwrap_or(&[]);

        let mut date = Date32Builder::with_capacity(klines.len());
        let mut open = Float64Builder::with_capacity(klines.len());
        let mut close = Float64Builder::with_capacity(klines.len());
        let mut high = Float64Builder::with_capacity(klines.len());
        let mut low = Float64Builder::with_capacity(klines.len());
        let mut volume = Int64Builder::with_capacity(klines.len());
        let mut amount = Float64Builder::with_capacity(klines.len());

        for line in klines {
            let mut fields = line.split(',');
            let raw_date = next_field(&mut fields, "date")?;
            date.append_value(parse_date32(raw_date)?);
            append_f64(&mut open, next_optional(&mut fields), "open")?;
            append_f64(&mut close, next_optional(&mut fields), "close")?;
            append_f64(&mut high, next_optional(&mut fields), "high")?;
            append_f64(&mut low, next_optional(&mut fields), "low")?;
            append_i64(&mut volume, next_optional(&mut fields), "volume")?;
            append_f64(&mut amount, next_optional(&mut fields), "amount")?;
        }

        let schema = index_daily_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(date.finish()) as ArrayRef,
                Arc::new(open.finish()),
                Arc::new(close.finish()),
                Arc::new(high.finish()),
                Arc::new(low.finish()),
                Arc::new(volume.finish()),
                Arc::new(amount.finish()),
            ],
        )
        .map_err(|err| Error::new(ErrorKind::Schema, err.to_string()))?;

        DataSet::with_descriptor(
            DataSetDescriptor {
                endpoint: self.descriptor,
                request_key: self.request_key.clone(),
            },
            schema,
            vec![batch],
        )
        .map_err(|err| Error::new(ErrorKind::Schema, err.to_string()))
    }
}

#[derive(Debug, Deserialize)]
struct KlineRoot<'a> {
    #[serde(borrow)]
    data: Option<KlineData<'a>>,
}

#[derive(Debug, Deserialize)]
struct KlineData<'a> {
    #[serde(default, borrow)]
    klines: Vec<Cow<'a, str>>,
}

fn kline_request(
    secid: &str,
    period: Period,
    adjust: Adjust,
    start_date: &str,
    end_date: &str,
) -> Result<Request> {
    let url = reqwest::Url::parse(KLINE_URL)
        .map_err(|err| Error::new(ErrorKind::InvalidRequest, err.to_string()))?;
    Ok(Request::get(url).with_query_pairs([
        ("fields1", "f1,f2,f3,f4,f5,f6".to_owned()),
        (
            "fields2",
            "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f116".to_owned(),
        ),
        ("ut", EASTMONEY_UT.to_owned()),
        ("klt", period.eastmoney_code().to_owned()),
        ("fqt", adjust.eastmoney_code().to_owned()),
        ("secid", secid.to_owned()),
        ("beg", start_date.to_owned()),
        ("end", end_date.to_owned()),
    ]))
}

fn minute_kline_request(secid: &str, period: MinutePeriod, adjust: Adjust) -> Result<Request> {
    let url = reqwest::Url::parse(KLINE_URL)
        .map_err(|err| Error::new(ErrorKind::InvalidRequest, err.to_string()))?;
    Ok(Request::get(url).with_query_pairs([
        ("fields1", "f1,f2,f3,f4,f5,f6".to_owned()),
        (
            "fields2",
            "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61".to_owned(),
        ),
        ("ut", EASTMONEY_UT.to_owned()),
        ("klt", period.eastmoney_code().to_owned()),
        ("fqt", adjust.eastmoney_code().to_owned()),
        ("secid", secid.to_owned()),
        ("beg", "0".to_owned()),
        ("end", "20500000".to_owned()),
    ]))
}

fn index_daily_request(secid: &str, start_date: &str, end_date: &str) -> Result<Request> {
    let url = reqwest::Url::parse(KLINE_URL)
        .map_err(|err| Error::new(ErrorKind::InvalidRequest, err.to_string()))?;
    Ok(Request::get(url).with_query_pairs([
        ("secid", secid.to_owned()),
        ("fields1", "f1,f2,f3,f4,f5".to_owned()),
        ("fields2", "f51,f52,f53,f54,f55,f56,f57,f58".to_owned()),
        ("klt", Period::Daily.eastmoney_code().to_owned()),
        ("fqt", Adjust::None.eastmoney_code().to_owned()),
        ("beg", start_date.to_owned()),
        ("end", end_date.to_owned()),
    ]))
}

fn validate_symbol(symbol: &str) -> Result<()> {
    if symbol.len() == 6 && symbol.bytes().all(|byte| byte.is_ascii_digit()) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::InvalidRequest,
            "symbol must be a six-digit code",
        ))
    }
}

fn validate_prefixed_index_symbol(symbol: &str) -> Result<()> {
    prefixed_index_secid(symbol).map(|_| ())
}

fn prefixed_index_secid(symbol: &str) -> Result<String> {
    for (prefix, market_id) in [("sz", "0"), ("bj", "0"), ("sh", "1"), ("csi", "2")] {
        if let Some(code) = symbol.strip_prefix(prefix) {
            if !code.is_empty() && code.bytes().all(|byte| byte.is_ascii_digit()) {
                return Ok(format!("{market_id}.{code}"));
            }
        }
    }

    Err(Error::new(
        ErrorKind::InvalidRequest,
        "symbol must start with sz, sh, bj, or csi followed by digits",
    ))
}

fn validate_date(value: &str, name: &str) -> Result<()> {
    if value.len() == 8 && value.bytes().all(|byte| byte.is_ascii_digit()) {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::InvalidRequest,
            format!("{name} must use YYYYMMDD format"),
        ))
    }
}

fn validate_timestamp(value: &str, name: &str) -> Result<()> {
    parse_timestamp_millis(value).map(|_| ()).map_err(|_| {
        Error::new(
            ErrorKind::InvalidRequest,
            format!("{name} must use YYYY-MM-DD HH:MM:SS format"),
        )
    })
}

fn next_field<'a>(fields: &mut impl Iterator<Item = &'a str>, name: &str) -> Result<&'a str> {
    fields
        .next()
        .ok_or_else(|| Error::new(ErrorKind::Parse, format!("missing kline field: {name}")))
}

fn next_optional<'a>(fields: &mut impl Iterator<Item = &'a str>) -> Option<&'a str> {
    fields.next()
}

fn parse_date32(raw: &str) -> Result<i32> {
    let (year, month, day) = parse_fixed_date(raw)?;
    Ok(days_from_civil(year, month, day))
}

fn parse_timestamp_millis(raw: &str) -> Result<i64> {
    let bytes = raw.as_bytes();
    if bytes.len() != 19 || bytes[10] != b' ' || bytes[13] != b':' || bytes[16] != b':' {
        return Err(Error::new(
            ErrorKind::Parse,
            "timestamp must use YYYY-MM-DD HH:MM:SS format",
        ));
    }

    let (year, month, day) = parse_fixed_date(&raw[..10])?;
    let hour = parse_two_digits(bytes, 11, "hour")?;
    let minute = parse_two_digits(bytes, 14, "minute")?;
    let second = parse_two_digits(bytes, 17, "second")?;
    if hour > 23 || minute > 59 || second > 59 {
        return Err(Error::new(ErrorKind::Parse, "timestamp time out of range"));
    }

    let days = i64::from(days_from_civil(year, month, day));
    Ok(days * 86_400_000
        + i64::from(hour) * 3_600_000
        + i64::from(minute) * 60_000
        + i64::from(second) * 1_000)
}

fn parse_fixed_date(raw: &str) -> Result<(i32, u32, u32)> {
    let bytes = raw.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return Err(Error::new(
            ErrorKind::Parse,
            "date must use YYYY-MM-DD format",
        ));
    }

    let year = parse_four_digits(bytes, 0, "year")?;
    let month = parse_two_digits(bytes, 5, "month")?;
    let day = parse_two_digits(bytes, 8, "day")?;
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return Err(Error::new(ErrorKind::Parse, "date out of range"));
    }

    Ok((year, month, day))
}

fn parse_four_digits(bytes: &[u8], offset: usize, name: &str) -> Result<i32> {
    let high = parse_two_digits(bytes, offset, name)?;
    let low = parse_two_digits(bytes, offset + 2, name)?;
    Ok((high * 100 + low) as i32)
}

fn parse_two_digits(bytes: &[u8], offset: usize, name: &str) -> Result<u32> {
    let Some(first) = bytes.get(offset) else {
        return Err(Error::new(ErrorKind::Parse, format!("missing {name}")));
    };
    let Some(second) = bytes.get(offset + 1) else {
        return Err(Error::new(ErrorKind::Parse, format!("missing {name}")));
    };
    if !first.is_ascii_digit() || !second.is_ascii_digit() {
        return Err(Error::new(
            ErrorKind::Parse,
            format!("{name} must contain digits"),
        ));
    }
    Ok(u32::from(first - b'0') * 10 + u32::from(second - b'0'))
}

fn days_from_civil(year: i32, month: u32, day: u32) -> i32 {
    let year = year - i32::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month = month as i32;
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day as i32 - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

const fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

const fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn append_f64(builder: &mut Float64Builder, raw: Option<&str>, name: &str) -> Result<()> {
    match raw.filter(|value| !value.is_empty() && *value != "-") {
        Some(value) => builder.append_value(parse_f64(value, name)?),
        None => builder.append_null(),
    }
    Ok(())
}

fn append_i64(builder: &mut Int64Builder, raw: Option<&str>, name: &str) -> Result<()> {
    match raw.filter(|value| !value.is_empty() && *value != "-") {
        Some(value) => builder.append_value(parse_i64(value, name)?),
        None => builder.append_null(),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use sharers_core::ResponseMeta;

    use super::*;

    #[test]
    fn parses_kline_payload_into_arrow_columns() {
        let payload = SourcePayload {
      body: Bytes::from_static(
        br#"{"data":{"klines":["2024-01-02,9.91,10.20,10.30,9.80,123456,9876543.21,5.01,2.00,0.20,1.10","2024-01-03,10.20,10.00,10.40,9.90,234567,8765432.10,4.90,-1.96,-0.20,1.20"]}}"#,
      ),
      meta: ResponseMeta {
        status: Some(200),
        content_type: Some("application/json".to_owned()),
      },
    };

        let data = KlineParser {
            descriptor: STOCK_ZH_A_HIST_DESCRIPTOR,
            request_key: "stock_zh_a_hist:000001:daily:20240101:20240103:none".to_owned(),
            symbol: "000001",
        }
        .parse(&payload)
        .unwrap();

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 12);
        let close_field = data.schema().field_with_name("close").unwrap();
        assert_eq!(
            close_field
                .metadata()
                .get("sharers.column.unit")
                .map(String::as_str),
            Some("CNY")
        );
        assert!(
            close_field
                .metadata()
                .get("sharers.column.aliases")
                .is_some_and(|aliases| aliases.contains("view:akshare:收盘")
                    && aliases.contains("source:eastmoney:f53"))
        );
        assert_eq!(
            data.descriptor().unwrap().endpoint.name,
            STOCK_ZH_A_HIST_DESCRIPTOR.name
        );
    }

    #[test]
    fn empty_payload_data_yields_empty_batch() {
        let payload = SourcePayload {
            body: Bytes::from_static(br#"{"data":null}"#),
            meta: ResponseMeta {
                status: Some(200),
                content_type: Some("application/json".to_owned()),
            },
        };

        let data = KlineParser {
            descriptor: FUND_ETF_HIST_DESCRIPTOR,
            request_key: "fund_etf_hist_em:510300:daily:19700101:20500101:none".to_owned(),
            symbol: "510300",
        }
        .parse(&payload)
        .unwrap();

        assert!(data.is_empty());
    }

    #[test]
    fn prefixed_index_symbol_maps_to_eastmoney_secid() {
        assert_eq!(prefixed_index_secid("csi931151").unwrap(), "2.931151");
        assert_eq!(prefixed_index_secid("sh000001").unwrap(), "1.000001");
        assert_eq!(prefixed_index_secid("sz399001").unwrap(), "0.399001");
        assert!(prefixed_index_secid("000001").is_err());
    }

    #[test]
    fn parses_index_daily_payload_into_arrow_columns() {
        let payload = SourcePayload {
            body: Bytes::from_static(
                br#"{"data":{"klines":["2024-01-02,3110.51,3098.64,3115.22,3087.35,123456789,456789012.34,1.20","2024-01-03,3098.64,3102.40,3120.00,3090.00,234567890,567890123.45,1.10"]}}"#,
            ),
            meta: ResponseMeta {
                status: Some(200),
                content_type: Some("application/json".to_owned()),
            },
        };

        let data = IndexDailyParser {
            descriptor: STOCK_ZH_INDEX_DAILY_EM_DESCRIPTOR,
            request_key: "stock_zh_index_daily_em:csi931151:20240101:20240103".to_owned(),
        }
        .parse(&payload)
        .unwrap();

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 7);
        assert!(data.schema().field_with_name("symbol").is_err());
        assert_eq!(
            data.descriptor().unwrap().endpoint.name,
            STOCK_ZH_INDEX_DAILY_EM_DESCRIPTOR.name
        );
        assert_eq!(
            data.schema()
                .field_with_name("date")
                .unwrap()
                .metadata()
                .get("sharers.column.alias.source.eastmoney")
                .map(String::as_str),
            Some("f51")
        );
    }

    #[test]
    fn parses_minute_kline_payload_into_timestamp_columns() {
        let payload = SourcePayload {
            body: Bytes::from_static(
                br#"{"data":{"klines":["2024-01-02 09:35:00,9.91,10.20,10.30,9.80,123456,9876543.21,5.01,2.00,0.20,1.10","2024-01-02 09:40:00,10.20,10.00,10.40,9.90,234567,8765432.10,4.90,-1.96,-0.20,1.20","2024-01-02 09:45:00,10.00,10.10,10.30,9.95,345678,7654321.00,3.50,1.00,0.10,1.30"]}}"#,
            ),
            meta: ResponseMeta {
                status: Some(200),
                content_type: Some("application/json".to_owned()),
            },
        };

        let data = MinuteKlineParser {
            descriptor: STOCK_ZH_A_HIST_MIN_EM_DESCRIPTOR,
            request_key:
                "stock_zh_a_hist_min_em:000001:5:2024-01-02 09:40:00:2024-01-02 09:45:00:none"
                    .to_owned(),
            start_date: "2024-01-02 09:40:00",
            end_date: "2024-01-02 09:45:00",
        }
        .parse(&payload)
        .unwrap();

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 11);
        assert_eq!(
            format!(
                "{:?}",
                data.schema().field_with_name("time").unwrap().data_type()
            ),
            "Timestamp(Millisecond, None)"
        );
        assert_eq!(
            data.schema()
                .field_with_name("time")
                .unwrap()
                .metadata()
                .get("sharers.column.alias.view.akshare")
                .map(String::as_str),
            Some("时间")
        );
    }

    #[test]
    fn fixed_datetime_parser_matches_arrow_epoch_units() {
        assert_eq!(parse_date32("1970-01-01").unwrap(), 0);
        assert_eq!(parse_date32("2024-01-02").unwrap(), 19_724);
        assert_eq!(
            parse_timestamp_millis("1970-01-02 01:02:03").unwrap(),
            90_123_000
        );
        assert!(parse_date32("2023-02-29").is_err());
        assert!(parse_timestamp_millis("2024-01-02T09:30:00").is_err());
    }

    #[test]
    fn arrow_schema_conversion_is_cached_per_static_schema() {
        let first = kline_arrow_schema();
        let second = kline_arrow_schema();

        assert!(Arc::ptr_eq(&first, &second));
    }
}
