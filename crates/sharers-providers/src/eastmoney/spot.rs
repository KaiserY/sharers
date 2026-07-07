//! Eastmoney realtime spot quote endpoints.

use std::{
    cmp::Ordering,
    marker::PhantomData,
    sync::{Arc, OnceLock},
};

use serde::{
    Deserialize, Deserializer,
    de::{self, Visitor},
};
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

const STOCK_CLIST_URL: &str = "https://82.push2.eastmoney.com/api/qt/clist/get";
const INDEX_CLIST_URL: &str = "https://48.push2.eastmoney.com/api/qt/clist/get";
const MAIN_INDEX_CLIST_URL: &str = "https://33.push2.eastmoney.com/api/qt/clist/get";
const FUND_LOF_CLIST_URL: &str = "https://88.push2.eastmoney.com/api/qt/clist/get";
const FUND_ETF_CLIST_URL: &str = "https://push2delay.eastmoney.com/api/qt/clist/get";
const BOARD_INDUSTRY_CLIST_URL: &str = "https://17.push2.eastmoney.com/api/qt/clist/get";
const BOARD_CONCEPT_CLIST_URL: &str = "https://79.push2.eastmoney.com/api/qt/clist/get";
const BOARD_CONS_CLIST_URL: &str = "https://29.push2.eastmoney.com/api/qt/clist/get";
const STOCK_SPECIAL_A_CLIST_URL: &str = "https://40.push2.eastmoney.com/api/qt/clist/get";
const STOCK_CY_KC_CLIST_URL: &str = "https://7.push2.eastmoney.com/api/qt/clist/get";
const STOCK_B_CLIST_URL: &str = "https://28.push2.eastmoney.com/api/qt/clist/get";
const STOCK_AB_COMPARISON_CLIST_URL: &str = "https://push2.eastmoney.com/api/qt/clist/get";
const EASTMONEY_CLIST_UT: &str = "bd1d9ddb04089700cf9c27f6f7426281";
const EASTMONEY_ACCEPT: &str = "application/json, text/plain, */*";
const EASTMONEY_ACCEPT_LANGUAGE: &str = "zh-CN,zh;q=0.9";
const EASTMONEY_REFERER: &str = "https://data.eastmoney.com/";
const EASTMONEY_USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.0.0 Safari/537.36";
const AKSHARE_VIEW: ViewId = ViewId::new("akshare");
const STOCK_ZH_A_SPOT_FS: &str = "m:0 t:6,m:0 t:80,m:1 t:2,m:1 t:23,m:0 t:81 s:2048";
const STOCK_SH_A_SPOT_FS: &str = "m:1 t:2,m:1 t:23";
const STOCK_SZ_A_SPOT_FS: &str = "m:0 t:6,m:0 t:80";
const STOCK_BJ_A_SPOT_FS: &str = "m:0 t:81 s:2048";
const STOCK_CY_A_SPOT_FS: &str = "m:0 t:80";
const STOCK_KC_A_SPOT_FS: &str = "m:1 t:23";
const STOCK_ZH_B_SPOT_FS: &str = "m:0 t:7,m:1 t:3";
const STOCK_NEW_A_SPOT_FS: &str = "m:0 f:8,m:1 f:8";
const STOCK_AB_COMPARISON_FS: &str = "m:1+b:BK0498,m:0+b:BK0498";
const STOCK_SPOT_FIELDS: &str = "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f23,f24,f25,f22,f11,f62,f128,f136,f115,f152";
const STOCK_NEW_A_SPOT_FIELDS: &str = "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f23,f24,f25,f26,f22,f11,f62,f128,f136,f115,f152";
const STOCK_AB_COMPARISON_FIELDS: &str =
    "f201,f202,f203,f196,f200,f197,f152,f12,f13,f14,f1,f2,f4,f3,f199";
const INDEX_SPOT_FIELDS: &str = "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f23,f24,f25,f26,f22,f33,f11,f62,f128,f136,f115,f152";
const FUND_LOF_SPOT_FIELDS: &str = "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f23,f24,f25,f22,f11,f62,f128,f136,f115,f152";
const FUND_LOF_SPOT_FS: &str = "b:MK0404,b:MK0405,b:MK0406,b:MK0407";
const FUND_ETF_SPOT_FIELDS: &str = "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f23,f24,f25,f22,f11,f30,f31,f32,f33,f34,f35,f38,f62,f63,f64,f65,f66,f69,f72,f75,f78,f81,f84,f87,f115,f124,f128,f136,f152,f184,f297,f402,f441";
const FUND_ETF_SPOT_FS: &str = "b:MK0021,b:MK0022,b:MK0023,b:MK0024,b:MK0827";
const BOARD_NAME_FIELDS: &str = "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f23,f24,f25,f26,f22,f33,f11,f62,f128,f136,f115,f152,f124,f107,f104,f105,f140,f141,f207,f208,f209,f222";
const BOARD_CONS_FIELDS: &str = "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f23,f24,f25,f22,f11,f62,f128,f136,f115,f152,f45";
const STOCK_SPECIAL_A_FIELDS: &str = "f2,f3,f4,f5,f6,f7,f8,f9,f10,f12,f13,f14,f15,f16,f17,f18,f20,f21,f23,f24,f25,f22,f11,f62,f128,f136,f115,f152";
const BOARD_INDUSTRY_FS: &str = "m:90 t:2 f:!50";
const BOARD_CONCEPT_FS: &str = "m:90 t:3 f:!50";
const STOCK_ZH_A_ST_FS: &str = "m:0 f:4,m:1 f:4";
const STOCK_ZH_A_STOP_FS: &str = "m:0 s:3";
const MAIN_INDEX_SPOT_FS: &str = "b:MK0010";
const SH_INDEX_SPOT_FS: &str = "m:1+t:1";
const SZ_INDEX_SPOT_FS: &str = "m:0 t:5";
const COMPONENT_INDEX_SPOT_FS: &str = "m:1+s:3,m:0+t:5";
const CSI_INDEX_SPOT_FS: &str = "m:2";
const WBP2U_QUERY: &[(&str, &str)] = &[("wbp2u", "|0|0|0|web")];
const MAIN_INDEX_QUERY: &[(&str, &str)] = &[("dect", "1"), ("wbp2u", "|0|0|0|web")];

const UNIT_CNY: UnitSpec = UnitSpec::new("CNY", Some(TextKey::new("unit-cny-label")));
const UNIT_PERCENT: UnitSpec = UnitSpec::new("percent", Some(TextKey::new("unit-percent-label")));
const UNIT_SHARES: UnitSpec = UnitSpec::new("shares", Some(TextKey::new("unit-shares-label")));

const RANK_ALIASES: &[ColumnAlias] = &[ColumnAlias::view(AKSHARE_VIEW, "序号")];
const BOARD_RANK_ALIASES: &[ColumnAlias] = &[ColumnAlias::view(AKSHARE_VIEW, "排名")];
const SYMBOL_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "代码"),
    ColumnAlias::source(ProviderId::Eastmoney, "f12"),
];
const NAME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "名称"),
    ColumnAlias::source(ProviderId::Eastmoney, "f14"),
];
const LATEST_PRICE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "最新价"),
    ColumnAlias::source(ProviderId::Eastmoney, "f2"),
];
const PCT_CHANGE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "涨跌幅"),
    ColumnAlias::source(ProviderId::Eastmoney, "f3"),
];
const CHANGE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "涨跌额"),
    ColumnAlias::source(ProviderId::Eastmoney, "f4"),
];
const VOLUME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "成交量"),
    ColumnAlias::source(ProviderId::Eastmoney, "f5"),
];
const AMOUNT_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "成交额"),
    ColumnAlias::source(ProviderId::Eastmoney, "f6"),
];
const AMPLITUDE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "振幅"),
    ColumnAlias::source(ProviderId::Eastmoney, "f7"),
];
const HIGH_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "最高"),
    ColumnAlias::source(ProviderId::Eastmoney, "f15"),
];
const LOW_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "最低"),
    ColumnAlias::source(ProviderId::Eastmoney, "f16"),
];
const OPEN_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "今开"),
    ColumnAlias::source(ProviderId::Eastmoney, "f17"),
];
const FUND_OPEN_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "开盘价"),
    ColumnAlias::source(ProviderId::Eastmoney, "f17"),
];
const FUND_HIGH_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "最高价"),
    ColumnAlias::source(ProviderId::Eastmoney, "f15"),
];
const FUND_LOW_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "最低价"),
    ColumnAlias::source(ProviderId::Eastmoney, "f16"),
];
const PREVIOUS_CLOSE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "昨收"),
    ColumnAlias::source(ProviderId::Eastmoney, "f18"),
];
const VOLUME_RATIO_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "量比"),
    ColumnAlias::source(ProviderId::Eastmoney, "f10"),
];
const TURNOVER_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "换手率"),
    ColumnAlias::source(ProviderId::Eastmoney, "f8"),
];
const PE_TTM_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "市盈率-动态"),
    ColumnAlias::source(ProviderId::Eastmoney, "f9"),
];
const PB_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "市净率"),
    ColumnAlias::source(ProviderId::Eastmoney, "f23"),
];
const TOTAL_MARKET_CAP_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "总市值"),
    ColumnAlias::source(ProviderId::Eastmoney, "f20"),
];
const FREE_FLOAT_MARKET_CAP_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "流通市值"),
    ColumnAlias::source(ProviderId::Eastmoney, "f21"),
];
const SPEED_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "涨速"),
    ColumnAlias::source(ProviderId::Eastmoney, "f22"),
];
const PCT_CHANGE_5M_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "5分钟涨跌"),
    ColumnAlias::source(ProviderId::Eastmoney, "f11"),
];
const PCT_CHANGE_60D_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "60日涨跌幅"),
    ColumnAlias::source(ProviderId::Eastmoney, "f24"),
];
const YTD_PCT_CHANGE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "年初至今涨跌幅"),
    ColumnAlias::source(ProviderId::Eastmoney, "f25"),
];
const LISTING_DATE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "上市日期"),
    ColumnAlias::source(ProviderId::Eastmoney, "f26"),
];
const A_SYMBOL_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "A股代码"),
    ColumnAlias::source(ProviderId::Eastmoney, "f12"),
];
const A_NAME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "A股名称"),
    ColumnAlias::source(ProviderId::Eastmoney, "f14"),
];
const B_SYMBOL_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "B股代码"),
    ColumnAlias::source(ProviderId::Eastmoney, "f201"),
];
const B_NAME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "B股名称"),
    ColumnAlias::source(ProviderId::Eastmoney, "f203"),
];
const A_LATEST_PRICE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "最新价A"),
    ColumnAlias::source(ProviderId::Eastmoney, "f196"),
];
const A_PCT_CHANGE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "涨跌幅A"),
    ColumnAlias::source(ProviderId::Eastmoney, "f197"),
];
const B_LATEST_PRICE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "最新价B"),
    ColumnAlias::source(ProviderId::Eastmoney, "f2"),
];
const B_PCT_CHANGE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "涨跌幅B"),
    ColumnAlias::source(ProviderId::Eastmoney, "f3"),
];
const PRICE_RATIO_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "比价"),
    ColumnAlias::source(ProviderId::Eastmoney, "f199"),
];
const IOPV_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "IOPV实时估值"),
    ColumnAlias::source(ProviderId::Eastmoney, "f441"),
];
const FUND_DISCOUNT_RATE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "基金折价率"),
    ColumnAlias::source(ProviderId::Eastmoney, "f402"),
];
const ORDER_RATIO_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "委比"),
    ColumnAlias::source(ProviderId::Eastmoney, "f33"),
];
const OUTER_VOLUME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "外盘"),
    ColumnAlias::source(ProviderId::Eastmoney, "f34"),
];
const INNER_VOLUME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "内盘"),
    ColumnAlias::source(ProviderId::Eastmoney, "f35"),
];
const MAIN_NET_INFLOW_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "主力净流入-净额"),
    ColumnAlias::source(ProviderId::Eastmoney, "f62"),
];
const MAIN_NET_INFLOW_RATIO_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "主力净流入-净占比"),
    ColumnAlias::source(ProviderId::Eastmoney, "f184"),
];
const SUPER_LARGE_NET_INFLOW_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "超大单净流入-净额"),
    ColumnAlias::source(ProviderId::Eastmoney, "f66"),
];
const SUPER_LARGE_NET_INFLOW_RATIO_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "超大单净流入-净占比"),
    ColumnAlias::source(ProviderId::Eastmoney, "f69"),
];
const LARGE_NET_INFLOW_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "大单净流入-净额"),
    ColumnAlias::source(ProviderId::Eastmoney, "f72"),
];
const LARGE_NET_INFLOW_RATIO_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "大单净流入-净占比"),
    ColumnAlias::source(ProviderId::Eastmoney, "f75"),
];
const MEDIUM_NET_INFLOW_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "中单净流入-净额"),
    ColumnAlias::source(ProviderId::Eastmoney, "f78"),
];
const MEDIUM_NET_INFLOW_RATIO_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "中单净流入-净占比"),
    ColumnAlias::source(ProviderId::Eastmoney, "f81"),
];
const SMALL_NET_INFLOW_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "小单净流入-净额"),
    ColumnAlias::source(ProviderId::Eastmoney, "f84"),
];
const SMALL_NET_INFLOW_RATIO_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "小单净流入-净占比"),
    ColumnAlias::source(ProviderId::Eastmoney, "f87"),
];
const CURRENT_VOLUME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "现手"),
    ColumnAlias::source(ProviderId::Eastmoney, "f30"),
];
const BID_ONE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "买一"),
    ColumnAlias::source(ProviderId::Eastmoney, "f31"),
];
const ASK_ONE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "卖一"),
    ColumnAlias::source(ProviderId::Eastmoney, "f32"),
];
const LATEST_SHARES_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "最新份额"),
    ColumnAlias::source(ProviderId::Eastmoney, "f38"),
];
const DATA_DATE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "数据日期"),
    ColumnAlias::source(ProviderId::Eastmoney, "f297"),
];
const UPDATE_TIME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "更新时间"),
    ColumnAlias::source(ProviderId::Eastmoney, "f124"),
];
const BOARD_CODE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "板块代码"),
    ColumnAlias::source(ProviderId::Eastmoney, "f12"),
];
const BOARD_NAME_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "板块名称"),
    ColumnAlias::source(ProviderId::Eastmoney, "f14"),
];
const RISING_COUNT_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "上涨家数"),
    ColumnAlias::source(ProviderId::Eastmoney, "f128"),
];
const FALLING_COUNT_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "下跌家数"),
    ColumnAlias::source(ProviderId::Eastmoney, "f136"),
];
const LEADING_STOCK_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "领涨股票"),
    ColumnAlias::source(ProviderId::Eastmoney, "f107"),
];
const LEADING_STOCK_PCT_CHANGE_ALIASES: &[ColumnAlias] = &[
    ColumnAlias::view(AKSHARE_VIEW, "领涨股票-涨跌幅"),
    ColumnAlias::source(ProviderId::Eastmoney, "f140"),
];

const STOCK_SPOT_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        id: "rank",
        name: "rank",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-rank-label"),
        description_key: None,
        aliases: RANK_ALIASES,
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
        id: "name",
        name: "name",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-name-label"),
        description_key: None,
        aliases: NAME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "latest_price",
        name: "latest_price",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-latest-price-label"),
        description_key: None,
        aliases: LATEST_PRICE_ALIASES,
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
        id: "previous_close",
        name: "previous_close",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-previous-close-label"),
        description_key: None,
        aliases: PREVIOUS_CLOSE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "volume_ratio",
        name: "volume_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-volume-ratio-label"),
        description_key: None,
        aliases: VOLUME_RATIO_ALIASES,
        unit: None,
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
    ColumnSpec {
        id: "pe_ttm",
        name: "pe_ttm",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pe-ttm-label"),
        description_key: None,
        aliases: PE_TTM_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "pb",
        name: "pb",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pb-label"),
        description_key: None,
        aliases: PB_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "total_market_cap",
        name: "total_market_cap",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-total-market-cap-label"),
        description_key: None,
        aliases: TOTAL_MARKET_CAP_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "free_float_market_cap",
        name: "free_float_market_cap",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-free-float-market-cap-label"),
        description_key: None,
        aliases: FREE_FLOAT_MARKET_CAP_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "speed",
        name: "speed",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-speed-label"),
        description_key: None,
        aliases: SPEED_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "pct_change_5m",
        name: "pct_change_5m",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pct-change-5m-label"),
        description_key: None,
        aliases: PCT_CHANGE_5M_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "pct_change_60d",
        name: "pct_change_60d",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pct-change-60d-label"),
        description_key: None,
        aliases: PCT_CHANGE_60D_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "ytd_pct_change",
        name: "ytd_pct_change",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-ytd-pct-change-label"),
        description_key: None,
        aliases: YTD_PCT_CHANGE_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
];

static STOCK_SPOT_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.stock.spot_quote.v1",
    version: 1,
    columns: STOCK_SPOT_COLUMNS,
};
static STOCK_SPOT_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

fn stock_spot_arrow_schema() -> SchemaRef {
    Arc::clone(STOCK_SPOT_ARROW_SCHEMA.get_or_init(|| schema_to_arrow(&STOCK_SPOT_SCHEMA)))
}

const STOCK_SPECIAL_A_SPOT_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        id: "rank",
        name: "rank",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-rank-label"),
        description_key: None,
        aliases: RANK_ALIASES,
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
        id: "name",
        name: "name",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-name-label"),
        description_key: None,
        aliases: NAME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "latest_price",
        name: "latest_price",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-latest-price-label"),
        description_key: None,
        aliases: LATEST_PRICE_ALIASES,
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
        id: "previous_close",
        name: "previous_close",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-previous-close-label"),
        description_key: None,
        aliases: PREVIOUS_CLOSE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "volume_ratio",
        name: "volume_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-volume-ratio-label"),
        description_key: None,
        aliases: VOLUME_RATIO_ALIASES,
        unit: None,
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
    ColumnSpec {
        id: "pe_ttm",
        name: "pe_ttm",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pe-ttm-label"),
        description_key: None,
        aliases: PE_TTM_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "pb",
        name: "pb",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pb-label"),
        description_key: None,
        aliases: PB_ALIASES,
        unit: None,
        nullable: true,
    },
];

static STOCK_SPECIAL_A_SPOT_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.stock.special_a.spot_quote.v1",
    version: 1,
    columns: STOCK_SPECIAL_A_SPOT_COLUMNS,
};
static STOCK_SPECIAL_A_SPOT_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

fn stock_special_a_spot_arrow_schema() -> SchemaRef {
    Arc::clone(
        STOCK_SPECIAL_A_SPOT_ARROW_SCHEMA
            .get_or_init(|| schema_to_arrow(&STOCK_SPECIAL_A_SPOT_SCHEMA)),
    )
}

const STOCK_NEW_A_SPOT_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        id: "rank",
        name: "rank",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-rank-label"),
        description_key: None,
        aliases: RANK_ALIASES,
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
        id: "name",
        name: "name",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-name-label"),
        description_key: None,
        aliases: NAME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "latest_price",
        name: "latest_price",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-latest-price-label"),
        description_key: None,
        aliases: LATEST_PRICE_ALIASES,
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
        id: "previous_close",
        name: "previous_close",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-previous-close-label"),
        description_key: None,
        aliases: PREVIOUS_CLOSE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "volume_ratio",
        name: "volume_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-volume-ratio-label"),
        description_key: None,
        aliases: VOLUME_RATIO_ALIASES,
        unit: None,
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
    ColumnSpec {
        id: "pe_ttm",
        name: "pe_ttm",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pe-ttm-label"),
        description_key: None,
        aliases: PE_TTM_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "pb",
        name: "pb",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pb-label"),
        description_key: None,
        aliases: PB_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "listing_date",
        name: "listing_date",
        dtype: DataTypeSpec::Date,
        label_key: TextKey::new("column-listing-date-label"),
        description_key: None,
        aliases: LISTING_DATE_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "total_market_cap",
        name: "total_market_cap",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-total-market-cap-label"),
        description_key: None,
        aliases: TOTAL_MARKET_CAP_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "free_float_market_cap",
        name: "free_float_market_cap",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-free-float-market-cap-label"),
        description_key: None,
        aliases: FREE_FLOAT_MARKET_CAP_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "speed",
        name: "speed",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-speed-label"),
        description_key: None,
        aliases: SPEED_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "pct_change_5m",
        name: "pct_change_5m",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pct-change-5m-label"),
        description_key: None,
        aliases: PCT_CHANGE_5M_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "pct_change_60d",
        name: "pct_change_60d",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pct-change-60d-label"),
        description_key: None,
        aliases: PCT_CHANGE_60D_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "ytd_pct_change",
        name: "ytd_pct_change",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-ytd-pct-change-label"),
        description_key: None,
        aliases: YTD_PCT_CHANGE_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
];

static STOCK_NEW_A_SPOT_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.stock.new_a.spot_quote.v1",
    version: 1,
    columns: STOCK_NEW_A_SPOT_COLUMNS,
};
static STOCK_NEW_A_SPOT_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

fn stock_new_a_spot_arrow_schema() -> SchemaRef {
    Arc::clone(
        STOCK_NEW_A_SPOT_ARROW_SCHEMA.get_or_init(|| schema_to_arrow(&STOCK_NEW_A_SPOT_SCHEMA)),
    )
}

const STOCK_AB_COMPARISON_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        id: "rank",
        name: "rank",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-rank-label"),
        description_key: None,
        aliases: RANK_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "b_symbol",
        name: "b_symbol",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-b-symbol-label"),
        description_key: None,
        aliases: B_SYMBOL_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "b_name",
        name: "b_name",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-b-name-label"),
        description_key: None,
        aliases: B_NAME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "b_latest_price",
        name: "b_latest_price",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-b-latest-price-label"),
        description_key: None,
        aliases: B_LATEST_PRICE_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "b_pct_change",
        name: "b_pct_change",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-b-pct-change-label"),
        description_key: None,
        aliases: B_PCT_CHANGE_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "a_symbol",
        name: "a_symbol",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-a-symbol-label"),
        description_key: None,
        aliases: A_SYMBOL_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "a_name",
        name: "a_name",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-a-name-label"),
        description_key: None,
        aliases: A_NAME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "a_latest_price",
        name: "a_latest_price",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-a-latest-price-label"),
        description_key: None,
        aliases: A_LATEST_PRICE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "a_pct_change",
        name: "a_pct_change",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-a-pct-change-label"),
        description_key: None,
        aliases: A_PCT_CHANGE_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "price_ratio",
        name: "price_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-price-ratio-label"),
        description_key: None,
        aliases: PRICE_RATIO_ALIASES,
        unit: None,
        nullable: true,
    },
];

static STOCK_AB_COMPARISON_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.stock.ab_comparison.v1",
    version: 1,
    columns: STOCK_AB_COMPARISON_COLUMNS,
};
static STOCK_AB_COMPARISON_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

fn stock_ab_comparison_arrow_schema() -> SchemaRef {
    Arc::clone(
        STOCK_AB_COMPARISON_ARROW_SCHEMA
            .get_or_init(|| schema_to_arrow(&STOCK_AB_COMPARISON_SCHEMA)),
    )
}

#[derive(Debug, Clone, Copy)]
struct ClistRequestSpec<'a> {
    url: &'a str,
    fs: &'a str,
    fields: &'a str,
    fid: &'a str,
    fltt: &'a str,
    ut: Option<&'a str>,
    extra_query: &'a [(&'a str, &'a str)],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpotOrdering {
    PctChangeDesc,
    Wire,
}

const INDEX_SPOT_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        id: "rank",
        name: "rank",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-rank-label"),
        description_key: None,
        aliases: RANK_ALIASES,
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
        id: "name",
        name: "name",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-name-label"),
        description_key: None,
        aliases: NAME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "latest_price",
        name: "latest_price",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-latest-price-label"),
        description_key: None,
        aliases: LATEST_PRICE_ALIASES,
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
        id: "previous_close",
        name: "previous_close",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-previous-close-label"),
        description_key: None,
        aliases: PREVIOUS_CLOSE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "volume_ratio",
        name: "volume_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-volume-ratio-label"),
        description_key: None,
        aliases: VOLUME_RATIO_ALIASES,
        unit: None,
        nullable: true,
    },
];

static INDEX_SPOT_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.index.spot_quote.v1",
    version: 1,
    columns: INDEX_SPOT_COLUMNS,
};
static INDEX_SPOT_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

fn index_spot_arrow_schema() -> SchemaRef {
    Arc::clone(INDEX_SPOT_ARROW_SCHEMA.get_or_init(|| schema_to_arrow(&INDEX_SPOT_SCHEMA)))
}

const BOARD_NAME_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        id: "rank",
        name: "rank",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-rank-label"),
        description_key: None,
        aliases: BOARD_RANK_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "board_name",
        name: "board_name",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-board-name-label"),
        description_key: None,
        aliases: BOARD_NAME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "board_code",
        name: "board_code",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-board-code-label"),
        description_key: None,
        aliases: BOARD_CODE_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "latest_price",
        name: "latest_price",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-latest-price-label"),
        description_key: None,
        aliases: LATEST_PRICE_ALIASES,
        unit: Some(UNIT_CNY),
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
        id: "total_market_cap",
        name: "total_market_cap",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-total-market-cap-label"),
        description_key: None,
        aliases: TOTAL_MARKET_CAP_ALIASES,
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
    ColumnSpec {
        id: "rising_count",
        name: "rising_count",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-rising-count-label"),
        description_key: None,
        aliases: RISING_COUNT_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "falling_count",
        name: "falling_count",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-falling-count-label"),
        description_key: None,
        aliases: FALLING_COUNT_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "leading_stock",
        name: "leading_stock",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-leading-stock-label"),
        description_key: None,
        aliases: LEADING_STOCK_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "leading_stock_pct_change",
        name: "leading_stock_pct_change",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-leading-stock-pct-change-label"),
        description_key: None,
        aliases: LEADING_STOCK_PCT_CHANGE_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
];

static BOARD_NAME_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.stock.board.name.v1",
    version: 1,
    columns: BOARD_NAME_COLUMNS,
};
static BOARD_NAME_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

fn board_name_arrow_schema() -> SchemaRef {
    Arc::clone(BOARD_NAME_ARROW_SCHEMA.get_or_init(|| schema_to_arrow(&BOARD_NAME_SCHEMA)))
}

const BOARD_CONS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec {
        id: "rank",
        name: "rank",
        dtype: DataTypeSpec::Int64,
        label_key: TextKey::new("column-rank-label"),
        description_key: None,
        aliases: RANK_ALIASES,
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
        id: "name",
        name: "name",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-name-label"),
        description_key: None,
        aliases: NAME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "latest_price",
        name: "latest_price",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-latest-price-label"),
        description_key: None,
        aliases: LATEST_PRICE_ALIASES,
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
        id: "previous_close",
        name: "previous_close",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-previous-close-label"),
        description_key: None,
        aliases: PREVIOUS_CLOSE_ALIASES,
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
    ColumnSpec {
        id: "pe_ttm",
        name: "pe_ttm",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pe-ttm-label"),
        description_key: None,
        aliases: PE_TTM_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "pb",
        name: "pb",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-pb-label"),
        description_key: None,
        aliases: PB_ALIASES,
        unit: None,
        nullable: true,
    },
];

static BOARD_CONS_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.stock.board.constituent.v1",
    version: 1,
    columns: BOARD_CONS_COLUMNS,
};
static BOARD_CONS_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

fn board_cons_arrow_schema() -> SchemaRef {
    Arc::clone(BOARD_CONS_ARROW_SCHEMA.get_or_init(|| schema_to_arrow(&BOARD_CONS_SCHEMA)))
}

const FUND_LOF_SPOT_COLUMNS: &[ColumnSpec] = &[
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
        id: "name",
        name: "name",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-name-label"),
        description_key: None,
        aliases: NAME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "latest_price",
        name: "latest_price",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-latest-price-label"),
        description_key: None,
        aliases: LATEST_PRICE_ALIASES,
        unit: Some(UNIT_CNY),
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
        id: "open",
        name: "open",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-open-label"),
        description_key: None,
        aliases: FUND_OPEN_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "high",
        name: "high",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-high-label"),
        description_key: None,
        aliases: FUND_HIGH_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "low",
        name: "low",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-low-label"),
        description_key: None,
        aliases: FUND_LOW_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "previous_close",
        name: "previous_close",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-previous-close-label"),
        description_key: None,
        aliases: PREVIOUS_CLOSE_ALIASES,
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
    ColumnSpec {
        id: "free_float_market_cap",
        name: "free_float_market_cap",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-free-float-market-cap-label"),
        description_key: None,
        aliases: FREE_FLOAT_MARKET_CAP_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "total_market_cap",
        name: "total_market_cap",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-total-market-cap-label"),
        description_key: None,
        aliases: TOTAL_MARKET_CAP_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
];

static FUND_LOF_SPOT_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.fund.lof.spot_quote.v1",
    version: 1,
    columns: FUND_LOF_SPOT_COLUMNS,
};
static FUND_LOF_SPOT_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

fn fund_lof_spot_arrow_schema() -> SchemaRef {
    Arc::clone(FUND_LOF_SPOT_ARROW_SCHEMA.get_or_init(|| schema_to_arrow(&FUND_LOF_SPOT_SCHEMA)))
}

const FUND_ETF_SPOT_COLUMNS: &[ColumnSpec] = &[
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
        id: "name",
        name: "name",
        dtype: DataTypeSpec::Utf8,
        label_key: TextKey::new("column-name-label"),
        description_key: None,
        aliases: NAME_ALIASES,
        unit: None,
        nullable: false,
    },
    ColumnSpec {
        id: "latest_price",
        name: "latest_price",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-latest-price-label"),
        description_key: None,
        aliases: LATEST_PRICE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "iopv",
        name: "iopv",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-iopv-label"),
        description_key: None,
        aliases: IOPV_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "discount_rate",
        name: "discount_rate",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-fund-discount-rate-label"),
        description_key: None,
        aliases: FUND_DISCOUNT_RATE_ALIASES,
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
        id: "open",
        name: "open",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-open-label"),
        description_key: None,
        aliases: FUND_OPEN_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "high",
        name: "high",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-high-label"),
        description_key: None,
        aliases: FUND_HIGH_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "low",
        name: "low",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-low-label"),
        description_key: None,
        aliases: FUND_LOW_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "previous_close",
        name: "previous_close",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-previous-close-label"),
        description_key: None,
        aliases: PREVIOUS_CLOSE_ALIASES,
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
    ColumnSpec {
        id: "volume_ratio",
        name: "volume_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-volume-ratio-label"),
        description_key: None,
        aliases: VOLUME_RATIO_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "order_ratio",
        name: "order_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-order-ratio-label"),
        description_key: None,
        aliases: ORDER_RATIO_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "outer_volume",
        name: "outer_volume",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-outer-volume-label"),
        description_key: None,
        aliases: OUTER_VOLUME_ALIASES,
        unit: Some(UNIT_SHARES),
        nullable: true,
    },
    ColumnSpec {
        id: "inner_volume",
        name: "inner_volume",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-inner-volume-label"),
        description_key: None,
        aliases: INNER_VOLUME_ALIASES,
        unit: Some(UNIT_SHARES),
        nullable: true,
    },
    ColumnSpec {
        id: "main_net_inflow",
        name: "main_net_inflow",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-main-net-inflow-label"),
        description_key: None,
        aliases: MAIN_NET_INFLOW_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "main_net_inflow_ratio",
        name: "main_net_inflow_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-main-net-inflow-ratio-label"),
        description_key: None,
        aliases: MAIN_NET_INFLOW_RATIO_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "super_large_net_inflow",
        name: "super_large_net_inflow",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-super-large-net-inflow-label"),
        description_key: None,
        aliases: SUPER_LARGE_NET_INFLOW_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "super_large_net_inflow_ratio",
        name: "super_large_net_inflow_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-super-large-net-inflow-ratio-label"),
        description_key: None,
        aliases: SUPER_LARGE_NET_INFLOW_RATIO_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "large_net_inflow",
        name: "large_net_inflow",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-large-net-inflow-label"),
        description_key: None,
        aliases: LARGE_NET_INFLOW_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "large_net_inflow_ratio",
        name: "large_net_inflow_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-large-net-inflow-ratio-label"),
        description_key: None,
        aliases: LARGE_NET_INFLOW_RATIO_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "medium_net_inflow",
        name: "medium_net_inflow",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-medium-net-inflow-label"),
        description_key: None,
        aliases: MEDIUM_NET_INFLOW_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "medium_net_inflow_ratio",
        name: "medium_net_inflow_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-medium-net-inflow-ratio-label"),
        description_key: None,
        aliases: MEDIUM_NET_INFLOW_RATIO_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "small_net_inflow",
        name: "small_net_inflow",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-small-net-inflow-label"),
        description_key: None,
        aliases: SMALL_NET_INFLOW_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "small_net_inflow_ratio",
        name: "small_net_inflow_ratio",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-small-net-inflow-ratio-label"),
        description_key: None,
        aliases: SMALL_NET_INFLOW_RATIO_ALIASES,
        unit: Some(UNIT_PERCENT),
        nullable: true,
    },
    ColumnSpec {
        id: "current_volume",
        name: "current_volume",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-current-volume-label"),
        description_key: None,
        aliases: CURRENT_VOLUME_ALIASES,
        unit: Some(UNIT_SHARES),
        nullable: true,
    },
    ColumnSpec {
        id: "bid_one",
        name: "bid_one",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-bid-one-label"),
        description_key: None,
        aliases: BID_ONE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "ask_one",
        name: "ask_one",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-ask-one-label"),
        description_key: None,
        aliases: ASK_ONE_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "latest_shares",
        name: "latest_shares",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-latest-shares-label"),
        description_key: None,
        aliases: LATEST_SHARES_ALIASES,
        unit: Some(UNIT_SHARES),
        nullable: true,
    },
    ColumnSpec {
        id: "free_float_market_cap",
        name: "free_float_market_cap",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-free-float-market-cap-label"),
        description_key: None,
        aliases: FREE_FLOAT_MARKET_CAP_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "total_market_cap",
        name: "total_market_cap",
        dtype: DataTypeSpec::Float64,
        label_key: TextKey::new("column-total-market-cap-label"),
        description_key: None,
        aliases: TOTAL_MARKET_CAP_ALIASES,
        unit: Some(UNIT_CNY),
        nullable: true,
    },
    ColumnSpec {
        id: "data_date",
        name: "data_date",
        dtype: DataTypeSpec::Date,
        label_key: TextKey::new("column-data-date-label"),
        description_key: None,
        aliases: DATA_DATE_ALIASES,
        unit: None,
        nullable: true,
    },
    ColumnSpec {
        id: "update_time",
        name: "update_time",
        dtype: DataTypeSpec::DateTime,
        label_key: TextKey::new("column-update-time-label"),
        description_key: None,
        aliases: UPDATE_TIME_ALIASES,
        unit: None,
        nullable: true,
    },
];

static FUND_ETF_SPOT_SCHEMA: SchemaSpec = SchemaSpec {
    id: "eastmoney.fund.etf.spot_quote.v1",
    version: 1,
    columns: FUND_ETF_SPOT_COLUMNS,
};
static FUND_ETF_SPOT_ARROW_SCHEMA: OnceLock<SchemaRef> = OnceLock::new();

fn fund_etf_spot_arrow_schema() -> SchemaRef {
    Arc::clone(FUND_ETF_SPOT_ARROW_SCHEMA.get_or_init(|| schema_to_arrow(&FUND_ETF_SPOT_SCHEMA)))
}

macro_rules! define_stock_spot_endpoint {
    ($type:ident, $descriptor:ident, $name:literal, $title_key:literal, $description_key:literal, $url:ident, $fs:ident, $doc:literal) => {
        const $descriptor: EndpointDescriptor = EndpointDescriptor {
            name: $name,
            provider: ProviderId::Eastmoney,
            market: Some(Market::CnA),
            schema_id: STOCK_SPOT_SCHEMA.id,
            schema_version: STOCK_SPOT_SCHEMA.version,
            title_key: TextKey::new($title_key),
            description_key: Some(TextKey::new($description_key)),
        };

        #[doc = $doc]
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $type {
            /// Eastmoney page size.
            pub page_size: u16,
        }

        impl $type {
            /// Create a realtime spot quote request with compatibility defaults.
            pub const fn new() -> Self {
                Self { page_size: 100 }
            }

            /// Set Eastmoney page size.
            pub const fn page_size(mut self, page_size: u16) -> Self {
                self.page_size = page_size;
                self
            }

            /// Static endpoint descriptor.
            pub const fn descriptor() -> EndpointDescriptor {
                $descriptor
            }
        }

        impl Default for $type {
            fn default() -> Self {
                Self::new()
            }
        }

        impl StaticSchema for $type {
            const SCHEMA_ID: &'static str = STOCK_SPOT_SCHEMA.id;
            const SCHEMA_VERSION: u16 = STOCK_SPOT_SCHEMA.version;

            fn schema() -> &'static SchemaSpec {
                &STOCK_SPOT_SCHEMA
            }
        }

        impl Validate for $type {
            fn validate(&self) -> Result<()> {
                validate_page_size(self.page_size)
            }
        }

        impl RequestMeta for $type {
            fn endpoint_name(&self) -> &'static str {
                $descriptor.name
            }

            fn cache_key(&self) -> String {
                format!("{}:page_size={}", self.endpoint_name(), self.page_size)
            }
        }

        impl Endpoint for $type {
            type Body = SourcePayload;
            type Output = DataSet;

            async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
            where
                Self: Sync,
                T: Transport<Body = Self::Body> + Send + Sync,
            {
                self.validate()?;
                fetch_spot_pages(
                    transport,
                    $descriptor,
                    self.cache_key(),
                    ClistRequestSpec {
                        url: $url,
                        fs: $fs,
                        fields: STOCK_SPOT_FIELDS,
                        fid: "f12",
                        fltt: "2",
                        ut: Some(EASTMONEY_CLIST_UT),
                        extra_query: &[],
                    },
                    self.page_size,
                )
                .await
            }
        }
    };
}

macro_rules! define_stock_special_a_spot_endpoint {
    ($type:ident, $descriptor:ident, $fs:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub struct $type {
            /// Eastmoney page size.
            pub page_size: u16,
        }

        impl $type {
            /// Create a realtime spot quote request with compatibility defaults.
            pub const fn new() -> Self {
                Self { page_size: 100 }
            }

            /// Set Eastmoney page size.
            pub const fn page_size(mut self, page_size: u16) -> Self {
                self.page_size = page_size;
                self
            }

            /// Static endpoint descriptor.
            pub const fn descriptor() -> EndpointDescriptor {
                $descriptor
            }
        }

        impl Default for $type {
            fn default() -> Self {
                Self::new()
            }
        }

        impl StaticSchema for $type {
            const SCHEMA_ID: &'static str = STOCK_SPECIAL_A_SPOT_SCHEMA.id;
            const SCHEMA_VERSION: u16 = STOCK_SPECIAL_A_SPOT_SCHEMA.version;

            fn schema() -> &'static SchemaSpec {
                &STOCK_SPECIAL_A_SPOT_SCHEMA
            }
        }

        impl Validate for $type {
            fn validate(&self) -> Result<()> {
                validate_page_size(self.page_size)
            }
        }

        impl RequestMeta for $type {
            fn endpoint_name(&self) -> &'static str {
                $descriptor.name
            }

            fn cache_key(&self) -> String {
                format!("{}:page_size={}", self.endpoint_name(), self.page_size)
            }
        }

        impl Endpoint for $type {
            type Body = SourcePayload;
            type Output = DataSet;

            async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
            where
                Self: Sync,
                T: Transport<Body = Self::Body> + Send + Sync,
            {
                self.validate()?;
                let rows = fetch_clist_rows(
                    transport,
                    ClistRequestSpec {
                        url: STOCK_SPECIAL_A_CLIST_URL,
                        fs: $fs,
                        fields: STOCK_SPECIAL_A_FIELDS,
                        fid: "f3",
                        fltt: "2",
                        ut: Some(EASTMONEY_CLIST_UT),
                        extra_query: &[],
                    },
                    self.page_size,
                )
                .await?;
                StockSpecialASpotRowsParser {
                    descriptor: $descriptor,
                    request_key: self.cache_key(),
                }
                .parse_rows(rows)
            }
        }
    };
}

define_stock_spot_endpoint!(
    StockZhASpotEm,
    STOCK_ZH_A_SPOT_EM_DESCRIPTOR,
    "stock_zh_a_spot_em",
    "endpoint-stock-zh-a-spot-em-title",
    "endpoint-stock-zh-a-spot-em-description",
    STOCK_CLIST_URL,
    STOCK_ZH_A_SPOT_FS,
    "Eastmoney-backed `stock_zh_a_spot_em` endpoint."
);

define_stock_spot_endpoint!(
    StockShASpotEm,
    STOCK_SH_A_SPOT_EM_DESCRIPTOR,
    "stock_sh_a_spot_em",
    "endpoint-stock-sh-a-spot-em-title",
    "endpoint-stock-sh-a-spot-em-description",
    STOCK_CLIST_URL,
    STOCK_SH_A_SPOT_FS,
    "Eastmoney-backed `stock_sh_a_spot_em` endpoint."
);

define_stock_spot_endpoint!(
    StockSzASpotEm,
    STOCK_SZ_A_SPOT_EM_DESCRIPTOR,
    "stock_sz_a_spot_em",
    "endpoint-stock-sz-a-spot-em-title",
    "endpoint-stock-sz-a-spot-em-description",
    STOCK_CLIST_URL,
    STOCK_SZ_A_SPOT_FS,
    "Eastmoney-backed `stock_sz_a_spot_em` endpoint."
);

define_stock_spot_endpoint!(
    StockBjASpotEm,
    STOCK_BJ_A_SPOT_EM_DESCRIPTOR,
    "stock_bj_a_spot_em",
    "endpoint-stock-bj-a-spot-em-title",
    "endpoint-stock-bj-a-spot-em-description",
    STOCK_CLIST_URL,
    STOCK_BJ_A_SPOT_FS,
    "Eastmoney-backed `stock_bj_a_spot_em` endpoint."
);

define_stock_spot_endpoint!(
    StockCyASpotEm,
    STOCK_CY_A_SPOT_EM_DESCRIPTOR,
    "stock_cy_a_spot_em",
    "endpoint-stock-cy-a-spot-em-title",
    "endpoint-stock-cy-a-spot-em-description",
    STOCK_CY_KC_CLIST_URL,
    STOCK_CY_A_SPOT_FS,
    "Eastmoney-backed `stock_cy_a_spot_em` endpoint."
);

define_stock_spot_endpoint!(
    StockKcASpotEm,
    STOCK_KC_A_SPOT_EM_DESCRIPTOR,
    "stock_kc_a_spot_em",
    "endpoint-stock-kc-a-spot-em-title",
    "endpoint-stock-kc-a-spot-em-description",
    STOCK_CY_KC_CLIST_URL,
    STOCK_KC_A_SPOT_FS,
    "Eastmoney-backed `stock_kc_a_spot_em` endpoint."
);

define_stock_spot_endpoint!(
    StockZhBSpotEm,
    STOCK_ZH_B_SPOT_EM_DESCRIPTOR,
    "stock_zh_b_spot_em",
    "endpoint-stock-zh-b-spot-em-title",
    "endpoint-stock-zh-b-spot-em-description",
    STOCK_B_CLIST_URL,
    STOCK_ZH_B_SPOT_FS,
    "Eastmoney-backed `stock_zh_b_spot_em` endpoint."
);

define_stock_special_a_spot_endpoint!(
    StockZhAStEm,
    STOCK_ZH_A_ST_EM_DESCRIPTOR,
    STOCK_ZH_A_ST_FS,
    "Eastmoney-backed `stock_zh_a_st_em` endpoint."
);

define_stock_special_a_spot_endpoint!(
    StockZhAStopEm,
    STOCK_ZH_A_STOP_EM_DESCRIPTOR,
    STOCK_ZH_A_STOP_FS,
    "Eastmoney-backed `stock_zh_a_stop_em` endpoint."
);

const STOCK_ZH_INDEX_SPOT_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_zh_index_spot_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: INDEX_SPOT_SCHEMA.id,
    schema_version: INDEX_SPOT_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-zh-index-spot-em-title"),
    description_key: Some(TextKey::new("endpoint-stock-zh-index-spot-em-description")),
};

const FUND_LOF_SPOT_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "fund_lof_spot_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: FUND_LOF_SPOT_SCHEMA.id,
    schema_version: FUND_LOF_SPOT_SCHEMA.version,
    title_key: TextKey::new("endpoint-fund-lof-spot-em-title"),
    description_key: Some(TextKey::new("endpoint-fund-lof-spot-em-description")),
};

const FUND_ETF_SPOT_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "fund_etf_spot_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: FUND_ETF_SPOT_SCHEMA.id,
    schema_version: FUND_ETF_SPOT_SCHEMA.version,
    title_key: TextKey::new("endpoint-fund-etf-spot-em-title"),
    description_key: Some(TextKey::new("endpoint-fund-etf-spot-em-description")),
};

const STOCK_NEW_A_SPOT_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_new_a_spot_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: STOCK_NEW_A_SPOT_SCHEMA.id,
    schema_version: STOCK_NEW_A_SPOT_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-new-a-spot-em-title"),
    description_key: Some(TextKey::new("endpoint-stock-new-a-spot-em-description")),
};

const STOCK_ZH_A_ST_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_zh_a_st_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: STOCK_SPECIAL_A_SPOT_SCHEMA.id,
    schema_version: STOCK_SPECIAL_A_SPOT_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-zh-a-st-em-title"),
    description_key: Some(TextKey::new("endpoint-stock-zh-a-st-em-description")),
};

const STOCK_ZH_A_STOP_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_zh_a_stop_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: STOCK_SPECIAL_A_SPOT_SCHEMA.id,
    schema_version: STOCK_SPECIAL_A_SPOT_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-zh-a-stop-em-title"),
    description_key: Some(TextKey::new("endpoint-stock-zh-a-stop-em-description")),
};

const STOCK_ZH_AB_COMPARISON_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_zh_ab_comparison_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: STOCK_AB_COMPARISON_SCHEMA.id,
    schema_version: STOCK_AB_COMPARISON_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-zh-ab-comparison-em-title"),
    description_key: Some(TextKey::new(
        "endpoint-stock-zh-ab-comparison-em-description",
    )),
};

const STOCK_BOARD_INDUSTRY_NAME_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_board_industry_name_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: BOARD_NAME_SCHEMA.id,
    schema_version: BOARD_NAME_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-board-industry-name-em-title"),
    description_key: Some(TextKey::new(
        "endpoint-stock-board-industry-name-em-description",
    )),
};

const STOCK_BOARD_CONCEPT_NAME_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_board_concept_name_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: BOARD_NAME_SCHEMA.id,
    schema_version: BOARD_NAME_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-board-concept-name-em-title"),
    description_key: Some(TextKey::new(
        "endpoint-stock-board-concept-name-em-description",
    )),
};

const STOCK_BOARD_INDUSTRY_CONS_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_board_industry_cons_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: BOARD_CONS_SCHEMA.id,
    schema_version: BOARD_CONS_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-board-industry-cons-em-title"),
    description_key: Some(TextKey::new(
        "endpoint-stock-board-industry-cons-em-description",
    )),
};

const STOCK_BOARD_CONCEPT_CONS_EM_DESCRIPTOR: EndpointDescriptor = EndpointDescriptor {
    name: "stock_board_concept_cons_em",
    provider: ProviderId::Eastmoney,
    market: Some(Market::CnA),
    schema_id: BOARD_CONS_SCHEMA.id,
    schema_version: BOARD_CONS_SCHEMA.version,
    title_key: TextKey::new("endpoint-stock-board-concept-cons-em-title"),
    description_key: Some(TextKey::new(
        "endpoint-stock-board-concept-cons-em-description",
    )),
};

/// Eastmoney index spot quote category used by the `stock_zh_index_spot_em` compatibility interface.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexSpotCategory {
    /// 沪深重要指数.
    Main,
    /// 上证系列指数.
    Shanghai,
    /// 深证系列指数.
    Shenzhen,
    /// 指数成份.
    Components,
    /// 中证系列指数.
    Csi,
}

impl IndexSpotCategory {
    /// Parse a compatibility-view Chinese category name.
    pub fn from_akshare_symbol(symbol: &str) -> Result<Self> {
        match symbol {
            "沪深重要指数" => Ok(Self::Main),
            "上证系列指数" => Ok(Self::Shanghai),
            "深证系列指数" => Ok(Self::Shenzhen),
            "指数成份" => Ok(Self::Components),
            "中证系列指数" => Ok(Self::Csi),
            _ => Err(Error::new(
                ErrorKind::InvalidRequest,
                format!("unsupported index spot category: {symbol}"),
            )),
        }
    }

    const fn akshare_symbol(self) -> &'static str {
        match self {
            Self::Main => "沪深重要指数",
            Self::Shanghai => "上证系列指数",
            Self::Shenzhen => "深证系列指数",
            Self::Components => "指数成份",
            Self::Csi => "中证系列指数",
        }
    }

    const fn request_spec(self) -> ClistRequestSpec<'static> {
        match self {
            Self::Main => ClistRequestSpec {
                url: MAIN_INDEX_CLIST_URL,
                fs: MAIN_INDEX_SPOT_FS,
                fields: INDEX_SPOT_FIELDS,
                fid: "",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: MAIN_INDEX_QUERY,
            },
            Self::Shanghai => ClistRequestSpec {
                url: INDEX_CLIST_URL,
                fs: SH_INDEX_SPOT_FS,
                fields: INDEX_SPOT_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: WBP2U_QUERY,
            },
            Self::Shenzhen => ClistRequestSpec {
                url: INDEX_CLIST_URL,
                fs: SZ_INDEX_SPOT_FS,
                fields: INDEX_SPOT_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: WBP2U_QUERY,
            },
            Self::Components => ClistRequestSpec {
                url: INDEX_CLIST_URL,
                fs: COMPONENT_INDEX_SPOT_FS,
                fields: INDEX_SPOT_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: WBP2U_QUERY,
            },
            Self::Csi => ClistRequestSpec {
                url: INDEX_CLIST_URL,
                fs: CSI_INDEX_SPOT_FS,
                fields: INDEX_SPOT_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: WBP2U_QUERY,
            },
        }
    }

    const fn ordering(self) -> SpotOrdering {
        match self {
            Self::Main => SpotOrdering::Wire,
            _ => SpotOrdering::PctChangeDesc,
        }
    }
}

/// Eastmoney-backed `stock_zh_index_spot_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockZhIndexSpotEm {
    /// Index category.
    pub category: IndexSpotCategory,
    /// Eastmoney page size.
    pub page_size: u16,
}

impl StockZhIndexSpotEm {
    /// Create an index realtime spot quote request with compatibility defaults.
    pub const fn new() -> Self {
        Self {
            category: IndexSpotCategory::Shanghai,
            page_size: 100,
        }
    }

    /// Set index category.
    pub const fn category(mut self, category: IndexSpotCategory) -> Self {
        self.category = category;
        self
    }

    /// Set Eastmoney page size.
    pub const fn page_size(mut self, page_size: u16) -> Self {
        self.page_size = page_size;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        STOCK_ZH_INDEX_SPOT_EM_DESCRIPTOR
    }
}

impl Default for StockZhIndexSpotEm {
    fn default() -> Self {
        Self::new()
    }
}

impl StaticSchema for StockZhIndexSpotEm {
    const SCHEMA_ID: &'static str = INDEX_SPOT_SCHEMA.id;
    const SCHEMA_VERSION: u16 = INDEX_SPOT_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &INDEX_SPOT_SCHEMA
    }
}

impl Validate for StockZhIndexSpotEm {
    fn validate(&self) -> Result<()> {
        validate_page_size(self.page_size)
    }
}

impl RequestMeta for StockZhIndexSpotEm {
    fn endpoint_name(&self) -> &'static str {
        STOCK_ZH_INDEX_SPOT_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!(
            "{}:{}:page_size={}",
            self.endpoint_name(),
            self.category.akshare_symbol(),
            self.page_size
        )
    }
}

impl Endpoint for StockZhIndexSpotEm {
    type Body = SourcePayload;
    type Output = DataSet;

    async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        self.validate()?;
        let rows =
            fetch_clist_rows(transport, self.category.request_spec(), self.page_size).await?;
        IndexSpotRowsParser {
            descriptor: STOCK_ZH_INDEX_SPOT_EM_DESCRIPTOR,
            request_key: self.cache_key(),
            ordering: self.category.ordering(),
        }
        .parse_rows(rows)
    }
}

/// Eastmoney-backed `fund_lof_spot_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FundLofSpotEm {
    /// Eastmoney page size.
    pub page_size: u16,
}

impl FundLofSpotEm {
    /// Create an LOF realtime spot quote request with compatibility defaults.
    pub const fn new() -> Self {
        Self { page_size: 100 }
    }

    /// Set Eastmoney page size.
    pub const fn page_size(mut self, page_size: u16) -> Self {
        self.page_size = page_size;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        FUND_LOF_SPOT_EM_DESCRIPTOR
    }
}

impl Default for FundLofSpotEm {
    fn default() -> Self {
        Self::new()
    }
}

impl StaticSchema for FundLofSpotEm {
    const SCHEMA_ID: &'static str = FUND_LOF_SPOT_SCHEMA.id;
    const SCHEMA_VERSION: u16 = FUND_LOF_SPOT_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &FUND_LOF_SPOT_SCHEMA
    }
}

impl Validate for FundLofSpotEm {
    fn validate(&self) -> Result<()> {
        validate_page_size(self.page_size)
    }
}

impl RequestMeta for FundLofSpotEm {
    fn endpoint_name(&self) -> &'static str {
        FUND_LOF_SPOT_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!("{}:page_size={}", self.endpoint_name(), self.page_size)
    }
}

impl Endpoint for FundLofSpotEm {
    type Body = SourcePayload;
    type Output = DataSet;

    async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        self.validate()?;
        let rows = fetch_clist_rows(
            transport,
            ClistRequestSpec {
                url: FUND_LOF_CLIST_URL,
                fs: FUND_LOF_SPOT_FS,
                fields: FUND_LOF_SPOT_FIELDS,
                fid: "f3",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: WBP2U_QUERY,
            },
            self.page_size,
        )
        .await?;
        FundLofSpotRowsParser {
            descriptor: FUND_LOF_SPOT_EM_DESCRIPTOR,
            request_key: self.cache_key(),
        }
        .parse_rows(rows)
    }
}

/// Eastmoney-backed `fund_etf_spot_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FundEtfSpotEm {
    /// Eastmoney page size.
    pub page_size: u16,
}

impl FundEtfSpotEm {
    /// Create an ETF realtime spot quote request with compatibility defaults.
    pub const fn new() -> Self {
        Self { page_size: 100 }
    }

    /// Set Eastmoney page size.
    pub const fn page_size(mut self, page_size: u16) -> Self {
        self.page_size = page_size;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        FUND_ETF_SPOT_EM_DESCRIPTOR
    }
}

impl Default for FundEtfSpotEm {
    fn default() -> Self {
        Self::new()
    }
}

impl StaticSchema for FundEtfSpotEm {
    const SCHEMA_ID: &'static str = FUND_ETF_SPOT_SCHEMA.id;
    const SCHEMA_VERSION: u16 = FUND_ETF_SPOT_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &FUND_ETF_SPOT_SCHEMA
    }
}

impl Validate for FundEtfSpotEm {
    fn validate(&self) -> Result<()> {
        validate_page_size(self.page_size)
    }
}

impl RequestMeta for FundEtfSpotEm {
    fn endpoint_name(&self) -> &'static str {
        FUND_ETF_SPOT_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!("{}:page_size={}", self.endpoint_name(), self.page_size)
    }
}

impl Endpoint for FundEtfSpotEm {
    type Body = SourcePayload;
    type Output = DataSet;

    async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        self.validate()?;
        let rows = fetch_clist_rows(
            transport,
            ClistRequestSpec {
                url: FUND_ETF_CLIST_URL,
                fs: FUND_ETF_SPOT_FS,
                fields: FUND_ETF_SPOT_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: WBP2U_QUERY,
            },
            self.page_size,
        )
        .await?;
        FundEtfSpotRowsParser {
            descriptor: FUND_ETF_SPOT_EM_DESCRIPTOR,
            request_key: self.cache_key(),
        }
        .parse_rows(rows)
    }
}

/// Eastmoney-backed `stock_new_a_spot_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockNewASpotEm {
    /// Eastmoney page size.
    pub page_size: u16,
}

impl StockNewASpotEm {
    /// Create a new A-share realtime spot quote request with compatibility defaults.
    pub const fn new() -> Self {
        Self { page_size: 100 }
    }

    /// Set Eastmoney page size.
    pub const fn page_size(mut self, page_size: u16) -> Self {
        self.page_size = page_size;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        STOCK_NEW_A_SPOT_EM_DESCRIPTOR
    }
}

impl Default for StockNewASpotEm {
    fn default() -> Self {
        Self::new()
    }
}

impl StaticSchema for StockNewASpotEm {
    const SCHEMA_ID: &'static str = STOCK_NEW_A_SPOT_SCHEMA.id;
    const SCHEMA_VERSION: u16 = STOCK_NEW_A_SPOT_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &STOCK_NEW_A_SPOT_SCHEMA
    }
}

impl Validate for StockNewASpotEm {
    fn validate(&self) -> Result<()> {
        validate_page_size(self.page_size)
    }
}

impl RequestMeta for StockNewASpotEm {
    fn endpoint_name(&self) -> &'static str {
        STOCK_NEW_A_SPOT_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!("{}:page_size={}", self.endpoint_name(), self.page_size)
    }
}

impl Endpoint for StockNewASpotEm {
    type Body = SourcePayload;
    type Output = DataSet;

    async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        self.validate()?;
        let rows = fetch_clist_rows(
            transport,
            ClistRequestSpec {
                url: STOCK_CLIST_URL,
                fs: STOCK_NEW_A_SPOT_FS,
                fields: STOCK_NEW_A_SPOT_FIELDS,
                fid: "f26",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: WBP2U_QUERY,
            },
            self.page_size,
        )
        .await?;
        StockNewASpotRowsParser {
            descriptor: STOCK_NEW_A_SPOT_EM_DESCRIPTOR,
            request_key: self.cache_key(),
        }
        .parse_rows(rows)
    }
}

/// Eastmoney-backed `stock_zh_ab_comparison_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockZhAbComparisonEm {
    /// Eastmoney page size.
    pub page_size: u16,
}

impl StockZhAbComparisonEm {
    /// Create an A/B-share comparison request with compatibility defaults.
    pub const fn new() -> Self {
        Self { page_size: 100 }
    }

    /// Set Eastmoney page size.
    pub const fn page_size(mut self, page_size: u16) -> Self {
        self.page_size = page_size;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        STOCK_ZH_AB_COMPARISON_EM_DESCRIPTOR
    }
}

impl Default for StockZhAbComparisonEm {
    fn default() -> Self {
        Self::new()
    }
}

impl StaticSchema for StockZhAbComparisonEm {
    const SCHEMA_ID: &'static str = STOCK_AB_COMPARISON_SCHEMA.id;
    const SCHEMA_VERSION: u16 = STOCK_AB_COMPARISON_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &STOCK_AB_COMPARISON_SCHEMA
    }
}

impl Validate for StockZhAbComparisonEm {
    fn validate(&self) -> Result<()> {
        validate_page_size(self.page_size)
    }
}

impl RequestMeta for StockZhAbComparisonEm {
    fn endpoint_name(&self) -> &'static str {
        STOCK_ZH_AB_COMPARISON_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!("{}:page_size={}", self.endpoint_name(), self.page_size)
    }
}

impl Endpoint for StockZhAbComparisonEm {
    type Body = SourcePayload;
    type Output = DataSet;

    async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        self.validate()?;
        let rows = fetch_clist_rows(
            transport,
            ClistRequestSpec {
                url: STOCK_AB_COMPARISON_CLIST_URL,
                fs: STOCK_AB_COMPARISON_FS,
                fields: STOCK_AB_COMPARISON_FIELDS,
                fid: "f199",
                fltt: "1",
                ut: None,
                extra_query: &[("dect", "1"), ("wbp2u", "|0|0|0|web")],
            },
            self.page_size,
        )
        .await?;
        StockAbComparisonRowsParser {
            descriptor: STOCK_ZH_AB_COMPARISON_EM_DESCRIPTOR,
            request_key: self.cache_key(),
        }
        .parse_rows(rows)
    }
}

/// Eastmoney-backed `stock_board_industry_name_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockBoardIndustryNameEm {
    /// Eastmoney page size.
    pub page_size: u16,
}

impl StockBoardIndustryNameEm {
    /// Create an industry board summary request with compatibility defaults.
    pub const fn new() -> Self {
        Self { page_size: 100 }
    }

    /// Set Eastmoney page size.
    pub const fn page_size(mut self, page_size: u16) -> Self {
        self.page_size = page_size;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        STOCK_BOARD_INDUSTRY_NAME_EM_DESCRIPTOR
    }
}

impl Default for StockBoardIndustryNameEm {
    fn default() -> Self {
        Self::new()
    }
}

impl StaticSchema for StockBoardIndustryNameEm {
    const SCHEMA_ID: &'static str = BOARD_NAME_SCHEMA.id;
    const SCHEMA_VERSION: u16 = BOARD_NAME_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &BOARD_NAME_SCHEMA
    }
}

impl Validate for StockBoardIndustryNameEm {
    fn validate(&self) -> Result<()> {
        validate_page_size(self.page_size)
    }
}

impl RequestMeta for StockBoardIndustryNameEm {
    fn endpoint_name(&self) -> &'static str {
        STOCK_BOARD_INDUSTRY_NAME_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!("{}:page_size={}", self.endpoint_name(), self.page_size)
    }
}

impl Endpoint for StockBoardIndustryNameEm {
    type Body = SourcePayload;
    type Output = DataSet;

    async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        self.validate()?;
        fetch_board_name_pages(
            transport,
            STOCK_BOARD_INDUSTRY_NAME_EM_DESCRIPTOR,
            self.cache_key(),
            ClistRequestSpec {
                url: BOARD_INDUSTRY_CLIST_URL,
                fs: BOARD_INDUSTRY_FS,
                fields: BOARD_NAME_FIELDS,
                fid: "f3",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            self.page_size,
        )
        .await
    }
}

/// Eastmoney-backed `stock_board_concept_name_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockBoardConceptNameEm {
    /// Eastmoney page size.
    pub page_size: u16,
}

impl StockBoardConceptNameEm {
    /// Create a concept board summary request with compatibility defaults.
    pub const fn new() -> Self {
        Self { page_size: 100 }
    }

    /// Set Eastmoney page size.
    pub const fn page_size(mut self, page_size: u16) -> Self {
        self.page_size = page_size;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        STOCK_BOARD_CONCEPT_NAME_EM_DESCRIPTOR
    }
}

impl Default for StockBoardConceptNameEm {
    fn default() -> Self {
        Self::new()
    }
}

impl StaticSchema for StockBoardConceptNameEm {
    const SCHEMA_ID: &'static str = BOARD_NAME_SCHEMA.id;
    const SCHEMA_VERSION: u16 = BOARD_NAME_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &BOARD_NAME_SCHEMA
    }
}

impl Validate for StockBoardConceptNameEm {
    fn validate(&self) -> Result<()> {
        validate_page_size(self.page_size)
    }
}

impl RequestMeta for StockBoardConceptNameEm {
    fn endpoint_name(&self) -> &'static str {
        STOCK_BOARD_CONCEPT_NAME_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!("{}:page_size={}", self.endpoint_name(), self.page_size)
    }
}

impl Endpoint for StockBoardConceptNameEm {
    type Body = SourcePayload;
    type Output = DataSet;

    async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        self.validate()?;
        fetch_board_name_pages(
            transport,
            STOCK_BOARD_CONCEPT_NAME_EM_DESCRIPTOR,
            self.cache_key(),
            ClistRequestSpec {
                url: BOARD_CONCEPT_CLIST_URL,
                fs: BOARD_CONCEPT_FS,
                fields: BOARD_NAME_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            self.page_size,
        )
        .await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BoardSourceKind {
    Industry,
    Concept,
}

impl BoardSourceKind {
    const fn name_request_spec(self) -> ClistRequestSpec<'static> {
        match self {
            Self::Industry => ClistRequestSpec {
                url: BOARD_INDUSTRY_CLIST_URL,
                fs: BOARD_INDUSTRY_FS,
                fields: BOARD_NAME_FIELDS,
                fid: "f3",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            Self::Concept => ClistRequestSpec {
                url: BOARD_CONCEPT_CLIST_URL,
                fs: BOARD_CONCEPT_FS,
                fields: BOARD_NAME_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
        }
    }

    const fn constituent_fid(self) -> &'static str {
        match self {
            Self::Industry => "f3",
            Self::Concept => "f12",
        }
    }
}

/// Eastmoney-backed `stock_board_industry_cons_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockBoardIndustryConsEm {
    /// Board name or Eastmoney BK code.
    pub symbol: String,
    /// Eastmoney page size.
    pub page_size: u16,
}

impl StockBoardIndustryConsEm {
    /// Create an industry board constituent request with compatibility defaults.
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            page_size: 100,
        }
    }

    /// Set Eastmoney page size.
    pub const fn page_size(mut self, page_size: u16) -> Self {
        self.page_size = page_size;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        STOCK_BOARD_INDUSTRY_CONS_EM_DESCRIPTOR
    }
}

impl StaticSchema for StockBoardIndustryConsEm {
    const SCHEMA_ID: &'static str = BOARD_CONS_SCHEMA.id;
    const SCHEMA_VERSION: u16 = BOARD_CONS_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &BOARD_CONS_SCHEMA
    }
}

impl Validate for StockBoardIndustryConsEm {
    fn validate(&self) -> Result<()> {
        validate_page_size(self.page_size)?;
        validate_symbol(&self.symbol)
    }
}

impl RequestMeta for StockBoardIndustryConsEm {
    fn endpoint_name(&self) -> &'static str {
        STOCK_BOARD_INDUSTRY_CONS_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!(
            "{}:{}:page_size={}",
            self.endpoint_name(),
            self.symbol,
            self.page_size
        )
    }
}

impl Endpoint for StockBoardIndustryConsEm {
    type Body = SourcePayload;
    type Output = DataSet;

    async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        self.validate()?;
        fetch_board_constituents(
            transport,
            BoardSourceKind::Industry,
            STOCK_BOARD_INDUSTRY_CONS_EM_DESCRIPTOR,
            self.cache_key(),
            &self.symbol,
            self.page_size,
        )
        .await
    }
}

/// Eastmoney-backed `stock_board_concept_cons_em` endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StockBoardConceptConsEm {
    /// Board name or Eastmoney BK code.
    pub symbol: String,
    /// Eastmoney page size.
    pub page_size: u16,
}

impl StockBoardConceptConsEm {
    /// Create a concept board constituent request with compatibility defaults.
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            page_size: 100,
        }
    }

    /// Set Eastmoney page size.
    pub const fn page_size(mut self, page_size: u16) -> Self {
        self.page_size = page_size;
        self
    }

    /// Static endpoint descriptor.
    pub const fn descriptor() -> EndpointDescriptor {
        STOCK_BOARD_CONCEPT_CONS_EM_DESCRIPTOR
    }
}

impl StaticSchema for StockBoardConceptConsEm {
    const SCHEMA_ID: &'static str = BOARD_CONS_SCHEMA.id;
    const SCHEMA_VERSION: u16 = BOARD_CONS_SCHEMA.version;

    fn schema() -> &'static SchemaSpec {
        &BOARD_CONS_SCHEMA
    }
}

impl Validate for StockBoardConceptConsEm {
    fn validate(&self) -> Result<()> {
        validate_page_size(self.page_size)?;
        validate_symbol(&self.symbol)
    }
}

impl RequestMeta for StockBoardConceptConsEm {
    fn endpoint_name(&self) -> &'static str {
        STOCK_BOARD_CONCEPT_CONS_EM_DESCRIPTOR.name
    }

    fn cache_key(&self) -> String {
        format!(
            "{}:{}:page_size={}",
            self.endpoint_name(),
            self.symbol,
            self.page_size
        )
    }
}

impl Endpoint for StockBoardConceptConsEm {
    type Body = SourcePayload;
    type Output = DataSet;

    async fn fetch<T>(&self, transport: &T) -> Result<Self::Output>
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync,
    {
        self.validate()?;
        fetch_board_constituents(
            transport,
            BoardSourceKind::Concept,
            STOCK_BOARD_CONCEPT_CONS_EM_DESCRIPTOR,
            self.cache_key(),
            &self.symbol,
            self.page_size,
        )
        .await
    }
}

fn validate_page_size(page_size: u16) -> Result<()> {
    if page_size == 0 {
        Err(Error::new(
            ErrorKind::InvalidRequest,
            "page_size must be greater than zero",
        ))
    } else {
        Ok(())
    }
}

fn validate_symbol(symbol: &str) -> Result<()> {
    if symbol.trim().is_empty() {
        Err(Error::new(
            ErrorKind::InvalidRequest,
            "symbol must not be empty",
        ))
    } else {
        Ok(())
    }
}

async fn fetch_spot_pages<T>(
    transport: &T,
    descriptor: EndpointDescriptor,
    request_key: String,
    request: ClistRequestSpec<'_>,
    page_size: u16,
) -> Result<DataSet>
where
    T: Transport<Body = SourcePayload> + Send + Sync,
{
    let rows = fetch_clist_rows(transport, request, page_size).await?;
    SpotRowsParser {
        descriptor,
        request_key,
    }
    .parse_rows(rows)
}

async fn fetch_board_name_pages<T>(
    transport: &T,
    descriptor: EndpointDescriptor,
    request_key: String,
    request: ClistRequestSpec<'_>,
    page_size: u16,
) -> Result<DataSet>
where
    T: Transport<Body = SourcePayload> + Send + Sync,
{
    let rows = fetch_clist_rows(transport, request, page_size).await?;
    BoardRowsParser {
        descriptor,
        request_key,
    }
    .parse_rows(rows)
}

async fn fetch_board_constituents<T>(
    transport: &T,
    kind: BoardSourceKind,
    descriptor: EndpointDescriptor,
    request_key: String,
    symbol: &str,
    page_size: u16,
) -> Result<DataSet>
where
    T: Transport<Body = SourcePayload> + Send + Sync,
{
    let board_code = resolve_board_code(transport, kind, symbol, page_size).await?;
    let fs = format!("b:{board_code} f:!50");
    let rows = fetch_clist_rows(
        transport,
        ClistRequestSpec {
            url: BOARD_CONS_CLIST_URL,
            fs: &fs,
            fields: BOARD_CONS_FIELDS,
            fid: kind.constituent_fid(),
            fltt: "2",
            ut: Some(EASTMONEY_CLIST_UT),
            extra_query: &[],
        },
        page_size,
    )
    .await?;
    BoardConstituentRowsParser {
        descriptor,
        request_key,
    }
    .parse_rows(rows)
}

async fn resolve_board_code<T>(
    transport: &T,
    kind: BoardSourceKind,
    symbol: &str,
    page_size: u16,
) -> Result<String>
where
    T: Transport<Body = SourcePayload> + Send + Sync,
{
    if is_board_code(symbol) {
        return Ok(symbol.to_owned());
    }

    let rows = fetch_clist_rows(transport, kind.name_request_spec(), page_size).await?;
    rows.into_iter()
        .find(|row| row.name == symbol)
        .map(|row| row.symbol)
        .ok_or_else(|| {
            Error::new(
                ErrorKind::InvalidRequest,
                format!("unknown Eastmoney board name: {symbol}"),
            )
        })
}

fn is_board_code(symbol: &str) -> bool {
    let bytes = symbol.as_bytes();
    bytes.len() == 6
        && bytes[0] == b'B'
        && bytes[1] == b'K'
        && bytes[2..].iter().all(u8::is_ascii_digit)
}

async fn fetch_clist_rows<T>(
    transport: &T,
    request: ClistRequestSpec<'_>,
    page_size: u16,
) -> Result<Vec<SpotRow>>
where
    T: Transport<Body = SourcePayload> + Send + Sync,
{
    let mut rows = Vec::new();
    let mut page = 1;

    loop {
        let (_, payload) = transport
            .send(clist_request(request, page, page_size)?)
            .await?;
        let parsed = SpotPageParser.parse(&payload)?;
        let page_rows = parsed.rows.len();
        if rows.capacity() == 0 {
            rows.reserve_exact(parsed.total);
        }
        rows.extend(parsed.rows);

        if page_rows == 0 || rows.len() >= parsed.total {
            break;
        }
        page += 1;
    }

    Ok(rows)
}

struct SpotRowsParser {
    descriptor: EndpointDescriptor,
    request_key: String,
}

impl SpotRowsParser {
    fn parse_rows(&self, mut rows: Vec<SpotRow>) -> Result<DataSet> {
        apply_spot_ordering(&mut rows, SpotOrdering::PctChangeDesc);
        let row_count = rows.len();

        let mut rank = Int64Builder::with_capacity(row_count);
        let mut symbol = StringBuilder::with_capacity(row_count, symbol_value_capacity(&rows));
        let mut name = StringBuilder::with_capacity(row_count, name_value_capacity(&rows));
        let mut latest_price = Float64Builder::with_capacity(row_count);
        let mut pct_change = Float64Builder::with_capacity(row_count);
        let mut change = Float64Builder::with_capacity(row_count);
        let mut volume = Int64Builder::with_capacity(row_count);
        let mut amount = Float64Builder::with_capacity(row_count);
        let mut amplitude = Float64Builder::with_capacity(row_count);
        let mut high = Float64Builder::with_capacity(row_count);
        let mut low = Float64Builder::with_capacity(row_count);
        let mut open = Float64Builder::with_capacity(row_count);
        let mut previous_close = Float64Builder::with_capacity(row_count);
        let mut volume_ratio = Float64Builder::with_capacity(row_count);
        let mut turnover = Float64Builder::with_capacity(row_count);
        let mut pe_ttm = Float64Builder::with_capacity(row_count);
        let mut pb = Float64Builder::with_capacity(row_count);
        let mut total_market_cap = Float64Builder::with_capacity(row_count);
        let mut free_float_market_cap = Float64Builder::with_capacity(row_count);
        let mut speed = Float64Builder::with_capacity(row_count);
        let mut pct_change_5m = Float64Builder::with_capacity(row_count);
        let mut pct_change_60d = Float64Builder::with_capacity(row_count);
        let mut ytd_pct_change = Float64Builder::with_capacity(row_count);

        for (index, row) in rows.iter().enumerate() {
            rank.append_value((index + 1) as i64);
            symbol.append_value(&row.symbol);
            name.append_value(&row.name);
            append_optional_f64(&mut latest_price, row.latest_price);
            append_optional_f64(&mut pct_change, row.pct_change);
            append_optional_f64(&mut change, row.change);
            append_optional_i64(&mut volume, row.volume);
            append_optional_f64(&mut amount, row.amount);
            append_optional_f64(&mut amplitude, row.amplitude);
            append_optional_f64(&mut high, row.high);
            append_optional_f64(&mut low, row.low);
            append_optional_f64(&mut open, row.open);
            append_optional_f64(&mut previous_close, row.previous_close);
            append_optional_f64(&mut volume_ratio, row.volume_ratio);
            append_optional_f64(&mut turnover, row.turnover);
            append_optional_f64(&mut pe_ttm, row.pe_ttm);
            append_optional_f64(&mut pb, row.pb);
            append_optional_f64(&mut total_market_cap, row.total_market_cap);
            append_optional_f64(&mut free_float_market_cap, row.free_float_market_cap);
            append_optional_f64(&mut speed, row.speed);
            append_optional_f64(&mut pct_change_5m, row.pct_change_5m);
            append_optional_f64(&mut pct_change_60d, row.pct_change_60d);
            append_optional_f64(&mut ytd_pct_change, row.ytd_pct_change);
        }

        let schema = stock_spot_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(rank.finish()) as ArrayRef,
                Arc::new(symbol.finish()),
                Arc::new(name.finish()),
                Arc::new(latest_price.finish()),
                Arc::new(pct_change.finish()),
                Arc::new(change.finish()),
                Arc::new(volume.finish()),
                Arc::new(amount.finish()),
                Arc::new(amplitude.finish()),
                Arc::new(high.finish()),
                Arc::new(low.finish()),
                Arc::new(open.finish()),
                Arc::new(previous_close.finish()),
                Arc::new(volume_ratio.finish()),
                Arc::new(turnover.finish()),
                Arc::new(pe_ttm.finish()),
                Arc::new(pb.finish()),
                Arc::new(total_market_cap.finish()),
                Arc::new(free_float_market_cap.finish()),
                Arc::new(speed.finish()),
                Arc::new(pct_change_5m.finish()),
                Arc::new(pct_change_60d.finish()),
                Arc::new(ytd_pct_change.finish()),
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

struct StockNewASpotRowsParser {
    descriptor: EndpointDescriptor,
    request_key: String,
}

struct StockSpecialASpotRowsParser {
    descriptor: EndpointDescriptor,
    request_key: String,
}

impl StockSpecialASpotRowsParser {
    fn parse_rows(&self, mut rows: Vec<SpotRow>) -> Result<DataSet> {
        apply_spot_ordering(&mut rows, SpotOrdering::PctChangeDesc);
        let row_count = rows.len();

        let mut rank = Int64Builder::with_capacity(row_count);
        let mut symbol = StringBuilder::with_capacity(row_count, symbol_value_capacity(&rows));
        let mut name = StringBuilder::with_capacity(row_count, name_value_capacity(&rows));
        let mut latest_price = Float64Builder::with_capacity(row_count);
        let mut pct_change = Float64Builder::with_capacity(row_count);
        let mut change = Float64Builder::with_capacity(row_count);
        let mut volume = Int64Builder::with_capacity(row_count);
        let mut amount = Float64Builder::with_capacity(row_count);
        let mut amplitude = Float64Builder::with_capacity(row_count);
        let mut high = Float64Builder::with_capacity(row_count);
        let mut low = Float64Builder::with_capacity(row_count);
        let mut open = Float64Builder::with_capacity(row_count);
        let mut previous_close = Float64Builder::with_capacity(row_count);
        let mut volume_ratio = Float64Builder::with_capacity(row_count);
        let mut turnover = Float64Builder::with_capacity(row_count);
        let mut pe_ttm = Float64Builder::with_capacity(row_count);
        let mut pb = Float64Builder::with_capacity(row_count);

        for (index, row) in rows.iter().enumerate() {
            rank.append_value((index + 1) as i64);
            symbol.append_value(&row.symbol);
            name.append_value(&row.name);
            append_optional_f64(&mut latest_price, row.latest_price);
            append_optional_f64(&mut pct_change, row.pct_change);
            append_optional_f64(&mut change, row.change);
            append_optional_i64(&mut volume, row.volume);
            append_optional_f64(&mut amount, row.amount);
            append_optional_f64(&mut amplitude, row.amplitude);
            append_optional_f64(&mut high, row.high);
            append_optional_f64(&mut low, row.low);
            append_optional_f64(&mut open, row.open);
            append_optional_f64(&mut previous_close, row.previous_close);
            append_optional_f64(&mut volume_ratio, row.volume_ratio);
            append_optional_f64(&mut turnover, row.turnover);
            append_optional_f64(&mut pe_ttm, row.pe_ttm);
            append_optional_f64(&mut pb, row.pb);
        }

        let schema = stock_special_a_spot_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(rank.finish()) as ArrayRef,
                Arc::new(symbol.finish()),
                Arc::new(name.finish()),
                Arc::new(latest_price.finish()),
                Arc::new(pct_change.finish()),
                Arc::new(change.finish()),
                Arc::new(volume.finish()),
                Arc::new(amount.finish()),
                Arc::new(amplitude.finish()),
                Arc::new(high.finish()),
                Arc::new(low.finish()),
                Arc::new(open.finish()),
                Arc::new(previous_close.finish()),
                Arc::new(volume_ratio.finish()),
                Arc::new(turnover.finish()),
                Arc::new(pe_ttm.finish()),
                Arc::new(pb.finish()),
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

impl StockNewASpotRowsParser {
    fn parse_rows(&self, mut rows: Vec<SpotRow>) -> Result<DataSet> {
        apply_spot_ordering(&mut rows, SpotOrdering::PctChangeDesc);
        let row_count = rows.len();

        let mut rank = Int64Builder::with_capacity(row_count);
        let mut symbol = StringBuilder::with_capacity(row_count, symbol_value_capacity(&rows));
        let mut name = StringBuilder::with_capacity(row_count, name_value_capacity(&rows));
        let mut latest_price = Float64Builder::with_capacity(row_count);
        let mut pct_change = Float64Builder::with_capacity(row_count);
        let mut change = Float64Builder::with_capacity(row_count);
        let mut volume = Int64Builder::with_capacity(row_count);
        let mut amount = Float64Builder::with_capacity(row_count);
        let mut amplitude = Float64Builder::with_capacity(row_count);
        let mut high = Float64Builder::with_capacity(row_count);
        let mut low = Float64Builder::with_capacity(row_count);
        let mut open = Float64Builder::with_capacity(row_count);
        let mut previous_close = Float64Builder::with_capacity(row_count);
        let mut volume_ratio = Float64Builder::with_capacity(row_count);
        let mut turnover = Float64Builder::with_capacity(row_count);
        let mut pe_ttm = Float64Builder::with_capacity(row_count);
        let mut pb = Float64Builder::with_capacity(row_count);
        let mut listing_date = Date32Builder::with_capacity(row_count);
        let mut total_market_cap = Float64Builder::with_capacity(row_count);
        let mut free_float_market_cap = Float64Builder::with_capacity(row_count);
        let mut speed = Float64Builder::with_capacity(row_count);
        let mut pct_change_5m = Float64Builder::with_capacity(row_count);
        let mut pct_change_60d = Float64Builder::with_capacity(row_count);
        let mut ytd_pct_change = Float64Builder::with_capacity(row_count);

        for (index, row) in rows.iter().enumerate() {
            rank.append_value((index + 1) as i64);
            symbol.append_value(&row.symbol);
            name.append_value(&row.name);
            append_optional_f64(&mut latest_price, row.latest_price);
            append_optional_f64(&mut pct_change, row.pct_change);
            append_optional_f64(&mut change, row.change);
            append_optional_i64(&mut volume, row.volume);
            append_optional_f64(&mut amount, row.amount);
            append_optional_f64(&mut amplitude, row.amplitude);
            append_optional_f64(&mut high, row.high);
            append_optional_f64(&mut low, row.low);
            append_optional_f64(&mut open, row.open);
            append_optional_f64(&mut previous_close, row.previous_close);
            append_optional_f64(&mut volume_ratio, row.volume_ratio);
            append_optional_f64(&mut turnover, row.turnover);
            append_optional_f64(&mut pe_ttm, row.pe_ttm);
            append_optional_f64(&mut pb, row.pb);
            append_optional_date32(&mut listing_date, row.listing_date);
            append_optional_f64(&mut total_market_cap, row.total_market_cap);
            append_optional_f64(&mut free_float_market_cap, row.free_float_market_cap);
            append_optional_f64(&mut speed, row.speed);
            append_optional_f64(&mut pct_change_5m, row.pct_change_5m);
            append_optional_f64(&mut pct_change_60d, row.pct_change_60d);
            append_optional_f64(&mut ytd_pct_change, row.ytd_pct_change);
        }

        let schema = stock_new_a_spot_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(rank.finish()) as ArrayRef,
                Arc::new(symbol.finish()),
                Arc::new(name.finish()),
                Arc::new(latest_price.finish()),
                Arc::new(pct_change.finish()),
                Arc::new(change.finish()),
                Arc::new(volume.finish()),
                Arc::new(amount.finish()),
                Arc::new(amplitude.finish()),
                Arc::new(high.finish()),
                Arc::new(low.finish()),
                Arc::new(open.finish()),
                Arc::new(previous_close.finish()),
                Arc::new(volume_ratio.finish()),
                Arc::new(turnover.finish()),
                Arc::new(pe_ttm.finish()),
                Arc::new(pb.finish()),
                Arc::new(listing_date.finish()),
                Arc::new(total_market_cap.finish()),
                Arc::new(free_float_market_cap.finish()),
                Arc::new(speed.finish()),
                Arc::new(pct_change_5m.finish()),
                Arc::new(pct_change_60d.finish()),
                Arc::new(ytd_pct_change.finish()),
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

struct StockAbComparisonRowsParser {
    descriptor: EndpointDescriptor,
    request_key: String,
}

impl StockAbComparisonRowsParser {
    fn parse_rows(&self, mut rows: Vec<SpotRow>) -> Result<DataSet> {
        apply_spot_ordering(&mut rows, SpotOrdering::PctChangeDesc);
        let row_count = rows.len();

        let mut rank = Int64Builder::with_capacity(row_count);
        let mut b_symbol = StringBuilder::with_capacity(row_count, b_symbol_value_capacity(&rows));
        let mut b_name = StringBuilder::with_capacity(row_count, b_name_value_capacity(&rows));
        let mut b_latest_price = Float64Builder::with_capacity(row_count);
        let mut b_pct_change = Float64Builder::with_capacity(row_count);
        let mut a_symbol = StringBuilder::with_capacity(row_count, symbol_value_capacity(&rows));
        let mut a_name = StringBuilder::with_capacity(row_count, name_value_capacity(&rows));
        let mut a_latest_price = Float64Builder::with_capacity(row_count);
        let mut a_pct_change = Float64Builder::with_capacity(row_count);
        let mut price_ratio = Float64Builder::with_capacity(row_count);

        for (index, row) in rows.iter().enumerate() {
            rank.append_value((index + 1) as i64);
            b_symbol.append_value(required_row_text(row.b_symbol.as_deref(), "b_symbol")?);
            b_name.append_value(required_row_text(row.b_name.as_deref(), "b_name")?);
            append_optional_scaled_f64(&mut b_latest_price, row.latest_price, 100.0);
            append_optional_scaled_f64(&mut b_pct_change, row.pct_change, 100.0);
            a_symbol.append_value(&row.symbol);
            a_name.append_value(&row.name);
            append_optional_scaled_f64(&mut a_latest_price, row.a_latest_price, 100.0);
            append_optional_scaled_f64(&mut a_pct_change, row.a_pct_change, 100.0);
            append_optional_scaled_f64(&mut price_ratio, row.price_ratio, 100.0);
        }

        let schema = stock_ab_comparison_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(rank.finish()) as ArrayRef,
                Arc::new(b_symbol.finish()),
                Arc::new(b_name.finish()),
                Arc::new(b_latest_price.finish()),
                Arc::new(b_pct_change.finish()),
                Arc::new(a_symbol.finish()),
                Arc::new(a_name.finish()),
                Arc::new(a_latest_price.finish()),
                Arc::new(a_pct_change.finish()),
                Arc::new(price_ratio.finish()),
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

struct IndexSpotRowsParser {
    descriptor: EndpointDescriptor,
    request_key: String,
    ordering: SpotOrdering,
}

impl IndexSpotRowsParser {
    fn parse_rows(&self, mut rows: Vec<SpotRow>) -> Result<DataSet> {
        apply_spot_ordering(&mut rows, self.ordering);
        let row_count = rows.len();

        let mut rank = Int64Builder::with_capacity(row_count);
        let mut symbol = StringBuilder::with_capacity(row_count, symbol_value_capacity(&rows));
        let mut name = StringBuilder::with_capacity(row_count, name_value_capacity(&rows));
        let mut latest_price = Float64Builder::with_capacity(row_count);
        let mut pct_change = Float64Builder::with_capacity(row_count);
        let mut change = Float64Builder::with_capacity(row_count);
        let mut volume = Int64Builder::with_capacity(row_count);
        let mut amount = Float64Builder::with_capacity(row_count);
        let mut amplitude = Float64Builder::with_capacity(row_count);
        let mut high = Float64Builder::with_capacity(row_count);
        let mut low = Float64Builder::with_capacity(row_count);
        let mut open = Float64Builder::with_capacity(row_count);
        let mut previous_close = Float64Builder::with_capacity(row_count);
        let mut volume_ratio = Float64Builder::with_capacity(row_count);

        for (index, row) in rows.iter().enumerate() {
            rank.append_value((index + 1) as i64);
            symbol.append_value(&row.symbol);
            name.append_value(&row.name);
            append_optional_f64(&mut latest_price, row.latest_price);
            append_optional_f64(&mut pct_change, row.pct_change);
            append_optional_f64(&mut change, row.change);
            append_optional_i64(&mut volume, row.volume);
            append_optional_f64(&mut amount, row.amount);
            append_optional_f64(&mut amplitude, row.amplitude);
            append_optional_f64(&mut high, row.high);
            append_optional_f64(&mut low, row.low);
            append_optional_f64(&mut open, row.open);
            append_optional_f64(&mut previous_close, row.previous_close);
            append_optional_f64(&mut volume_ratio, row.volume_ratio);
        }

        let schema = index_spot_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(rank.finish()) as ArrayRef,
                Arc::new(symbol.finish()),
                Arc::new(name.finish()),
                Arc::new(latest_price.finish()),
                Arc::new(pct_change.finish()),
                Arc::new(change.finish()),
                Arc::new(volume.finish()),
                Arc::new(amount.finish()),
                Arc::new(amplitude.finish()),
                Arc::new(high.finish()),
                Arc::new(low.finish()),
                Arc::new(open.finish()),
                Arc::new(previous_close.finish()),
                Arc::new(volume_ratio.finish()),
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

struct FundLofSpotRowsParser {
    descriptor: EndpointDescriptor,
    request_key: String,
}

impl FundLofSpotRowsParser {
    fn parse_rows(&self, mut rows: Vec<SpotRow>) -> Result<DataSet> {
        apply_spot_ordering(&mut rows, SpotOrdering::PctChangeDesc);
        let row_count = rows.len();

        let mut symbol = StringBuilder::with_capacity(row_count, symbol_value_capacity(&rows));
        let mut name = StringBuilder::with_capacity(row_count, name_value_capacity(&rows));
        let mut latest_price = Float64Builder::with_capacity(row_count);
        let mut change = Float64Builder::with_capacity(row_count);
        let mut pct_change = Float64Builder::with_capacity(row_count);
        let mut volume = Int64Builder::with_capacity(row_count);
        let mut amount = Float64Builder::with_capacity(row_count);
        let mut open = Float64Builder::with_capacity(row_count);
        let mut high = Float64Builder::with_capacity(row_count);
        let mut low = Float64Builder::with_capacity(row_count);
        let mut previous_close = Float64Builder::with_capacity(row_count);
        let mut turnover = Float64Builder::with_capacity(row_count);
        let mut free_float_market_cap = Float64Builder::with_capacity(row_count);
        let mut total_market_cap = Float64Builder::with_capacity(row_count);

        for row in &rows {
            symbol.append_value(&row.symbol);
            name.append_value(&row.name);
            append_optional_f64(&mut latest_price, row.latest_price);
            append_optional_f64(&mut change, row.change);
            append_optional_f64(&mut pct_change, row.pct_change);
            append_optional_i64(&mut volume, row.volume);
            append_optional_f64(&mut amount, row.amount);
            append_optional_f64(&mut open, row.open);
            append_optional_f64(&mut high, row.high);
            append_optional_f64(&mut low, row.low);
            append_optional_f64(&mut previous_close, row.previous_close);
            append_optional_f64(&mut turnover, row.turnover);
            append_optional_f64(&mut free_float_market_cap, row.free_float_market_cap);
            append_optional_f64(&mut total_market_cap, row.total_market_cap);
        }

        let schema = fund_lof_spot_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(symbol.finish()) as ArrayRef,
                Arc::new(name.finish()),
                Arc::new(latest_price.finish()),
                Arc::new(change.finish()),
                Arc::new(pct_change.finish()),
                Arc::new(volume.finish()),
                Arc::new(amount.finish()),
                Arc::new(open.finish()),
                Arc::new(high.finish()),
                Arc::new(low.finish()),
                Arc::new(previous_close.finish()),
                Arc::new(turnover.finish()),
                Arc::new(free_float_market_cap.finish()),
                Arc::new(total_market_cap.finish()),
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

struct FundEtfSpotRowsParser {
    descriptor: EndpointDescriptor,
    request_key: String,
}

impl FundEtfSpotRowsParser {
    fn parse_rows(&self, mut rows: Vec<SpotRow>) -> Result<DataSet> {
        apply_spot_ordering(&mut rows, SpotOrdering::PctChangeDesc);
        let row_count = rows.len();

        let mut symbol = StringBuilder::with_capacity(row_count, symbol_value_capacity(&rows));
        let mut name = StringBuilder::with_capacity(row_count, name_value_capacity(&rows));
        let mut latest_price = Float64Builder::with_capacity(row_count);
        let mut iopv = Float64Builder::with_capacity(row_count);
        let mut discount_rate = Float64Builder::with_capacity(row_count);
        let mut change = Float64Builder::with_capacity(row_count);
        let mut pct_change = Float64Builder::with_capacity(row_count);
        let mut volume = Int64Builder::with_capacity(row_count);
        let mut amount = Float64Builder::with_capacity(row_count);
        let mut open = Float64Builder::with_capacity(row_count);
        let mut high = Float64Builder::with_capacity(row_count);
        let mut low = Float64Builder::with_capacity(row_count);
        let mut previous_close = Float64Builder::with_capacity(row_count);
        let mut amplitude = Float64Builder::with_capacity(row_count);
        let mut turnover = Float64Builder::with_capacity(row_count);
        let mut volume_ratio = Float64Builder::with_capacity(row_count);
        let mut order_ratio = Float64Builder::with_capacity(row_count);
        let mut outer_volume = Float64Builder::with_capacity(row_count);
        let mut inner_volume = Float64Builder::with_capacity(row_count);
        let mut main_net_inflow = Float64Builder::with_capacity(row_count);
        let mut main_net_inflow_ratio = Float64Builder::with_capacity(row_count);
        let mut super_large_net_inflow = Float64Builder::with_capacity(row_count);
        let mut super_large_net_inflow_ratio = Float64Builder::with_capacity(row_count);
        let mut large_net_inflow = Float64Builder::with_capacity(row_count);
        let mut large_net_inflow_ratio = Float64Builder::with_capacity(row_count);
        let mut medium_net_inflow = Float64Builder::with_capacity(row_count);
        let mut medium_net_inflow_ratio = Float64Builder::with_capacity(row_count);
        let mut small_net_inflow = Float64Builder::with_capacity(row_count);
        let mut small_net_inflow_ratio = Float64Builder::with_capacity(row_count);
        let mut current_volume = Float64Builder::with_capacity(row_count);
        let mut bid_one = Float64Builder::with_capacity(row_count);
        let mut ask_one = Float64Builder::with_capacity(row_count);
        let mut latest_shares = Float64Builder::with_capacity(row_count);
        let mut free_float_market_cap = Float64Builder::with_capacity(row_count);
        let mut total_market_cap = Float64Builder::with_capacity(row_count);
        let mut data_date = Date32Builder::with_capacity(row_count);
        let mut update_time = TimestampMillisecondBuilder::with_capacity(row_count);

        for row in &rows {
            symbol.append_value(&row.symbol);
            name.append_value(&row.name);
            append_optional_f64(&mut latest_price, row.latest_price);
            append_optional_f64(&mut iopv, row.iopv);
            append_optional_f64(&mut discount_rate, row.discount_rate);
            append_optional_f64(&mut change, row.change);
            append_optional_f64(&mut pct_change, row.pct_change);
            append_optional_i64(&mut volume, row.volume);
            append_optional_f64(&mut amount, row.amount);
            append_optional_f64(&mut open, row.open);
            append_optional_f64(&mut high, row.high);
            append_optional_f64(&mut low, row.low);
            append_optional_f64(&mut previous_close, row.previous_close);
            append_optional_f64(&mut amplitude, row.amplitude);
            append_optional_f64(&mut turnover, row.turnover);
            append_optional_f64(&mut volume_ratio, row.volume_ratio);
            append_optional_f64(&mut order_ratio, row.order_ratio);
            append_optional_f64(&mut outer_volume, row.outer_volume);
            append_optional_f64(&mut inner_volume, row.inner_volume);
            append_optional_f64(&mut main_net_inflow, row.main_net_inflow);
            append_optional_f64(&mut main_net_inflow_ratio, row.main_net_inflow_ratio);
            append_optional_f64(&mut super_large_net_inflow, row.super_large_net_inflow);
            append_optional_f64(
                &mut super_large_net_inflow_ratio,
                row.super_large_net_inflow_ratio,
            );
            append_optional_f64(&mut large_net_inflow, row.large_net_inflow);
            append_optional_f64(&mut large_net_inflow_ratio, row.large_net_inflow_ratio);
            append_optional_f64(&mut medium_net_inflow, row.medium_net_inflow);
            append_optional_f64(&mut medium_net_inflow_ratio, row.medium_net_inflow_ratio);
            append_optional_f64(&mut small_net_inflow, row.small_net_inflow);
            append_optional_f64(&mut small_net_inflow_ratio, row.small_net_inflow_ratio);
            append_optional_f64(&mut current_volume, row.current_volume);
            append_optional_f64(&mut bid_one, row.bid_one);
            append_optional_f64(&mut ask_one, row.ask_one);
            append_optional_f64(&mut latest_shares, row.latest_shares);
            append_optional_f64(&mut free_float_market_cap, row.free_float_market_cap);
            append_optional_f64(&mut total_market_cap, row.total_market_cap);
            append_optional_date32(&mut data_date, row.data_date);
            append_optional_timestamp_millis(&mut update_time, row.update_time);
        }

        let schema = fund_etf_spot_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(symbol.finish()) as ArrayRef,
                Arc::new(name.finish()),
                Arc::new(latest_price.finish()),
                Arc::new(iopv.finish()),
                Arc::new(discount_rate.finish()),
                Arc::new(change.finish()),
                Arc::new(pct_change.finish()),
                Arc::new(volume.finish()),
                Arc::new(amount.finish()),
                Arc::new(open.finish()),
                Arc::new(high.finish()),
                Arc::new(low.finish()),
                Arc::new(previous_close.finish()),
                Arc::new(amplitude.finish()),
                Arc::new(turnover.finish()),
                Arc::new(volume_ratio.finish()),
                Arc::new(order_ratio.finish()),
                Arc::new(outer_volume.finish()),
                Arc::new(inner_volume.finish()),
                Arc::new(main_net_inflow.finish()),
                Arc::new(main_net_inflow_ratio.finish()),
                Arc::new(super_large_net_inflow.finish()),
                Arc::new(super_large_net_inflow_ratio.finish()),
                Arc::new(large_net_inflow.finish()),
                Arc::new(large_net_inflow_ratio.finish()),
                Arc::new(medium_net_inflow.finish()),
                Arc::new(medium_net_inflow_ratio.finish()),
                Arc::new(small_net_inflow.finish()),
                Arc::new(small_net_inflow_ratio.finish()),
                Arc::new(current_volume.finish()),
                Arc::new(bid_one.finish()),
                Arc::new(ask_one.finish()),
                Arc::new(latest_shares.finish()),
                Arc::new(free_float_market_cap.finish()),
                Arc::new(total_market_cap.finish()),
                Arc::new(data_date.finish()),
                Arc::new(update_time.finish()),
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

struct BoardConstituentRowsParser {
    descriptor: EndpointDescriptor,
    request_key: String,
}

impl BoardConstituentRowsParser {
    fn parse_rows(&self, rows: Vec<SpotRow>) -> Result<DataSet> {
        let row_count = rows.len();

        let mut rank = Int64Builder::with_capacity(row_count);
        let mut symbol = StringBuilder::with_capacity(row_count, symbol_value_capacity(&rows));
        let mut name = StringBuilder::with_capacity(row_count, name_value_capacity(&rows));
        let mut latest_price = Float64Builder::with_capacity(row_count);
        let mut pct_change = Float64Builder::with_capacity(row_count);
        let mut change = Float64Builder::with_capacity(row_count);
        let mut volume = Int64Builder::with_capacity(row_count);
        let mut amount = Float64Builder::with_capacity(row_count);
        let mut amplitude = Float64Builder::with_capacity(row_count);
        let mut high = Float64Builder::with_capacity(row_count);
        let mut low = Float64Builder::with_capacity(row_count);
        let mut open = Float64Builder::with_capacity(row_count);
        let mut previous_close = Float64Builder::with_capacity(row_count);
        let mut turnover = Float64Builder::with_capacity(row_count);
        let mut pe_ttm = Float64Builder::with_capacity(row_count);
        let mut pb = Float64Builder::with_capacity(row_count);

        for (index, row) in rows.iter().enumerate() {
            rank.append_value((index + 1) as i64);
            symbol.append_value(&row.symbol);
            name.append_value(&row.name);
            append_optional_f64(&mut latest_price, row.latest_price);
            append_optional_f64(&mut pct_change, row.pct_change);
            append_optional_f64(&mut change, row.change);
            append_optional_i64(&mut volume, row.volume);
            append_optional_f64(&mut amount, row.amount);
            append_optional_f64(&mut amplitude, row.amplitude);
            append_optional_f64(&mut high, row.high);
            append_optional_f64(&mut low, row.low);
            append_optional_f64(&mut open, row.open);
            append_optional_f64(&mut previous_close, row.previous_close);
            append_optional_f64(&mut turnover, row.turnover);
            append_optional_f64(&mut pe_ttm, row.pe_ttm);
            append_optional_f64(&mut pb, row.pb);
        }

        let schema = board_cons_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(rank.finish()) as ArrayRef,
                Arc::new(symbol.finish()),
                Arc::new(name.finish()),
                Arc::new(latest_price.finish()),
                Arc::new(pct_change.finish()),
                Arc::new(change.finish()),
                Arc::new(volume.finish()),
                Arc::new(amount.finish()),
                Arc::new(amplitude.finish()),
                Arc::new(high.finish()),
                Arc::new(low.finish()),
                Arc::new(open.finish()),
                Arc::new(previous_close.finish()),
                Arc::new(turnover.finish()),
                Arc::new(pe_ttm.finish()),
                Arc::new(pb.finish()),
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

struct BoardRowsParser {
    descriptor: EndpointDescriptor,
    request_key: String,
}

impl BoardRowsParser {
    fn parse_rows(&self, mut rows: Vec<SpotRow>) -> Result<DataSet> {
        apply_spot_ordering(&mut rows, SpotOrdering::PctChangeDesc);
        let row_count = rows.len();

        let mut rank = Int64Builder::with_capacity(row_count);
        let mut board_name = StringBuilder::with_capacity(row_count, name_value_capacity(&rows));
        let mut board_code = StringBuilder::with_capacity(row_count, symbol_value_capacity(&rows));
        let mut latest_price = Float64Builder::with_capacity(row_count);
        let mut change = Float64Builder::with_capacity(row_count);
        let mut pct_change = Float64Builder::with_capacity(row_count);
        let mut total_market_cap = Float64Builder::with_capacity(row_count);
        let mut turnover = Float64Builder::with_capacity(row_count);
        let mut rising_count = Int64Builder::with_capacity(row_count);
        let mut falling_count = Int64Builder::with_capacity(row_count);
        let mut leading_stock =
            StringBuilder::with_capacity(row_count, leading_stock_value_capacity(&rows));
        let mut leading_stock_pct_change = Float64Builder::with_capacity(row_count);

        for (index, row) in rows.iter().enumerate() {
            rank.append_value((index + 1) as i64);
            board_name.append_value(&row.name);
            board_code.append_value(&row.symbol);
            append_optional_f64(&mut latest_price, row.latest_price);
            append_optional_f64(&mut change, row.change);
            append_optional_f64(&mut pct_change, row.pct_change);
            append_optional_f64(&mut total_market_cap, row.total_market_cap);
            append_optional_f64(&mut turnover, row.turnover);
            append_optional_i64(&mut rising_count, row.rising_count);
            append_optional_i64(&mut falling_count, row.falling_count);
            append_optional_string(&mut leading_stock, row.leading_stock.as_deref());
            append_optional_f64(&mut leading_stock_pct_change, row.leading_stock_pct_change);
        }

        let schema = board_name_arrow_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(rank.finish()) as ArrayRef,
                Arc::new(board_name.finish()),
                Arc::new(board_code.finish()),
                Arc::new(latest_price.finish()),
                Arc::new(change.finish()),
                Arc::new(pct_change.finish()),
                Arc::new(total_market_cap.finish()),
                Arc::new(turnover.finish()),
                Arc::new(rising_count.finish()),
                Arc::new(falling_count.finish()),
                Arc::new(leading_stock.finish()),
                Arc::new(leading_stock_pct_change.finish()),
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

struct SpotPageParser;

impl WireParser for SpotPageParser {
    type Output = SpotPage;

    fn parse(&self, payload: &SourcePayload) -> Result<Self::Output> {
        let root: ClistRoot<'_> = serde_json::from_slice(&payload.body)
            .map_err(|err| Error::new(ErrorKind::Parse, err.to_string()))?;
        let Some(data) = root.data else {
            return Ok(SpotPage {
                total: 0,
                rows: Vec::new(),
            });
        };

        let mut rows = Vec::with_capacity(data.diff.len());
        for row in data.diff {
            rows.push(SpotRow::try_from(row)?);
        }

        Ok(SpotPage {
            total: data.total,
            rows,
        })
    }
}

#[derive(Debug)]
struct SpotPage {
    total: usize,
    rows: Vec<SpotRow>,
}

#[derive(Debug, Deserialize)]
struct ClistRoot<'a> {
    #[serde(borrow)]
    data: Option<ClistData<'a>>,
}

#[derive(Debug, Deserialize)]
struct ClistData<'a> {
    #[serde(default)]
    total: usize,
    #[serde(default, borrow)]
    diff: Vec<SpotWireRow<'a>>,
}

#[derive(Debug, Deserialize)]
struct SpotWireRow<'a> {
    #[serde(default, borrow)]
    f2: Cell<'a>,
    #[serde(default, borrow)]
    f3: Cell<'a>,
    #[serde(default, borrow)]
    f4: Cell<'a>,
    #[serde(default, borrow)]
    f5: Cell<'a>,
    #[serde(default, borrow)]
    f6: Cell<'a>,
    #[serde(default, borrow)]
    f7: Cell<'a>,
    #[serde(default, borrow)]
    f8: Cell<'a>,
    #[serde(default, borrow)]
    f9: Cell<'a>,
    #[serde(default, borrow)]
    f10: Cell<'a>,
    #[serde(default, borrow)]
    f11: Cell<'a>,
    #[serde(default, borrow)]
    f12: Cell<'a>,
    #[serde(default, borrow)]
    f14: Cell<'a>,
    #[serde(default, borrow)]
    f15: Cell<'a>,
    #[serde(default, borrow)]
    f16: Cell<'a>,
    #[serde(default, borrow)]
    f17: Cell<'a>,
    #[serde(default, borrow)]
    f18: Cell<'a>,
    #[serde(default, borrow)]
    f20: Cell<'a>,
    #[serde(default, borrow)]
    f21: Cell<'a>,
    #[serde(default, borrow)]
    f22: Cell<'a>,
    #[serde(default, borrow)]
    f23: Cell<'a>,
    #[serde(default, borrow)]
    f24: Cell<'a>,
    #[serde(default, borrow)]
    f25: Cell<'a>,
    #[serde(default, borrow)]
    f26: Cell<'a>,
    #[serde(default, borrow)]
    f30: Cell<'a>,
    #[serde(default, borrow)]
    f31: Cell<'a>,
    #[serde(default, borrow)]
    f32: Cell<'a>,
    #[serde(default, borrow)]
    f33: Cell<'a>,
    #[serde(default, borrow)]
    f34: Cell<'a>,
    #[serde(default, borrow)]
    f35: Cell<'a>,
    #[serde(default, borrow)]
    f38: Cell<'a>,
    #[serde(default, borrow)]
    f62: Cell<'a>,
    #[serde(default, borrow)]
    f66: Cell<'a>,
    #[serde(default, borrow)]
    f69: Cell<'a>,
    #[serde(default, borrow)]
    f72: Cell<'a>,
    #[serde(default, borrow)]
    f75: Cell<'a>,
    #[serde(default, borrow)]
    f78: Cell<'a>,
    #[serde(default, borrow)]
    f81: Cell<'a>,
    #[serde(default, borrow)]
    f84: Cell<'a>,
    #[serde(default, borrow)]
    f87: Cell<'a>,
    #[serde(default, borrow)]
    f107: Cell<'a>,
    #[serde(default, borrow)]
    f124: Cell<'a>,
    #[serde(default, borrow)]
    f128: Cell<'a>,
    #[serde(default, borrow)]
    f136: Cell<'a>,
    #[serde(default, borrow)]
    f184: Cell<'a>,
    #[serde(default, borrow)]
    f196: Cell<'a>,
    #[serde(default, borrow)]
    f197: Cell<'a>,
    #[serde(default, borrow)]
    f199: Cell<'a>,
    #[serde(default, borrow)]
    f201: Cell<'a>,
    #[serde(default, borrow)]
    f203: Cell<'a>,
    #[serde(default, borrow)]
    f140: Cell<'a>,
    #[serde(default, borrow)]
    f297: Cell<'a>,
    #[serde(default, borrow)]
    f402: Cell<'a>,
    #[serde(default, borrow)]
    f441: Cell<'a>,
}

#[derive(Debug, Clone)]
struct SpotRow {
    symbol: String,
    name: String,
    latest_price: Option<f64>,
    pct_change: Option<f64>,
    change: Option<f64>,
    volume: Option<i64>,
    amount: Option<f64>,
    amplitude: Option<f64>,
    high: Option<f64>,
    low: Option<f64>,
    open: Option<f64>,
    previous_close: Option<f64>,
    volume_ratio: Option<f64>,
    turnover: Option<f64>,
    pe_ttm: Option<f64>,
    pb: Option<f64>,
    total_market_cap: Option<f64>,
    free_float_market_cap: Option<f64>,
    speed: Option<f64>,
    pct_change_5m: Option<f64>,
    pct_change_60d: Option<f64>,
    ytd_pct_change: Option<f64>,
    listing_date: Option<i32>,
    current_volume: Option<f64>,
    bid_one: Option<f64>,
    ask_one: Option<f64>,
    order_ratio: Option<f64>,
    outer_volume: Option<f64>,
    inner_volume: Option<f64>,
    latest_shares: Option<f64>,
    main_net_inflow: Option<f64>,
    main_net_inflow_ratio: Option<f64>,
    super_large_net_inflow: Option<f64>,
    super_large_net_inflow_ratio: Option<f64>,
    large_net_inflow: Option<f64>,
    large_net_inflow_ratio: Option<f64>,
    medium_net_inflow: Option<f64>,
    medium_net_inflow_ratio: Option<f64>,
    small_net_inflow: Option<f64>,
    small_net_inflow_ratio: Option<f64>,
    data_date: Option<i32>,
    update_time: Option<i64>,
    discount_rate: Option<f64>,
    iopv: Option<f64>,
    rising_count: Option<i64>,
    falling_count: Option<i64>,
    leading_stock: Option<String>,
    leading_stock_pct_change: Option<f64>,
    b_symbol: Option<String>,
    b_name: Option<String>,
    a_latest_price: Option<f64>,
    a_pct_change: Option<f64>,
    price_ratio: Option<f64>,
}

impl TryFrom<SpotWireRow<'_>> for SpotRow {
    type Error = Error;

    fn try_from(row: SpotWireRow<'_>) -> Result<Self> {
        Ok(Self {
            symbol: required_text(&row.f12, "f12")?.to_owned(),
            name: required_text(&row.f14, "f14")?.to_owned(),
            latest_price: row.f2.to_f64("f2")?,
            pct_change: row.f3.to_f64("f3")?,
            change: row.f4.to_f64("f4")?,
            volume: row.f5.to_i64("f5")?,
            amount: row.f6.to_f64("f6")?,
            amplitude: row.f7.to_f64("f7")?,
            high: row.f15.to_f64("f15")?,
            low: row.f16.to_f64("f16")?,
            open: row.f17.to_f64("f17")?,
            previous_close: row.f18.to_f64("f18")?,
            volume_ratio: row.f10.to_f64("f10")?,
            turnover: row.f8.to_f64("f8")?,
            pe_ttm: row.f9.to_f64("f9")?,
            pb: row.f23.to_f64("f23")?,
            total_market_cap: row.f20.to_f64("f20")?,
            free_float_market_cap: row.f21.to_f64("f21")?,
            speed: row.f22.to_f64("f22")?,
            pct_change_5m: row.f11.to_f64("f11")?,
            pct_change_60d: row.f24.to_f64("f24")?,
            ytd_pct_change: row.f25.to_f64("f25")?,
            listing_date: row.f26.to_compact_date32("f26")?,
            current_volume: row.f30.to_f64("f30")?,
            bid_one: row.f31.to_f64("f31")?,
            ask_one: row.f32.to_f64("f32")?,
            order_ratio: row.f33.to_f64("f33")?,
            outer_volume: row.f34.to_f64("f34")?,
            inner_volume: row.f35.to_f64("f35")?,
            latest_shares: row.f38.to_f64("f38")?,
            main_net_inflow: row.f62.to_f64("f62")?,
            main_net_inflow_ratio: row.f184.to_f64("f184")?,
            super_large_net_inflow: row.f66.to_f64("f66")?,
            super_large_net_inflow_ratio: row.f69.to_f64("f69")?,
            large_net_inflow: row.f72.to_f64("f72")?,
            large_net_inflow_ratio: row.f75.to_f64("f75")?,
            medium_net_inflow: row.f78.to_f64("f78")?,
            medium_net_inflow_ratio: row.f81.to_f64("f81")?,
            small_net_inflow: row.f84.to_f64("f84")?,
            small_net_inflow_ratio: row.f87.to_f64("f87")?,
            data_date: row.f297.to_compact_date32("f297")?,
            update_time: row.f124.to_shanghai_timestamp_millis("f124")?,
            discount_rate: row.f402.to_f64("f402")?,
            iopv: row.f441.to_f64("f441")?,
            rising_count: row.f128.to_i64("f128")?,
            falling_count: row.f136.to_i64("f136")?,
            leading_stock: optional_text(&row.f107, "f107")?.map(str::to_owned),
            leading_stock_pct_change: row.f140.to_f64("f140")?,
            b_symbol: optional_text(&row.f201, "f201")?.map(str::to_owned),
            b_name: optional_text(&row.f203, "f203")?.map(str::to_owned),
            a_latest_price: row.f196.to_f64("f196")?,
            a_pct_change: row.f197.to_f64("f197")?,
            price_ratio: row.f199.to_f64("f199")?,
        })
    }
}

#[derive(Debug, Default)]
enum Cell<'a> {
    #[default]
    Null,
    Borrowed(&'a str),
    Owned(String),
    I64(i64),
    U64(u64),
    F64(f64),
    Bool,
}

impl Cell<'_> {
    fn to_f64(&self, name: &str) -> Result<Option<f64>> {
        match self {
            Self::Null => Ok(None),
            Self::Borrowed(value) => parse_optional_f64(value, name),
            Self::Owned(value) => parse_optional_f64(value, name),
            Self::I64(value) => Ok(Some(*value as f64)),
            Self::U64(value) => Ok(Some(*value as f64)),
            Self::F64(value) if value.is_finite() => Ok(Some(*value)),
            Self::F64(_) => Err(Error::new(
                ErrorKind::Parse,
                format!("invalid non-finite {name}"),
            )),
            Self::Bool => Err(Error::new(
                ErrorKind::Parse,
                format!("invalid boolean value for {name}"),
            )),
        }
    }

    fn to_i64(&self, name: &str) -> Result<Option<i64>> {
        match self {
            Self::Null => Ok(None),
            Self::Borrowed(value) => parse_optional_i64(value, name),
            Self::Owned(value) => parse_optional_i64(value, name),
            Self::I64(value) => Ok(Some(*value)),
            Self::U64(value) => i64::try_from(*value)
                .map(Some)
                .map_err(|err| Error::new(ErrorKind::Parse, format!("invalid {name}: {err}"))),
            Self::F64(value) if value.is_finite() => Ok(Some(*value as i64)),
            Self::F64(_) => Err(Error::new(
                ErrorKind::Parse,
                format!("invalid non-finite {name}"),
            )),
            Self::Bool => Err(Error::new(
                ErrorKind::Parse,
                format!("invalid boolean value for {name}"),
            )),
        }
    }

    fn to_compact_date32(&self, name: &str) -> Result<Option<i32>> {
        match self {
            Self::Null => Ok(None),
            Self::Borrowed(value) => parse_optional_compact_date32(value, name),
            Self::Owned(value) => parse_optional_compact_date32(value, name),
            Self::I64(value) => compact_date32_from_i64(*value, name),
            Self::U64(value) => i64::try_from(*value)
                .map_err(|err| Error::new(ErrorKind::Parse, format!("invalid {name}: {err}")))
                .and_then(|value| compact_date32_from_i64(value, name)),
            Self::F64(value) if value.is_finite() => compact_date32_from_i64(*value as i64, name),
            Self::F64(_) => Err(Error::new(
                ErrorKind::Parse,
                format!("invalid non-finite {name}"),
            )),
            Self::Bool => Err(Error::new(
                ErrorKind::Parse,
                format!("invalid boolean value for {name}"),
            )),
        }
    }

    fn to_shanghai_timestamp_millis(&self, name: &str) -> Result<Option<i64>> {
        let Some(seconds) = self.to_i64(name)? else {
            return Ok(None);
        };
        Ok(Some(seconds * 1_000 + 8 * 3_600_000))
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for Cell<'a> {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(CellVisitor {
            marker: PhantomData,
        })
    }
}

struct CellVisitor<'de> {
    marker: PhantomData<&'de ()>,
}

impl<'de> Visitor<'de> for CellVisitor<'de> {
    type Value = Cell<'de>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a nullable Eastmoney scalar")
    }

    fn visit_none<E>(self) -> std::result::Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cell::Null)
    }

    fn visit_unit<E>(self) -> std::result::Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cell::Null)
    }

    fn visit_bool<E>(self, _value: bool) -> std::result::Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cell::Bool)
    }

    fn visit_borrowed_str<E>(self, value: &'de str) -> std::result::Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cell::Borrowed(value))
    }

    fn visit_str<E>(self, value: &str) -> std::result::Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cell::Owned(value.to_owned()))
    }

    fn visit_string<E>(self, value: String) -> std::result::Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cell::Owned(value))
    }

    fn visit_i64<E>(self, value: i64) -> std::result::Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cell::I64(value))
    }

    fn visit_u64<E>(self, value: u64) -> std::result::Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cell::U64(value))
    }

    fn visit_f64<E>(self, value: f64) -> std::result::Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(Cell::F64(value))
    }
}

fn parse_optional_f64(value: &str, name: &str) -> Result<Option<f64>> {
    if value.is_empty() || value == "-" {
        Ok(None)
    } else {
        parse_f64(value, name).map(Some)
    }
}

fn parse_optional_i64(value: &str, name: &str) -> Result<Option<i64>> {
    if value.is_empty() || value == "-" {
        Ok(None)
    } else {
        parse_i64(value, name).map(Some)
    }
}

fn parse_optional_compact_date32(value: &str, name: &str) -> Result<Option<i32>> {
    if value.is_empty() || value == "-" || value == "0" {
        return Ok(None);
    }
    let bytes = value.as_bytes();
    if bytes.len() != 8 || !bytes.iter().all(u8::is_ascii_digit) {
        return Err(Error::new(
            ErrorKind::Parse,
            format!("{name} must use YYYYMMDD format"),
        ));
    }
    let year = parse_four_digits(bytes, 0, name)?;
    let month = parse_two_digits(bytes, 4, name)?;
    let day = parse_two_digits(bytes, 6, name)?;
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return Err(Error::new(ErrorKind::Parse, format!("{name} out of range")));
    }
    Ok(Some(days_from_civil(year, month, day)))
}

fn compact_date32_from_i64(value: i64, name: &str) -> Result<Option<i32>> {
    if value == 0 {
        return Ok(None);
    }
    if !(10_000_101..=99_991_231).contains(&value) {
        return Err(Error::new(
            ErrorKind::Parse,
            format!("{name} must use YYYYMMDD format"),
        ));
    }
    let year = (value / 10_000) as i32;
    let month = ((value / 100) % 100) as u32;
    let day = (value % 100) as u32;
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return Err(Error::new(ErrorKind::Parse, format!("{name} out of range")));
    }
    Ok(Some(days_from_civil(year, month, day)))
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

fn required_text<'a>(cell: &'a Cell<'_>, name: &str) -> Result<&'a str> {
    match cell {
        Cell::Borrowed(value) if !value.is_empty() && *value != "-" => Ok(value),
        Cell::Owned(value) if !value.is_empty() && value != "-" => Ok(value),
        _ => Err(Error::new(
            ErrorKind::Parse,
            format!("missing required text field {name}"),
        )),
    }
}

fn optional_text<'a>(cell: &'a Cell<'_>, name: &str) -> Result<Option<&'a str>> {
    match cell {
        Cell::Null => Ok(None),
        Cell::Borrowed(value) if value.is_empty() || *value == "-" => Ok(None),
        Cell::Owned(value) if value.is_empty() || value == "-" => Ok(None),
        Cell::Borrowed(value) => Ok(Some(value)),
        Cell::Owned(value) => Ok(Some(value)),
        _ => Err(Error::new(
            ErrorKind::Parse,
            format!("invalid non-text value for {name}"),
        )),
    }
}

fn apply_spot_ordering(rows: &mut [SpotRow], ordering: SpotOrdering) {
    match ordering {
        SpotOrdering::Wire => {}
        SpotOrdering::PctChangeDesc => {
            rows.sort_by(|left, right| match (left.pct_change, right.pct_change) {
                (Some(left), Some(right)) => right.partial_cmp(&left).unwrap_or(Ordering::Equal),
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            });
        }
    }
}

fn symbol_value_capacity(rows: &[SpotRow]) -> usize {
    rows.iter().map(|row| row.symbol.len()).sum()
}

fn name_value_capacity(rows: &[SpotRow]) -> usize {
    rows.iter().map(|row| row.name.len()).sum()
}

fn b_symbol_value_capacity(rows: &[SpotRow]) -> usize {
    rows.iter()
        .filter_map(|row| row.b_symbol.as_deref())
        .map(str::len)
        .sum()
}

fn b_name_value_capacity(rows: &[SpotRow]) -> usize {
    rows.iter()
        .filter_map(|row| row.b_name.as_deref())
        .map(str::len)
        .sum()
}

fn leading_stock_value_capacity(rows: &[SpotRow]) -> usize {
    rows.iter()
        .filter_map(|row| row.leading_stock.as_deref())
        .map(str::len)
        .sum()
}

fn clist_request(spec: ClistRequestSpec<'_>, page: u32, page_size: u16) -> Result<Request> {
    let url = reqwest::Url::parse(spec.url)
        .map_err(|err| Error::new(ErrorKind::InvalidRequest, err.to_string()))?;
    let mut request = Request::get(url)
        .with_header_pairs([
            ("Accept", EASTMONEY_ACCEPT),
            ("Accept-Language", EASTMONEY_ACCEPT_LANGUAGE),
            ("Connection", "close"),
            ("Referer", EASTMONEY_REFERER),
            ("User-Agent", EASTMONEY_USER_AGENT),
        ])
        .with_query_pairs([
            ("pn", page.to_string()),
            ("pz", page_size.to_string()),
            ("po", "1".to_owned()),
            ("np", "1".to_owned()),
            ("fltt", spec.fltt.to_owned()),
            ("invt", "2".to_owned()),
            ("fid", spec.fid.to_owned()),
            ("fs", spec.fs.to_owned()),
            ("fields", spec.fields.to_owned()),
        ]);
    if let Some(ut) = spec.ut {
        request = request.with_query("ut", ut);
    }
    for (key, value) in spec.extra_query {
        request = request.with_query(*key, *value);
    }
    Ok(request)
}

fn append_optional_f64(builder: &mut Float64Builder, value: Option<f64>) {
    match value {
        Some(value) => builder.append_value(value),
        None => builder.append_null(),
    }
}

fn append_optional_scaled_f64(builder: &mut Float64Builder, value: Option<f64>, scale: f64) {
    match value {
        Some(value) => builder.append_value(value / scale),
        None => builder.append_null(),
    }
}

fn append_optional_i64(builder: &mut Int64Builder, value: Option<i64>) {
    match value {
        Some(value) => builder.append_value(value),
        None => builder.append_null(),
    }
}

fn append_optional_date32(builder: &mut Date32Builder, value: Option<i32>) {
    match value {
        Some(value) => builder.append_value(value),
        None => builder.append_null(),
    }
}

fn append_optional_timestamp_millis(builder: &mut TimestampMillisecondBuilder, value: Option<i64>) {
    match value {
        Some(value) => builder.append_value(value),
        None => builder.append_null(),
    }
}

fn append_optional_string(builder: &mut StringBuilder, value: Option<&str>) {
    match value {
        Some(value) => builder.append_value(value),
        None => builder.append_null(),
    }
}

fn required_row_text<'a>(value: Option<&'a str>, name: &str) -> Result<&'a str> {
    value.ok_or_else(|| Error::new(ErrorKind::Parse, format!("missing required field {name}")))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use sharers_arrow::{
        Array, ArrayRef, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
        TimestampMillisecondArray,
    };
    use sharers_core::ResponseMeta;

    use super::*;

    type TestResult<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

    fn missing(message: &'static str) -> Box<dyn std::error::Error> {
        std::io::Error::other(message).into()
    }

    fn first_batch(data: &DataSet) -> TestResult<&RecordBatch> {
        data.first_batch()
            .ok_or_else(|| missing("missing first record batch"))
    }

    fn string_array(array: &ArrayRef) -> TestResult<&StringArray> {
        array
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| missing("expected StringArray"))
    }

    fn int64_array(array: &ArrayRef) -> TestResult<&Int64Array> {
        array
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| missing("expected Int64Array"))
    }

    fn float64_array(array: &ArrayRef) -> TestResult<&Float64Array> {
        array
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| missing("expected Float64Array"))
    }

    fn date32_array(array: &ArrayRef) -> TestResult<&Date32Array> {
        array
            .as_any()
            .downcast_ref::<Date32Array>()
            .ok_or_else(|| missing("expected Date32Array"))
    }

    fn timestamp_millis_array(array: &ArrayRef) -> TestResult<&TimestampMillisecondArray> {
        array
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .ok_or_else(|| missing("expected TimestampMillisecondArray"))
    }

    fn spot_row(symbol: &str, name: &str, pct_change: Option<f64>) -> SpotRow {
        SpotRow {
            symbol: symbol.to_owned(),
            name: name.to_owned(),
            latest_price: None,
            pct_change,
            change: None,
            volume: None,
            amount: None,
            amplitude: None,
            high: None,
            low: None,
            open: None,
            previous_close: None,
            volume_ratio: None,
            turnover: None,
            pe_ttm: None,
            pb: None,
            total_market_cap: None,
            free_float_market_cap: None,
            speed: None,
            pct_change_5m: None,
            pct_change_60d: None,
            ytd_pct_change: None,
            listing_date: None,
            current_volume: None,
            bid_one: None,
            ask_one: None,
            order_ratio: None,
            outer_volume: None,
            inner_volume: None,
            latest_shares: None,
            main_net_inflow: None,
            main_net_inflow_ratio: None,
            super_large_net_inflow: None,
            super_large_net_inflow_ratio: None,
            large_net_inflow: None,
            large_net_inflow_ratio: None,
            medium_net_inflow: None,
            medium_net_inflow_ratio: None,
            small_net_inflow: None,
            small_net_inflow_ratio: None,
            data_date: None,
            update_time: None,
            discount_rate: None,
            iopv: None,
            rising_count: None,
            falling_count: None,
            leading_stock: None,
            leading_stock_pct_change: None,
            b_symbol: None,
            b_name: None,
            a_latest_price: None,
            a_pct_change: None,
            price_ratio: None,
        }
    }

    #[test]
    fn parses_stock_spot_page_into_akshare_sorted_arrow_columns() -> TestResult {
        let payload = SourcePayload {
            body: Bytes::from_static(
                br#"{"data":{"total":3,"diff":[{"f2":10.2,"f3":-1.5,"f4":-0.15,"f5":1200,"f6":12240.0,"f7":2.1,"f8":1.2,"f9":12.3,"f10":0.8,"f11":-0.2,"f12":"000001","f14":"PingAn","f15":10.5,"f16":10.0,"f17":10.3,"f18":10.35,"f20":1000000.0,"f21":900000.0,"f22":0.1,"f23":0.9,"f24":3.2,"f25":4.5},{"f2":8.8,"f3":2.5,"f4":0.22,"f5":2000,"f6":17600.0,"f7":3.0,"f8":2.0,"f9":"-","f10":1.1,"f11":0.5,"f12":"000002","f14":"VankeA","f15":9.0,"f16":8.6,"f17":8.7,"f18":8.58,"f20":2000000.0,"f21":1800000.0,"f22":0.3,"f23":1.2,"f24":-1.0,"f25":2.0},{"f2":"-","f3":0.0,"f4":0.0,"f5":"-","f6":null,"f7":"-","f8":"-","f9":"-","f10":"-","f11":"-","f12":"600000","f14":"SpdBank","f15":"-","f16":"-","f17":"-","f18":"-","f20":"-","f21":"-","f22":"-","f23":"-","f24":"-","f25":"-"}]}}"#,
            ),
            meta: ResponseMeta {
                status: Some(200),
                content_type: Some("application/json".to_owned()),
            },
        };

        let page = SpotPageParser.parse(&payload)?;
        let data = SpotRowsParser {
            descriptor: STOCK_ZH_A_SPOT_EM_DESCRIPTOR,
            request_key: "stock_zh_a_spot_em:page_size=100".to_owned(),
        }
        .parse_rows(page.rows)?;

        assert_eq!(data.num_rows(), 3);
        let batch = first_batch(&data)?;
        let ranks = int64_array(batch.column(0))?;
        let symbols = string_array(batch.column(1))?;
        let pct_change = float64_array(batch.column(4))?;
        let pe_ttm = float64_array(batch.column(15))?;

        assert_eq!(ranks.value(0), 1);
        assert_eq!(symbols.value(0), "000002");
        assert_eq!(symbols.value(1), "600000");
        assert_eq!(symbols.value(2), "000001");
        assert_eq!(pct_change.value(0), 2.5);
        assert!(pe_ttm.is_null(0));
        assert_eq!(
            data.schema()
                .field_with_name("latest_price")?
                .metadata()
                .get("sharers.column.alias.view.akshare")
                .map(String::as_str),
            Some("最新价")
        );
        Ok(())
    }

    #[test]
    fn stock_spot_schema_conversion_is_cached() {
        let first = stock_spot_arrow_schema();
        let second = stock_spot_arrow_schema();

        assert!(Arc::ptr_eq(&first, &second));
    }

    #[test]
    fn stock_spot_endpoint_variants_share_schema_and_use_distinct_filters() -> TestResult {
        assert_eq!(StockZhASpotEm::descriptor().name, "stock_zh_a_spot_em");
        assert_eq!(StockShASpotEm::descriptor().name, "stock_sh_a_spot_em");
        assert_eq!(StockSzASpotEm::descriptor().name, "stock_sz_a_spot_em");
        assert_eq!(StockBjASpotEm::descriptor().name, "stock_bj_a_spot_em");
        assert_eq!(StockCyASpotEm::descriptor().name, "stock_cy_a_spot_em");
        assert_eq!(StockKcASpotEm::descriptor().name, "stock_kc_a_spot_em");
        assert_eq!(StockZhBSpotEm::descriptor().name, "stock_zh_b_spot_em");
        assert_eq!(StockShASpotEm::schema().id, STOCK_SPOT_SCHEMA.id);
        assert_eq!(StockSzASpotEm::schema().id, STOCK_SPOT_SCHEMA.id);
        assert_eq!(StockBjASpotEm::schema().id, STOCK_SPOT_SCHEMA.id);
        assert_eq!(StockCyASpotEm::schema().id, STOCK_SPOT_SCHEMA.id);
        assert_eq!(StockKcASpotEm::schema().id, STOCK_SPOT_SCHEMA.id);
        assert_eq!(StockZhBSpotEm::schema().id, STOCK_SPOT_SCHEMA.id);

        let request = clist_request(
            ClistRequestSpec {
                url: STOCK_CLIST_URL,
                fs: STOCK_SZ_A_SPOT_FS,
                fields: STOCK_SPOT_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            3,
            50,
        )?;
        assert!(request.query.contains(&("pn".to_owned(), "3".to_owned())));
        assert!(request.query.contains(&("pz".to_owned(), "50".to_owned())));
        assert!(
            request
                .query
                .contains(&("fs".to_owned(), STOCK_SZ_A_SPOT_FS.to_owned()))
        );
        assert!(
            request
                .headers
                .contains(&("User-Agent".to_owned(), EASTMONEY_USER_AGENT.to_owned()))
        );
        assert!(
            request
                .headers
                .contains(&("Connection".to_owned(), "close".to_owned()))
        );

        let cy_request = clist_request(
            ClistRequestSpec {
                url: STOCK_CY_KC_CLIST_URL,
                fs: STOCK_CY_A_SPOT_FS,
                fields: STOCK_SPOT_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            1,
            100,
        )?;
        assert_eq!(cy_request.url.as_str(), STOCK_CY_KC_CLIST_URL);
        assert!(
            cy_request
                .query
                .contains(&("fs".to_owned(), STOCK_CY_A_SPOT_FS.to_owned()))
        );

        let b_request = clist_request(
            ClistRequestSpec {
                url: STOCK_B_CLIST_URL,
                fs: STOCK_ZH_B_SPOT_FS,
                fields: STOCK_SPOT_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            1,
            100,
        )?;
        assert_eq!(b_request.url.as_str(), STOCK_B_CLIST_URL);
        assert!(
            b_request
                .query
                .contains(&("fs".to_owned(), STOCK_ZH_B_SPOT_FS.to_owned()))
        );
        Ok(())
    }

    #[test]
    fn parses_new_a_spot_rows_with_listing_date_schema() -> TestResult {
        let data = StockNewASpotRowsParser {
            descriptor: STOCK_NEW_A_SPOT_EM_DESCRIPTOR,
            request_key: "stock_new_a_spot_em:page_size=100".to_owned(),
        }
        .parse_rows(vec![
            SpotRow {
                latest_price: Some(10.0),
                listing_date: Some(days_from_civil(2024, 1, 2)),
                total_market_cap: Some(100_000_000.0),
                ..spot_row("001234", "NewA", Some(1.5))
            },
            SpotRow {
                latest_price: Some(12.0),
                listing_date: Some(days_from_civil(2024, 1, 3)),
                total_market_cap: Some(200_000_000.0),
                ..spot_row("009999", "NewB", Some(3.0))
            },
        ])?;

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 24);
        assert_eq!(
            data.schema()
                .field_with_name("listing_date")?
                .metadata()
                .get("sharers.column.alias.view.akshare")
                .map(String::as_str),
            Some("上市日期")
        );
        let batch = first_batch(&data)?;
        let symbols = string_array(batch.column(1))?;
        let listing_dates = date32_array(batch.column(17))?;
        assert_eq!(symbols.value(0), "009999");
        assert_eq!(listing_dates.value(0), days_from_civil(2024, 1, 3));
        Ok(())
    }

    #[test]
    fn parses_special_a_spot_rows_with_narrow_schema_and_ordering() -> TestResult {
        let data = StockSpecialASpotRowsParser {
            descriptor: STOCK_ZH_A_ST_EM_DESCRIPTOR,
            request_key: "stock_zh_a_st_em:page_size=100".to_owned(),
        }
        .parse_rows(vec![
            SpotRow {
                latest_price: Some(4.0),
                turnover: Some(1.2),
                pe_ttm: Some(12.0),
                pb: Some(0.9),
                ..spot_row("600001", "RiskA", Some(-1.0))
            },
            SpotRow {
                latest_price: Some(5.0),
                turnover: Some(2.3),
                pe_ttm: Some(15.0),
                pb: Some(1.1),
                ..spot_row("000001", "RiskB", Some(2.0))
            },
        ])?;

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 17);
        assert!(data.schema().field_with_name("total_market_cap").is_err());
        assert_eq!(
            data.schema()
                .field_with_name("rank")?
                .metadata()
                .get("sharers.column.alias.view.akshare")
                .map(String::as_str),
            Some("序号")
        );
        let batch = first_batch(&data)?;
        let ranks = int64_array(batch.column(0))?;
        let symbols = string_array(batch.column(1))?;
        let pct_change = float64_array(batch.column(4))?;

        assert_eq!(ranks.value(0), 1);
        assert_eq!(symbols.value(0), "000001");
        assert_eq!(symbols.value(1), "600001");
        assert_eq!(pct_change.value(0), 2.0);
        Ok(())
    }

    #[test]
    fn parses_ab_comparison_rows_with_akshare_scaling() -> TestResult {
        let data = StockAbComparisonRowsParser {
            descriptor: STOCK_ZH_AB_COMPARISON_EM_DESCRIPTOR,
            request_key: "stock_zh_ab_comparison_em:page_size=100".to_owned(),
        }
        .parse_rows(vec![
            SpotRow {
                latest_price: Some(234.0),
                pct_change: Some(123.0),
                b_symbol: Some("900001".to_owned()),
                b_name: Some("BName".to_owned()),
                a_latest_price: Some(1234.0),
                a_pct_change: Some(-56.0),
                price_ratio: Some(321.0),
                ..spot_row("600001", "AName", None)
            },
            SpotRow {
                latest_price: Some(500.0),
                pct_change: Some(456.0),
                b_symbol: Some("900002".to_owned()),
                b_name: Some("BName2".to_owned()),
                a_latest_price: Some(2000.0),
                a_pct_change: Some(78.0),
                price_ratio: Some(654.0),
                ..spot_row("600002", "AName2", None)
            },
        ])?;

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 10);
        let batch = first_batch(&data)?;
        let b_symbols = string_array(batch.column(1))?;
        let b_prices = float64_array(batch.column(3))?;
        let b_pct_changes = float64_array(batch.column(4))?;
        let a_prices = float64_array(batch.column(7))?;
        let ratios = float64_array(batch.column(9))?;

        assert_eq!(b_symbols.value(0), "900002");
        assert_eq!(b_prices.value(0), 5.0);
        assert_eq!(b_pct_changes.value(0), 4.56);
        assert_eq!(a_prices.value(0), 20.0);
        assert_eq!(ratios.value(0), 6.54);
        assert_eq!(
            data.schema()
                .field_with_name("price_ratio")?
                .metadata()
                .get("sharers.column.alias.view.akshare")
                .map(String::as_str),
            Some("比价")
        );
        Ok(())
    }

    #[test]
    fn new_a_and_ab_endpoints_use_dedicated_schemas_and_request_params() -> TestResult {
        assert_eq!(StockNewASpotEm::descriptor().name, "stock_new_a_spot_em");
        assert_eq!(StockZhAStEm::descriptor().name, "stock_zh_a_st_em");
        assert_eq!(StockZhAStopEm::descriptor().name, "stock_zh_a_stop_em");
        assert_eq!(
            StockZhAbComparisonEm::descriptor().name,
            "stock_zh_ab_comparison_em"
        );
        assert_eq!(StockNewASpotEm::schema().id, STOCK_NEW_A_SPOT_SCHEMA.id);
        assert_eq!(StockZhAStEm::schema().id, STOCK_SPECIAL_A_SPOT_SCHEMA.id);
        assert_eq!(StockZhAStopEm::schema().id, STOCK_SPECIAL_A_SPOT_SCHEMA.id);
        assert_eq!(
            StockZhAbComparisonEm::schema().id,
            STOCK_AB_COMPARISON_SCHEMA.id
        );

        let new_a = clist_request(
            ClistRequestSpec {
                url: STOCK_CLIST_URL,
                fs: STOCK_NEW_A_SPOT_FS,
                fields: STOCK_NEW_A_SPOT_FIELDS,
                fid: "f26",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: WBP2U_QUERY,
            },
            1,
            100,
        )?;
        assert!(new_a.query.contains(&("fid".to_owned(), "f26".to_owned())));
        assert!(
            new_a
                .query
                .contains(&("fields".to_owned(), STOCK_NEW_A_SPOT_FIELDS.to_owned()))
        );

        let st = clist_request(
            ClistRequestSpec {
                url: STOCK_SPECIAL_A_CLIST_URL,
                fs: STOCK_ZH_A_ST_FS,
                fields: STOCK_SPECIAL_A_FIELDS,
                fid: "f3",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            1,
            100,
        )?;
        assert_eq!(st.url.as_str(), STOCK_SPECIAL_A_CLIST_URL);
        assert!(st.query.contains(&("fid".to_owned(), "f3".to_owned())));
        assert!(
            st.query
                .contains(&("fs".to_owned(), STOCK_ZH_A_ST_FS.to_owned()))
        );
        assert!(
            st.query
                .contains(&("fields".to_owned(), STOCK_SPECIAL_A_FIELDS.to_owned()))
        );

        let stop = clist_request(
            ClistRequestSpec {
                url: STOCK_SPECIAL_A_CLIST_URL,
                fs: STOCK_ZH_A_STOP_FS,
                fields: STOCK_SPECIAL_A_FIELDS,
                fid: "f3",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            1,
            100,
        )?;
        assert!(
            stop.query
                .contains(&("fs".to_owned(), STOCK_ZH_A_STOP_FS.to_owned()))
        );

        let ab = clist_request(
            ClistRequestSpec {
                url: STOCK_AB_COMPARISON_CLIST_URL,
                fs: STOCK_AB_COMPARISON_FS,
                fields: STOCK_AB_COMPARISON_FIELDS,
                fid: "f199",
                fltt: "1",
                ut: None,
                extra_query: &[("dect", "1"), ("wbp2u", "|0|0|0|web")],
            },
            1,
            100,
        )?;
        assert_eq!(ab.url.as_str(), STOCK_AB_COMPARISON_CLIST_URL);
        assert!(ab.query.contains(&("fltt".to_owned(), "1".to_owned())));
        assert!(!ab.query.iter().any(|(key, _)| key == "ut"));
        assert!(ab.query.contains(&("dect".to_owned(), "1".to_owned())));
        Ok(())
    }

    #[test]
    fn parses_fund_lof_spot_rows_without_rank_column() -> TestResult {
        let data = FundLofSpotRowsParser {
            descriptor: FUND_LOF_SPOT_EM_DESCRIPTOR,
            request_key: "fund_lof_spot_em:page_size=100".to_owned(),
        }
        .parse_rows(vec![
            SpotRow {
                latest_price: Some(1.02),
                change: Some(-0.01),
                volume: Some(1000),
                amount: Some(1020.0),
                amplitude: None,
                high: Some(1.03),
                low: Some(1.01),
                open: Some(1.02),
                previous_close: Some(1.03),
                volume_ratio: None,
                turnover: Some(0.2),
                pe_ttm: None,
                pb: None,
                total_market_cap: Some(1_000_000.0),
                free_float_market_cap: Some(900_000.0),
                ..spot_row("160000", "LofA", Some(-0.5))
            },
            SpotRow {
                latest_price: Some(1.20),
                change: Some(0.02),
                volume: Some(2000),
                amount: Some(2400.0),
                amplitude: None,
                high: Some(1.22),
                low: Some(1.18),
                open: Some(1.19),
                previous_close: Some(1.18),
                volume_ratio: None,
                turnover: Some(0.4),
                pe_ttm: None,
                pb: None,
                total_market_cap: Some(2_000_000.0),
                free_float_market_cap: Some(1_800_000.0),
                ..spot_row("160001", "LofB", Some(2.0))
            },
        ])?;

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 14);
        assert!(data.schema().field_with_name("rank").is_err());
        assert_eq!(
            data.schema()
                .field_with_name("open")?
                .metadata()
                .get("sharers.column.alias.view.akshare")
                .map(String::as_str),
            Some("开盘价")
        );
        let symbols = string_array(first_batch(&data)?.column(0))?;
        assert_eq!(symbols.value(0), "160001");
        Ok(())
    }

    #[test]
    fn parses_index_spot_rows_with_endpoint_specific_schema_and_ordering() -> TestResult {
        let rows = vec![
            SpotRow {
                latest_price: Some(10.0),
                change: Some(-0.1),
                volume: Some(100),
                amount: Some(1000.0),
                amplitude: Some(1.5),
                high: Some(10.5),
                low: Some(9.8),
                open: Some(10.2),
                previous_close: Some(10.1),
                volume_ratio: Some(0.8),
                ..spot_row("000001", "IndexA", Some(-1.0))
            },
            SpotRow {
                latest_price: Some(12.0),
                change: Some(0.2),
                volume: Some(200),
                amount: Some(2000.0),
                amplitude: Some(2.5),
                high: Some(12.5),
                low: Some(11.8),
                open: Some(11.9),
                previous_close: Some(11.8),
                volume_ratio: Some(1.1),
                ..spot_row("000002", "IndexB", Some(2.0))
            },
        ];

        let data = IndexSpotRowsParser {
            descriptor: STOCK_ZH_INDEX_SPOT_EM_DESCRIPTOR,
            request_key: "stock_zh_index_spot_em:沪深重要指数:page_size=100".to_owned(),
            ordering: SpotOrdering::Wire,
        }
        .parse_rows(rows)?;

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 14);
        assert!(data.schema().field_with_name("pe_ttm").is_err());
        let symbols = string_array(first_batch(&data)?.column(1))?;
        assert_eq!(symbols.value(0), "000001");
        assert_eq!(symbols.value(1), "000002");

        let sorted = IndexSpotRowsParser {
            descriptor: STOCK_ZH_INDEX_SPOT_EM_DESCRIPTOR,
            request_key: "stock_zh_index_spot_em:上证系列指数:page_size=100".to_owned(),
            ordering: SpotOrdering::PctChangeDesc,
        }
        .parse_rows(vec![
            SpotRow {
                latest_price: Some(10.0),
                ..spot_row("000001", "IndexA", Some(-1.0))
            },
            SpotRow {
                latest_price: Some(12.0),
                ..spot_row("000002", "IndexB", Some(2.0))
            },
        ])?;
        let sorted_symbols = string_array(first_batch(&sorted)?.column(1))?;
        assert_eq!(sorted_symbols.value(0), "000002");
        Ok(())
    }

    #[test]
    fn parses_fund_etf_spot_rows_with_extended_projection() -> TestResult {
        let data = FundEtfSpotRowsParser {
            descriptor: FUND_ETF_SPOT_EM_DESCRIPTOR,
            request_key: "fund_etf_spot_em:page_size=100".to_owned(),
        }
        .parse_rows(vec![
            SpotRow {
                latest_price: Some(1.02),
                iopv: Some(1.01),
                discount_rate: Some(-0.1),
                change: Some(-0.01),
                volume: Some(1000),
                amount: Some(1020.0),
                open: Some(1.02),
                high: Some(1.03),
                low: Some(1.01),
                previous_close: Some(1.03),
                amplitude: Some(1.0),
                turnover: Some(0.2),
                volume_ratio: Some(0.9),
                order_ratio: Some(1.2),
                outer_volume: Some(600.0),
                inner_volume: Some(400.0),
                main_net_inflow: Some(10.0),
                main_net_inflow_ratio: Some(0.5),
                super_large_net_inflow: Some(1.0),
                super_large_net_inflow_ratio: Some(0.1),
                large_net_inflow: Some(2.0),
                large_net_inflow_ratio: Some(0.2),
                medium_net_inflow: Some(3.0),
                medium_net_inflow_ratio: Some(0.3),
                small_net_inflow: Some(4.0),
                small_net_inflow_ratio: Some(0.4),
                current_volume: Some(10.0),
                bid_one: Some(1.01),
                ask_one: Some(1.02),
                latest_shares: Some(1_000_000.0),
                free_float_market_cap: Some(900_000.0),
                total_market_cap: Some(1_000_000.0),
                data_date: Some(days_from_civil(2024, 1, 2)),
                update_time: Some(1_704_163_200_000 + 8 * 3_600_000),
                ..spot_row("510300", "ETF A", Some(-0.5))
            },
            SpotRow {
                latest_price: Some(1.20),
                data_date: Some(days_from_civil(2024, 1, 3)),
                update_time: Some(1_704_249_600_000 + 8 * 3_600_000),
                ..spot_row("510500", "ETF B", Some(2.0))
            },
        ])?;

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 37);
        assert!(data.schema().field_with_name("rank").is_err());
        assert_eq!(
            data.schema()
                .field_with_name("iopv")?
                .metadata()
                .get("sharers.column.alias.view.akshare")
                .map(String::as_str),
            Some("IOPV实时估值")
        );

        let batch = first_batch(&data)?;
        let symbols = string_array(batch.column(0))?;
        assert_eq!(symbols.value(0), "510500");
        assert_eq!(symbols.value(1), "510300");

        let data_dates = date32_array(batch.column(35))?;
        assert_eq!(data_dates.value(0), days_from_civil(2024, 1, 3));

        let update_times = timestamp_millis_array(batch.column(36))?;
        assert_eq!(update_times.value(0), 1_704_249_600_000 + 8 * 3_600_000);
        Ok(())
    }

    #[test]
    fn parses_board_name_rows_with_shared_dedicated_schema() -> TestResult {
        let data = BoardRowsParser {
            descriptor: STOCK_BOARD_INDUSTRY_NAME_EM_DESCRIPTOR,
            request_key: "stock_board_industry_name_em:page_size=100".to_owned(),
        }
        .parse_rows(vec![
            SpotRow {
                latest_price: Some(1000.0),
                change: Some(-1.5),
                total_market_cap: Some(100_000_000.0),
                turnover: Some(1.2),
                rising_count: Some(10),
                falling_count: Some(40),
                leading_stock: Some("LeadA".to_owned()),
                leading_stock_pct_change: Some(3.3),
                ..spot_row("BK0001", "BoardA", Some(-0.5))
            },
            SpotRow {
                latest_price: Some(1200.0),
                change: Some(2.5),
                total_market_cap: Some(200_000_000.0),
                turnover: Some(2.2),
                rising_count: Some(30),
                falling_count: Some(20),
                leading_stock: Some("LeadB".to_owned()),
                leading_stock_pct_change: Some(6.6),
                ..spot_row("BK0002", "BoardB", Some(2.0))
            },
        ])?;

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 12);
        assert_eq!(
            data.schema()
                .field_with_name("board_name")?
                .metadata()
                .get("sharers.column.alias.view.akshare")
                .map(String::as_str),
            Some("板块名称")
        );
        assert_eq!(
            data.schema()
                .field_with_name("rank")?
                .metadata()
                .get("sharers.column.alias.view.akshare")
                .map(String::as_str),
            Some("排名")
        );

        let batch = first_batch(&data)?;
        let ranks = int64_array(batch.column(0))?;
        let names = string_array(batch.column(1))?;
        let codes = string_array(batch.column(2))?;
        let rising = int64_array(batch.column(8))?;
        let leading = string_array(batch.column(10))?;

        assert_eq!(ranks.value(0), 1);
        assert_eq!(names.value(0), "BoardB");
        assert_eq!(codes.value(0), "BK0002");
        assert_eq!(rising.value(0), 30);
        assert_eq!(leading.value(0), "LeadB");
        Ok(())
    }

    #[test]
    fn board_name_endpoint_variants_share_schema_and_use_distinct_filters() -> TestResult {
        assert_eq!(
            StockBoardIndustryNameEm::descriptor().name,
            "stock_board_industry_name_em"
        );
        assert_eq!(
            StockBoardConceptNameEm::descriptor().name,
            "stock_board_concept_name_em"
        );
        assert_eq!(StockBoardIndustryNameEm::schema().id, BOARD_NAME_SCHEMA.id);
        assert_eq!(StockBoardConceptNameEm::schema().id, BOARD_NAME_SCHEMA.id);

        let industry = clist_request(
            ClistRequestSpec {
                url: BOARD_INDUSTRY_CLIST_URL,
                fs: BOARD_INDUSTRY_FS,
                fields: BOARD_NAME_FIELDS,
                fid: "f3",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            1,
            100,
        )?;
        assert!(
            industry
                .query
                .contains(&("fs".to_owned(), BOARD_INDUSTRY_FS.to_owned()))
        );
        assert!(
            industry
                .query
                .contains(&("fid".to_owned(), "f3".to_owned()))
        );

        let concept = clist_request(
            ClistRequestSpec {
                url: BOARD_CONCEPT_CLIST_URL,
                fs: BOARD_CONCEPT_FS,
                fields: BOARD_NAME_FIELDS,
                fid: "f12",
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            1,
            100,
        )?;
        assert!(
            concept
                .query
                .contains(&("fs".to_owned(), BOARD_CONCEPT_FS.to_owned()))
        );
        assert!(
            concept
                .query
                .contains(&("fid".to_owned(), "f12".to_owned()))
        );
        Ok(())
    }

    #[test]
    fn parses_board_constituent_rows_with_dedicated_schema() -> TestResult {
        let data = BoardConstituentRowsParser {
            descriptor: STOCK_BOARD_INDUSTRY_CONS_EM_DESCRIPTOR,
            request_key: "stock_board_industry_cons_em:BK1027:page_size=100".to_owned(),
        }
        .parse_rows(vec![
            SpotRow {
                latest_price: Some(10.0),
                pct_change: Some(2.0),
                change: Some(0.2),
                volume: Some(1000),
                amount: Some(10_000.0),
                amplitude: Some(3.0),
                high: Some(10.5),
                low: Some(9.8),
                open: Some(10.1),
                previous_close: Some(9.8),
                turnover: Some(1.2),
                pe_ttm: Some(12.3),
                pb: Some(1.5),
                ..spot_row("000001", "StockA", None)
            },
            SpotRow {
                latest_price: Some(12.0),
                pct_change: Some(-1.0),
                ..spot_row("000002", "StockB", None)
            },
        ])?;

        assert_eq!(data.num_rows(), 2);
        assert_eq!(data.schema().fields().len(), 16);
        assert_eq!(
            data.schema()
                .field_with_name("rank")?
                .metadata()
                .get("sharers.column.alias.view.akshare")
                .map(String::as_str),
            Some("序号")
        );
        let batch = first_batch(&data)?;
        let ranks = int64_array(batch.column(0))?;
        let symbols = string_array(batch.column(1))?;
        let pct_change = float64_array(batch.column(4))?;

        assert_eq!(ranks.value(0), 1);
        assert_eq!(symbols.value(0), "000001");
        assert_eq!(symbols.value(1), "000002");
        assert_eq!(pct_change.value(0), 2.0);
        Ok(())
    }

    #[test]
    fn board_constituent_endpoints_share_schema_and_request_shape() -> TestResult {
        assert_eq!(
            StockBoardIndustryConsEm::descriptor().name,
            "stock_board_industry_cons_em"
        );
        assert_eq!(
            StockBoardConceptConsEm::descriptor().name,
            "stock_board_concept_cons_em"
        );
        assert_eq!(StockBoardIndustryConsEm::schema().id, BOARD_CONS_SCHEMA.id);
        assert_eq!(StockBoardConceptConsEm::schema().id, BOARD_CONS_SCHEMA.id);
        assert!(is_board_code("BK1027"));
        assert!(!is_board_code("小金属"));

        let fs = "b:BK1027 f:!50";
        let industry = clist_request(
            ClistRequestSpec {
                url: BOARD_CONS_CLIST_URL,
                fs,
                fields: BOARD_CONS_FIELDS,
                fid: BoardSourceKind::Industry.constituent_fid(),
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            1,
            100,
        )?;
        assert_eq!(industry.url.as_str(), BOARD_CONS_CLIST_URL);
        assert!(industry.query.contains(&("fs".to_owned(), fs.to_owned())));
        assert!(
            industry
                .headers
                .contains(&("Referer".to_owned(), EASTMONEY_REFERER.to_owned()))
        );
        assert!(
            industry
                .query
                .contains(&("fid".to_owned(), "f3".to_owned()))
        );

        let concept = clist_request(
            ClistRequestSpec {
                url: BOARD_CONS_CLIST_URL,
                fs,
                fields: BOARD_CONS_FIELDS,
                fid: BoardSourceKind::Concept.constituent_fid(),
                fltt: "2",
                ut: Some(EASTMONEY_CLIST_UT),
                extra_query: &[],
            },
            1,
            100,
        )?;
        assert!(
            concept
                .query
                .contains(&("fid".to_owned(), "f12".to_owned()))
        );
        Ok(())
    }

    #[test]
    fn index_spot_category_maps_to_akshare_request_specs() -> TestResult {
        let category = IndexSpotCategory::from_akshare_symbol("中证系列指数")?;
        assert_eq!(category, IndexSpotCategory::Csi);
        let request = clist_request(category.request_spec(), 1, 100)?;
        assert!(
            request
                .query
                .contains(&("fs".to_owned(), CSI_INDEX_SPOT_FS.to_owned()))
        );
        assert!(
            request
                .query
                .contains(&("wbp2u".to_owned(), "|0|0|0|web".to_owned()))
        );

        let main = clist_request(IndexSpotCategory::Main.request_spec(), 1, 100)?;
        assert!(
            main.query
                .contains(&("fs".to_owned(), MAIN_INDEX_SPOT_FS.to_owned()))
        );
        assert!(main.query.contains(&("fid".to_owned(), "".to_owned())));
        assert!(main.query.contains(&("dect".to_owned(), "1".to_owned())));
        Ok(())
    }
}
