//! Development tasks for Sharers.

use std::collections::BTreeMap;
use std::env;
use std::fmt;
use std::process::Command;

use serde_json::{Number, Value};
use sharers_arrow::DataSet;
use sharers_core::{AliasNamespace, DataTypeSpec, Endpoint, SchemaSpec, StaticSchema, ViewId};
use sharers_polars::polars::prelude::{AnyValue, DataFrame};
use sharers_polars::{DataSetPolarsExt, PolarsExportOptions};
use sharers_providers::eastmoney::{
    Adjust, FundEtfHist, FundEtfSpotEm, FundLofSpotEm, IndexSpotCategory, MinutePeriod, Period,
    StockBjASpotEm, StockBoardConceptConsEm, StockBoardConceptNameEm, StockBoardIndustryConsEm,
    StockBoardIndustryNameEm, StockCyASpotEm, StockKcASpotEm, StockNewASpotEm, StockShASpotEm,
    StockSzASpotEm, StockZhAHist, StockZhAHistMinEm, StockZhASpotEm, StockZhAStEm, StockZhAStopEm,
    StockZhAbComparisonEm, StockZhBSpotEm, StockZhIndexDailyEm, StockZhIndexSpotEm,
};
use sharers_providers::{ReqwestTransport, ReqwestTransportConfig};

const AKSHARE_VIEW: ViewId = ViewId::new("akshare");

type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
struct Error(String);

impl Error {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("compare") => compare(args.collect()).await,
        Some("help") | Some("--help") | Some("-h") | None => {
            print_help();
            Ok(())
        }
        Some(command) => Err(Error::new(format!("unknown xtask command: {command}"))),
    }
}

async fn compare(args: Vec<String>) -> Result<()> {
    let options = CompareOptions::parse(args)?;
    let transport = ReqwestTransport::from_config(ReqwestTransportConfig::http1_only())
        .map_err(|err| Error::new(format!("failed to build transport: {err}")))?;

    let sharers = match options.endpoint {
        EndpointKind::StockZhAHist => {
            let endpoint = StockZhAHist::new(options.symbol.clone())
                .period(parse_period(&options.period)?)
                .date_range(options.start.clone(), options.end.clone())
                .adjust(options.adjust);
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                Some(&options.symbol),
            )?
        }
        EndpointKind::FundEtfHist => {
            let endpoint = FundEtfHist::new(options.symbol.clone())
                .period(parse_period(&options.period)?)
                .date_range(options.start.clone(), options.end.clone())
                .adjust(options.adjust);
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                Some(&options.symbol),
            )?
        }
        EndpointKind::StockZhAHistMinEm => {
            let endpoint = StockZhAHistMinEm::new(options.symbol.clone())
                .period(parse_minute_period(&options.period)?)
                .date_range(options.start.clone(), options.end.clone())
                .adjust(options.adjust);
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockZhIndexDailyEm => {
            let endpoint = StockZhIndexDailyEm::new(options.symbol.clone())
                .date_range(options.start.clone(), options.end.clone());
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockZhASpotEm => {
            let endpoint = StockZhASpotEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockShASpotEm => {
            let endpoint = StockShASpotEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockSzASpotEm => {
            let endpoint = StockSzASpotEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockBjASpotEm => {
            let endpoint = StockBjASpotEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockCyASpotEm => {
            let endpoint = StockCyASpotEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockKcASpotEm => {
            let endpoint = StockKcASpotEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockZhBSpotEm => {
            let endpoint = StockZhBSpotEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockNewASpotEm => {
            let endpoint = StockNewASpotEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockZhAStEm => {
            let endpoint = StockZhAStEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockZhAStopEm => {
            let endpoint = StockZhAStopEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockZhAbComparisonEm => {
            let endpoint = StockZhAbComparisonEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockZhIndexSpotEm => {
            let category = IndexSpotCategory::from_akshare_symbol(&options.symbol)
                .map_err(|err| Error::new(format!("invalid --symbol: {err}")))?;
            let endpoint = StockZhIndexSpotEm::new().category(category);
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::FundLofSpotEm => {
            let endpoint = FundLofSpotEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::FundEtfSpotEm => {
            let endpoint = FundEtfSpotEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockBoardIndustryNameEm => {
            let endpoint = StockBoardIndustryNameEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockBoardConceptNameEm => {
            let endpoint = StockBoardConceptNameEm::new();
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockBoardIndustryConsEm => {
            let endpoint = StockBoardIndustryConsEm::new(options.symbol.clone());
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
        EndpointKind::StockBoardConceptConsEm => {
            let endpoint = StockBoardConceptConsEm::new(options.symbol.clone());
            dataset_to_rows(
                endpoint.fetch(&transport).await.map_err(|err| {
                    Error::new(format!("sharers {} failed: {err}", options.endpoint.name()))
                })?,
                options.endpoint.schema(),
                None,
            )?
        }
    };

    let akshare = fetch_akshare_rows(&options, options.endpoint.schema())?;
    let report = compare_rows(&sharers, &akshare, options.tolerance);
    report.print(options.endpoint.name());

    if report.is_ok() {
        Ok(())
    } else {
        Err(Error::new("comparison failed"))
    }
}

#[derive(Debug, Clone)]
struct CompareOptions {
    endpoint: EndpointKind,
    symbol: String,
    start: String,
    end: String,
    period: String,
    adjust: Adjust,
    python: String,
    tolerance: f64,
}

impl CompareOptions {
    fn parse(args: Vec<String>) -> Result<Self> {
        let mut iter = args.into_iter();
        let first = iter
            .next()
            .ok_or_else(|| Error::new("missing endpoint name after compare"))?;
        if first == "--help" || first == "-h" {
            print_compare_help();
            std::process::exit(0);
        }
        let endpoint = first.parse()?;

        let mut options = Self {
            endpoint,
            symbol: default_symbol(endpoint).to_owned(),
            start: default_start(endpoint).to_owned(),
            end: default_end(endpoint).to_owned(),
            period: default_period(endpoint).to_owned(),
            adjust: Adjust::None,
            python: ".venv/bin/python".to_owned(),
            tolerance: 1e-8,
        };

        while let Some(flag) = iter.next() {
            match flag.as_str() {
                "--symbol" => options.symbol = next_value(&mut iter, "--symbol")?,
                "--start" => options.start = next_value(&mut iter, "--start")?,
                "--end" => options.end = next_value(&mut iter, "--end")?,
                "--period" => options.period = next_value(&mut iter, "--period")?,
                "--adjust" => options.adjust = parse_adjust(&next_value(&mut iter, "--adjust")?)?,
                "--python" => options.python = next_value(&mut iter, "--python")?,
                "--tolerance" => {
                    options.tolerance = next_value(&mut iter, "--tolerance")?
                        .parse()
                        .map_err(|err| Error::new(format!("invalid --tolerance: {err}")))?;
                }
                "--help" | "-h" => {
                    print_compare_help();
                    std::process::exit(0);
                }
                _ => return Err(Error::new(format!("unknown compare flag: {flag}"))),
            }
        }

        Ok(options)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndpointKind {
    StockZhAHist,
    FundEtfHist,
    StockZhAHistMinEm,
    StockZhIndexDailyEm,
    StockZhASpotEm,
    StockShASpotEm,
    StockSzASpotEm,
    StockBjASpotEm,
    StockCyASpotEm,
    StockKcASpotEm,
    StockZhBSpotEm,
    StockNewASpotEm,
    StockZhAStEm,
    StockZhAStopEm,
    StockZhAbComparisonEm,
    StockZhIndexSpotEm,
    FundLofSpotEm,
    FundEtfSpotEm,
    StockBoardIndustryNameEm,
    StockBoardConceptNameEm,
    StockBoardIndustryConsEm,
    StockBoardConceptConsEm,
}

impl EndpointKind {
    const fn name(self) -> &'static str {
        match self {
            Self::StockZhAHist => "stock_zh_a_hist",
            Self::FundEtfHist => "fund_etf_hist_em",
            Self::StockZhAHistMinEm => "stock_zh_a_hist_min_em",
            Self::StockZhIndexDailyEm => "stock_zh_index_daily_em",
            Self::StockZhASpotEm => "stock_zh_a_spot_em",
            Self::StockShASpotEm => "stock_sh_a_spot_em",
            Self::StockSzASpotEm => "stock_sz_a_spot_em",
            Self::StockBjASpotEm => "stock_bj_a_spot_em",
            Self::StockCyASpotEm => "stock_cy_a_spot_em",
            Self::StockKcASpotEm => "stock_kc_a_spot_em",
            Self::StockZhBSpotEm => "stock_zh_b_spot_em",
            Self::StockNewASpotEm => "stock_new_a_spot_em",
            Self::StockZhAStEm => "stock_zh_a_st_em",
            Self::StockZhAStopEm => "stock_zh_a_stop_em",
            Self::StockZhAbComparisonEm => "stock_zh_ab_comparison_em",
            Self::StockZhIndexSpotEm => "stock_zh_index_spot_em",
            Self::FundLofSpotEm => "fund_lof_spot_em",
            Self::FundEtfSpotEm => "fund_etf_spot_em",
            Self::StockBoardIndustryNameEm => "stock_board_industry_name_em",
            Self::StockBoardConceptNameEm => "stock_board_concept_name_em",
            Self::StockBoardIndustryConsEm => "stock_board_industry_cons_em",
            Self::StockBoardConceptConsEm => "stock_board_concept_cons_em",
        }
    }

    fn schema(self) -> &'static SchemaSpec {
        match self {
            Self::StockZhAHist => StockZhAHist::schema(),
            Self::FundEtfHist => FundEtfHist::schema(),
            Self::StockZhAHistMinEm => StockZhAHistMinEm::schema(),
            Self::StockZhIndexDailyEm => StockZhIndexDailyEm::schema(),
            Self::StockZhASpotEm => StockZhASpotEm::schema(),
            Self::StockShASpotEm => StockShASpotEm::schema(),
            Self::StockSzASpotEm => StockSzASpotEm::schema(),
            Self::StockBjASpotEm => StockBjASpotEm::schema(),
            Self::StockCyASpotEm => StockCyASpotEm::schema(),
            Self::StockKcASpotEm => StockKcASpotEm::schema(),
            Self::StockZhBSpotEm => StockZhBSpotEm::schema(),
            Self::StockNewASpotEm => StockNewASpotEm::schema(),
            Self::StockZhAStEm => StockZhAStEm::schema(),
            Self::StockZhAStopEm => StockZhAStopEm::schema(),
            Self::StockZhAbComparisonEm => StockZhAbComparisonEm::schema(),
            Self::StockZhIndexSpotEm => StockZhIndexSpotEm::schema(),
            Self::FundLofSpotEm => FundLofSpotEm::schema(),
            Self::FundEtfSpotEm => FundEtfSpotEm::schema(),
            Self::StockBoardIndustryNameEm => StockBoardIndustryNameEm::schema(),
            Self::StockBoardConceptNameEm => StockBoardConceptNameEm::schema(),
            Self::StockBoardIndustryConsEm => StockBoardIndustryConsEm::schema(),
            Self::StockBoardConceptConsEm => StockBoardConceptConsEm::schema(),
        }
    }
}

impl std::str::FromStr for EndpointKind {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "stock_zh_a_hist" => Ok(Self::StockZhAHist),
            "fund_etf_hist_em" => Ok(Self::FundEtfHist),
            "stock_zh_a_hist_min_em" => Ok(Self::StockZhAHistMinEm),
            "stock_zh_index_daily_em" => Ok(Self::StockZhIndexDailyEm),
            "stock_zh_a_spot_em" => Ok(Self::StockZhASpotEm),
            "stock_sh_a_spot_em" => Ok(Self::StockShASpotEm),
            "stock_sz_a_spot_em" => Ok(Self::StockSzASpotEm),
            "stock_bj_a_spot_em" => Ok(Self::StockBjASpotEm),
            "stock_cy_a_spot_em" => Ok(Self::StockCyASpotEm),
            "stock_kc_a_spot_em" => Ok(Self::StockKcASpotEm),
            "stock_zh_b_spot_em" => Ok(Self::StockZhBSpotEm),
            "stock_new_a_spot_em" => Ok(Self::StockNewASpotEm),
            "stock_zh_a_st_em" => Ok(Self::StockZhAStEm),
            "stock_zh_a_stop_em" => Ok(Self::StockZhAStopEm),
            "stock_zh_ab_comparison_em" => Ok(Self::StockZhAbComparisonEm),
            "stock_zh_index_spot_em" => Ok(Self::StockZhIndexSpotEm),
            "fund_lof_spot_em" => Ok(Self::FundLofSpotEm),
            "fund_etf_spot_em" => Ok(Self::FundEtfSpotEm),
            "stock_board_industry_name_em" => Ok(Self::StockBoardIndustryNameEm),
            "stock_board_concept_name_em" => Ok(Self::StockBoardConceptNameEm),
            "stock_board_industry_cons_em" => Ok(Self::StockBoardIndustryConsEm),
            "stock_board_concept_cons_em" => Ok(Self::StockBoardConceptConsEm),
            _ => Err(Error::new(format!("unsupported endpoint: {value}"))),
        }
    }
}

#[derive(Debug, Clone)]
struct CompareRow {
    values: BTreeMap<&'static str, CompareValue>,
}

#[derive(Debug, Clone, PartialEq)]
enum CompareValue {
    Null,
    Text(String),
    Number(f64),
    Bool(bool),
}

fn dataset_to_rows(
    dataset: DataSet,
    schema: &SchemaSpec,
    fallback_symbol: Option<&str>,
) -> Result<Vec<CompareRow>> {
    let frame = dataset
        .to_polars_with_options(PolarsExportOptions::view_aliases(AKSHARE_VIEW))
        .map_err(|err| Error::new(format!("failed to export Sharers dataset as Polars: {err}")))?;
    polars_frame_to_rows(&frame, schema, fallback_symbol)
}

fn polars_frame_to_rows(
    frame: &DataFrame,
    schema: &SchemaSpec,
    fallback_symbol: Option<&str>,
) -> Result<Vec<CompareRow>> {
    let mut rows = Vec::with_capacity(frame.height());

    for row_index in 0..frame.height() {
        let mut record = BTreeMap::new();
        for column in frame.columns() {
            let value = column.get(row_index).map_err(|err| {
                Error::new(format!(
                    "failed to read Polars column {} row {row_index}: {err}",
                    column.name()
                ))
            })?;
            record.insert(column.name().as_str().to_owned(), any_value_to_json(value)?);
        }
        rows.push(record_to_compare_row(record, schema, fallback_symbol)?);
    }

    Ok(rows)
}

fn any_value_to_json(value: AnyValue<'_>) -> Result<Value> {
    match value {
        AnyValue::Null => Ok(Value::Null),
        AnyValue::Boolean(value) => Ok(Value::Bool(value)),
        AnyValue::String(value) => Ok(Value::String(value.to_owned())),
        AnyValue::StringOwned(value) => Ok(Value::String(value.to_string())),
        AnyValue::Float32(value) => number_to_json(value as f64),
        AnyValue::Float64(value) => number_to_json(value),
        AnyValue::Int8(value) => Ok(Value::Number(Number::from(value))),
        AnyValue::Int16(value) => Ok(Value::Number(Number::from(value))),
        AnyValue::Int32(value) => Ok(Value::Number(Number::from(value))),
        AnyValue::Int64(value) => Ok(Value::Number(Number::from(value))),
        AnyValue::UInt8(value) => Ok(Value::Number(Number::from(value))),
        AnyValue::UInt16(value) => Ok(Value::Number(Number::from(value))),
        AnyValue::UInt32(value) => Ok(Value::Number(Number::from(value))),
        AnyValue::UInt64(value) => Ok(Value::Number(Number::from(value))),
        value => Err(Error::new(format!(
            "unsupported Polars value for compare: {value:?}"
        ))),
    }
}

fn number_to_json(value: f64) -> Result<Value> {
    Number::from_f64(value)
        .map(Value::Number)
        .ok_or_else(|| Error::new(format!("non-finite Polars float value: {value}")))
}

fn fetch_akshare_rows(options: &CompareOptions, schema: &SchemaSpec) -> Result<Vec<CompareRow>> {
    let script = r#"
import argparse
import json
import sys

import akshare as ak
import pandas as pd

parser = argparse.ArgumentParser()
parser.add_argument("--endpoint", required=True)
parser.add_argument("--symbol", required=True)
parser.add_argument("--period", required=True)
parser.add_argument("--start", required=True)
parser.add_argument("--end", required=True)
parser.add_argument("--adjust", required=True)
args = parser.parse_args()

adjust = "" if args.adjust == "none" else args.adjust

if args.endpoint == "stock_zh_a_hist":
    df = ak.stock_zh_a_hist(
        symbol=args.symbol,
        period=args.period,
        start_date=args.start,
        end_date=args.end,
        adjust=adjust,
    )
elif args.endpoint == "fund_etf_hist_em":
    df = ak.fund_etf_hist_em(
        symbol=args.symbol,
        period=args.period,
        start_date=args.start,
        end_date=args.end,
        adjust=adjust,
    )
elif args.endpoint == "stock_zh_index_daily_em":
    df = ak.stock_zh_index_daily_em(
        symbol=args.symbol,
        start_date=args.start,
        end_date=args.end,
    )
elif args.endpoint == "stock_zh_a_hist_min_em":
    df = ak.stock_zh_a_hist_min_em(
        symbol=args.symbol,
        period=args.period,
        start_date=args.start,
        end_date=args.end,
        adjust=adjust,
    )
elif args.endpoint == "stock_zh_a_spot_em":
    df = ak.stock_zh_a_spot_em()
elif args.endpoint == "stock_sh_a_spot_em":
    df = ak.stock_sh_a_spot_em()
elif args.endpoint == "stock_sz_a_spot_em":
    df = ak.stock_sz_a_spot_em()
elif args.endpoint == "stock_bj_a_spot_em":
    df = ak.stock_bj_a_spot_em()
elif args.endpoint == "stock_cy_a_spot_em":
    df = ak.stock_cy_a_spot_em()
elif args.endpoint == "stock_kc_a_spot_em":
    df = ak.stock_kc_a_spot_em()
elif args.endpoint == "stock_zh_b_spot_em":
    df = ak.stock_zh_b_spot_em()
elif args.endpoint == "stock_new_a_spot_em":
    df = ak.stock_new_a_spot_em()
elif args.endpoint == "stock_zh_a_st_em":
    df = ak.stock_zh_a_st_em()
elif args.endpoint == "stock_zh_a_stop_em":
    df = ak.stock_zh_a_stop_em()
elif args.endpoint == "stock_zh_ab_comparison_em":
    df = ak.stock_zh_ab_comparison_em()
elif args.endpoint == "stock_zh_index_spot_em":
    df = ak.stock_zh_index_spot_em(symbol=args.symbol)
elif args.endpoint == "fund_lof_spot_em":
    df = ak.fund_lof_spot_em()
elif args.endpoint == "fund_etf_spot_em":
    df = ak.fund_etf_spot_em()
elif args.endpoint == "stock_board_industry_name_em":
    df = ak.stock_board_industry_name_em()
elif args.endpoint == "stock_board_concept_name_em":
    df = ak.stock_board_concept_name_em()
elif args.endpoint == "stock_board_industry_cons_em":
    df = ak.stock_board_industry_cons_em(symbol=args.symbol)
elif args.endpoint == "stock_board_concept_cons_em":
    df = ak.stock_board_concept_cons_em(symbol=args.symbol)
else:
    raise SystemExit(f"unsupported endpoint: {args.endpoint}")

for column in df.columns:
    if str(column) in ("日期", "数据日期", "date"):
        df[column] = pd.to_datetime(df[column], errors="coerce").dt.strftime("%Y-%m-%d")
    elif str(column) in ("时间", "更新时间", "time"):
        df[column] = pd.to_datetime(df[column], errors="coerce").dt.strftime("%Y-%m-%d %H:%M:%S")
    elif str(column) not in (
        "股票代码", "代码", "symbol", "名称", "name",
        "板块名称", "板块代码", "领涨股票",
        "board_name", "board_code", "leading_stock",
    ):
        df[column] = pd.to_numeric(df[column], errors="coerce")
df = df.where(pd.notnull(df), None)
json.dump(df.to_dict(orient="records"), sys.stdout, ensure_ascii=False, allow_nan=False)
"#;

    let mut command = Command::new(&options.python);
    command
        .arg("-c")
        .arg(script)
        .arg("--endpoint")
        .arg(options.endpoint.name())
        .arg("--symbol")
        .arg(&options.symbol)
        .arg("--period")
        .arg(&options.period)
        .arg("--start")
        .arg(&options.start)
        .arg("--end")
        .arg(&options.end)
        .arg("--adjust")
        .arg(adjust_name(options.adjust));

    let output = command
        .output()
        .map_err(|err| Error::new(format!("failed to run {}: {err}", options.python)))?;

    if !output.status.success() {
        return Err(Error::new(format!(
            "akshare python failed with status {}\n{}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        )));
    }

    let akshare_rows: Vec<BTreeMap<String, Value>> = serde_json::from_slice(&output.stdout)
        .map_err(|err| Error::new(format!("failed to parse akshare JSON: {err}")))?;

    akshare_rows
        .into_iter()
        .map(|row| record_to_compare_row(row, schema, Some(&options.symbol)))
        .collect()
}

fn record_to_compare_row(
    record: BTreeMap<String, Value>,
    schema: &SchemaSpec,
    fallback_symbol: Option<&str>,
) -> Result<CompareRow> {
    let mut values = BTreeMap::new();
    for column in schema.columns {
        let value = match schema_value(&record, schema, column.id) {
            Some(value) => value_to_compare(value, &column.dtype, column.id)?,
            None if column.id == "symbol" => fallback_symbol
                .map(|symbol| CompareValue::Text(symbol.to_owned()))
                .unwrap_or(CompareValue::Null),
            None if column.nullable => CompareValue::Null,
            None => {
                return Err(Error::new(format!(
                    "missing required field {} in compare record",
                    column.id
                )));
            }
        };
        values.insert(column.id, value);
    }

    Ok(CompareRow { values })
}

fn value_to_compare(value: &Value, dtype: &DataTypeSpec, column_id: &str) -> Result<CompareValue> {
    match value {
        Value::Null => Ok(CompareValue::Null),
        Value::Bool(value) => Ok(CompareValue::Bool(*value)),
        Value::Number(value) => value
            .as_f64()
            .map(CompareValue::Number)
            .ok_or_else(|| Error::new(format!("invalid numeric field {column_id}: {value}"))),
        Value::String(value) if value.is_empty() || value == "-" => Ok(CompareValue::Null),
        Value::String(value) => match dtype {
            DataTypeSpec::Float64 | DataTypeSpec::Int64 => value
                .parse::<f64>()
                .map(CompareValue::Number)
                .map_err(|err| Error::new(format!("invalid numeric field {column_id}: {err}"))),
            DataTypeSpec::Date => Ok(CompareValue::Text(normalize_date(value))),
            DataTypeSpec::DateTime => Ok(CompareValue::Text(normalize_datetime(value))),
            DataTypeSpec::Utf8 => Ok(CompareValue::Text(value.to_owned())),
            DataTypeSpec::Boolean => value
                .parse::<bool>()
                .map(CompareValue::Bool)
                .map_err(|err| Error::new(format!("invalid boolean field {column_id}: {err}"))),
        },
        value => Err(Error::new(format!(
            "unsupported field type for {column_id}: {value:?}"
        ))),
    }
}

fn schema_value<'a>(
    record: &'a BTreeMap<String, Value>,
    schema: &SchemaSpec,
    column_id: &str,
) -> Option<&'a Value> {
    let column = schema
        .columns
        .iter()
        .find(|column| column.id == column_id)?;
    record.get(column.name).or_else(|| {
        column
            .aliases
            .iter()
            .filter(|alias| alias.namespace == AliasNamespace::View(AKSHARE_VIEW))
            .find_map(|alias| record.get(alias.name))
    })
}

#[derive(Debug)]
struct CompareReport {
    sharers_rows: usize,
    akshare_rows: usize,
    mismatches: Vec<String>,
}

impl CompareReport {
    fn is_ok(&self) -> bool {
        self.mismatches.is_empty()
    }

    fn print(&self, endpoint: &str) {
        println!("endpoint: {endpoint}");
        println!("sharers rows: {}", self.sharers_rows);
        println!("akshare rows: {}", self.akshare_rows);

        if self.mismatches.is_empty() {
            println!("status: ok");
        } else {
            println!("status: mismatch");
            for mismatch in self.mismatches.iter().take(20) {
                println!("- {mismatch}");
            }
            if self.mismatches.len() > 20 {
                println!("- ... {} more mismatches", self.mismatches.len() - 20);
            }
        }
    }
}

fn compare_rows(sharers: &[CompareRow], akshare: &[CompareRow], tolerance: f64) -> CompareReport {
    let mut mismatches = Vec::new();

    if sharers.len() != akshare.len() {
        mismatches.push(format!(
            "row count differs: sharers={}, akshare={}",
            sharers.len(),
            akshare.len()
        ));
    }

    for (index, (left, right)) in sharers.iter().zip(akshare).enumerate() {
        for (column, left_value) in &left.values {
            match right.values.get(column) {
                Some(right_value) if compare_value_close(left_value, right_value, tolerance) => {}
                Some(right_value) => {
                    mismatches.push(format!(
                        "row {index} {column} differs: sharers={left_value:?}, akshare={right_value:?}"
                    ));
                }
                None => mismatches.push(format!("row {index} missing AKShare column {column}")),
            }
        }
    }

    CompareReport {
        sharers_rows: sharers.len(),
        akshare_rows: akshare.len(),
        mismatches,
    }
}

fn compare_value_close(left: &CompareValue, right: &CompareValue, tolerance: f64) -> bool {
    match (left, right) {
        (CompareValue::Null, CompareValue::Null) => true,
        (CompareValue::Number(left), CompareValue::Number(right)) => {
            let abs = (left - right).abs();
            let rel = abs / left.abs().max(right.abs()).max(1.0);
            abs <= tolerance || rel <= tolerance
        }
        (CompareValue::Text(left), CompareValue::Text(right)) => left == right,
        (CompareValue::Bool(left), CompareValue::Bool(right)) => left == right,
        _ => false,
    }
}

fn normalize_date(value: &str) -> String {
    value
        .split_once('T')
        .map_or(value, |(date, _)| date)
        .to_owned()
}

fn normalize_datetime(value: &str) -> String {
    let without_fraction = value
        .split_once('.')
        .map_or(value, |(datetime, _)| datetime);
    without_fraction
        .split_once('+')
        .map_or(without_fraction, |(datetime, _)| datetime)
        .replace('T', " ")
}

fn next_value(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<String> {
    iter.next()
        .ok_or_else(|| Error::new(format!("missing value for {flag}")))
}

fn parse_period(value: &str) -> Result<Period> {
    match value {
        "daily" => Ok(Period::Daily),
        "weekly" => Ok(Period::Weekly),
        "monthly" => Ok(Period::Monthly),
        _ => Err(Error::new(format!("invalid period: {value}"))),
    }
}

fn parse_minute_period(value: &str) -> Result<MinutePeriod> {
    match value {
        "5" => Ok(MinutePeriod::Five),
        "15" => Ok(MinutePeriod::Fifteen),
        "30" => Ok(MinutePeriod::Thirty),
        "60" => Ok(MinutePeriod::Sixty),
        _ => Err(Error::new(format!(
            "invalid minute period: {value}; expected 5, 15, 30, or 60"
        ))),
    }
}

fn parse_adjust(value: &str) -> Result<Adjust> {
    match value {
        "none" | "" => Ok(Adjust::None),
        "qfq" => Ok(Adjust::Qfq),
        "hfq" => Ok(Adjust::Hfq),
        _ => Err(Error::new(format!("invalid adjust: {value}"))),
    }
}

fn adjust_name(adjust: Adjust) -> &'static str {
    match adjust {
        Adjust::None => "none",
        Adjust::Qfq => "qfq",
        Adjust::Hfq => "hfq",
    }
}

const fn default_symbol(endpoint: EndpointKind) -> &'static str {
    match endpoint {
        EndpointKind::StockZhAHist => "000001",
        EndpointKind::FundEtfHist => "510300",
        EndpointKind::StockZhAHistMinEm => "000001",
        EndpointKind::StockZhIndexDailyEm => "csi931151",
        EndpointKind::StockZhASpotEm
        | EndpointKind::StockShASpotEm
        | EndpointKind::StockSzASpotEm
        | EndpointKind::StockBjASpotEm
        | EndpointKind::StockCyASpotEm
        | EndpointKind::StockKcASpotEm
        | EndpointKind::StockZhBSpotEm
        | EndpointKind::StockNewASpotEm
        | EndpointKind::StockZhAStEm
        | EndpointKind::StockZhAStopEm
        | EndpointKind::StockZhAbComparisonEm
        | EndpointKind::FundEtfSpotEm
        | EndpointKind::StockBoardIndustryNameEm
        | EndpointKind::StockBoardConceptNameEm => "",
        EndpointKind::StockZhIndexSpotEm => "上证系列指数",
        EndpointKind::FundLofSpotEm => "",
        EndpointKind::StockBoardIndustryConsEm => "互联网服务",
        EndpointKind::StockBoardConceptConsEm => "BK0655",
    }
}

const fn default_start(endpoint: EndpointKind) -> &'static str {
    match endpoint {
        EndpointKind::StockZhAHistMinEm => "2024-01-02 09:30:00",
        EndpointKind::StockZhASpotEm
        | EndpointKind::StockShASpotEm
        | EndpointKind::StockSzASpotEm
        | EndpointKind::StockBjASpotEm
        | EndpointKind::StockCyASpotEm
        | EndpointKind::StockKcASpotEm
        | EndpointKind::StockZhBSpotEm
        | EndpointKind::StockNewASpotEm
        | EndpointKind::StockZhAStEm
        | EndpointKind::StockZhAStopEm
        | EndpointKind::StockZhAbComparisonEm
        | EndpointKind::StockZhIndexSpotEm
        | EndpointKind::FundLofSpotEm
        | EndpointKind::FundEtfSpotEm
        | EndpointKind::StockBoardIndustryNameEm
        | EndpointKind::StockBoardConceptNameEm
        | EndpointKind::StockBoardIndustryConsEm
        | EndpointKind::StockBoardConceptConsEm => "",
        _ => "20240101",
    }
}

const fn default_end(endpoint: EndpointKind) -> &'static str {
    match endpoint {
        EndpointKind::StockZhAHistMinEm => "2024-01-02 15:00:00",
        EndpointKind::StockZhASpotEm
        | EndpointKind::StockShASpotEm
        | EndpointKind::StockSzASpotEm
        | EndpointKind::StockBjASpotEm
        | EndpointKind::StockCyASpotEm
        | EndpointKind::StockKcASpotEm
        | EndpointKind::StockZhBSpotEm
        | EndpointKind::StockNewASpotEm
        | EndpointKind::StockZhAStEm
        | EndpointKind::StockZhAStopEm
        | EndpointKind::StockZhIndexSpotEm
        | EndpointKind::FundLofSpotEm
        | EndpointKind::FundEtfSpotEm
        | EndpointKind::StockBoardIndustryNameEm
        | EndpointKind::StockBoardConceptNameEm
        | EndpointKind::StockBoardIndustryConsEm
        | EndpointKind::StockBoardConceptConsEm => "",
        _ => "20240131",
    }
}

const fn default_period(endpoint: EndpointKind) -> &'static str {
    match endpoint {
        EndpointKind::StockZhAHistMinEm => "5",
        EndpointKind::StockZhASpotEm
        | EndpointKind::StockShASpotEm
        | EndpointKind::StockSzASpotEm
        | EndpointKind::StockBjASpotEm
        | EndpointKind::StockCyASpotEm
        | EndpointKind::StockKcASpotEm
        | EndpointKind::StockZhBSpotEm
        | EndpointKind::StockNewASpotEm
        | EndpointKind::StockZhAStEm
        | EndpointKind::StockZhAStopEm
        | EndpointKind::StockZhAbComparisonEm
        | EndpointKind::StockZhIndexSpotEm
        | EndpointKind::FundLofSpotEm
        | EndpointKind::FundEtfSpotEm
        | EndpointKind::StockBoardIndustryNameEm
        | EndpointKind::StockBoardConceptNameEm => "",
        _ => "daily",
    }
}

fn print_help() {
    println!(
        "usage:
  cargo run -p xtask -- compare <endpoint> [options]

commands:
  compare    Compare Sharers output with AKShare output.

endpoints:
  stock_zh_a_hist
  fund_etf_hist_em
  stock_zh_a_hist_min_em
  stock_zh_index_daily_em
  stock_zh_a_spot_em
  stock_sh_a_spot_em
  stock_sz_a_spot_em
  stock_bj_a_spot_em
  stock_cy_a_spot_em
  stock_kc_a_spot_em
  stock_zh_b_spot_em
  stock_new_a_spot_em
  stock_zh_a_st_em
  stock_zh_a_stop_em
  stock_zh_ab_comparison_em
  stock_zh_index_spot_em
  fund_lof_spot_em
  fund_etf_spot_em
  stock_board_industry_name_em
  stock_board_concept_name_em
  stock_board_industry_cons_em
  stock_board_concept_cons_em

run `cargo run -p xtask -- compare --help` for compare options."
    );
}

fn print_compare_help() {
    println!(
        "usage:
  cargo run -p xtask -- compare <endpoint> [options]

options:
  --symbol <code>       Symbol/code/category to fetch. Index spot accepts AKShare categories such as 上证系列指数; spot tables without category ignore this.
  --start <date>        Start date. Daily endpoints use YYYYMMDD; minute endpoints use YYYY-MM-DD HH:MM:SS.
  --end <date>          End date. Daily endpoints use YYYYMMDD; minute endpoints use YYYY-MM-DD HH:MM:SS.
  --period <period>     daily, weekly, monthly for daily endpoints; 5, 15, 30, 60 for minute endpoints. Ignored by spot table endpoints.
  --adjust <adjust>     none, qfq, hfq. Default: none. Ignored by spot table endpoints.
  --python <path>       Python executable. Default: .venv/bin/python.
  --tolerance <float>   Float tolerance. Default: 1e-8."
    );
}
