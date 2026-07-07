//! Polars integration for Sharers Arrow datasets.

use arrow_array::Array;
use arrow_schema::{DataType, Field};
use chrono::{DateTime, Datelike, NaiveDate};
use polars::prelude::{Column, DataFrame, PolarsError, PolarsResult};
use sharers_arrow::{DataSet, column_alias_metadata_key};
use sharers_core::{AliasNamespace, ProviderId, ViewId};

pub use polars;

/// Extension methods for converting Sharers datasets into Polars dataframes.
///
/// This adapter is an output and parity-test boundary. It intentionally uses
/// safe Polars constructors and may copy data while converting from arrow-rs
/// arrays into Polars columns.
pub trait DataSetPolarsExt {
    /// Convert to a Polars dataframe with canonical Sharers column names.
    fn to_polars(&self) -> PolarsResult<DataFrame>;

    /// Convert to a Polars dataframe with explicit output options.
    fn to_polars_with_options(&self, options: PolarsExportOptions) -> PolarsResult<DataFrame>;
}

impl DataSetPolarsExt for DataSet {
    fn to_polars(&self) -> PolarsResult<DataFrame> {
        self.to_polars_with_options(PolarsExportOptions::default())
    }

    fn to_polars_with_options(&self, options: PolarsExportOptions) -> PolarsResult<DataFrame> {
        let schema = self.schema();
        let mut columns = Vec::with_capacity(schema.fields().len());

        for (column_index, field) in schema.fields().iter().enumerate() {
            let name = polars_field_name(field, &options);
            columns.push(column_to_polars(self, column_index, field, name)?);
        }

        DataFrame::new(self.num_rows(), columns)
    }
}

/// Polars dataframe export options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PolarsExportOptions {
    /// Field naming policy.
    pub field_names: PolarsFieldNames,
    /// Date32 conversion policy.
    pub date32: Date32Output,
}

impl PolarsExportOptions {
    /// Use canonical Sharers field names.
    pub const fn canonical() -> Self {
        Self {
            field_names: PolarsFieldNames::Canonical,
            date32: Date32Output::IsoString,
        }
    }

    /// Use the first alias for a namespace when available.
    pub const fn aliases(namespace: AliasNamespace) -> Self {
        Self {
            field_names: PolarsFieldNames::Aliases { namespace },
            date32: Date32Output::IsoString,
        }
    }

    /// Use the first source alias for a provider when available.
    pub const fn source_aliases(provider: ProviderId) -> Self {
        Self::aliases(AliasNamespace::Source(provider))
    }

    /// Use the first output-view alias for a view when available.
    pub const fn view_aliases(view: ViewId) -> Self {
        Self::aliases(AliasNamespace::View(view))
    }
}

impl Default for PolarsExportOptions {
    fn default() -> Self {
        Self::canonical()
    }
}

/// Polars dataframe field naming policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PolarsFieldNames {
    /// Canonical Sharers field names.
    Canonical,
    /// Source or output-view aliases.
    Aliases {
        /// Namespace whose aliases should be used.
        namespace: AliasNamespace,
    },
}

/// Date32 output policy for Polars compatibility dataframes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Date32Output {
    /// Convert Arrow Date32 values to `YYYY-MM-DD` strings.
    IsoString,
}

fn column_to_polars(
    dataset: &DataSet,
    column_index: usize,
    field: &Field,
    name: &str,
) -> PolarsResult<Column> {
    match field.data_type() {
        DataType::Utf8 => {
            let mut values = Vec::with_capacity(dataset.num_rows());
            for batch in dataset.batches() {
                let array = arrow_array::cast::as_string_array(batch.column(column_index));
                for row in 0..array.len() {
                    values.push((!array.is_null(row)).then(|| array.value(row).to_owned()));
                }
            }
            Ok(Column::new(name.into(), values.as_slice()))
        }
        DataType::Float64 => {
            let mut values = Vec::with_capacity(dataset.num_rows());
            for batch in dataset.batches() {
                let array = arrow_array::cast::as_primitive_array::<arrow_array::types::Float64Type>(
                    batch.column(column_index),
                );
                for row in 0..array.len() {
                    values.push((!array.is_null(row)).then(|| array.value(row)));
                }
            }
            Ok(Column::new(name.into(), values.as_slice()))
        }
        DataType::Int64 => {
            let mut values = Vec::with_capacity(dataset.num_rows());
            for batch in dataset.batches() {
                let array = arrow_array::cast::as_primitive_array::<arrow_array::types::Int64Type>(
                    batch.column(column_index),
                );
                for row in 0..array.len() {
                    values.push((!array.is_null(row)).then(|| array.value(row)));
                }
            }
            Ok(Column::new(name.into(), values.as_slice()))
        }
        DataType::Date32 => {
            let mut values = Vec::with_capacity(dataset.num_rows());
            for batch in dataset.batches() {
                let array = arrow_array::cast::as_primitive_array::<arrow_array::types::Date32Type>(
                    batch.column(column_index),
                );
                for row in 0..array.len() {
                    values.push(if array.is_null(row) {
                        None
                    } else {
                        Some(date32_to_string(array.value(row))?)
                    });
                }
            }
            Ok(Column::new(name.into(), values.as_slice()))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None) => {
            let mut values = Vec::with_capacity(dataset.num_rows());
            for batch in dataset.batches() {
                let array = arrow_array::cast::as_primitive_array::<
                    arrow_array::types::TimestampMillisecondType,
                >(batch.column(column_index));
                for row in 0..array.len() {
                    values.push(if array.is_null(row) {
                        None
                    } else {
                        Some(timestamp_millis_to_string(array.value(row))?)
                    });
                }
            }
            Ok(Column::new(name.into(), values.as_slice()))
        }
        DataType::Boolean => {
            let mut values = Vec::with_capacity(dataset.num_rows());
            for batch in dataset.batches() {
                let array = arrow_array::cast::as_boolean_array(batch.column(column_index));
                for row in 0..array.len() {
                    values.push((!array.is_null(row)).then(|| array.value(row)));
                }
            }
            Ok(Column::new(name.into(), values.as_slice()))
        }
        dtype => Err(PolarsError::ComputeError(
            format!("unsupported Arrow data type for Polars export: {dtype:?}").into(),
        )),
    }
}

fn polars_field_name<'a>(field: &'a Field, options: &PolarsExportOptions) -> &'a str {
    match options.field_names {
        PolarsFieldNames::Canonical => field.name(),
        PolarsFieldNames::Aliases { namespace } => field
            .metadata()
            .get(&column_alias_metadata_key(namespace))
            .and_then(|aliases| aliases.split('|').next())
            .filter(|alias| !alias.is_empty())
            .unwrap_or_else(|| field.name()),
    }
}

fn date32_to_string(days: i32) -> PolarsResult<String> {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).ok_or_else(|| invalid_date32(days))?;
    let date = if days >= 0 {
        epoch.checked_add_days(chrono::Days::new(days as u64))
    } else {
        epoch.checked_sub_days(chrono::Days::new(days.unsigned_abs() as u64))
    }
    .ok_or_else(|| invalid_date32(days))?;

    Ok(format!(
        "{:04}-{:02}-{:02}",
        date.year(),
        date.month(),
        date.day()
    ))
}

fn invalid_date32(days: i32) -> PolarsError {
    PolarsError::ComputeError(format!("invalid Arrow Date32 value: {days}").into())
}

fn timestamp_millis_to_string(value: i64) -> PolarsResult<String> {
    DateTime::from_timestamp_millis(value)
        .map(|timestamp| {
            timestamp
                .naive_utc()
                .format("%Y-%m-%d %H:%M:%S")
                .to_string()
        })
        .ok_or_else(|| {
            PolarsError::ComputeError(
                format!("invalid Arrow Timestamp(Millisecond): {value}").into(),
            )
        })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{
        Date32Array, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
    };
    use arrow_schema::{DataType, Field, Schema};
    use polars::prelude::AnyValue;
    use sharers_core::ViewId;

    use super::*;

    const AKSHARE_VIEW: ViewId = ViewId::new("akshare");

    type TestResult<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

    #[test]
    fn converts_dataset_to_polars_with_canonical_names() -> TestResult {
        let dataset = sample_dataset()?;

        let frame = dataset.to_polars()?;

        assert_eq!(frame.height(), 1);
        assert_eq!(
            frame
                .get_column_names()
                .into_iter()
                .map(|name| name.as_str().to_owned())
                .collect::<Vec<_>>(),
            vec!["date", "symbol", "close", "volume"]
        );
        assert_eq!(cell_string(&frame, "date")?, "2024-01-02");
        assert_eq!(frame.column("close")?.get(0)?.to_string(), "10.2");
        Ok(())
    }

    #[test]
    fn converts_dataset_to_polars_with_view_aliases() -> TestResult {
        let dataset = sample_dataset()?;

        let frame =
            dataset.to_polars_with_options(PolarsExportOptions::view_aliases(AKSHARE_VIEW))?;

        assert_eq!(
            frame
                .get_column_names()
                .into_iter()
                .map(|name| name.as_str().to_owned())
                .collect::<Vec<_>>(),
            vec!["日期", "股票代码", "收盘", "成交量"]
        );
        assert_eq!(cell_string(&frame, "日期")?, "2024-01-02");
        Ok(())
    }

    #[test]
    fn converts_timestamp_millis_to_polars_string_for_compatibility() -> TestResult {
        let schema = Arc::new(Schema::new(vec![field_with_alias(
            "time",
            DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
            "时间",
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(TimestampMillisecondArray::from(vec![
                1_704_188_100_000_i64,
            ]))],
        )?;
        let dataset = DataSet::new(schema, vec![batch])?;

        let frame =
            dataset.to_polars_with_options(PolarsExportOptions::view_aliases(AKSHARE_VIEW))?;

        assert_eq!(cell_string(&frame, "时间")?, "2024-01-02 09:35:00");
        Ok(())
    }

    fn sample_dataset() -> TestResult<DataSet> {
        let schema = Arc::new(Schema::new(vec![
            field_with_alias("date", DataType::Date32, "日期"),
            field_with_alias("symbol", DataType::Utf8, "股票代码"),
            field_with_alias("close", DataType::Float64, "收盘"),
            field_with_alias("volume", DataType::Int64, "成交量"),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Date32Array::from(vec![19_724])),
                Arc::new(StringArray::from(vec!["000001"])),
                Arc::new(Float64Array::from(vec![10.2])),
                Arc::new(Int64Array::from(vec![123_i64])),
            ],
        )?;

        Ok(DataSet::new(schema, vec![batch])?)
    }

    fn field_with_alias(name: &'static str, dtype: DataType, alias: &'static str) -> Field {
        Field::new(name, dtype, true).with_metadata(HashMap::from([(
            column_alias_metadata_key(AliasNamespace::View(AKSHARE_VIEW)),
            alias.to_owned(),
        )]))
    }

    fn cell_string(frame: &DataFrame, column: &str) -> TestResult<String> {
        Ok(match frame.column(column)?.get(0)? {
            AnyValue::String(value) => value.to_owned(),
            AnyValue::StringOwned(value) => value.to_string(),
            value => value.to_string(),
        })
    }
}
