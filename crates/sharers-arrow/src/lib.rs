//! Arrow-backed Sharers data structures.

use std::collections::HashMap;
use std::sync::Arc;

pub use arrow_array::builder::{
    Date32Builder, Float64Builder, Int64Builder, StringBuilder, TimestampMillisecondBuilder,
};
pub use arrow_array::{
    Array, ArrayRef, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMillisecondArray,
};
pub use arrow_buffer::Buffer;
pub use arrow_schema::SchemaRef;
use arrow_schema::{DataType, Field, Schema};
use sharers_core::{AliasNamespace, ColumnSpec, DataTypeSpec, EndpointDescriptor, SchemaSpec};

/// Arrow field metadata key containing all column aliases.
pub const COLUMN_ALIASES_METADATA_KEY: &str = "sharers.column.aliases";

/// Arrow field metadata key for aliases from one namespace.
pub fn column_alias_metadata_key(namespace: AliasNamespace) -> String {
    match namespace {
        AliasNamespace::Source(provider) => {
            format!("sharers.column.alias.source.{}", provider.as_str())
        }
        AliasNamespace::View(view) => format!("sharers.column.alias.view.{}", view.as_str()),
    }
}

/// Arrow-backed dataset descriptor.
#[derive(Debug, Clone)]
pub struct DataSetDescriptor {
    /// Static endpoint metadata.
    pub endpoint: EndpointDescriptor,
    /// Stable request cache key.
    pub request_key: String,
}

/// Arrow-backed dataset.
#[derive(Debug, Clone)]
pub struct DataSet {
    descriptor: Option<DataSetDescriptor>,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl DataSet {
    /// Create a dataset from Arrow batches.
    pub fn new(schema: SchemaRef, batches: Vec<RecordBatch>) -> Result<Self, DataSetError> {
        validate_batches(&schema, &batches)?;
        Ok(Self {
            descriptor: None,
            schema,
            batches,
        })
    }

    /// Create a dataset from Arrow batches with descriptor metadata.
    pub fn with_descriptor(
        descriptor: DataSetDescriptor,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    ) -> Result<Self, DataSetError> {
        validate_batches(&schema, &batches)?;
        Ok(Self {
            descriptor: Some(descriptor),
            schema,
            batches,
        })
    }

    /// Dataset descriptor when available.
    pub fn descriptor(&self) -> Option<&DataSetDescriptor> {
        self.descriptor.as_ref()
    }

    /// Arrow schema.
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Clone the Arrow schema reference.
    ///
    /// This only clones the `Arc`; Arrow buffers are not copied.
    pub fn schema_ref(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Record batches.
    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    /// First record batch, if present.
    pub fn first_batch(&self) -> Option<&RecordBatch> {
        self.batches.first()
    }

    /// Total number of rows across batches.
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    /// Whether the dataset has no rows.
    pub fn is_empty(&self) -> bool {
        self.num_rows() == 0
    }

    /// Consume the dataset into its Arrow parts.
    ///
    /// This moves `RecordBatch` values out without copying their Arc-backed
    /// Arrow buffers.
    pub fn into_parts(self) -> (Option<DataSetDescriptor>, SchemaRef, Vec<RecordBatch>) {
        (self.descriptor, self.schema, self.batches)
    }
}

/// Error while constructing an Arrow-backed dataset.
#[derive(Debug, thiserror::Error)]
pub enum DataSetError {
    /// One record batch has a schema that does not match the dataset schema.
    #[error("record batch {batch_index} schema does not match dataset schema")]
    SchemaMismatch {
        /// Batch index.
        batch_index: usize,
    },
}

/// Convert a logical schema spec to an Arrow schema.
pub fn schema_to_arrow(spec: &SchemaSpec) -> SchemaRef {
    Arc::new(Schema::new(
        spec.columns.iter().map(column_to_field).collect::<Vec<_>>(),
    ))
}

fn column_to_field(column: &ColumnSpec) -> Field {
    let mut metadata = HashMap::new();
    metadata.insert("sharers.column.id".to_owned(), column.id.to_owned());
    metadata.insert(
        "sharers.column.label_key".to_owned(),
        column.label_key.as_str().to_owned(),
    );
    if let Some(description_key) = column.description_key {
        metadata.insert(
            "sharers.column.description_key".to_owned(),
            description_key.as_str().to_owned(),
        );
    }
    if !column.aliases.is_empty() {
        metadata.insert(
            COLUMN_ALIASES_METADATA_KEY.to_owned(),
            column
                .aliases
                .iter()
                .map(|alias| {
                    format!(
                        "{}:{}:{}",
                        alias_namespace_kind(alias.namespace),
                        alias.namespace.as_str(),
                        alias.name
                    )
                })
                .collect::<Vec<_>>()
                .join(";"),
        );
        for (index, alias) in column.aliases.iter().enumerate() {
            let namespace = alias.namespace;
            if column
                .aliases
                .iter()
                .take(index)
                .any(|candidate| candidate.namespace == namespace)
            {
                continue;
            }
            let aliases = column
                .aliases
                .iter()
                .filter(|alias| alias.namespace == namespace)
                .map(|alias| alias.name)
                .collect::<Vec<_>>();
            metadata.insert(column_alias_metadata_key(namespace), aliases.join("|"));
        }
    }
    if let Some(unit) = column.unit {
        metadata.insert("sharers.column.unit".to_owned(), unit.id.to_owned());
        if let Some(label_key) = unit.label_key {
            metadata.insert(
                "sharers.column.unit_label_key".to_owned(),
                label_key.as_str().to_owned(),
            );
        }
    }

    Field::new(column.name, dtype_to_arrow(&column.dtype), column.nullable).with_metadata(metadata)
}

const fn alias_namespace_kind(namespace: AliasNamespace) -> &'static str {
    match namespace {
        AliasNamespace::Source(_) => "source",
        AliasNamespace::View(_) => "view",
    }
}

fn dtype_to_arrow(dtype: &DataTypeSpec) -> DataType {
    match dtype {
        DataTypeSpec::Utf8 => DataType::Utf8,
        DataTypeSpec::Float64 => DataType::Float64,
        DataTypeSpec::Int64 => DataType::Int64,
        DataTypeSpec::Date => DataType::Date32,
        DataTypeSpec::DateTime => DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
        DataTypeSpec::Boolean => DataType::Boolean,
    }
}

fn validate_batches(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<(), DataSetError> {
    for (batch_index, batch) in batches.iter().enumerate() {
        let batch_schema = batch.schema();
        if !Arc::ptr_eq(&batch_schema, schema) && batch_schema.as_ref() != schema.as_ref() {
            return Err(DataSetError::SchemaMismatch { batch_index });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Float64Array;

    use super::*;

    type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn consumes_dataset_into_arrow_parts_without_copying_batches() -> TestResult {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "close",
            DataType::Float64,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from(vec![10.2]))],
        )?;
        let original_column = Arc::clone(batch.column(0));
        let data = DataSet::new(schema, vec![batch])?;

        let (_descriptor, _schema, batches) = data.into_parts();

        assert!(Arc::ptr_eq(&original_column, batches[0].column(0)));
        Ok(())
    }

    #[test]
    fn rejects_batch_schema_mismatch() -> TestResult {
        let dataset_schema = Arc::new(Schema::new(vec![Field::new(
            "close",
            DataType::Float64,
            true,
        )]));
        let batch_schema = Arc::new(Schema::new(vec![Field::new(
            "open",
            DataType::Float64,
            true,
        )]));
        let batch =
            RecordBatch::try_new(batch_schema, vec![Arc::new(Float64Array::from(vec![10.2]))])?;

        assert!(matches!(
            DataSet::new(dataset_schema, vec![batch]),
            Err(DataSetError::SchemaMismatch { batch_index: 0 })
        ));
        Ok(())
    }
}
