//! Logical schema declarations.

use serde::{Deserialize, Serialize};

use crate::{AliasNamespace, ProviderId, TextKey, ViewId};

/// Logical data type independent of concrete Arrow arrays.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataTypeSpec {
    /// UTF-8 string.
    Utf8,
    /// 64-bit floating point value.
    Float64,
    /// 64-bit signed integer.
    Int64,
    /// Calendar date.
    Date,
    /// Timestamp with timezone metadata.
    DateTime,
    /// Boolean value.
    Boolean,
}

/// Logical column declaration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ColumnSpec {
    /// Stable canonical field id.
    pub id: &'static str,
    /// Canonical English column name.
    pub name: &'static str,
    /// Logical type.
    pub dtype: DataTypeSpec,
    /// Key used to resolve a localized display label outside core.
    pub label_key: TextKey,
    /// Key used to resolve a localized description outside core.
    pub description_key: Option<TextKey>,
    /// Source or output-view column aliases.
    pub aliases: &'static [ColumnAlias],
    /// Unit metadata.
    pub unit: Option<UnitSpec>,
    /// Whether null values are accepted.
    pub nullable: bool,
}

/// Source or output-view column alias.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ColumnAlias {
    /// Namespace that owns this alias.
    pub namespace: AliasNamespace,
    /// Alias as it appears in the source or output view.
    pub name: &'static str,
}

impl ColumnAlias {
    /// Create an alias in an explicit namespace.
    pub const fn new(namespace: AliasNamespace, name: &'static str) -> Self {
        Self { namespace, name }
    }

    /// Create an upstream source alias.
    pub const fn source(provider: ProviderId, name: &'static str) -> Self {
        Self::new(AliasNamespace::Source(provider), name)
    }

    /// Create an output-view alias.
    pub const fn view(view: ViewId, name: &'static str) -> Self {
        Self::new(AliasNamespace::View(view), name)
    }
}

impl ColumnSpec {
    /// Return the first alias in a namespace.
    pub fn first_alias(&self, namespace: AliasNamespace) -> Option<&'static str> {
        self.aliases
            .iter()
            .find(|alias| alias.namespace == namespace)
            .map(|alias| alias.name)
    }

    /// Return the first source alias for a provider.
    pub fn first_source_alias(&self, provider: ProviderId) -> Option<&'static str> {
        self.first_alias(AliasNamespace::Source(provider))
    }

    /// Return the first output-view alias for a view.
    pub fn first_view_alias(&self, view: ViewId) -> Option<&'static str> {
        self.first_alias(AliasNamespace::View(view))
    }
}

/// Logical unit metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct UnitSpec {
    /// Stable unit identifier.
    pub id: &'static str,
    /// Localized unit label key.
    pub label_key: Option<TextKey>,
}

impl UnitSpec {
    /// Create unit metadata.
    pub const fn new(id: &'static str, label_key: Option<TextKey>) -> Self {
        Self { id, label_key }
    }
}

/// Logical table schema declaration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SchemaSpec {
    /// Stable schema id.
    pub id: &'static str,
    /// Schema version.
    pub version: u16,
    /// Columns in output order.
    pub columns: &'static [ColumnSpec],
}

impl SchemaSpec {
    /// Find a column by stable id.
    pub fn column_by_id(&self, id: &str) -> Option<&'static ColumnSpec> {
        self.columns.iter().find(|column| column.id == id)
    }

    /// Find a column by canonical name.
    pub fn column_by_name(&self, name: &str) -> Option<&'static ColumnSpec> {
        self.columns.iter().find(|column| column.name == name)
    }

    /// Find a column by source or output-view alias.
    pub fn column_by_alias(
        &self,
        namespace: AliasNamespace,
        alias_name: &str,
    ) -> Option<&'static ColumnSpec> {
        self.columns.iter().find(|column| {
            column
                .aliases
                .iter()
                .any(|alias| alias.namespace == namespace && alias.name == alias_name)
        })
    }

    /// Find a column by upstream source alias.
    pub fn column_by_source_alias(
        &self,
        provider: ProviderId,
        alias_name: &str,
    ) -> Option<&'static ColumnSpec> {
        self.column_by_alias(AliasNamespace::Source(provider), alias_name)
    }

    /// Find a column by output-view alias.
    pub fn column_by_view_alias(
        &self,
        view: ViewId,
        alias_name: &str,
    ) -> Option<&'static ColumnSpec> {
        self.column_by_alias(AliasNamespace::View(view), alias_name)
    }
}
