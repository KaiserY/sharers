//! Provider identifiers.

use serde::{Deserialize, Serialize};

/// Built-in upstream data provider identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ProviderId {
    /// Eastmoney provider family.
    Eastmoney,
    /// Sina provider family.
    Sina,
    /// Tencent provider family.
    Tencent,
    /// Tonghuashun provider family.
    Ths,
}

impl ProviderId {
    /// Stable machine-readable provider id.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Eastmoney => "eastmoney",
            Self::Sina => "sina",
            Self::Tencent => "tencent",
            Self::Ths => "ths",
        }
    }
}

/// External output or compatibility view identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct ViewId {
    id: &'static str,
}

impl ViewId {
    /// Create a stable machine-readable output view id.
    pub const fn new(id: &'static str) -> Self {
        Self { id }
    }

    /// Stable machine-readable view id.
    pub const fn as_str(self) -> &'static str {
        self.id
    }
}

/// Namespace that owns a column alias.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub enum AliasNamespace {
    /// Alias from a real upstream source.
    Source(ProviderId),
    /// Alias from an external output or migration view.
    View(ViewId),
}

impl AliasNamespace {
    /// Stable machine-readable namespace id.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Source(provider) => provider.as_str(),
            Self::View(view) => view.as_str(),
        }
    }
}
