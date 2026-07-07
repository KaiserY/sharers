//! Market identifiers.

use serde::{Deserialize, Serialize};

/// Built-in market identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Market {
    /// Mainland China A-share market.
    CnA,
    /// Hong Kong market.
    Hk,
    /// United States market.
    Us,
    /// Global or cross-market data.
    Global,
}
