//! Stable text keys for presentation metadata.

use serde::Serialize;

/// Stable key used to resolve localized presentation text outside core.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub struct TextKey(&'static str);

impl TextKey {
    /// Create a static text key.
    pub const fn new(key: &'static str) -> Self {
        Self(key)
    }

    /// Return the key as a string slice.
    pub const fn as_str(self) -> &'static str {
        self.0
    }
}
