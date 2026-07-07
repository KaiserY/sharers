//! Error types.

use thiserror::Error as ThisError;

/// Sharers result type.
pub type Result<T> = std::result::Result<T, Error>;

/// Stable high-level error category.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// Invalid user input or endpoint request parameters.
    InvalidRequest,
    /// Transport failure before a valid provider payload was available.
    Transport,
    /// Provider returned a payload that could not be parsed.
    Parse,
    /// Provider returned an error or incompatible response.
    Provider,
    /// Schema validation failed.
    Schema,
}

/// Sharers error value.
#[derive(Debug, ThisError)]
#[error("{kind:?}: {message}")]
pub struct Error {
    /// Error category.
    pub kind: ErrorKind,
    /// Human-readable message.
    pub message: String,
}

impl Error {
    /// Create a new error.
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}
