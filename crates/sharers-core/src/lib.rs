//! Core contracts shared by Sharers crates.

pub mod endpoint;
pub mod error;
pub mod market;
pub mod provider;
pub mod schema;
pub mod text;
pub mod transport;

pub use endpoint::{Endpoint, EndpointDescriptor, RequestMeta, StaticSchema, Validate};
pub use error::{Error, ErrorKind, Result};
pub use market::Market;
pub use provider::{AliasNamespace, ProviderId, ViewId};
pub use schema::{ColumnAlias, ColumnSpec, DataTypeSpec, SchemaSpec, UnitSpec};
pub use text::TextKey;
pub use transport::{HttpMethod, Request, ResponseMeta, Transport};
