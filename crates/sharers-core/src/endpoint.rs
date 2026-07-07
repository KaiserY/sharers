//! Endpoint traits.

use std::future::Future;

use crate::{Market, ProviderId, Result, SchemaSpec, TextKey, Transport};

/// Endpoint with a static logical schema.
pub trait StaticSchema {
    /// Stable schema id.
    const SCHEMA_ID: &'static str;
    /// Schema version.
    const SCHEMA_VERSION: u16;

    /// Logical schema specification.
    fn schema() -> &'static SchemaSpec;
}

/// Static endpoint metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndpointDescriptor {
    /// Stable endpoint/interface name.
    pub name: &'static str,
    /// Built-in provider id.
    pub provider: ProviderId,
    /// Market covered by the endpoint.
    pub market: Option<Market>,
    /// Stable schema id.
    pub schema_id: &'static str,
    /// Schema version.
    pub schema_version: u16,
    /// Key used to resolve a localized endpoint title outside core.
    pub title_key: TextKey,
    /// Key used to resolve a localized endpoint description outside core.
    pub description_key: Option<TextKey>,
}

/// Request validation hook.
pub trait Validate {
    /// Validate endpoint request parameters.
    fn validate(&self) -> Result<()>;
}

/// Request metadata for cache keys and diagnostics.
pub trait RequestMeta {
    /// Stable endpoint/interface name.
    fn endpoint_name(&self) -> &'static str;

    /// Stable cache key for this request.
    fn cache_key(&self) -> String;
}

/// Fetchable endpoint.
pub trait Endpoint {
    /// Transport response body expected by this endpoint.
    type Body;
    /// Endpoint output.
    type Output;

    /// Fetch endpoint output through a transport implementation.
    fn fetch<T>(&self, transport: &T) -> impl Future<Output = Result<Self::Output>> + Send
    where
        Self: Sync,
        T: Transport<Body = Self::Body> + Send + Sync;
}
