//! Transport-neutral request and response metadata.

use std::future::Future;

use serde::{Deserialize, Serialize};
use url::Url;

use crate::Result;

/// HTTP method.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpMethod {
    /// GET request.
    Get,
    /// POST request.
    Post,
}

/// Transport-neutral request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    /// HTTP method.
    pub method: HttpMethod,
    /// Target URL.
    pub url: Url,
    /// Query pairs appended by the transport.
    pub query: Vec<(String, String)>,
    /// HTTP headers.
    pub headers: Vec<(String, String)>,
    /// Optional request body.
    pub body: Option<Vec<u8>>,
}

impl Request {
    /// Create a GET request.
    pub fn get(url: Url) -> Self {
        Self {
            method: HttpMethod::Get,
            url,
            query: Vec::new(),
            headers: Vec::new(),
            body: None,
        }
    }

    /// Add a query pair.
    pub fn with_query(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.query.push((key.into(), value.into()));
        self
    }

    /// Add several query pairs.
    pub fn with_query_pairs<I, K, V>(mut self, pairs: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.query.extend(
            pairs
                .into_iter()
                .map(|(key, value)| (key.into(), value.into())),
        );
        self
    }
}

/// Transport response metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseMeta {
    /// HTTP status code when available.
    pub status: Option<u16>,
    /// Content type when available.
    pub content_type: Option<String>,
}

/// Transport boundary.
pub trait Transport {
    /// Response body type.
    type Body;

    /// Send a request and return response metadata plus body.
    fn send(
        &self,
        request: Request,
    ) -> impl Future<Output = Result<(ResponseMeta, Self::Body)>> + Send
    where
        Self: Sync;
}
