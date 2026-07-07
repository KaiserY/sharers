//! Provider transport and source payload types.

use std::future::Future;

use bytes::Bytes;
use sharers_core::{Error, ErrorKind, Request, ResponseMeta, Result, Transport};

pub mod eastmoney;

mod number;

/// Raw source payload preserved for parsing, fixtures, and diagnostics.
#[derive(Debug, Clone)]
pub struct SourcePayload {
    /// Raw response body.
    pub body: Bytes,
    /// Response metadata.
    pub meta: ResponseMeta,
}

/// Parser from raw source payload into an endpoint-specific output.
pub trait WireParser {
    /// Parser output.
    type Output;

    /// Parse raw payload.
    fn parse(&self, payload: &SourcePayload) -> Result<Self::Output>;
}

/// Reqwest-backed HTTP transport returning raw bytes.
#[derive(Debug, Clone)]
pub struct ReqwestTransport {
    client: reqwest::Client,
}

/// Reqwest transport configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReqwestTransportConfig {
    /// Force HTTP/1.1 for providers with fragile HTTP/2 behavior.
    pub http1_only: bool,
}

impl ReqwestTransportConfig {
    /// Default production configuration.
    pub const fn new() -> Self {
        Self { http1_only: false }
    }

    /// Configuration used for providers with fragile HTTP/2 behavior.
    pub const fn http1_only() -> Self {
        Self { http1_only: true }
    }
}

impl Default for ReqwestTransportConfig {
    fn default() -> Self {
        Self::new()
    }
}

impl ReqwestTransport {
    /// Create a transport from a reqwest client.
    pub fn new(client: reqwest::Client) -> Self {
        Self { client }
    }

    /// Create a transport from configuration.
    pub fn from_config(config: ReqwestTransportConfig) -> Result<Self> {
        let mut builder = reqwest::Client::builder();
        if config.http1_only {
            builder = builder.http1_only();
        }
        let client = builder
            .build()
            .map_err(|err| Error::new(ErrorKind::Transport, err.to_string()))?;
        Ok(Self::new(client))
    }
}

impl Default for ReqwestTransport {
    fn default() -> Self {
        Self::new(reqwest::Client::new())
    }
}

impl Transport for ReqwestTransport {
    type Body = SourcePayload;

    fn send(
        &self,
        request: Request,
    ) -> impl Future<Output = Result<(ResponseMeta, Self::Body)>> + Send
    where
        Self: Sync,
    {
        async move {
            let mut builder = match request.method {
                sharers_core::HttpMethod::Get => self.client.get(request.url),
                sharers_core::HttpMethod::Post => self.client.post(request.url),
            };

            if !request.query.is_empty() {
                builder = builder.query(&request.query);
            }

            for (key, value) in request.headers {
                builder = builder.header(key, value);
            }

            if let Some(body) = request.body {
                builder = builder.body(body);
            }

            let response = builder
                .send()
                .await
                .map_err(|err| Error::new(ErrorKind::Transport, format!("{err}; debug={err:?}")))?;

            let meta = ResponseMeta {
                status: Some(response.status().as_u16()),
                content_type: response
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned),
            };

            let body = response
                .bytes()
                .await
                .map_err(|err| Error::new(ErrorKind::Transport, format!("{err}; debug={err:?}")))?;

            Ok((meta.clone(), SourcePayload { body, meta }))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http1_only_transport_config_forces_http1() {
        let config = ReqwestTransportConfig::http1_only();

        assert!(config.http1_only);
    }
}
