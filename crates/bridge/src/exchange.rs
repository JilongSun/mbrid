//! One stateless MCP tool call. Inspect protocol fields without rebuilding
//! arguments, content blocks or RPC error data from a typed model.

use std::time::Duration;

use base64::{Engine, prelude::BASE64_STANDARD};
use bytes::Bytes;
use futures_util::StreamExt;
use http_body_util::{BodyExt, Limited};
use reqwest::{
    Client, StatusCode, Url,
    header::{self, HeaderMap, HeaderValue},
};
use rmcp::model::{
    CallToolRequestMethod, ConstString, JsonRpcVersion2_0, ProtocolVersion, RequestId,
    RequestMetaObject,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;
use sse_stream::SseStream;
use thiserror::Error;

const VERSION: ProtocolVersion = ProtocolVersion::V_2026_07_28;
// Keep the 16 MiB Streamable HTTP response limit. Reject oversized replies
// rather than returning a partial business value.
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum CallError {
    #[error("invalid tools/call request")]
    InvalidRequest,
    #[error("missing or mismatched MCP header: {0}")]
    HeaderMismatch(&'static str),
    #[error("invalid or unsupported protocol version")]
    InvalidProtocolVersion,
    #[error("missing or invalid client capabilities")]
    InvalidClientCapabilities,
    #[error("progress notifications are not supported")]
    ProgressNotSupported,
}

#[derive(Debug, Error)]
pub enum ExchangeError {
    #[error("upstream request failed")]
    Transport(#[source] reqwest::Error),
    #[error("upstream returned HTTP {0}")]
    Http(StatusCode),
    #[error("could not read upstream response")]
    Read(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("upstream returned an invalid response")]
    InvalidResponse,
    #[error("upstream response id does not match the request")]
    UnexpectedId,
}

/// A validated request owns its original body, not the client's HTTP headers.
pub struct ToolCall {
    body: Bytes,
    id: RequestId,
    name_header: HeaderValue,
}

#[derive(Deserialize)]
struct Request<'a> {
    #[serde(rename = "jsonrpc")]
    _version: JsonRpcVersion2_0,
    id: RequestId,
    #[serde(rename = "method")]
    _method: CallToolRequestMethod,
    #[serde(borrow)]
    params: Params<'a>,
}

#[derive(Deserialize)]
struct Params<'a> {
    name: String,
    #[serde(borrow, default, deserialize_with = "present")]
    arguments: Option<&'a RawValue>,
    #[serde(rename = "_meta")]
    meta: RequestMetaObject,
}

// Keep an explicit JSON null distinct from an absent field.
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(de: D) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

impl ToolCall {
    pub fn parse(headers: &HeaderMap, body: Bytes) -> Result<Self, CallError> {
        let request: Request =
            serde_json::from_slice(&body).map_err(|_| CallError::InvalidRequest)?;
        let params = request.params;
        if params
            .arguments
            .is_some_and(|value| !value.get().starts_with('{'))
        {
            return Err(CallError::InvalidRequest);
        }
        if params.meta.protocol_version() != Some(VERSION) {
            return Err(CallError::InvalidProtocolVersion);
        }
        if params.meta.client_capabilities().is_none() {
            return Err(CallError::InvalidClientCapabilities);
        }
        if params.meta.contains_key("progressToken") {
            return Err(CallError::ProgressNotSupported);
        }

        for (key, expected) in [
            ("mcp-protocol-version", VERSION.as_str()),
            ("mcp-method", CallToolRequestMethod::VALUE),
        ] {
            if single_header(headers, key)? != expected {
                return Err(CallError::HeaderMismatch(key));
            }
        }
        let name_header = single_header(headers, "mcp-name")?;
        if !matches_name(name_header, &params.name) {
            return Err(CallError::HeaderMismatch("mcp-name"));
        }
        Ok(Self {
            id: request.id,
            body,
            name_header: name_header.clone(),
        })
    }
}

fn single_header<'a>(
    headers: &'a HeaderMap,
    key: &'static str,
) -> Result<&'a HeaderValue, CallError> {
    let mut values = headers.get_all(key).iter();
    match (values.next(), values.next()) {
        (Some(value), None) => Ok(value),
        _ => Err(CallError::HeaderMismatch(key)),
    }
}

fn matches_name(header: &HeaderValue, expected: &str) -> bool {
    let Ok(value) = header.to_str() else {
        return false;
    };
    match value
        .strip_prefix("=?base64?")
        .and_then(|s| s.strip_suffix("?="))
    {
        Some(encoded) => BASE64_STANDARD
            .decode(encoded)
            .is_ok_and(|name| name == expected.as_bytes()),
        None => value == expected,
    }
}

/// A correlated response. An upstream RPC error is a reply, not a transport failure.
#[derive(Serialize)]
pub struct Reply {
    jsonrpc: JsonRpcVersion2_0,
    id: RequestId,
    #[serde(flatten)]
    pub payload: Payload,
}

#[derive(Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Payload {
    Result(Box<RawValue>),
    Error(Box<RawValue>),
}

#[derive(Deserialize)]
struct Response {
    jsonrpc: JsonRpcVersion2_0,
    id: Option<RequestId>,
    #[serde(default, deserialize_with = "present")]
    result: Option<Box<RawValue>>,
    #[serde(default, deserialize_with = "present")]
    error: Option<Box<RawValue>>,
}

#[derive(Deserialize)]
struct RpcError {
    #[serde(rename = "code")]
    _code: i32,
    #[serde(rename = "message")]
    _message: String,
}

impl Reply {
    fn parse(body: &[u8], id: RequestId) -> Result<Self, ExchangeError> {
        let response: Response =
            serde_json::from_slice(body).map_err(|_| ExchangeError::InvalidResponse)?;
        if response.id.as_ref().is_some_and(|actual| actual != &id) {
            return Err(ExchangeError::UnexpectedId);
        }
        let payload = match (response.result, response.error) {
            (Some(result), None) if response.id.is_some() && result.get().starts_with('{') => {
                Payload::Result(result)
            }
            (None, Some(error)) => {
                serde_json::from_str::<RpcError>(error.get())
                    .map_err(|_| ExchangeError::InvalidResponse)?;
                Payload::Error(error)
            }
            _ => return Err(ExchangeError::InvalidResponse),
        };
        Ok(Self {
            jsonrpc: response.jsonrpc,
            id,
            payload,
        })
    }
}

/// Dispatches one POST without discovery, redirects or automatic retries.
pub struct HttpUpstream {
    client: Client,
    url: Url,
}

impl HttpUpstream {
    pub fn new(url: Url, headers: HeaderMap, timeout: Duration) -> Result<Self, reqwest::Error> {
        let client = Client::builder()
            .default_headers(headers)
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()?;
        Ok(Self { client, url })
    }

    pub async fn send(&self, call: ToolCall) -> Result<Reply, ExchangeError> {
        let response = self
            .client
            .post(self.url.clone())
            .header(header::ACCEPT, "application/json, text/event-stream")
            .header(header::CONTENT_TYPE, "application/json")
            .header("mcp-protocol-version", VERSION.as_str())
            .header("mcp-method", CallToolRequestMethod::VALUE)
            .header("mcp-name", call.name_header)
            .body(call.body)
            .send()
            .await
            .map_err(|e| ExchangeError::Transport(e.without_url()))?;
        Self::read_reply(response, call.id).await
    }

    async fn read_reply(
        response: reqwest::Response,
        id: RequestId,
    ) -> Result<Reply, ExchangeError> {
        let status = response.status();
        let media_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .unwrap_or_default()
            .trim();
        let json = media_type.eq_ignore_ascii_case("application/json");
        let sse = media_type.eq_ignore_ascii_case("text/event-stream");
        let body = Limited::new(reqwest::Body::from(response), MAX_RESPONSE_BYTES);
        if json {
            let bytes = body
                .collect()
                .await
                .map_err(ExchangeError::Read)?
                .to_bytes();
            let reply = Reply::parse(&bytes, id);
            // Error statuses may carry an actual RPC error, but not a successful result.
            if !status.is_success()
                && !reply
                    .as_ref()
                    .is_ok_and(|reply| matches!(reply.payload, Payload::Error(_)))
            {
                return Err(ExchangeError::Http(status));
            }
            return reply;
        }
        if !status.is_success() {
            return Err(ExchangeError::Http(status));
        }
        if sse {
            let mut events = SseStream::new(body.map_err(std::io::Error::other));
            while let Some(event) = events.next().await {
                let event = event.map_err(|e| ExchangeError::Read(Box::new(e)))?;
                if let Some(data) = event.data.filter(|data| !data.is_empty()) {
                    return Reply::parse(data.as_bytes(), id);
                }
            }
        }
        Err(ExchangeError::InvalidResponse)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_mismatched_ids_and_ambiguous_replies() {
        let id = RequestId::Number(42);
        for body in [
            r#"{"jsonrpc":"2.0","id":"42","result":{}}"#,
            r#"{"jsonrpc":"2.0","id":43,"error":{"code":-32602,"message":"oops"}}"#,
        ] {
            assert!(matches!(
                Reply::parse(body.as_bytes(), id.clone()),
                Err(ExchangeError::UnexpectedId)
            ));
        }
        for body in [
            r#"{"jsonrpc":"2.0","result":{}}"#,
            r#"{"jsonrpc":"2.0","id":42,"result":{},"error":null}"#,
            r#"{"jsonrpc":"2.0","id":42,"result":{},"error":{"code":-32602,"message":"oops"}}"#,
            r#"{"jsonrpc":"2.0","id":42,"error":{"data":{}}}"#,
        ] {
            assert!(matches!(
                Reply::parse(body.as_bytes(), id.clone()),
                Err(ExchangeError::InvalidResponse)
            ));
        }
    }

    #[tokio::test]
    async fn distinguishes_http_failure_from_rpc_error() {
        let response = |body| {
            axum::http::Response::builder()
                .status(503)
                .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
                .body(body)
                .unwrap()
                .into()
        };
        let id = RequestId::Number(42);
        for body in ["{}", r#"{"jsonrpc":"2.0","id":42,"result":{}}"#] {
            assert!(matches!(
                HttpUpstream::read_reply(response(body), id.clone()).await,
                Err(ExchangeError::Http(StatusCode::SERVICE_UNAVAILABLE))
            ));
        }
        let error = r#"{"jsonrpc":"2.0","id":42,"error":{"code":-32603,"message":"busy"}}"#;
        let reply = HttpUpstream::read_reply(response(error), id).await.unwrap();
        assert_eq!(serde_json::to_string(&reply).unwrap(), error);
    }
}
