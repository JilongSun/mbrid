//! Dispatch a single stateless request and preserve the original MCP reply.

use std::{sync::Arc, time::Duration};

use futures_util::StreamExt;
use http_body_util::{BodyExt, Limited};
use reqwest::{
    Client, StatusCode, Url,
    header::{self, HeaderMap},
};
use rmcp::model::{
    CallToolRequestMethod, ConstString, JsonRpcVersion2_0, LoggingMessageNotificationMethod,
    ProgressNotificationMethod, ProgressNotificationParam, RequestId,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sse_stream::SseStream;
use thiserror::Error;

use crate::{VERSION, present, request::UpstreamRequest};

// Keep the 16 MiB Streamable HTTP response limit. Reject oversized replies
// rather than returning a partial business value.
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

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

impl ExchangeError {
    pub fn is_timeout(&self) -> bool {
        // The request deadline also applies while reading a JSON body or SSE event.
        let mut cause = std::error::Error::source(self);
        while let Some(error) = cause {
            if error
                .downcast_ref::<reqwest::Error>()
                .is_some_and(reqwest::Error::is_timeout)
            {
                return true;
            }
            cause = error.source();
        }
        false
    }
}

/// A correlated response. An upstream RPC error is a reply, not a transport failure.
#[derive(Serialize)]
pub struct Reply {
    jsonrpc: JsonRpcVersion2_0,
    id: RequestId,
    #[serde(skip)]
    pub kind: ReplyKind,
    #[serde(flatten)]
    pub payload: Payload,
}

pub enum ReplyKind {
    Result,
    ToolError,
    RpcError(i32),
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum Payload {
    Result(Arc<RawValue>),
    Error(Arc<RawValue>),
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
    code: i32,
    #[serde(rename = "message")]
    _message: String,
}

#[derive(Deserialize)]
struct ResultFlags {
    #[serde(default, rename = "isError")]
    is_error: bool,
}

fn is_request_notification(data: &str) -> bool {
    // In particular, id (even null), result and error must all be absent.
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Notification<'a> {
        #[serde(rename = "jsonrpc")]
        _version: JsonRpcVersion2_0,
        method: String,
        #[serde(borrow)]
        params: &'a RawValue,
    }

    let Ok(notification) = serde_json::from_str::<Notification>(data) else {
        return false;
    };
    let params = notification.params.get();
    // Serde also accepts positional arrays for structs; MCP requires objects.
    if !data.trim_ascii_start().starts_with('{') || !params.starts_with('{') {
        return false;
    }
    match notification.method.as_str() {
        #[expect(
            deprecated,
            reason = "MCP 2026-07-28 still defines request-scoped logging"
        )]
        LoggingMessageNotificationMethod::VALUE => {
            serde_json::from_str::<rmcp::model::LoggingMessageNotificationParam>(params).is_ok()
        }
        ProgressNotificationMethod::VALUE => {
            serde_json::from_str::<ProgressNotificationParam>(params).is_ok()
        }
        _ => false,
    }
}

impl Reply {
    fn parse(body: &[u8], id: RequestId, method: &str) -> Result<Self, ExchangeError> {
        if !body.trim_ascii_start().starts_with(b"{") {
            return Err(ExchangeError::InvalidResponse);
        }
        let response: Response =
            serde_json::from_slice(body).map_err(|_| ExchangeError::InvalidResponse)?;
        if response.id.as_ref().is_some_and(|actual| actual != &id) {
            return Err(ExchangeError::UnexpectedId);
        }
        let (payload, kind) = match (response.result, response.error) {
            (Some(result), None) if response.id.is_some() && result.get().starts_with('{') => {
                // Classification is not a prerequisite for forwarding an opaque result.
                let kind = if method == CallToolRequestMethod::VALUE
                    && serde_json::from_str::<ResultFlags>(result.get())
                        .is_ok_and(|flags| flags.is_error)
                {
                    ReplyKind::ToolError
                } else {
                    ReplyKind::Result
                };
                (Payload::Result(result.into()), kind)
            }
            (None, Some(error)) if error.get().starts_with('{') => {
                let rpc = serde_json::from_str::<RpcError>(error.get())
                    .map_err(|_| ExchangeError::InvalidResponse)?;
                (Payload::Error(error.into()), ReplyKind::RpcError(rpc.code))
            }
            _ => return Err(ExchangeError::InvalidResponse),
        };
        Ok(Self {
            jsonrpc: response.jsonrpc,
            id,
            kind,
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

    pub async fn send(&self, request: UpstreamRequest) -> Result<Reply, ExchangeError> {
        let mut post = self
            .client
            .post(self.url.clone())
            .header(header::ACCEPT, "application/json, text/event-stream")
            .header(header::CONTENT_TYPE, "application/json")
            .header("mcp-protocol-version", VERSION.as_str())
            .header("mcp-method", request.method.as_str());
        if let Some(name) = request.name_header {
            post = post.header("mcp-name", name);
        }
        let response = post
            .body(request.body)
            .send()
            .await
            .map_err(|e| ExchangeError::Transport(e.without_url()))?;
        Self::read_reply(response, request.id, &request.method).await
    }

    async fn read_reply(
        response: reqwest::Response,
        id: RequestId,
        method: &str,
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
            let reply = Reply::parse(&bytes, id, method);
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
                if let Some(data) = event.data
                    && !data.is_empty()
                    && !is_request_notification(&data)
                {
                    return Reply::parse(data.as_bytes(), id, method);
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
    fn only_request_notifications_can_precede_a_reply() {
        use serde_json::json;

        let log = json!({
            "jsonrpc": "2.0", "method": "notifications/message",
            "params": {"level": "info", "data": "ok"}
        });
        assert!(is_request_notification(&log.to_string()));
        assert!(is_request_notification(
            r#"{"jsonrpc":"2.0","method":"notifications/progress","params":{"progressToken":"t","progress":1}}"#
        ));
        for (key, value) in [
            ("id", json!(null)),
            ("id", json!(42)),
            ("result", json!({})),
            ("error", json!(null)),
        ] {
            let mut invalid = log.clone();
            invalid[key] = value;
            assert!(!is_request_notification(&invalid.to_string()), "{invalid}");
        }
        for invalid in [
            r#"{"jsonrpc":"1.0","method":"notifications/message","params":{"level":"info","data":"ok"}}"#,
            r#"{"jsonrpc":"2.0","method":"notifications/message","params":{"level":"info"}}"#,
            r#"{"jsonrpc":"2.0","method":"notifications/progress","params":{}}"#,
            r#"{"jsonrpc":"2.0","method":"notifications/tools/list_changed","params":{}}"#,
            r#"{"jsonrpc":"2.0","method":"notifications/message","params":["info",null,"ok"]}"#,
            r#"["2.0","notifications/message",{"level":"info","data":"ok"}]"#,
        ] {
            assert!(!is_request_notification(invalid), "{invalid}");
        }
    }

    #[tokio::test]
    async fn notifications_share_the_response_byte_limit() {
        use sse_stream::{Sse, SseBody};

        // Each event fits on its own. Together they exhaust the budget before the reply.
        let log = format!(
            r#"{{"jsonrpc":"2.0","method":"notifications/message","params":{{"level":"info","data":"{}"}}}}"#,
            "x".repeat(MAX_RESPONSE_BYTES / 16)
        );
        let events = std::iter::repeat_n(Sse::default().data(log), 16)
            .chain([Sse::default().data(r#"{"jsonrpc":"2.0","id":42,"result":{}}"#)])
            .map(Ok::<_, std::convert::Infallible>);
        let body = SseBody::new(futures_util::stream::iter(events));
        let response = http::Response::builder()
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(reqwest::Body::wrap(body))
            .unwrap();
        assert!(matches!(
            HttpUpstream::read_reply(response.into(), RequestId::Number(42), "tools/call").await,
            Err(ExchangeError::Read(_))
        ));
    }

    #[test]
    fn rejects_mismatched_ids_and_ambiguous_replies() {
        let id = RequestId::Number(42);
        for body in [
            r#"{"jsonrpc":"2.0","id":"42","result":{}}"#,
            r#"{"jsonrpc":"2.0","id":43,"error":{"code":-32602,"message":"oops"}}"#,
        ] {
            assert!(matches!(
                Reply::parse(body.as_bytes(), id.clone(), "tools/call"),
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
                Reply::parse(body.as_bytes(), id.clone(), "tools/call"),
                Err(ExchangeError::InvalidResponse)
            ));
        }
    }

    #[tokio::test]
    async fn distinguishes_http_failure_from_rpc_error() {
        let response = |body| {
            http::Response::builder()
                .status(503)
                .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
                .body(body)
                .unwrap()
                .into()
        };
        let id = RequestId::Number(42);
        for body in ["{}", r#"{"jsonrpc":"2.0","id":42,"result":{}}"#] {
            assert!(matches!(
                HttpUpstream::read_reply(response(body), id.clone(), "tools/call").await,
                Err(ExchangeError::Http(StatusCode::SERVICE_UNAVAILABLE))
            ));
        }
        let error = r#"{"jsonrpc":"2.0","id":42,"error":{"code":-32603,"message":"busy"}}"#;
        let reply = HttpUpstream::read_reply(response(error), id, "tools/call")
            .await
            .unwrap();
        assert_eq!(serde_json::to_string(&reply).unwrap(), error);
    }
}
