use std::sync::Arc;

use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Path, Request, State},
    http::{HeaderMap, StatusCode, header, uri::Authority},
    response::{IntoResponse, Response},
    routing::post,
};
use mbrid_bridge::{
    ErrorCode, ErrorData, JsonRpcError, RequestId,
    exchange::{ExchangeError, ReplyKind},
    request::{McpRequest, PreparedRequest, RequestError},
};

use super::Registry;
use crate::{Failure, Outcome};

const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

pub(super) fn router(registry: Arc<Registry>) -> Router {
    Router::new()
        .route("/mcp/{mount}/{endpoint}", post(handle))
        .with_state(registry)
}

fn check_http(headers: &HeaderMap) -> Result<(), StatusCode> {
    let host = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .and_then(|host| host.parse::<Authority>().ok())
        .ok_or(StatusCode::BAD_REQUEST)?;
    if headers.contains_key(header::ORIGIN)
        || headers.get_all(header::HOST).iter().count() != 1
        || host.as_str().contains('@')
        || !(host.host().eq_ignore_ascii_case("localhost")
            || matches!(host.host(), "127.0.0.1" | "[::1]"))
    {
        return Err(StatusCode::FORBIDDEN);
    }
    let is_json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/json"));
    if !is_json {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let mut json = false;
    let mut sse = false;
    for media in headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
    {
        let mut parts = media.split(';');
        let media_type = parts.next().unwrap_or_default().trim();
        if parts
            .filter_map(|part| part.split_once('='))
            .any(|(key, value)| {
                key.trim().eq_ignore_ascii_case("q") && value.trim().parse::<f32>() == Ok(0.0)
            })
        {
            continue;
        }
        json |= media_type.eq_ignore_ascii_case("application/json");
        sse |= media_type.eq_ignore_ascii_case("text/event-stream");
    }
    if !json || !sse {
        return Err(StatusCode::NOT_ACCEPTABLE);
    }
    Ok(())
}

async fn handle(
    State(registry): State<Arc<Registry>>,
    Path((mount, endpoint)): Path<(String, String)>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (parts, body) = request.into_parts();
    check_http(&parts.headers)?;
    let bytes = to_bytes(body, MAX_REQUEST_BYTES)
        .await
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    let request = match McpRequest::parse(bytes) {
        Ok(request) => request,
        Err(error) => {
            let (id, code, status) = match &error {
                RequestError::Parse => (None, ErrorCode::PARSE_ERROR, StatusCode::BAD_REQUEST),
                RequestError::UnsupportedMethod(id) => (
                    Some(id.clone()),
                    ErrorCode::METHOD_NOT_FOUND,
                    StatusCode::NOT_FOUND,
                ),
                RequestError::InvalidParams(id) => (
                    Some(id.clone()),
                    ErrorCode::INVALID_PARAMS,
                    StatusCode::BAD_REQUEST,
                ),
                _ => (None, ErrorCode::INVALID_REQUEST, StatusCode::BAD_REQUEST),
            };
            return Ok(rpc_error(id, status, code, error.to_string()));
        }
    };
    let admission = registry.admit(&mount, &endpoint, &request)?;
    let record = admission.record;
    let id = request.id().clone();
    let prepared = match request.prepare(&parts.headers) {
        Ok(PreparedRequest::Discover(reply)) => return Ok(Json(reply).into_response()),
        Ok(PreparedRequest::Forward(request)) => request,
        Err(error) => {
            let (status, code) = match error {
                RequestError::ProgressNotSupported => (StatusCode::OK, ErrorCode::INVALID_PARAMS),
                RequestError::HeaderMismatch(_) => {
                    (StatusCode::BAD_REQUEST, ErrorCode::HEADER_MISMATCH)
                }
                RequestError::InvalidProtocolVersion => (
                    StatusCode::BAD_REQUEST,
                    ErrorCode::UNSUPPORTED_PROTOCOL_VERSION,
                ),
                _ => (StatusCode::BAD_REQUEST, ErrorCode::INVALID_PARAMS),
            };
            let reason = error.to_string();
            let response = rpc_error(Some(id), status, code, reason.clone());
            if let Some(record) = record {
                record.finish(Outcome::Rejected {
                    code: code.0,
                    reason: reason.into(),
                });
            }
            return Ok(response);
        }
    };

    if let Some(record) = &record {
        record.dispatched();
    }
    let result = admission.target.http.send(prepared).await;
    let (response, outcome) = match result {
        Ok(reply) => {
            if let Some(record) = &record {
                record.replied(&reply.payload);
            }
            let outcome = match reply.kind {
                ReplyKind::Result => Outcome::Forwarded,
                ReplyKind::ToolError => Outcome::ToolError,
                ReplyKind::RpcError(code) => Outcome::RpcError { code },
            };
            match serde_json::to_vec(&reply) {
                Ok(bytes) => (
                    ([(header::CONTENT_TYPE, "application/json")], bytes).into_response(),
                    outcome,
                ),
                Err(_) => failed(id, Failure::ResponseEncoding),
            }
        }
        Err(error) => {
            let failure = match error {
                ExchangeError::Http(status) => Failure::UpstreamHttp(status.as_u16()),
                ExchangeError::InvalidResponse => Failure::InvalidUpstreamResponse,
                ExchangeError::UnexpectedId => Failure::UnexpectedResponseId,
                ExchangeError::Uncorrelated(evidence) => {
                    let status = evidence.http_status;
                    if let Some(record) = &record {
                        record.uncorrelated(evidence);
                    }
                    match status {
                        200..=299 => Failure::UnexpectedResponseId,
                        _ => Failure::UpstreamHttp(status),
                    }
                }
                _ if error.is_timeout() => Failure::UpstreamTimeout,
                _ => Failure::UpstreamTransport,
            };
            failed(id, failure)
        }
    };
    if let Some(record) = record {
        record.finish(outcome);
    }
    Ok(response)
}

fn failed(id: RequestId, failure: Failure) -> (Response, Outcome) {
    let response = rpc_error(
        Some(id),
        StatusCode::OK,
        ErrorCode::INTERNAL_ERROR,
        "Gateway could not complete the MCP request".to_owned(),
    );
    (response, Outcome::Failed(failure))
}

fn rpc_error(
    id: Option<RequestId>,
    status: StatusCode,
    code: ErrorCode,
    message: String,
) -> Response {
    let error = ErrorData::new(code, message, None);
    (status, Json(JsonRpcError::new(id, error))).into_response()
}
