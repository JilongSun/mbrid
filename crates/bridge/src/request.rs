//! Validate the MCP envelope and routing headers without rebuilding the request body.

use std::sync::Arc;

use base64::{Engine, prelude::BASE64_STANDARD};
use bytes::Bytes;
use reqwest::header::{HeaderMap, HeaderValue};
use rmcp::model::{
    CallToolRequestMethod, ConstString, DiscoverRequestMethod, DiscoverResult,
    GetPromptRequestMethod, Implementation, JsonRpcResponse, JsonRpcVersion2_0,
    ListPromptsRequestMethod, ListResourceTemplatesRequestMethod, ListResourcesRequestMethod,
    ListToolsRequestMethod, PaginatedRequestParams, ReadResourceRequestMethod, RequestId,
    RequestMetaObject, ServerCapabilities,
};
use serde::Deserialize;
use serde_json::value::RawValue;
use thiserror::Error;

use crate::{VERSION, present};

#[derive(Debug, Error)]
pub enum RequestError {
    #[error("invalid JSON")]
    Parse,
    #[error("invalid MCP request")]
    InvalidRequest,
    #[error("unsupported method")]
    UnsupportedMethod(RequestId),
    #[error("invalid MCP parameters")]
    InvalidParams(RequestId),
    #[error("missing or mismatched MCP header: {0}")]
    HeaderMismatch(&'static str),
    #[error("missing or malformed protocol version")]
    MissingProtocolVersion,
    #[error("unsupported protocol version")]
    InvalidProtocolVersion,
    #[error("missing or invalid client capabilities")]
    InvalidClientCapabilities,
    #[error("progress notifications are not supported")]
    ProgressNotSupported,
}

#[derive(Deserialize)]
struct Envelope<'a> {
    #[serde(rename = "jsonrpc")]
    _version: JsonRpcVersion2_0,
    id: RequestId,
    method: String,
    #[serde(borrow)]
    params: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct NamedParams<'a> {
    name: String,
    #[serde(borrow, default, deserialize_with = "present")]
    arguments: Option<&'a RawValue>,
    #[serde(rename = "_meta")]
    meta: Option<RequestMetaObject>,
}

#[derive(Deserialize)]
struct ResourceParams {
    uri: String,
    #[serde(rename = "_meta")]
    meta: Option<RequestMetaObject>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DiscoveryParams {
    #[serde(rename = "_meta")]
    meta: Option<RequestMetaObject>,
}

/// Parse enough to admit a recognizable request before dispatch validation.
pub struct McpRequest {
    id: RequestId,
    method: String,
    name: Option<String>,
    meta: Option<RequestMetaObject>,
    tool_params: Option<Arc<RawValue>>,
    body: Bytes,
}

pub enum PreparedRequest {
    Discover(Box<JsonRpcResponse<DiscoverResult>>),
    Forward(UpstreamRequest),
}

pub struct UpstreamRequest {
    pub(crate) body: Bytes,
    pub(crate) id: RequestId,
    pub(crate) method: String,
    pub(crate) name_header: Option<HeaderValue>,
}

impl McpRequest {
    pub fn id(&self) -> &RequestId {
        &self.id
    }

    pub fn tool_call(&self) -> Option<(&str, Arc<RawValue>)> {
        Some((self.name.as_deref()?, self.tool_params.clone()?))
    }

    pub fn parse(body: Bytes) -> Result<Self, RequestError> {
        let request: Envelope = serde_json::from_slice(&body).map_err(|error| {
            if error.is_syntax() || error.is_eof() {
                RequestError::Parse
            } else {
                RequestError::InvalidRequest
            }
        })?;
        // Serde also accepts positional arrays for structs; MCP requires objects.
        if !body.trim_ascii_start().starts_with(b"{") {
            return Err(RequestError::InvalidRequest);
        }
        let invalid = || RequestError::InvalidParams(request.id.clone());
        let params = || {
            request
                .params
                .filter(|p| p.get().starts_with('{'))
                .ok_or_else(invalid)
        };
        let mut tool_params = None;
        let (name, meta) = match request.method.as_str() {
            CallToolRequestMethod::VALUE | GetPromptRequestMethod::VALUE => {
                let raw = params()?;
                let named: NamedParams = serde_json::from_str(raw.get()).map_err(|_| invalid())?;
                if named.arguments.is_some_and(|v| !v.get().starts_with('{')) {
                    return Err(invalid());
                }
                if request.method == CallToolRequestMethod::VALUE {
                    tool_params = Some(Arc::from(raw.to_owned()));
                }
                (Some(named.name), named.meta)
            }
            ReadResourceRequestMethod::VALUE => {
                let read: ResourceParams =
                    serde_json::from_str(params()?.get()).map_err(|_| invalid())?;
                (Some(read.uri), read.meta)
            }
            ListToolsRequestMethod::VALUE
            | ListPromptsRequestMethod::VALUE
            | ListResourcesRequestMethod::VALUE
            | ListResourceTemplatesRequestMethod::VALUE => {
                let page: PaginatedRequestParams =
                    serde_json::from_str(params()?.get()).map_err(|_| invalid())?;
                (None, page.meta)
            }
            DiscoverRequestMethod::VALUE => {
                let discover: DiscoveryParams =
                    serde_json::from_str(params()?.get()).map_err(|_| invalid())?;
                (None, discover.meta)
            }
            _ => return Err(RequestError::UnsupportedMethod(request.id)),
        };
        Ok(Self {
            id: request.id,
            method: request.method,
            name,
            meta,
            tool_params,
            body,
        })
    }

    pub fn prepare(self, headers: &HeaderMap) -> Result<PreparedRequest, RequestError> {
        let version_header = single_header(headers, "mcp-protocol-version")?;
        let meta = self.meta.ok_or(RequestError::MissingProtocolVersion)?;
        let version = meta
            .protocol_version()
            .ok_or(RequestError::MissingProtocolVersion)?;
        if version_header != version.as_str() {
            return Err(RequestError::HeaderMismatch("mcp-protocol-version"));
        }
        if version != VERSION {
            return Err(RequestError::InvalidProtocolVersion);
        }
        if single_header(headers, "mcp-method")? != self.method.as_str() {
            return Err(RequestError::HeaderMismatch("mcp-method"));
        }
        let name_header = if let Some(name) = self.name {
            let header = single_header(headers, "mcp-name")?;
            if !matches_name(header, &name) {
                return Err(RequestError::HeaderMismatch("mcp-name"));
            }
            Some(header.clone())
        } else {
            None
        };
        if meta.client_capabilities().is_none() {
            return Err(RequestError::InvalidClientCapabilities);
        }
        if meta.contains_key("progressToken") {
            return Err(RequestError::ProgressNotSupported);
        }

        if self.method == DiscoverRequestMethod::VALUE {
            // Report the gateway's capabilities, not the upstream's availability.
            let mut capabilities = ServerCapabilities::default();
            capabilities.tools = Some(Default::default());
            capabilities.prompts = Some(Default::default());
            capabilities.resources = Some(Default::default());
            let result = DiscoverResult::new(vec![VERSION], capabilities)
                .with_server_info(Implementation::new("mbrid", env!("CARGO_PKG_VERSION")));
            return Ok(PreparedRequest::Discover(Box::new(JsonRpcResponse {
                jsonrpc: JsonRpcVersion2_0,
                id: self.id,
                result,
            })));
        }
        Ok(PreparedRequest::Forward(UpstreamRequest {
            id: self.id,
            body: self.body,
            method: self.method,
            name_header,
        }))
    }
}

fn single_header<'a>(
    headers: &'a HeaderMap,
    key: &'static str,
) -> Result<&'a HeaderValue, RequestError> {
    let mut values = headers.get_all(key).iter();
    match (values.next(), values.next()) {
        (Some(value), None) => Ok(value),
        _ => Err(RequestError::HeaderMismatch(key)),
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
