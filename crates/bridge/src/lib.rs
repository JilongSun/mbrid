//! MCP protocol bridging and aggregate routing.
//!
//! Tool calls are sent only to their selected upstream. Responses use rmcp's
//! protocol types, which do not preserve fields unknown to those types.
//! Tool calls requiring `x-mcp-header` parameter headers are not supported:
//! this implementation does not discover tool schemas. Progress notifications
//! are not forwarded, so calls carrying a progress token are rejected.

use std::collections::HashMap;

pub use rmcp::model;
pub use rmcp::model::{CallToolRequestParams, CallToolResponse};
use rmcp::{
    model::{
        CallToolRequest, CallToolResult, ClientCapabilities, ClientJsonRpcMessage, ClientRequest,
        ErrorData, MetaObject, NumberOrString, ProtocolVersion, ServerJsonRpcMessage, ServerResult,
    },
    transport::{
        StreamableHttpClientTransport, Transport,
        streamable_http_client::StreamableHttpClientTransportConfig,
    },
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum BridgeError {
    #[error("tool name must have the form namespace__name")]
    InvalidToolName,
    #[error("unknown namespace: {0}")]
    UnknownNamespace(String),
    #[error("progress notifications are not supported")]
    ProgressNotSupported,
    #[error("invalid or unsupported protocol version in request metadata")]
    InvalidProtocolVersion,
    #[error("invalid client capabilities in request metadata")]
    InvalidClientCapabilities,
    #[error("upstream transport failed: {0}")]
    Transport(#[source] Box<dyn std::error::Error + Send + Sync>),
    #[error("upstream connection closed before a response")]
    ConnectionClosed,
    #[error("upstream returned a response with an unexpected id")]
    UnexpectedResponseId,
    #[error("upstream returned an unexpected response")]
    UnexpectedResponse,
    #[error("upstream returned an MCP error: {0}")]
    Upstream(ErrorData),
}

/// A namespaced set of upstream MCP endpoints.
#[derive(Debug)]
pub struct Aggregate {
    bindings: HashMap<String, String>,
}

impl Aggregate {
    pub fn new(bindings: HashMap<String, String>) -> Self {
        Self { bindings }
    }

    /// Forward one tool call without performing discovery or listing tools.
    ///
    /// The caller's metadata is preserved, except that missing protocol version
    /// and client capabilities are supplied for the 2026-07-28 protocol.
    pub async fn call_tool(
        &self,
        mut params: CallToolRequestParams,
    ) -> Result<CallToolResponse, BridgeError> {
        let (namespace, name) = params
            .name
            .split_once("__")
            .filter(|(namespace, name)| !namespace.is_empty() && !name.is_empty())
            .ok_or(BridgeError::InvalidToolName)?;
        let uri = self
            .bindings
            .get(namespace)
            .ok_or_else(|| BridgeError::UnknownNamespace(namespace.to_owned()))?;
        params.name = name.to_owned().into();

        let meta = params.meta.get_or_insert_default();
        if meta.0.0.contains_key("progressToken") {
            return Err(BridgeError::ProgressNotSupported);
        }
        let version_key = "io.modelcontextprotocol/protocolVersion";
        if meta.0.0.contains_key(version_key) {
            if meta.protocol_version() != Some(ProtocolVersion::V_2026_07_28) {
                return Err(BridgeError::InvalidProtocolVersion);
            }
        } else {
            meta.set_protocol_version(ProtocolVersion::V_2026_07_28);
        }
        let capabilities_key = "io.modelcontextprotocol/clientCapabilities";
        if meta.0.0.contains_key(capabilities_key) {
            if meta.client_capabilities().is_none() {
                return Err(BridgeError::InvalidClientCapabilities);
            }
        } else {
            meta.set_client_capabilities(ClientCapabilities::default());
        }

        let config = StreamableHttpClientTransportConfig::with_uri(uri.clone())
            .reinit_on_expired_session(false);
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|error| BridgeError::Transport(Box::new(error)))?;
        let mut transport = StreamableHttpClientTransport::with_client(client, config);
        let id = NumberOrString::Number(1);
        let request = ClientRequest::CallToolRequest(CallToolRequest::new(params));
        transport
            .send(ClientJsonRpcMessage::request(request, id.clone()))
            .await
            .map_err(|error| BridgeError::Transport(Box::new(error)))?;
        let response = transport
            .receive()
            .await
            .ok_or(BridgeError::ConnectionClosed);
        transport
            .close()
            .await
            .map_err(|error| BridgeError::Transport(Box::new(error)))?;

        match response? {
            ServerJsonRpcMessage::Response(response) if response.id == id => {
                match response.result {
                    ServerResult::CallToolResult(result) => Ok(CallToolResponse::Complete(result)),
                    ServerResult::InputRequiredResult(result) => {
                        Ok(CallToolResponse::InputRequired(result))
                    }
                    ServerResult::CreateTaskResult(result) => Ok(CallToolResponse::Task(result)),
                    ServerResult::EmptyResult(_) => {
                        let mut result = CallToolResult::default();
                        result.result_type = None;
                        Ok(CallToolResponse::Complete(result))
                    }
                    ServerResult::TaskAckResult(ack) => {
                        let mut result = CallToolResult::default();
                        result.result_type = Some(ack.result_type);
                        result.meta = ack.meta;
                        Ok(CallToolResponse::Complete(result))
                    }
                    ServerResult::CustomResult(custom) => {
                        let object = custom
                            .0
                            .as_object()
                            .ok_or(BridgeError::UnexpectedResponse)?;
                        let meta = object
                            .get("_meta")
                            .and_then(|value| value.as_object())
                            .filter(|_| object.len() == 1)
                            .ok_or(BridgeError::UnexpectedResponse)?;
                        let mut result = CallToolResult::default();
                        result.result_type = None;
                        result.meta = Some(MetaObject(meta.clone()));
                        Ok(CallToolResponse::Complete(result))
                    }
                    _ => Err(BridgeError::UnexpectedResponse),
                }
            }
            ServerJsonRpcMessage::Error(error)
                if error.id.as_ref().is_none_or(|value| *value == id) =>
            {
                Err(BridgeError::Upstream(error.error))
            }
            ServerJsonRpcMessage::Response(_) | ServerJsonRpcMessage::Error(_) => {
                Err(BridgeError::UnexpectedResponseId)
            }
            _ => Err(BridgeError::UnexpectedResponse),
        }
    }
}
