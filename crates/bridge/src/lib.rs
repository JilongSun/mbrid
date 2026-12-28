//! MCP protocol bridging and aggregate routing.
//!
//! [`exchange`] preserves the original JSON payloads of a stateless tool call.
//! The older typed routes only retain fields known to rmcp.
//! Tool calls requiring `x-mcp-header` parameter headers are not supported.
//! Progress notifications are not forwarded, so requests carrying a progress
//! token are rejected.

mod aggregate;
pub mod exchange;
mod passthrough;
mod upstream;

pub use aggregate::Aggregate;
pub use passthrough::Passthrough;
use rmcp::model::ErrorData;
pub use rmcp::model::{
    self, CallToolRequestParams, CallToolResponse, GetPromptRequestParams, GetPromptResponse,
    ListPromptsResult, ListResourceTemplatesResult, ListResourcesResult, ListToolsResult,
    PaginatedRequestParams, ReadResourceRequestParams, ReadResourceResponse,
};
use thiserror::Error;
pub use upstream::{ToolCallObserver, ToolCallStep, Upstream};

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
    #[error("the aggregate list does not accept a cursor")]
    InvalidListCursor,
    #[error("could not list upstream catalog for namespace: {namespace}")]
    ListUpstream {
        namespace: String,
        #[source]
        source: Box<BridgeError>,
    },
    #[error("upstream catalog exceeded the {0}-page limit")]
    ListPageLimit(usize),
    #[error("upstream listed a tool with an empty name")]
    EmptyListedToolName,
    #[error("duplicate tool name in aggregate list: {0}")]
    DuplicateListedTool(String),
    #[error("prompt name must have the form namespace__name")]
    InvalidPromptName,
    #[error("resource URI must have the form namespace+scheme:...")]
    InvalidResourceUri,
    #[error("upstream returned an invalid resource URI: {0}")]
    InvalidUpstreamResourceUri(String),
    #[error("upstream listed an invalid or duplicate {0}")]
    InvalidCatalogEntry(&'static str),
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
