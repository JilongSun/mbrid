//! Host-driven MCP environments at `/mcp/{mount}/{endpoint}`.
//! Discovery is local. Catalog pages, tool calls, prompts and resources each
//! go to one upstream. Only `tools/call` is currently recorded in observations.

mod definition;
mod records;
mod serving;

pub use definition::{
    DefinitionBuilder, DefinitionError, GatewayDefinition, GatewayInstance, Upstream,
};
pub use records::{
    Exchange, ExchangeId, ExchangeSummary, Failure, InstanceId, Mark, ObservationError,
    Observations, Outcome, UpstreamReply, Window,
};
pub use serving::{Active, Controller, MountError, Serving};
