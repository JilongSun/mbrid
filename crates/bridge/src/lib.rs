//! Stateless MCP exchanges. Business payloads stay in their original JSON form.
//! Progress notifications and schema-derived parameter headers are not supported.

pub mod exchange;
pub mod request;

pub use rmcp::model::{ErrorCode, ErrorData, JsonRpcError, RequestId};
use serde::{Deserialize, Deserializer};

const VERSION: rmcp::model::ProtocolVersion = rmcp::model::ProtocolVersion::V_2026_07_28;

// Keep an explicit JSON null distinct from an absent field.
fn present<'de, D: Deserializer<'de>, T: Deserialize<'de>>(de: D) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}
