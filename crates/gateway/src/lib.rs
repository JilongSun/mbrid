#![doc = include_str!("../../../README.md")]
#![warn(clippy::exhaustive_enums, clippy::exhaustive_structs)]

mod definition;
mod records;
mod serving;

pub use definition::{
    DefinitionBuilder, DefinitionError, GatewayDefinition, GatewayInstance, Upstream,
};
pub use mbrid_bridge::exchange::{ResponseId, RpcId, UncorrelatedError};
pub use records::{
    Exchange, ExchangeId, ExchangeSummary, Failure, InstanceId, Mark, ObservationError,
    Observations, Outcome, UpstreamReply, Window,
};
pub use serving::{Active, Controller, MountError, Serving};
