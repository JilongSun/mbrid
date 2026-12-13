use std::{
    io::{self, Write},
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use mbrid_bridge::{
    CallToolRequestParams, CallToolResponse, ToolCallStep,
    model::{ContentBlock, ResourceContents, ServerResult},
};
use serde::{Serialize, Serializer, ser::SerializeSeq};
use tokio::sync::broadcast;

use crate::{BridgeError, GatewayError};

const EVENT_CAPACITY: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolCallMode {
    Aggregate,
    Passthrough,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolCallTarget {
    pub upstream_id: String,
    pub tool_name: String,
}

/// A gateway-local observation, not proof of delivery or remote execution.
#[derive(Debug)]
pub struct ToolCallEvent {
    /// Identifies one SDK request within this Gateway instance.
    pub call_id: u64,
    /// Monotonic time since the SDK call began.
    pub elapsed: Duration,
    pub kind: ToolCallEventKind,
}

#[derive(Debug)]
pub enum ToolCallEventKind {
    CallStarted {
        endpoint: String,
        mode: Option<ToolCallMode>,
        tool_name: String,
        arguments: ToolCallPayload,
    },
    /// About to hand the request to the transport, not an acknowledgment.
    DispatchStarted { target: ToolCallTarget },
    /// A JSON-RPC reply associated with this exchange, before result adaptation.
    UpstreamResponded { reply: UpstreamToolCallReply },
    /// The SDK outcome, not confirmation that a downstream client received it.
    CallFinished {
        target: Option<ToolCallTarget>,
        outcome: ToolCallOutcome,
    },
}

#[derive(Debug)]
pub enum UpstreamToolCallReply {
    Result {
        content: ToolCallPayload,
        structured_content: ToolCallPayload,
    },
    RpcError {
        code: i32,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolCallOutcome {
    Complete {
        is_error: bool,
    },
    InputRequired,
    TaskAccepted,
    OtherResult,
    /// The code received from upstream, not a code chosen by a downstream adapter.
    UpstreamRpcError {
        code: i32,
    },
    GatewayFailed {
        stage: ToolCallFailureStage,
        reason: ToolCallFailureReason,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolCallFailureStage {
    Routing,
    RequestPreparation,
    /// An exchange failure does not imply that upstream did not execute the call.
    UpstreamExchange,
    ResponseHandling,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolCallFailureReason {
    UnknownEndpoint,
    InvalidToolName,
    UnknownNamespace,
    ProgressNotSupported,
    InvalidProtocolVersion,
    InvalidClientCapabilities,
    Transport,
    ConnectionClosed,
    UnexpectedResponseId,
    UnexpectedResponse,
    InvalidUpstreamResourceUri,
    Other,
}

#[derive(Debug, PartialEq, Eq)]
pub enum ToolCallPayload {
    Disabled,
    Absent,
    OverLimit,
    EncodingFailed,
    /// A complete UTF-8 JSON diagnostic value, not the raw wire message.
    /// Content previews mark binary blocks without including their data.
    Captured(String),
}

/// Live events only. Calls may interleave, and an incomplete trace is not a call outcome.
pub struct ToolCallSubscription {
    receiver: broadcast::Receiver<Arc<ToolCallEvent>>,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum ToolCallReceiveError {
    #[error("tool call subscriber skipped {skipped} events")]
    Lagged { skipped: u64 },
    #[error("tool call event stream closed")]
    Closed,
}

impl ToolCallSubscription {
    /// After `Lagged`, the next receive resumes with the oldest available event.
    pub async fn recv(&mut self) -> Result<Arc<ToolCallEvent>, ToolCallReceiveError> {
        self.receiver.recv().await.map_err(|error| match error {
            broadcast::error::RecvError::Lagged(skipped) => {
                ToolCallReceiveError::Lagged { skipped }
            }
            broadcast::error::RecvError::Closed => ToolCallReceiveError::Closed,
        })
    }
}

#[derive(Debug)]
pub(crate) struct ToolCallEvents {
    sender: broadcast::Sender<Arc<ToolCallEvent>>,
    next_id: AtomicU64,
    pub(crate) capture_limit: Option<NonZeroUsize>,
}

impl Default for ToolCallEvents {
    fn default() -> Self {
        Self {
            sender: broadcast::Sender::new(EVENT_CAPACITY),
            next_id: AtomicU64::new(1),
            capture_limit: None,
        }
    }
}

impl ToolCallEvents {
    pub(crate) fn subscribe(&self) -> ToolCallSubscription {
        ToolCallSubscription {
            receiver: self.sender.subscribe(),
        }
    }

    pub(crate) fn start(
        &self,
        endpoint: &str,
        mode: Option<ToolCallMode>,
        params: &CallToolRequestParams,
    ) -> ToolCallObservation<'_> {
        let call = ToolCallObservation {
            events: self,
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            started: Instant::now(),
            stage: ToolCallFailureStage::Routing,
            target: None,
        };
        call.publish(|| ToolCallEventKind::CallStarted {
            endpoint: endpoint.to_owned(),
            mode,
            tool_name: params.name.to_string(),
            arguments: capture(self.capture_limit, params.arguments.as_ref()),
        });
        call
    }
}

pub(crate) struct ToolCallObservation<'a> {
    events: &'a ToolCallEvents,
    id: u64,
    started: Instant,
    stage: ToolCallFailureStage,
    target: Option<ToolCallTarget>,
}

impl ToolCallObservation<'_> {
    fn publish(&self, event: impl FnOnce() -> ToolCallEventKind) {
        if self.events.sender.receiver_count() != 0 {
            let event = Arc::new(ToolCallEvent {
                call_id: self.id,
                elapsed: self.started.elapsed(),
                kind: event(),
            });
            // All receivers may unsubscribe between the count check and send.
            let _ = self.events.sender.send(event);
        }
    }

    pub(crate) fn step(&mut self, step: ToolCallStep<'_>) {
        match step {
            ToolCallStep::Routed {
                upstream_id,
                tool_name,
            } => {
                self.stage = ToolCallFailureStage::RequestPreparation;
                self.target = Some(ToolCallTarget {
                    upstream_id: upstream_id.to_owned(),
                    tool_name: tool_name.to_owned(),
                });
            }
            ToolCallStep::DispatchStarted => {
                self.stage = ToolCallFailureStage::UpstreamExchange;
                if let Some(target) = &self.target {
                    self.publish(|| ToolCallEventKind::DispatchStarted {
                        target: target.clone(),
                    });
                }
            }
            ToolCallStep::UpstreamResponded(response) => {
                self.stage = ToolCallFailureStage::ResponseHandling;
                self.publish(|| {
                    let limit = self.events.capture_limit;
                    let reply = match response {
                        Ok(ServerResult::CallToolResult(result)) => UpstreamToolCallReply::Result {
                            content: capture(limit, Some(&ContentPreview(&result.content))),
                            structured_content: capture(limit, result.structured_content.as_ref()),
                        },
                        Ok(_) => UpstreamToolCallReply::Result {
                            content: capture::<ContentPreview<'_>>(limit, None),
                            structured_content: capture::<serde_json::Value>(limit, None),
                        },
                        Err(code) => UpstreamToolCallReply::RpcError { code },
                    };
                    ToolCallEventKind::UpstreamResponded { reply }
                });
            }
        }
    }

    pub(crate) fn finish(&self, result: &Result<CallToolResponse, GatewayError>) {
        self.publish(|| {
            let outcome = match result {
                Ok(CallToolResponse::Complete(result)) => ToolCallOutcome::Complete {
                    is_error: result.is_error == Some(true),
                },
                Ok(CallToolResponse::InputRequired(_)) => ToolCallOutcome::InputRequired,
                Ok(CallToolResponse::Task(_)) => ToolCallOutcome::TaskAccepted,
                Err(GatewayError::Bridge(BridgeError::Upstream(error))) => {
                    ToolCallOutcome::UpstreamRpcError { code: error.code.0 }
                }
                Err(error) => {
                    let reason = failure_reason(error);
                    let stage = match (self.stage, reason) {
                        (
                            ToolCallFailureStage::ResponseHandling,
                            ToolCallFailureReason::Transport,
                        ) => ToolCallFailureStage::UpstreamExchange,
                        (stage, _) => stage,
                    };
                    ToolCallOutcome::GatewayFailed { stage, reason }
                }
                Ok(_) => ToolCallOutcome::OtherResult,
            };
            ToolCallEventKind::CallFinished {
                target: self.target.clone(),
                outcome,
            }
        });
    }
}

fn failure_reason(error: &GatewayError) -> ToolCallFailureReason {
    use ToolCallFailureReason as Reason;

    match error {
        GatewayError::UnknownEndpoint(_) => Reason::UnknownEndpoint,
        GatewayError::Bridge(error) => match error {
            BridgeError::InvalidToolName => Reason::InvalidToolName,
            BridgeError::UnknownNamespace(_) => Reason::UnknownNamespace,
            BridgeError::ProgressNotSupported => Reason::ProgressNotSupported,
            BridgeError::InvalidProtocolVersion => Reason::InvalidProtocolVersion,
            BridgeError::InvalidClientCapabilities => Reason::InvalidClientCapabilities,
            BridgeError::Transport(_) => Reason::Transport,
            BridgeError::ConnectionClosed => Reason::ConnectionClosed,
            BridgeError::UnexpectedResponseId => Reason::UnexpectedResponseId,
            BridgeError::UnexpectedResponse => Reason::UnexpectedResponse,
            BridgeError::InvalidUpstreamResourceUri(_) => Reason::InvalidUpstreamResourceUri,
            _ => Reason::Other,
        },
        _ => Reason::Other,
    }
}

fn capture<T: Serialize>(limit: Option<NonZeroUsize>, value: Option<&T>) -> ToolCallPayload {
    let Some(limit) = limit else {
        return ToolCallPayload::Disabled;
    };
    let Some(value) = value else {
        return ToolCallPayload::Absent;
    };
    let mut writer = CaptureWriter {
        bytes: Vec::new(),
        limit: limit.get(),
        exceeded: false,
    };
    match serde_json::to_writer(&mut writer, value) {
        Ok(()) => match String::from_utf8(writer.bytes) {
            Ok(json) => ToolCallPayload::Captured(json),
            Err(_) => ToolCallPayload::EncodingFailed,
        },
        Err(_) if writer.exceeded => ToolCallPayload::OverLimit,
        Err(_) => ToolCallPayload::EncodingFailed,
    }
}

struct CaptureWriter {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl Write for CaptureWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            self.exceeded = true;
            return Err(io::Error::other("tool call capture exceeds its byte limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct ContentPreview<'a>(&'a [ContentBlock]);

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum PreviewBlock<'a> {
    Text { text: &'a str },
    ResourceLink { uri: &'a str, name: &'a str },
    Resource { uri: &'a str, text: &'a str },
    BinaryOmitted,
    UnsupportedOmitted,
}

impl Serialize for ContentPreview<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(Some(self.0.len()))?;
        for block in self.0 {
            let preview = match block {
                ContentBlock::Text(text) => PreviewBlock::Text { text: &text.text },
                ContentBlock::ResourceLink(link) => PreviewBlock::ResourceLink {
                    uri: &link.uri,
                    name: &link.name,
                },
                ContentBlock::Resource(resource) => match &resource.resource {
                    ResourceContents::TextResourceContents { uri, text, .. } => {
                        PreviewBlock::Resource { uri, text }
                    }
                    ResourceContents::BlobResourceContents { .. } => PreviewBlock::BinaryOmitted,
                    _ => PreviewBlock::UnsupportedOmitted,
                },
                ContentBlock::Image(_) | ContentBlock::Audio(_) => PreviewBlock::BinaryOmitted,
                _ => PreviewBlock::UnsupportedOmitted,
            };
            seq.serialize_element(&preview)?;
        }
        seq.end()
    }
}
