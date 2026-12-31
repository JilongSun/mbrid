//! An append-only admission order with mutable progress, independent of serving.

use std::{
    ops::Range,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use serde_json::value::RawValue;
use thiserror::Error;
use tokio::sync::Notify;

use crate::UncorrelatedError;

/// The upstream payload, before any downstream response encoding.
/// Leave a wildcard arm for future reply kinds.
///
/// ```compile_fail,E0004
/// use mbrid::UpstreamReply;
/// fn is_error(reply: &UpstreamReply) -> bool {
///     match reply {
///         UpstreamReply::Result(_) => false,
///         UpstreamReply::Error(_) => true,
///     }
/// }
/// ```
pub use mbrid_bridge::exchange::Payload as UpstreamReply;

/// Unique within the process, even for instances of the same definition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct InstanceId(u64);

/// Use the ID from an [`ExchangeSummary`] to look up the corresponding exchange.
///
/// ```compile_fail,E0639
/// use mbrid::{ExchangeId, InstanceId};
/// fn make_id(instance: InstanceId) -> ExchangeId {
///     ExchangeId { instance, sequence: 1 }
/// }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct ExchangeId {
    pub instance: InstanceId,
    /// One-based admission order, not completion order or the client's RPC id.
    pub sequence: usize,
}

/// An admission boundary in one instance, not a timestamp.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Mark {
    instance: InstanceId,
    count: usize,
}

/// Why the gateway could not complete an exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Failure {
    UpstreamHttp(u16),
    UpstreamTimeout,
    UpstreamTransport,
    InvalidUpstreamResponse,
    UnexpectedResponseId,
    ResponseEncoding,
    Interrupted,
}

/// A gateway outcome does not prove delivery to the client or remote execution.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    Forwarded,
    ToolError,
    #[non_exhaustive]
    RpcError {
        code: i32,
    },
    #[non_exhaustive]
    Rejected {
        code: i32,
        reason: Arc<str>,
    },
    Failed(Failure),
}

/// All durations are measured from admission with a monotonic clock.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ExchangeSummary {
    pub id: ExchangeId,
    pub endpoint: Arc<str>,
    pub method: &'static str,
    pub tool: Arc<str>,
    pub upstream: Arc<str>,
    pub accepted_at: SystemTime,
    pub dispatched_after: Option<Duration>,
    /// Only a response with a matching RPC ID counts as a reply.
    pub replied_after: Option<Duration>,
    pub duration: Option<Duration>,
    pub outcome: Option<Outcome>,
}

/// A point-in-time view. Parameters, replies and error evidence can contain sensitive data.
#[derive(Clone)]
#[non_exhaustive]
pub struct Exchange {
    pub summary: ExchangeSummary,
    pub params: Arc<RawValue>,
    pub reply: Option<UpstreamReply>,
    /// An upstream error seen on this exchange, not a reply to this call.
    /// When present, both `reply` and [`ExchangeSummary::replied_after`] are absent.
    pub uncorrelated_error: Option<UncorrelatedError>,
}

/// Invalid window boundaries or a gap in the recorded evidence.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ObservationError {
    #[error("observation marks must belong to this instance")]
    ForeignMark,
    #[error("the end mark precedes the begin mark")]
    ReversedMarks,
    #[error("the integrity of the observation records cannot be confirmed")]
    Incomplete,
}

struct Journal {
    id: InstanceId,
    rows: Mutex<Vec<Exchange>>,
    completed: Notify,
}

/// Read access to the instance's in-memory history, including after shutdown.
#[derive(Clone)]
#[non_exhaustive]
pub struct Observations(Arc<Journal>);

impl Observations {
    pub(crate) fn new() -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        Self(Arc::new(Journal {
            id: InstanceId(NEXT_ID.fetch_add(1, Ordering::Relaxed)),
            rows: Mutex::default(),
            completed: Notify::new(),
        }))
    }

    pub(crate) fn id(&self) -> InstanceId {
        self.0.id
    }

    fn rows(&self) -> MutexGuard<'_, Vec<Exchange>> {
        // Keep forwarding and allow inspection after a poisoned write. Readiness
        // must still report the loss of confidence in the journal.
        self.0
            .rows
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    pub fn mark(&self) -> Mark {
        Mark {
            instance: self.id(),
            count: self.rows().len(),
        }
    }

    /// Fix membership to (begin, end], without freezing the state of those calls.
    pub fn between(&self, begin: Mark, end: Mark) -> Result<Window, ObservationError> {
        if begin.instance != self.id() || end.instance != self.id() {
            return Err(ObservationError::ForeignMark);
        }
        if end.count < begin.count {
            return Err(ObservationError::ReversedMarks);
        }
        Ok(Window {
            observations: self.clone(),
            range: begin.count..end.count,
        })
    }

    pub(crate) fn admit(
        &self,
        endpoint: &str,
        upstream: Arc<str>,
        tool: &str,
        params: Arc<RawValue>,
    ) -> Recording {
        let mut rows = self.rows();
        let index = rows.len();
        let start = Instant::now();
        rows.push(Exchange {
            summary: ExchangeSummary {
                id: ExchangeId {
                    instance: self.id(),
                    sequence: index + 1,
                },
                endpoint: Arc::from(endpoint),
                method: "tools/call",
                tool: Arc::from(tool),
                upstream,
                accepted_at: SystemTime::now(),
                dispatched_after: None,
                replied_after: None,
                duration: None,
                outcome: None,
            },
            params,
            reply: None,
            uncorrelated_error: None,
        });
        Recording {
            observations: self.clone(),
            index,
            start,
            outcome: None,
        }
    }
}

/// A fixed set of exchanges whose progress can still change.
#[non_exhaustive]
pub struct Window {
    observations: Observations,
    range: Range<usize>,
}

impl Window {
    pub fn list(&self) -> Vec<ExchangeSummary> {
        self.observations.rows()[self.range.clone()]
            .iter()
            .map(|row| row.summary.clone())
            .collect()
    }

    pub fn get(&self, id: ExchangeId) -> Option<Exchange> {
        let index = id.sequence.checked_sub(1)?;
        if id.instance != self.observations.id() || !self.range.contains(&index) {
            return None;
        }
        Some(self.observations.rows()[index].clone())
    }

    /// Wait for final evidence, not for success. Dropping this future does not cancel requests.
    pub async fn wait_ready(&self) -> Result<(), ObservationError> {
        let mut next = self.range.start;
        loop {
            // Register before checking so a concurrent finish cannot be missed.
            let completed = self.observations.0.completed.notified();
            {
                let rows = self.observations.rows();
                if self.observations.0.rows.is_poisoned() || rows.len() < self.range.end {
                    return Err(ObservationError::Incomplete);
                }
                while next < self.range.end && rows[next].summary.outcome.is_some() {
                    next += 1;
                }
                if next == self.range.end {
                    return Ok(());
                }
            }
            completed.await;
        }
    }
}

pub(crate) struct Recording {
    observations: Observations,
    index: usize,
    start: Instant,
    outcome: Option<Outcome>,
}

impl Recording {
    pub fn dispatched(&self) {
        self.observations.rows()[self.index]
            .summary
            .dispatched_after = Some(self.start.elapsed());
    }

    pub fn replied(&self, reply: &UpstreamReply) {
        let row = &mut self.observations.rows()[self.index];
        row.summary.replied_after = Some(self.start.elapsed());
        row.reply = Some(reply.clone());
    }

    pub fn uncorrelated(&self, error: UncorrelatedError) {
        self.observations.rows()[self.index].uncorrelated_error = Some(error);
    }

    pub fn finish(mut self, outcome: Outcome) {
        self.outcome = Some(outcome);
    }
}

impl Drop for Recording {
    fn drop(&mut self) {
        // Cancellation can drop the HTTP handler at any await point.
        let outcome = self
            .outcome
            .take()
            .unwrap_or(Outcome::Failed(Failure::Interrupted));
        {
            let row = &mut self.observations.rows()[self.index];
            row.summary.duration = Some(self.start.elapsed());
            row.summary.outcome = Some(outcome);
        }
        self.observations.0.completed.notify_waiters();
    }
}
