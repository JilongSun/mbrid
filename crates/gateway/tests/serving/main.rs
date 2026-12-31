mod correlation;
mod fidelity;
mod fixture;
mod protocol;
mod sse;

use std::{pin::pin, time::Duration};

use axum::{http::StatusCode, response::IntoResponse};
use mbrid::{
    DefinitionError, Failure, GatewayDefinition, MountError, ObservationError, Outcome, Upstream,
    UpstreamReply,
};
use serde_json::{Value, json};

use fixture::{Host, assert_pending, body, bounded};

const BOOK: &str = r#"{"book_id":"B-42"}"#;
const DENIED: &str = r#"{"resultType":"complete","isError":true,"content":[],"structuredContent":{"reason":"RENEWAL_LIMIT_REACHED"}}"#;

#[tokio::test]
async fn in_flight_call_becomes_a_verifiable_tool_rejection_after_shutdown() {
    let mut host = Host::start().await;
    let (pending, response) = host.begin_call("renew", BOOK).await;
    let window = host.window();
    let rows = window.list();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.id.instance, host.id);
    assert_eq!(row.id.sequence, 1);
    assert_eq!(&*row.endpoint, "library");
    assert_eq!(&*row.upstream, "catalog");
    assert_eq!(&*row.tool, "renew");
    assert_eq!(row.method, "tools/call");
    assert!(row.dispatched_after.is_some());
    assert!(row.replied_after.is_none());
    assert!(row.outcome.is_none());
    let detail = window.get(row.id).unwrap();
    assert!(detail.reply.is_none());
    let params: Value = serde_json::from_str(detail.params.get()).unwrap();
    assert_eq!(params["arguments"], json!({"book_id": "B-42"}));
    // Dropping one waiter must not cancel the admitted request.
    assert_pending(window.wait_ready()).await;
    let mut ready = pin!(window.wait_ready());
    assert_pending(ready.as_mut()).await;
    pending.result(DENIED);
    bounded(ready).await.unwrap();
    let reply: Value = serde_json::from_str(&response.await.unwrap()).unwrap();
    assert_eq!(
        reply["result"],
        serde_json::from_str::<Value>(DENIED).unwrap()
    );
    host.shutdown().await;

    let detail = window.get(row.id).unwrap();
    assert_eq!(detail.summary.outcome, Some(Outcome::ToolError));
    assert!(detail.summary.replied_after.unwrap() >= row.dispatched_after.unwrap());
    assert!(detail.summary.duration.unwrap() >= detail.summary.replied_after.unwrap());
    assert!(matches!(detail.reply, Some(UpstreamReply::Result(value)) if value.get() == DENIED));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adjacent_windows_follow_admission_order_in_either_completion_order() {
    for second_first in [false, true] {
        let mut host = Host::start().await;
        let r1 = host.begin_call("first", "{}").await;
        let middle = host.observations.mark();
        let r2 = host.begin_call("second", "{}").await;
        let end = host.observations.mark();
        let first = host.observations.between(host.begin, middle).unwrap();
        let second = host.observations.between(middle, end).unwrap();
        let both = host.observations.between(host.begin, end).unwrap();
        let empty = host.observations.between(middle, middle).unwrap();
        bounded(empty.wait_ready()).await.unwrap();
        assert!(empty.list().is_empty());
        let rows = both.list();
        assert_eq!(rows.len(), 2);
        assert_eq!(first.list().len(), 1);
        assert_eq!(second.list().len(), 1);
        assert!(first.get(rows[1].id).is_none());
        assert!(second.get(rows[0].id).is_none());
        assert!(empty.get(rows[0].id).is_none());
        assert!(matches!(
            host.observations.between(end, middle),
            Err(ObservationError::ReversedMarks)
        ));
        let ((early, early_client), early_window, (late, late_client), late_window) =
            if second_first {
                (r2, second, r1, first)
            } else {
                (r1, first, r2, second)
            };
        early.result("{}");
        bounded(early_window.wait_ready()).await.unwrap();
        early_client.await.unwrap();
        assert_eq!(early_window.list()[0].outcome, Some(Outcome::Forwarded));
        assert_pending(late_window.wait_ready()).await;
        assert_pending(both.wait_ready()).await;
        late.result("{}");
        bounded(both.wait_ready()).await.unwrap();
        late_client.await.unwrap();
        let rows = both.list();
        assert_eq!(
            rows.iter().map(|row| row.tool.as_ref()).collect::<Vec<_>>(),
            ["first", "second"]
        );
        host.shutdown().await;
    }
}

#[tokio::test]
async fn http_failure_is_ready_without_a_fabricated_rpc_reply() {
    let mut host = Host::start().await;
    let (pending, response) = host.begin_call("renew", BOOK).await;
    pending
        .release
        .send(StatusCode::SERVICE_UNAVAILABLE.into_response())
        .unwrap();
    let reply: Value = serde_json::from_str(&response.await.unwrap()).unwrap();
    assert_eq!(reply["id"], "client-42");
    assert_eq!(reply["error"]["code"], -32603);
    let window = host.window();
    bounded(window.wait_ready()).await.unwrap();
    let rows = window.list();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(
        row.outcome,
        Some(Outcome::Failed(Failure::UpstreamHttp(503)))
    );
    assert!(row.dispatched_after.is_some());
    assert!(row.replied_after.is_none());
    let detail = window.get(row.id).unwrap();
    assert!(detail.reply.is_none());
    assert!(detail.uncorrelated_error.is_none());
    host.shutdown().await;
}

#[tokio::test]
async fn upstream_deadline_ends_the_exchange_and_releases_the_mount() {
    let mut host = Host::with_timeout(Duration::from_millis(300)).await;
    let (_pending, response) = host.begin_call("renew", BOOK).await;
    host.active.request_stop();
    let window = host.window();
    bounded(host.active.wait_stopped()).await;
    bounded(window.wait_ready()).await.unwrap();
    assert_eq!(
        window.list()[0].outcome,
        Some(Outcome::Failed(Failure::UpstreamTimeout))
    );
    response.await.unwrap();
    host.shutdown().await;
}

#[tokio::test]
async fn stop_closes_admission_then_drains_without_giving_stale_handles_control() {
    let mut host = Host::start().await;
    let next = host.definition.create().unwrap();
    assert_ne!(next.id(), host.id);
    let next_id = next.id();
    let observations = next.observations();
    let begin = observations.mark();
    assert!(matches!(
        observations.between(host.begin, begin),
        Err(ObservationError::ForeignMark)
    ));

    let (pending, client) = host.begin_call("renew", BOOK).await;
    let end = host.observations.mark();
    host.active.request_stop();
    let denied = host.request("late", "{}").send().await.unwrap();
    assert_eq!(denied.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(host.observations.mark(), end);
    let next = match host.controller.mount("a", next).await {
        Err(MountError::Occupied(next)) => next,
        _ => panic!("draining mount was not reserved"),
    };
    assert_pending(host.active.wait_stopped()).await;
    pending.result(DENIED);
    bounded(host.active.wait_stopped()).await;
    client.await.unwrap();
    assert_eq!(
        host.request("gap", "{}").send().await.unwrap().status(),
        StatusCode::NOT_FOUND
    );

    let active = host.controller.mount("a", next).await.unwrap();
    host.active.request_stop();
    bounded(host.active.wait_stopped()).await;
    host.active = active;
    let (pending, client) = host.begin_call("lookup", BOOK).await;
    pending.result("{}");
    client.await.unwrap();
    let new = observations.between(begin, observations.mark()).unwrap();
    let rows = new.list();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id.instance, next_id);
    assert_eq!(rows[0].id.sequence, 1);
    assert_eq!(&*rows[0].tool, "lookup");
    let old = host.observations.clone();
    let start = host.begin;
    host.shutdown().await;

    assert_eq!(old.mark(), end);
    let old = old.between(start, end).unwrap();
    bounded(old.wait_ready()).await.unwrap();
    assert!(old.get(rows[0].id).is_none());
    let original = old.list()[0].id;
    assert!(new.get(original).is_none());
    assert!(
        matches!(old.get(original).unwrap().reply, Some(UpstreamReply::Result(value)) if value.get() == DENIED)
    );
}

#[tokio::test]
async fn validates_mcp_headers_and_metadata_without_dispatch() {
    let host = Host::start().await;
    let old_version = body("renew", BOOK).replace("2026-07-28", "2025-11-25");
    for (request, code) in [
        (
            host.request("renew", BOOK)
                .header("mcp-method", "tools/list"),
            -32020,
        ),
        (
            host.request("renew", BOOK).body(body("lookup", BOOK)),
            -32020,
        ),
        (host.request("renew", BOOK).body(old_version), -32020),
    ] {
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let rpc: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
        assert_eq!(rpc["id"], "client-42");
        assert_eq!(rpc["error"]["code"], code);
    }
    let window = host.window();
    bounded(window.wait_ready()).await.unwrap();
    assert_eq!(window.list().len(), 3);
    assert!(
        window
            .list()
            .iter()
            .all(|row| row.dispatched_after.is_none())
    );
    host.shutdown().await;
}

#[tokio::test]
async fn rejects_unsafe_http_before_admission_and_records_preparation_failures() {
    let host = Host::start().await;
    for (key, value) in [
        ("origin", "https://untrusted.invalid"),
        ("host", "untrusted.invalid"),
    ] {
        let response = host
            .request("renew", BOOK)
            .header(key, value)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    assert!(host.window().list().is_empty());
    let progress = body("renew", BOOK).replace(r#""_meta":{"#, r#""_meta":{"progressToken":1,"#);
    let response = host
        .request("renew", BOOK)
        .body(progress)
        .send()
        .await
        .unwrap();
    let rpc: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
    assert_eq!(rpc["id"], "client-42");
    assert_eq!(rpc["error"]["code"], -32602);
    let window = host.window();
    bounded(window.wait_ready()).await.unwrap();
    let rows = window.list();
    assert_eq!(rows.len(), 1);
    assert!(matches!(
        rows[0].outcome,
        Some(Outcome::Rejected { code: -32602, .. })
    ));
    assert!(rows[0].dispatched_after.is_none());
    assert!(window.get(rows[0].id).unwrap().reply.is_none());
    host.shutdown().await;
}

#[test]
fn definitions_validate_locally_and_allow_shared_targets() {
    let upstream = || Upstream::new("http://127.0.0.1:1/mcp", Duration::from_secs(1));
    let builder = || {
        GatewayDefinition::builder()
            .endpoint("library", "books")
            .upstream("books", upstream())
    };
    builder()
        .endpoint("reference", "books")
        .build()
        .unwrap()
        .create()
        .unwrap();
    assert!(matches!(
        builder().endpoint("library", "books").build(),
        Err(DefinitionError::DuplicateEndpoint(_))
    ));
    assert!(matches!(
        builder().upstream("books", upstream()).build(),
        Err(DefinitionError::DuplicateUpstream(_))
    ));
    assert!(matches!(
        builder().endpoint("other", "missing").build(),
        Err(DefinitionError::UnknownUpstream(_))
    ));
    assert!(matches!(
        builder().endpoint("bad/name", "books").build(),
        Err(DefinitionError::InvalidEndpoint(_))
    ));
    for invalid in [
        Upstream::new("not a url", Duration::from_secs(1)),
        Upstream::new("https://example.invalid", Duration::ZERO),
        upstream().header("MCP-Name", "override"),
        upstream().header("x-tenant", "bad\nvalue"),
    ] {
        assert!(matches!(
            builder().upstream("other", invalid).build(),
            Err(DefinitionError::InvalidUpstream(_))
        ));
    }
}
