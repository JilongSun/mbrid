use std::{collections::BTreeMap, pin::pin, time::Duration};

use mbrid::{Failure, Outcome, UpstreamReply, Window};
use serde_json::{Value, json, value::RawValue};
use tokio::{sync::mpsc, task::JoinHandle, time::timeout};

use super::fixture::{Host, body, bounded};

const LOG: &str = r#"{"jsonrpc":"2.0","method":"notifications/message","params":{"level":"info","logger":"fixture","data":"starting lookup"}}"#;
const RESULT: &str = r#"{"resultType":"complete","content":[{"type":"text","text":"ok"}],"isError":false,"x-order":123456789012345678901}"#;
const ERROR: &str =
    r#"{"code":-32602,"message":"invalid order","data":{"order":123456789012345678901}}"#;

fn event(data: &str) -> String {
    format!("event: message\ndata: {data}\n\n")
}

async fn lookup(host: &mut Host) -> (mpsc::Sender<String>, JoinHandle<String>, Window) {
    let mut rpc: Value = serde_json::from_str(&body("lookup", "{}")).unwrap();
    rpc["id"] = json!(42);
    rpc["params"]["_meta"]["io.modelcontextprotocol/logLevel"] = json!("info");
    let request = host
        .post("tools/call")
        .header("mcp-name", "lookup")
        .body(rpc.to_string());
    let before = host.observations.mark();
    let (pending, response) = host.begin_request(request).await;
    assert_eq!(serde_json::from_str::<Value>(&pending.body).unwrap(), rpc);
    let window = host
        .observations
        .between(before, host.observations.mark())
        .unwrap();
    (pending.open_sse(), response, window)
}

async fn assert_reply(response: JoinHandle<String>, field: &str, expected: &str) {
    let received = bounded(response).await.unwrap();
    let rpc: BTreeMap<&str, &RawValue> = serde_json::from_str(&received).unwrap();
    assert_eq!(rpc["id"].get(), "42");
    assert_eq!(
        rpc.get(field).map(|v| v.get()),
        Some(expected),
        "{received}"
    );
}

#[tokio::test]
async fn notifications_preserve_the_final_result() {
    check_reply("result", RESULT).await;
}

#[tokio::test]
async fn notifications_preserve_the_final_rpc_error() {
    check_reply("error", ERROR).await;
}

async fn check_reply(field: &str, payload: &str) {
    let mut host = Host::start().await;
    let reply = format!(r#"{{"jsonrpc":"2.0","id":42,"{field}":{payload}}}"#);
    for prefix in [String::new(), event(LOG)] {
        let (stream, response, window) = lookup(&mut host).await;
        stream.send(prefix + &event(&reply)).await.unwrap();
        // A final reply is sufficient; the upstream hasn't closed the stream.
        assert_reply(response, field, payload).await;
        bounded(window.wait_ready()).await.unwrap();
        let [row] = window.list().try_into().unwrap();
        let call = window.get(row.id).unwrap();
        let raw = match (field, call.reply.unwrap(), row.outcome.unwrap()) {
            ("result", UpstreamReply::Result(value), Outcome::Forwarded)
            | ("error", UpstreamReply::Error(value), Outcome::RpcError { code: -32602, .. }) => {
                value
            }
            _ => panic!("wrong final reply or outcome"),
        };
        assert_eq!(raw.get(), payload);
    }
    assert_eq!(host.window().list().len(), 2);
    host.shutdown().await;
}

#[tokio::test]
async fn notifications_leave_the_same_exchange_in_flight_until_the_final_event() {
    let mut host = Host::start().await;
    let (stream, response, window) = lookup(&mut host).await;
    let [row] = window.list().try_into().unwrap();
    stream.send(event(LOG).repeat(2)).await.unwrap();
    // The fixture has pulled both notifications, but cannot send the reply yet.
    let release = bounded(stream.reserve()).await.unwrap();
    let mut ready = pin!(window.wait_ready());
    assert!(
        timeout(Duration::from_millis(50), ready.as_mut())
            .await
            .is_err()
    );
    assert!(!response.is_finished());
    let pending = window.get(row.id).unwrap();
    assert!(pending.summary.dispatched_after.is_some());
    assert!(pending.summary.replied_after.is_none());
    assert!(pending.summary.outcome.is_none());
    assert!(pending.reply.is_none());

    let reply = format!(r#"{{"jsonrpc":"2.0","id":42,"result":{RESULT}}}"#);
    release.send(event(&reply));
    bounded(ready).await.unwrap();
    assert_reply(response, "result", RESULT).await;
    assert_eq!(host.window().list().len(), 1);
    let done = window.get(row.id).unwrap();
    assert_eq!(done.summary.outcome, Some(Outcome::Forwarded));
    assert!(matches!(done.reply, Some(UpstreamReply::Result(value)) if value.get() == RESULT));
    host.shutdown().await;
}

async fn assert_failed(response: JoinHandle<String>, window: Window, failure: Failure) {
    let rpc: Value = serde_json::from_str(&bounded(response).await.unwrap()).unwrap();
    assert_eq!(rpc["id"], 42);
    assert_eq!(rpc["error"]["code"], -32603);
    bounded(window.wait_ready()).await.unwrap();
    let [row] = window.list().try_into().unwrap();
    assert_eq!(row.outcome, Some(Outcome::Failed(failure)));
    assert!(row.replied_after.is_none());
    assert!(window.get(row.id).unwrap().reply.is_none());
}

#[tokio::test]
async fn notifications_alone_never_complete_a_call_successfully() {
    let mut host = Host::with_timeout(Duration::from_millis(500)).await;
    let (stream, response, window) = lookup(&mut host).await;
    stream.send(event(LOG)).await.unwrap();
    drop(stream);
    assert_failed(response, window, Failure::InvalidUpstreamResponse).await;

    let (stream, response, window) = lookup(&mut host).await;
    stream.send(event(LOG)).await.unwrap();
    assert_failed(response, window, Failure::UpstreamTimeout).await;
    host.shutdown().await;
}

#[tokio::test]
async fn a_later_result_cannot_mask_an_invalid_event_or_a_mismatched_id() {
    let mut host = Host::start().await;
    let valid = event(r#"{"jsonrpc":"2.0","id":42,"result":{}}"#);
    for (bad, failure) in [
        ("{", Failure::InvalidUpstreamResponse),
        (
            r#"{"jsonrpc":"2.0","id":38,"result":{}}"#,
            Failure::UnexpectedResponseId,
        ),
        (
            r#"{"jsonrpc":"2.0","id":42,"method":"ping"}"#,
            Failure::InvalidUpstreamResponse,
        ),
        (
            r#"{"jsonrpc":"2.0","result":{}}"#,
            Failure::InvalidUpstreamResponse,
        ),
    ] {
        let (stream, response, window) = lookup(&mut host).await;
        stream
            .send(event(LOG) + &event(bad) + &valid)
            .await
            .unwrap();
        assert_failed(response, window, failure).await;
    }
    host.shutdown().await;
}
