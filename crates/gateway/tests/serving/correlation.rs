use axum::{
    http::{StatusCode, header},
    response::IntoResponse,
};
use mbrid::{Failure, Outcome, ResponseId, RpcId, UpstreamReply};
use serde_json::Value;

use super::fixture::{Host, LOG, bounded};

const ERROR: &str = r#"{"code":-32602, "message":"Invalid arguments","data":{"order":123456789012345678901},"extra":true}"#;

#[tokio::test]
async fn only_a_matching_id_identifies_an_rpc_error_as_the_reply() {
    let mut host = Host::start().await;
    let matched = ResponseId::Value(RpcId::Number(42));
    for (status, sse) in [
        (StatusCode::OK, false),
        (StatusCode::OK, true),
        (StatusCode::BAD_REQUEST, false),
    ] {
        for (id, actual) in [
            (r#""id":42,"#, matched.clone()),
            (r#""id":38,"#, ResponseId::Value(RpcId::Number(38))),
            (
                r#""id":"42","#,
                ResponseId::Value(RpcId::String("42".into())),
            ),
            ("", ResponseId::Missing),
            (r#""id":null,"#, ResponseId::Null),
        ] {
            let (pending, response, window) = host.lookup().await;
            let rpc = format!(r#"{{"jsonrpc":"2.0",{id}"error":{ERROR}}}"#);
            let (mime, body) = if sse {
                let later = r#"{"jsonrpc":"2.0","id":42,"result":{}}"#;
                (
                    "text/event-stream",
                    format!("data: {LOG}\n\ndata: {rpc}\n\ndata: {later}\n\n"),
                )
            } else {
                ("application/json", rpc)
            };
            pending
                .release
                .send((status, [(header::CONTENT_TYPE, mime)], body).into_response())
                .unwrap();
            let downstream = bounded(response).await.unwrap();
            let reply: Value = serde_json::from_str(&downstream).unwrap();
            bounded(window.wait_ready()).await.unwrap();
            let [row] = window.list().try_into().unwrap();
            let detail = window.get(row.id).unwrap();
            assert_eq!(reply["id"], 42);
            assert!(row.duration.is_some());
            assert_eq!(detail.summary.outcome, row.outcome);
            if actual == matched {
                assert!(downstream.contains(ERROR));
                assert!(matches!(
                    row.outcome,
                    Some(Outcome::RpcError { code: -32602, .. })
                ));
                assert!(row.replied_after.is_some());
                assert!(
                    matches!(detail.reply, Some(UpstreamReply::Error(raw)) if raw.get() == ERROR)
                );
                assert!(detail.uncorrelated_error.is_none());
            } else {
                assert_eq!(reply["error"]["code"], -32603);
                assert!(!downstream.contains("Invalid arguments"));
                assert!(reply["error"].get("data").is_none());
                let failure = if status.is_success() {
                    Failure::UnexpectedResponseId
                } else {
                    Failure::UpstreamHttp(400)
                };
                assert_eq!(row.outcome, Some(Outcome::Failed(failure)));
                assert!(row.replied_after.is_none());
                assert!(detail.reply.is_none());
                let evidence = detail.uncorrelated_error.unwrap();
                assert_eq!(evidence.expected_id, RpcId::Number(42));
                assert_eq!(evidence.actual_id, actual);
                assert_eq!(evidence.http_status, status.as_u16());
                assert_eq!(evidence.error.get(), ERROR);
            }
        }
    }
    assert_eq!(host.window().list().len(), 15);
    host.shutdown().await;
}

#[tokio::test]
async fn an_unmatched_string_request_keeps_its_own_id_downstream() {
    let mut host = Host::start().await;
    let (pending, response) = host.begin_call("lookup", "{}").await;
    let rpc = format!(r#"{{"jsonrpc":"2.0","id":42,"error":{ERROR}}}"#);
    pending
        .release
        .send(([(header::CONTENT_TYPE, "application/json")], rpc).into_response())
        .unwrap();
    let reply: Value = serde_json::from_str(&bounded(response).await.unwrap()).unwrap();
    assert_eq!(reply["id"], "client-42");
    assert_eq!(reply["error"]["code"], -32603);
    let window = host.window();
    bounded(window.wait_ready()).await.unwrap();
    let [row] = window.list().try_into().unwrap();
    let evidence = window.get(row.id).unwrap().uncorrelated_error.unwrap();
    assert_eq!(evidence.expected_id, RpcId::String("client-42".into()));
    assert_eq!(evidence.actual_id, ResponseId::Value(RpcId::Number(42)));
    host.shutdown().await;
}

#[tokio::test]
async fn malformed_errors_are_not_rpc_evidence() {
    let mut host = Host::start().await;
    for status in [StatusCode::OK, StatusCode::BAD_REQUEST] {
        let (pending, response, window) = host.lookup().await;
        let malformed = r#"{"jsonrpc":"2.0","id":null,"error":{"message":"missing code"}}"#;
        pending
            .release
            .send(
                (
                    status,
                    [(header::CONTENT_TYPE, "application/json")],
                    malformed,
                )
                    .into_response(),
            )
            .unwrap();
        let reply: Value = serde_json::from_str(&bounded(response).await.unwrap()).unwrap();
        assert_eq!(reply["error"]["code"], -32603);
        bounded(window.wait_ready()).await.unwrap();
        let [row] = window.list().try_into().unwrap();
        let failure = if status.is_success() {
            Failure::InvalidUpstreamResponse
        } else {
            Failure::UpstreamHttp(400)
        };
        assert_eq!(row.outcome, Some(Outcome::Failed(failure)));
        let detail = window.get(row.id).unwrap();
        assert!(detail.uncorrelated_error.is_none());
        assert!(detail.reply.is_none());
    }
    host.shutdown().await;
}
