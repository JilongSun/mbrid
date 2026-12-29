use mbrid::{Outcome, UpstreamReply};
use serde::Deserialize;
use serde_json::value::RawValue;

use super::fixture::{Host, body, bounded};

const ARGUMENTS: &str = r#"{
    "orders":[123456789012345678901,123456789012345678902],
    "asStrings":["123456789012345678901","123456789012345678902"],
    "extension":{"nested":[false,null,{},[3,1,2]]}
}"#;

const RESULT: &str = r#"{
    "resultType":"complete",
    "structuredContent":{
        "orders":[123456789012345678901,123456789012345678902],
        "asStrings":["123456789012345678901","123456789012345678902"],
        "extension":{"nested":[false,null,{},[3,1,2]]}
    },
    "content":[
        {"type":"text","text":"ok","x-raw-fixture":{"flag":false}},
        {"type":"image","mimeType":"image/png","data":"AAEC/w=="}
    ],
    "x-raw-fixture":{"unknown":null}
}"#;

const ERROR: &str = r#"{
    "code":-32602,"message":"invalid orders",
    "data":{
        "orders":[123456789012345678901,123456789012345678902],
        "asStrings":["123456789012345678901","123456789012345678902"],
        "extension":{"nested":[false,null,{},[3,1,2]]}
    }
}"#;

#[derive(Deserialize)]
struct Envelope<'a> {
    method: String,
    #[serde(borrow)]
    params: &'a RawValue,
}

#[derive(Deserialize)]
struct Response<'a> {
    id: String,
    #[serde(borrow)]
    result: Option<&'a RawValue>,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
}

#[tokio::test]
async fn preserves_raw_parameters_results_and_rpc_errors_in_both_directions_and_in_memory() {
    let mut host = Host::start().await;
    let name = "lookup__orders";
    for (field, value, sse) in [
        ("result", RESULT, false),
        ("result", RESULT, true),
        ("error", ERROR, false),
    ] {
        let before = host.observations.mark();
        let (pending, response) = host.begin_call(name, ARGUMENTS).await;
        assert_eq!(pending.headers["mcp-method"], "tools/call");
        assert_eq!(pending.headers["mcp-name"], name);
        assert_eq!(pending.headers["mcp-protocol-version"], "2026-07-28");
        assert_eq!(pending.headers["x-tenant"], "fixture");
        assert!(!pending.headers.contains_key("authorization"));
        let sent = body(name, ARGUMENTS);
        let expected = serde_json::from_str::<Envelope>(&sent).unwrap().params;
        let received = serde_json::from_str::<Envelope>(&pending.body).unwrap();
        assert_eq!(received.method, "tools/call");
        assert_eq!(received.params.get(), expected.get());
        pending.respond(field, value, sse);
        let reply = response.await.unwrap();
        let reply: Response = serde_json::from_str(&reply).unwrap();
        assert_eq!(reply.id, "client-42");

        // The first read can happen after the downstream HTTP response.
        let window = host
            .observations
            .between(before, host.observations.mark())
            .unwrap();
        bounded(window.wait_ready()).await.unwrap();
        let rows = window.list();
        assert_eq!(rows.len(), 1);
        let detail = window.get(rows[0].id).unwrap();
        assert_eq!(detail.params.get(), expected.get());
        match (field, detail.reply.unwrap()) {
            ("result", UpstreamReply::Result(result)) => {
                assert!(reply.error.is_none());
                assert_eq!(reply.result.unwrap().get(), RESULT);
                assert_eq!(result.get(), RESULT);
                assert_eq!(detail.summary.outcome, Some(Outcome::Forwarded));
            }
            ("error", UpstreamReply::Error(error)) => {
                assert!(reply.result.is_none());
                assert_eq!(reply.error.unwrap().get(), ERROR);
                assert_eq!(error.get(), ERROR);
                assert!(matches!(
                    detail.summary.outcome,
                    Some(Outcome::RpcError { code: -32602, .. })
                ));
            }
            _ => panic!("wrong reply kind"),
        }
    }
    host.shutdown().await;
}
