use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, header},
    routing::post,
};
use mbrid_bridge::exchange::{CallError, HttpUpstream, ToolCall};
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::{net::TcpListener, task::JoinHandle};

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

struct Server {
    url: String,
    task: JoinHandle<()>,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn start(router: Router) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Server {
        url: format!("http://{address}/mcp"),
        task,
    }
}

async fn downstream(upstream: &str) -> Server {
    let mut headers = HeaderMap::new();
    headers.insert("x-tenant", "fixture".parse().unwrap());
    let target =
        HttpUpstream::new(upstream.parse().unwrap(), headers, Duration::from_secs(3)).unwrap();
    let route = post(
        |State(target): State<Arc<HttpUpstream>>, headers: HeaderMap, body: Bytes| async move {
            let call = ToolCall::parse(&headers, body).unwrap();
            Json(target.send(call).await.unwrap())
        },
    );
    start(
        Router::new()
            .route("/mcp", route)
            .with_state(Arc::new(target)),
    )
    .await
}

#[derive(Deserialize)]
struct Request<'a> {
    #[serde(borrow)]
    id: &'a RawValue,
    method: String,
    #[serde(borrow)]
    params: Params<'a>,
}

#[derive(Deserialize)]
struct Params<'a> {
    name: String,
    #[serde(borrow)]
    arguments: &'a RawValue,
}

#[derive(Deserialize)]
struct Response<'a> {
    id: String,
    #[serde(borrow)]
    result: Option<&'a RawValue>,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
}

fn call_body() -> String {
    format!(
        r#"{{
        "jsonrpc":"2.0","id":"client-42","method":"tools/call",
        "params":{{
            "name":"lookup__orders","arguments":{ARGUMENTS},
            "_meta":{{
                "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                "io.modelcontextprotocol/clientCapabilities":{{}}
            }}
        }}
    }}"#
    )
}

fn call_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("mcp-method", "tools/call".parse().unwrap());
    headers.insert("mcp-name", "lookup__orders".parse().unwrap());
    headers.insert("mcp-protocol-version", "2026-07-28".parse().unwrap());
    headers
}

async fn round_trip(field: &'static str, value: &'static str, sse: bool) -> (String, String) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let upstream = start(Router::new().route(
        "/mcp",
        post(move |headers: HeaderMap, body: String| async move {
            // Only the correlation ID comes from the request. Never echo the arguments.
            let id = serde_json::from_str::<Request>(&body).unwrap().id;
            let reply = format!(r#"{{"jsonrpc":"2.0","id":{id},"{field}":{value}}}"#);
            seen.lock().unwrap().push((headers, body));
            if sse {
                let data = reply.replace('\n', "\ndata: ");
                let stream = format!(": keep-alive\n\nevent: message\ndata: {data}\n\n");
                ([(header::CONTENT_TYPE, "text/event-stream")], stream)
            } else {
                ([(header::CONTENT_TYPE, "application/json")], reply)
            }
        }),
    ))
    .await;
    let server = downstream(&upstream.url).await;
    let response = reqwest::Client::new()
        .post(&server.url)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .headers(call_headers())
        .header("authorization", "Bearer fixture-only")
        .body(call_body())
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .text()
        .await
        .unwrap();
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let (headers, body) = &requests[0];
    assert_eq!(headers["mcp-method"], "tools/call");
    assert_eq!(headers["mcp-name"], "lookup__orders");
    assert_eq!(headers["mcp-protocol-version"], "2026-07-28");
    assert_eq!(headers["x-tenant"], "fixture");
    assert!(!headers.contains_key("authorization"));
    let request: Request = serde_json::from_str(body).unwrap();
    assert_eq!(request.method, "tools/call");
    assert_eq!(request.params.name, "lookup__orders");
    (request.params.arguments.get().to_owned(), response)
}

#[tokio::test]
async fn preserves_tool_arguments() {
    let (arguments, _) = round_trip("result", RESULT, false).await;
    assert_eq!(arguments, ARGUMENTS);
}

#[tokio::test]
async fn preserves_tool_result_and_content_blocks() {
    for sse in [false, true] {
        let (_, body) = round_trip("result", RESULT, sse).await;
        let response: Response = serde_json::from_str(&body).unwrap();
        assert_eq!(response.id, "client-42");
        assert!(response.error.is_none());
        assert_eq!(response.result.unwrap().get(), RESULT);
    }
}

#[tokio::test]
async fn preserves_rpc_error_details() {
    let (_, body) = round_trip("error", ERROR, false).await;
    let response: Response = serde_json::from_str(&body).unwrap();
    assert_eq!(response.id, "client-42");
    assert!(response.result.is_none());
    assert_eq!(response.error.unwrap().get(), ERROR);
}

#[test]
fn raw_forwarding_still_requires_matching_headers_and_protocol_metadata() {
    let body = call_body();
    let mut headers = call_headers();
    headers.append("mcp-method", "tools/list".parse().unwrap());
    assert!(matches!(
        ToolCall::parse(&headers, body.clone().into()),
        Err(CallError::HeaderMismatch("mcp-method"))
    ));
    let wrong_name = body.replace("lookup__orders", "renew");
    assert!(matches!(
        ToolCall::parse(&call_headers(), wrong_name.into()),
        Err(CallError::HeaderMismatch("mcp-name"))
    ));
    let old_version = body.replace("2026-07-28", "2025-11-25");
    assert!(matches!(
        ToolCall::parse(&call_headers(), old_version.into()),
        Err(CallError::InvalidProtocolVersion)
    ));
    let progress = body.replace(r#""_meta":{"#, r#""_meta":{"progressToken":1,"#);
    assert!(matches!(
        ToolCall::parse(&call_headers(), progress.into()),
        Err(CallError::ProgressNotSupported)
    ));
}
