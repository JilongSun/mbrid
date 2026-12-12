use std::sync::{Arc, Mutex};

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use mbrid_gateway::{
    BridgeError, CallToolRequestParams, CallToolResponse, Gateway, GatewayError,
    PaginatedRequestParams,
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, task::JoinHandle};

#[derive(Clone)]
struct FixtureState {
    requests: Arc<Mutex<Vec<(HeaderMap, Value)>>>,
    unavailable: bool,
}

struct Fixture {
    uri: String,
    state: FixtureState,
    task: JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn start_fixture(unavailable: bool) -> Fixture {
    let state = FixtureState {
        requests: Arc::new(Mutex::new(Vec::new())),
        unavailable,
    };
    let router = Router::new()
        .route("/mcp", post(reply))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Fixture {
        uri: format!("http://{address}/mcp"),
        state,
        task,
    }
}

async fn reply(
    State(state): State<FixtureState>,
    headers: HeaderMap,
    Json(request): Json<Value>,
) -> Response {
    state
        .requests
        .lock()
        .unwrap()
        .push((headers, request.clone()));
    if state.unavailable {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({}))).into_response();
    }
    if request["method"] == "tools/list" {
        let mut result = json!({
            "resultType": "complete",
            "tools": [{
                "name": "lookup__more",
                "description": "Look up an item.",
                "inputSchema": {"type": "object", "properties": {"query": {"type": "string"}}},
                "_meta": {"example": "retained"}
            }]
        });
        if request["params"]["cursor"] == "" {
            result["tools"][0]["name"] = json!("another");
        } else {
            result["nextCursor"] = json!("");
        }
        return Json(json!({"jsonrpc": "2.0", "id": request["id"], "result": result}))
            .into_response();
    }
    if request["params"]["name"] == "redirect" {
        return (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, "/mcp")]).into_response();
    }
    if request["params"]["name"] == "error" {
        return (
            StatusCode::OK,
            Json(json!({"jsonrpc": "2.0", "id": request["id"],
                "error": {"code": -32602, "message": "invalid", "data": {"detail": "fixture"}}
            })),
        )
            .into_response();
    }
    let result = if request["params"]["name"] == "interactive" {
        json!({
            "resultType": "input_required",
            "requestState": "opaque-state"
        })
    } else if request["params"]["name"] == "empty" {
        json!({"_meta": {"note": "fixture"}})
    } else {
        json!({
            "resultType": "complete",
            "content": [{"type": "text", "text": "ok"}],
            "structuredContent": {"source": "fixture"}
        })
    };
    let response = json!({"jsonrpc": "2.0", "id": request["id"], "result": result});
    if request["params"]["name"] == "stream" {
        return (
            [(header::CONTENT_TYPE, "text/event-stream")],
            format!("event: message\ndata: {response}\n\n"),
        )
            .into_response();
    }
    (StatusCode::OK, Json(response)).into_response()
}

fn gateway(a: &Fixture, b: &Fixture) -> Gateway {
    let mut gateway = Gateway::new();
    gateway.register_upstream("first", &a.uri).unwrap();
    gateway.register_upstream("second", &b.uri).unwrap();
    gateway
        .register_endpoint("combined", &[("a", "first"), ("b", "second")])
        .unwrap();
    gateway
}

#[tokio::test]
async fn list_tools_merges_all_pages_and_only_rewrites_names() {
    let a = start_fixture(false).await;
    let b = start_fixture(false).await;
    let gateway = gateway(&a, &b);
    let params = serde_json::from_value(json!({"_meta": {"traceparent": "trace"}})).unwrap();
    let result = gateway.list_tools("combined", Some(params)).await.unwrap();

    assert_eq!(
        result
            .tools
            .iter()
            .map(|tool| tool.name.as_ref())
            .collect::<Vec<_>>(),
        [
            "a__another",
            "a__lookup__more",
            "b__another",
            "b__lookup__more"
        ]
    );
    assert!(result.next_cursor.is_none());
    assert_eq!(
        serde_json::to_value(&result.tools[1]).unwrap(),
        json!({
            "name": "a__lookup__more",
            "description": "Look up an item.",
            "inputSchema": {"type": "object", "properties": {"query": {"type": "string"}}},
            "_meta": {"example": "retained"}
        })
    );
    for fixture in [&a, &b] {
        let requests = fixture.state.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].1["params"].get("cursor").is_none());
        assert_eq!(requests[1].1["params"]["cursor"], "");
        for (headers, body) in requests.iter() {
            assert_eq!(headers["mcp-method"], "tools/list");
            assert_eq!(body["params"]["_meta"]["traceparent"], "trace");
        }
    }
}

#[tokio::test]
async fn list_tools_rejects_downstream_cursors_and_incomplete_catalogs() {
    let a = start_fixture(false).await;
    let b = start_fixture(true).await;
    let gateway = gateway(&a, &b);
    let params = PaginatedRequestParams::default().with_cursor(Some("opaque".into()));
    assert!(matches!(
        gateway.list_tools("combined", Some(params)).await,
        Err(GatewayError::Bridge(BridgeError::InvalidListCursor))
    ));
    assert!(a.state.requests.lock().unwrap().is_empty());
    assert!(b.state.requests.lock().unwrap().is_empty());

    assert!(matches!(
        gateway.list_tools("combined", None).await,
        Err(GatewayError::Bridge(BridgeError::ListUpstream { namespace, .. })) if namespace == "b"
    ));
    assert_eq!(a.state.requests.lock().unwrap().len(), 2);
    assert_eq!(b.state.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn call_routes_without_discovery_and_preserves_context() {
    let a = start_fixture(false).await;
    let b = start_fixture(false).await;
    let gateway = gateway(&a, &b);
    let params: CallToolRequestParams = serde_json::from_value(json!({
        "name": "b__search__more",
        "arguments": {"query": "hello"},
        "inputResponses": {"approval": {"action": "accept"}},
        "requestState": "state",
        "_meta": {
            "io.modelcontextprotocol/clientCapabilities": {"elicitation": {"form": {}}},
            "traceparent": "trace"
        }
    }))
    .unwrap();
    let result = gateway.call_tool("combined", params).await.unwrap();
    match result {
        CallToolResponse::Complete(result) => {
            assert_eq!(
                result.structured_content,
                Some(json!({"source": "fixture"}))
            );
        }
        other => panic!("unexpected response: {other:?}"),
    }
    assert!(a.state.requests.lock().unwrap().is_empty());
    let requests = b.state.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let (headers, body) = &requests[0];
    assert_eq!(headers["mcp-method"], "tools/call");
    assert_eq!(headers["mcp-name"], "search__more");
    assert_eq!(headers["mcp-protocol-version"], "2026-07-28");
    assert_eq!(body["method"], "tools/call");
    assert_eq!(body["params"]["name"], "search__more");
    assert_eq!(body["params"]["arguments"]["query"], "hello");
    assert_eq!(
        body["params"]["inputResponses"]["approval"]["action"],
        "accept"
    );
    assert_eq!(body["params"]["requestState"], "state");
    assert_eq!(body["params"]["_meta"]["traceparent"], "trace");
    assert_eq!(
        body["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"],
        json!({"elicitation": {"form": {}}})
    );
}

#[tokio::test]
async fn forwards_input_required_without_followup() {
    let a = start_fixture(false).await;
    let b = start_fixture(false).await;
    let gateway = gateway(&a, &b);
    let response = gateway
        .call_tool("combined", CallToolRequestParams::new("a__interactive"))
        .await
        .unwrap();
    match response {
        CallToolResponse::InputRequired(result) => {
            assert_eq!(result.request_state.as_deref(), Some("opaque-state"));
        }
        other => panic!("unexpected response: {other:?}"),
    }
    assert_eq!(a.state.requests.lock().unwrap().len(), 1);
    assert!(b.state.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn receives_sse_response() {
    let a = start_fixture(false).await;
    let b = start_fixture(false).await;
    let gateway = gateway(&a, &b);
    assert!(matches!(
        gateway
            .call_tool("combined", CallToolRequestParams::new("a__stream"))
            .await
            .unwrap(),
        CallToolResponse::Complete(_)
    ));
    assert_eq!(a.state.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn unknown_namespace_and_progress_do_not_send_requests() {
    let a = start_fixture(false).await;
    let b = start_fixture(false).await;
    let gateway = gateway(&a, &b);
    assert!(matches!(
        gateway
            .call_tool("combined", CallToolRequestParams::new("other__tool"))
            .await,
        Err(GatewayError::Bridge(BridgeError::UnknownNamespace(_)))
    ));
    let params = serde_json::from_value(json!({
        "name": "a__tool",
        "_meta": {"progressToken": 123}
    }))
    .unwrap();
    assert!(matches!(
        gateway.call_tool("combined", params).await,
        Err(GatewayError::Bridge(BridgeError::ProgressNotSupported))
    ));
    assert!(a.state.requests.lock().unwrap().is_empty());
    assert!(b.state.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn failed_target_does_not_fall_back() {
    let a = start_fixture(true).await;
    let b = start_fixture(false).await;
    let gateway = gateway(&a, &b);
    assert!(matches!(
        gateway
            .call_tool("combined", CallToolRequestParams::new("a__tool"))
            .await,
        Err(GatewayError::Bridge(BridgeError::Transport(_)))
    ));
    assert_eq!(a.state.requests.lock().unwrap().len(), 1);
    assert!(b.state.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn redirect_does_not_replay_tool_call() {
    let a = start_fixture(false).await;
    let b = start_fixture(false).await;
    let gateway = gateway(&a, &b);
    assert!(
        gateway
            .call_tool("combined", CallToolRequestParams::new("a__redirect"))
            .await
            .is_err()
    );
    assert_eq!(a.state.requests.lock().unwrap().len(), 1);
    assert!(b.state.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn preserves_rpc_errors_and_contentless_results() {
    let a = start_fixture(false).await;
    let b = start_fixture(false).await;
    let gateway = gateway(&a, &b);
    let error = gateway
        .call_tool("combined", CallToolRequestParams::new("a__error"))
        .await
        .unwrap_err();
    match error {
        GatewayError::Bridge(BridgeError::Upstream(error)) => {
            assert_eq!(error.code.0, -32602);
            assert_eq!(error.data, Some(json!({"detail": "fixture"})));
        }
        other => panic!("unexpected error: {other:?}"),
    }
    let result = gateway
        .call_tool("combined", CallToolRequestParams::new("a__empty"))
        .await
        .unwrap();
    match result {
        CallToolResponse::Complete(result) => {
            assert_eq!(result.meta.unwrap().0["note"], "fixture");
        }
        other => panic!("unexpected response: {other:?}"),
    }
}

#[test]
fn endpoint_registration_is_validated_atomically() {
    let mut gateway = Gateway::new();
    gateway
        .register_upstream("first", "http://127.0.0.1:1/mcp")
        .unwrap();
    assert!(matches!(
        gateway.register_endpoint("combined", &[("a", "first"), ("a", "first")]),
        Err(GatewayError::DuplicateNamespace(_))
    ));
    assert!(matches!(
        gateway.register_endpoint("combined", &[("a", "missing")]),
        Err(GatewayError::UnknownUpstream(_))
    ));
    assert!(matches!(
        gateway.register_endpoint("combined", &[("bad_name", "first")]),
        Err(GatewayError::InvalidNamespace(_))
    ));
    gateway
        .register_endpoint("combined", &[("a", "first")])
        .unwrap();
}
