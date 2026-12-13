use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use mbrid_gateway::{
    BridgeError, CallToolRequestParams, CallToolResponse, Gateway, GatewayError,
    GetPromptRequestParams, GetPromptResponse, PaginatedRequestParams, ReadResourceRequestParams,
    ReadResourceResponse, ToolCallEvent, ToolCallEventKind, ToolCallFailureReason,
    ToolCallFailureStage, ToolCallMode, ToolCallOutcome, ToolCallPayload, ToolCallReceiveError,
    ToolCallSubscription, UpstreamToolCallReply,
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, task::JoinHandle};

#[derive(Clone)]
struct FixtureState {
    requests: Arc<Mutex<Vec<(HeaderMap, Value)>>>,
    unavailable: bool,
    capabilities: Value,
    fail_lists: bool,
    paginate_lists: bool,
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
    start_fixture_with_capabilities(
        unavailable,
        json!({"tools": {}, "resources": {}, "prompts": {}}),
    )
    .await
}

async fn start_fixture_with_capabilities(unavailable: bool, capabilities: Value) -> Fixture {
    start_configured_fixture(unavailable, capabilities, false, false).await
}

async fn start_configured_fixture(
    unavailable: bool,
    capabilities: Value,
    fail_lists: bool,
    paginate_lists: bool,
) -> Fixture {
    let state = FixtureState {
        requests: Arc::new(Mutex::new(Vec::new())),
        unavailable,
        capabilities,
        fail_lists,
        paginate_lists,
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
    if request["method"] == "server/discover" {
        return Json(json!({
            "jsonrpc": "2.0", "id": request["id"],
            "result": {
                "resultType": "complete", "supportedVersions": ["2026-07-28"],
                "capabilities": state.capabilities,
                "ttlMs": 0, "cacheScope": "private"
            }
        }))
        .into_response();
    }
    if state.fail_lists && request["method"].as_str().unwrap().ends_with("/list") {
        return Json(json!({
            "jsonrpc": "2.0", "id": request["id"],
            "error": {"code": -32603, "message": "catalog failed"}
        }))
        .into_response();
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
    let result = match request["method"].as_str().unwrap() {
        "prompts/list" => Some(json!({
            "resultType": "complete", "prompts": [{
                "name": "review", "description": "Review", "arguments": [{"name": "code", "required": true}]
            }]
        })),
        "resources/list" => Some(json!({
            "resultType": "complete", "resources": [{
                "uri": "file:///readme?x=1#section", "name": "readme", "mimeType": "text/plain"
            }]
        })),
        "resources/templates/list" => Some(json!({
            "resultType": "complete", "resourceTemplates": [{
                "uriTemplate": "file:///docs/{path}", "name": "docs"
            }]
        })),
        "prompts/get" if request["params"]["name"] == "interactive" => Some(json!({
            "resultType": "input_required", "requestState": "prompt-state"
        })),
        "prompts/get" => Some(json!({
            "resultType": "complete", "messages": [
                {"role": "user", "content": {"type": "resource_link", "uri": "file:///readme?x=1#section", "name": "readme"}},
                {"role": "user", "content": {"type": "resource", "resource": {"uri": "file:///embedded", "text": "embedded"}}}
            ]
        })),
        "resources/read" if request["params"]["uri"] == "file:///interactive" => Some(json!({
            "resultType": "input_required", "requestState": "resource-state"
        })),
        "resources/read" => Some(json!({
            "resultType": "complete", "contents": [{"uri": request["params"]["uri"], "text": "content"}],
            "ttlMs": 0, "cacheScope": "private"
        })),
        _ => None,
    };
    if let Some(mut result) = result {
        if state.paginate_lists {
            match request["method"].as_str().unwrap() {
                "prompts/list" | "resources/list" | "resources/templates/list" => {
                    result["_meta"] = json!({"fixture": "preserved"});
                    result["ttlMs"] = json!(1234);
                    result["cacheScope"] = json!("private");
                    if request["params"]["cursor"] == "next" {
                        match request["method"].as_str().unwrap() {
                            "prompts/list" => result["prompts"][0]["name"] = json!("second"),
                            "resources/list" => {
                                result["resources"][0]["uri"] = json!("file:///second")
                            }
                            _ => {
                                result["resourceTemplates"][0]["uriTemplate"] =
                                    json!("file:///second/{id}")
                            }
                        }
                    } else {
                        result["nextCursor"] = json!("next");
                    }
                }
                _ => {}
            }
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
    let result = if request["params"]["name"] == "linked" {
        json!({
            "resultType": "complete",
            "content": [{"type": "resource_link", "uri": "file:///linked", "name": "linked"}]
        })
    } else if request["params"]["name"] == "interactive" {
        json!({
            "resultType": "input_required",
            "requestState": "opaque-state"
        })
    } else if request["params"]["name"] == "empty" {
        json!({"_meta": {"note": "fixture"}})
    } else if request["params"]["name"] == "large" {
        json!({
            "resultType": "complete",
            "content": [{"type": "text", "text": "x".repeat(4096)}],
            "structuredContent": null
        })
    } else if request["params"]["name"] == "invalid-link" {
        json!({
            "resultType": "complete",
            "content": [
                {"type": "resource_link", "uri": "relative/path", "name": "broken", "_meta": {"omitted": "metadata"}},
                {"type": "image", "data": "YmluYXJ5", "mimeType": "image/png"}
            ]
        })
    } else if request["params"]["name"] == "tool-error" {
        json!({"resultType": "complete", "content": [], "isError": true})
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

async fn call_events(
    subscription: &mut ToolCallSubscription,
    count: usize,
) -> Vec<Arc<ToolCallEvent>> {
    let mut events = Vec::new();
    for _ in 0..count {
        events.push(
            tokio::time::timeout(Duration::from_secs(2), subscription.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    for pair in events.windows(2) {
        assert_eq!(pair[0].call_id, pair[1].call_id);
        assert!(pair[0].elapsed <= pair[1].elapsed);
    }
    events
}

#[tokio::test]
async fn both_modes_share_observation_phases_and_slow_receivers_do_not_change_calls() {
    let upstream = start_fixture(false).await;
    let mut gateway = gateway(&upstream, &upstream);
    gateway
        .register_passthrough_endpoint("direct", "second")
        .unwrap();
    let baseline = gateway
        .call_tool("combined", CallToolRequestParams::new("a__linked"))
        .await
        .unwrap();
    let mut fast = gateway.subscribe_tool_calls();
    let mut slow = gateway.subscribe_tool_calls();
    for _ in 0..300 {
        assert!(
            gateway
                .call_tool("missing", CallToolRequestParams::new("linked"))
                .await
                .is_err()
        );
        call_events(&mut fast, 2).await;
    }

    for (endpoint, name, upstream_id, mode) in [
        ("combined", "a__linked", "first", ToolCallMode::Aggregate),
        ("direct", "linked", "second", ToolCallMode::Passthrough),
    ] {
        let result = gateway
            .call_tool(endpoint, CallToolRequestParams::new(name))
            .await
            .unwrap();
        if mode == ToolCallMode::Aggregate {
            let (CallToolResponse::Complete(baseline), CallToolResponse::Complete(result)) =
                (&baseline, result)
            else {
                panic!("expected tool results")
            };
            assert_eq!(
                serde_json::to_value(baseline).unwrap(),
                serde_json::to_value(result).unwrap()
            );
        }
        let events = call_events(&mut fast, 4).await;
        assert!(matches!(&events[0].kind, ToolCallEventKind::CallStarted {
            endpoint: observed_endpoint, tool_name, mode: Some(observed_mode), arguments: ToolCallPayload::Disabled,
        } if observed_endpoint == endpoint && tool_name == name && *observed_mode == mode));
        assert!(
            matches!(&events[1].kind, ToolCallEventKind::DispatchStarted { target }
            if target.upstream_id == upstream_id && target.tool_name == "linked")
        );
        assert!(matches!(
            events[2].kind,
            ToolCallEventKind::UpstreamResponded {
                reply: UpstreamToolCallReply::Result {
                    content: ToolCallPayload::Disabled,
                    structured_content: ToolCallPayload::Disabled,
                }
            }
        ));
        assert!(matches!(
            events[3].kind,
            ToolCallEventKind::CallFinished {
                outcome: ToolCallOutcome::Complete { is_error: false },
                ..
            }
        ));
    }
    assert!(
        matches!(slow.recv().await, Err(ToolCallReceiveError::Lagged { skipped }) if skipped > 0)
    );
    assert!(slow.recv().await.is_ok());
    let requests = upstream.state.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(
        requests
            .iter()
            .all(|(_, request)| request["params"]["name"] == "linked")
    );
}

#[tokio::test]
async fn capture_budget_counts_utf8_json_bytes_without_limiting_forwarding() {
    let upstream = start_fixture(false).await;
    let mut gateway = gateway(&upstream, &upstream);
    gateway.set_tool_call_capture_limit(NonZeroUsize::new(64));
    let mut events = gateway.subscribe_tool_calls();

    for count in [28, 29] {
        let arguments = json!({"v": "é".repeat(count)});
        let params =
            serde_json::from_value(json!({"name": "a__large", "arguments": arguments})).unwrap();
        let CallToolResponse::Complete(result) =
            gateway.call_tool("combined", params).await.unwrap()
        else {
            panic!("expected tool result")
        };
        assert_eq!(
            serde_json::to_value(result).unwrap()["content"][0]["text"]
                .as_str()
                .unwrap()
                .len(),
            4096
        );
        let seen = call_events(&mut events, 4).await;
        let ToolCallEventKind::CallStarted {
            arguments: observed,
            ..
        } = &seen[0].kind
        else {
            panic!("expected start event")
        };
        let json = arguments.to_string();
        assert_eq!(json.len(), 8 + 2 * count);
        if count == 28 {
            assert_eq!(observed, &ToolCallPayload::Captured(json));
        } else {
            assert_eq!(observed, &ToolCallPayload::OverLimit);
        }
        assert!(
            matches!(&seen[2].kind, ToolCallEventKind::UpstreamResponded {
            reply: UpstreamToolCallReply::Result {
                content: ToolCallPayload::OverLimit,
                structured_content: ToolCallPayload::Captured(null),
            }
        } if null == "null")
        );
        assert_eq!(
            upstream.state.requests.lock().unwrap().last().unwrap().1["params"]["arguments"],
            arguments
        );
    }
}

#[tokio::test]
async fn observations_retain_the_upstream_preview_when_result_adaptation_fails() {
    let upstream = start_fixture(false).await;
    let mut gateway = gateway(&upstream, &upstream);
    gateway.set_tool_call_capture_limit(NonZeroUsize::new(1024));
    let mut events = gateway.subscribe_tool_calls();
    assert!(matches!(
        gateway
            .call_tool("combined", CallToolRequestParams::new("a__invalid-link"))
            .await,
        Err(GatewayError::Bridge(
            BridgeError::InvalidUpstreamResourceUri(_)
        ))
    ));
    let seen = call_events(&mut events, 4).await;
    assert!(matches!(
        seen[0].kind,
        ToolCallEventKind::CallStarted {
            arguments: ToolCallPayload::Absent,
            ..
        }
    ));
    let ToolCallEventKind::UpstreamResponded {
        reply:
            UpstreamToolCallReply::Result {
                content: ToolCallPayload::Captured(content),
                structured_content: ToolCallPayload::Absent,
            },
    } = &seen[2].kind
    else {
        panic!("expected upstream content")
    };
    assert_eq!(
        serde_json::from_str::<Value>(content).unwrap(),
        json!([
            {"type":"resource_link", "uri":"relative/path", "name":"broken"},
            {"type":"binary_omitted"}
        ])
    );
    assert!(matches!(
        seen[3].kind,
        ToolCallEventKind::CallFinished {
            outcome: ToolCallOutcome::GatewayFailed {
                stage: ToolCallFailureStage::ResponseHandling,
                reason: ToolCallFailureReason::InvalidUpstreamResourceUri,
            },
            ..
        }
    ));
}

#[tokio::test]
async fn observations_distinguish_preparation_failure_from_returned_tool_results() {
    let upstream = start_fixture(false).await;
    let gateway = gateway(&upstream, &upstream);
    let mut events = gateway.subscribe_tool_calls();
    let params =
        serde_json::from_value(json!({"name": "a__lookup", "_meta": {"progressToken": 7}}))
            .unwrap();
    assert!(gateway.call_tool("combined", params).await.is_err());
    let seen = call_events(&mut events, 2).await;
    assert!(matches!(&seen[1].kind, ToolCallEventKind::CallFinished {
        target: Some(target),
        outcome: ToolCallOutcome::GatewayFailed {
            stage: ToolCallFailureStage::RequestPreparation,
            reason: ToolCallFailureReason::ProgressNotSupported,
        },
    } if target.upstream_id == "first" && target.tool_name == "lookup"));
    assert!(upstream.state.requests.lock().unwrap().is_empty());

    for (name, expected) in [
        ("a__interactive", ToolCallOutcome::InputRequired),
        (
            "a__tool-error",
            ToolCallOutcome::Complete { is_error: true },
        ),
    ] {
        gateway
            .call_tool("combined", CallToolRequestParams::new(name))
            .await
            .unwrap();
        let seen = call_events(&mut events, 4).await;
        assert!(
            matches!(seen[3].kind, ToolCallEventKind::CallFinished { outcome, .. } if outcome == expected)
        );
    }
}

#[tokio::test]
async fn mixed_capabilities_list_and_route_resources_and_prompts() {
    let a = start_fixture_with_capabilities(false, json!({"tools": {}})).await;
    let b = start_fixture_with_capabilities(false, json!({"resources": {}, "prompts": {}})).await;
    let gateway = gateway(&a, &b);
    let prompts = gateway.list_prompts("combined", None).await.unwrap();
    assert_eq!(prompts.prompts.len(), 1);
    assert_eq!(prompts.prompts[0].name, "b__review");
    let resources = gateway.list_resources("combined", None).await.unwrap();
    assert_eq!(resources.resources[0].uri, "b+file:///readme?x=1#section");
    let templates = gateway
        .list_resource_templates("combined", None)
        .await
        .unwrap();
    assert_eq!(
        templates.resource_templates[0].uri_template,
        "b+file:///docs/{path}"
    );

    let mut params = GetPromptRequestParams::new("b__review");
    params.arguments = Some(json!({"code": "hello"}).as_object().unwrap().clone());
    let GetPromptResponse::Complete(prompt) = gateway.get_prompt("combined", params).await.unwrap()
    else {
        panic!("expected prompt")
    };
    let content = serde_json::to_value(prompt.messages).unwrap();
    assert_eq!(content[0]["content"]["uri"], "b+file:///readme?x=1#section");
    assert_eq!(
        content[1]["content"]["resource"]["uri"],
        "b+file:///embedded"
    );
    let ReadResourceResponse::Complete(resource) = gateway
        .read_resource(
            "combined",
            ReadResourceRequestParams::new("b+file:///docs/x%20y?x=1#s"),
        )
        .await
        .unwrap()
    else {
        panic!("expected resource")
    };
    assert_eq!(
        serde_json::to_value(resource.contents).unwrap()[0]["uri"],
        "b+file:///docs/x%20y?x=1#s"
    );
    let ReadResourceResponse::Complete(resource) = gateway
        .read_resource(
            "combined",
            ReadResourceRequestParams::new("b+custom+scheme://host/x%20y?x=1#s"),
        )
        .await
        .unwrap()
    else {
        panic!("expected resource")
    };
    assert_eq!(
        serde_json::to_value(resource.contents).unwrap()[0]["uri"],
        "b+custom+scheme://host/x%20y?x=1#s"
    );
    let a_requests = a.state.requests.lock().unwrap();
    assert!(
        a_requests
            .iter()
            .all(|(_, body)| body["method"] == "server/discover")
    );
    let b_requests = b.state.requests.lock().unwrap();
    let get = b_requests
        .iter()
        .find(|(_, body)| body["method"] == "prompts/get")
        .unwrap();
    assert_eq!(get.1["params"]["name"], "review");
    assert_eq!(get.1["params"]["arguments"]["code"], "hello");
    let read = b_requests
        .iter()
        .find(|(_, body)| body["method"] == "resources/read")
        .unwrap();
    assert_eq!(read.1["params"]["uri"], "file:///docs/x%20y?x=1#s");
    assert_eq!(read.0["mcp-name"], "file:///docs/x%20y?x=1#s");
}

#[tokio::test]
async fn passthrough_forwards_each_page_without_discovery_or_rewriting() {
    let upstream = start_configured_fixture(false, json!({}), false, true).await;
    let mut gateway = Gateway::new();
    gateway.register_upstream("first", &upstream.uri).unwrap();
    gateway
        .register_passthrough_endpoint("direct", "first")
        .unwrap();

    let tools = gateway.list_tools("direct", None).await.unwrap();
    assert_eq!(tools.tools[0].name, "lookup__more");
    assert_eq!(tools.next_cursor.as_deref(), Some(""));
    let tools = gateway
        .list_tools(
            "direct",
            Some(PaginatedRequestParams::default().with_cursor(Some("".into()))),
        )
        .await
        .unwrap();
    assert_eq!(tools.tools[0].name, "another");
    assert!(tools.next_cursor.is_none());

    let prompts = gateway.list_prompts("direct", None).await.unwrap();
    assert_eq!(prompts.prompts[0].name, "review");
    assert_eq!(prompts.next_cursor.as_deref(), Some("next"));
    let response = serde_json::to_value(&prompts).unwrap();
    assert_eq!(response["_meta"]["fixture"], "preserved");
    assert_eq!(response["ttlMs"], 1234);
    assert_eq!(response["cacheScope"], "private");
    let resources = gateway.list_resources("direct", None).await.unwrap();
    assert_eq!(resources.resources[0].uri, "file:///readme?x=1#section");
    assert_eq!(resources.next_cursor.as_deref(), Some("next"));
    let templates = gateway
        .list_resource_templates("direct", None)
        .await
        .unwrap();
    assert_eq!(
        templates.resource_templates[0].uri_template,
        "file:///docs/{path}"
    );
    assert_eq!(templates.next_cursor.as_deref(), Some("next"));

    let cursor = Some(PaginatedRequestParams::default().with_cursor(Some("next".into())));
    assert_eq!(
        gateway
            .list_prompts("direct", cursor.clone())
            .await
            .unwrap()
            .prompts[0]
            .name,
        "second"
    );
    assert_eq!(
        gateway
            .list_resources("direct", cursor.clone())
            .await
            .unwrap()
            .resources[0]
            .uri,
        "file:///second"
    );
    assert_eq!(
        gateway
            .list_resource_templates("direct", cursor)
            .await
            .unwrap()
            .resource_templates[0]
            .uri_template,
        "file:///second/{id}"
    );
    let requests = upstream.state.requests.lock().unwrap();
    assert_eq!(requests.len(), 8);
    assert!(
        requests
            .iter()
            .all(|(_, body)| body["method"] != "server/discover")
    );
    assert_eq!(requests[1].1["params"]["cursor"], "");
    for (_, body) in &requests[5..] {
        assert_eq!(body["params"]["cursor"], "next");
    }
}

#[tokio::test]
async fn passthrough_preserves_names_resources_and_upstream_errors() {
    let upstream = start_fixture(false).await;
    let mut gateway = Gateway::new();
    gateway.register_upstream("first", &upstream.uri).unwrap();
    gateway
        .register_passthrough_endpoint("direct", "first")
        .unwrap();

    let CallToolResponse::Complete(tool) = gateway
        .call_tool("direct", CallToolRequestParams::new("linked"))
        .await
        .unwrap()
    else {
        panic!("expected tool response")
    };
    assert_eq!(
        serde_json::to_value(tool.content).unwrap()[0]["uri"],
        "file:///linked"
    );
    let GetPromptResponse::Complete(prompt) = gateway
        .get_prompt("direct", GetPromptRequestParams::new("review"))
        .await
        .unwrap()
    else {
        panic!("expected prompt response")
    };
    let messages = serde_json::to_value(prompt.messages).unwrap();
    assert_eq!(messages[0]["content"]["uri"], "file:///readme?x=1#section");
    assert_eq!(
        messages[1]["content"]["resource"]["uri"],
        "file:///embedded"
    );
    let ReadResourceResponse::Complete(resource) = gateway
        .read_resource("direct", ReadResourceRequestParams::new("file:///readme"))
        .await
        .unwrap()
    else {
        panic!("expected resource response")
    };
    assert_eq!(
        serde_json::to_value(resource.contents).unwrap()[0]["uri"],
        "file:///readme"
    );
    assert!(matches!(
        gateway.call_tool("direct", CallToolRequestParams::new("error")).await,
        Err(GatewayError::Bridge(BridgeError::Upstream(error))) if error.code.0 == -32602
    ));
    assert!(matches!(
        gateway
            .get_prompt("direct", GetPromptRequestParams::new("interactive"))
            .await
            .unwrap(),
        GetPromptResponse::InputRequired(result) if result.request_state.as_deref() == Some("prompt-state")
    ));
    assert!(matches!(
        gateway
            .read_resource("direct", ReadResourceRequestParams::new("file:///interactive"))
            .await
            .unwrap(),
        ReadResourceResponse::InputRequired(result) if result.request_state.as_deref() == Some("resource-state")
    ));
    let requests = upstream.state.requests.lock().unwrap();
    assert_eq!(requests.len(), 6);
    assert_eq!(requests[0].1["params"]["name"], "linked");
    assert_eq!(requests[1].1["params"]["name"], "review");
    assert_eq!(requests[2].1["params"]["uri"], "file:///readme");
}

#[tokio::test]
async fn passthrough_surfaces_catalog_errors_without_fallback() {
    let upstream = start_configured_fixture(false, json!({}), true, false).await;
    let mut gateway = Gateway::new();
    gateway.register_upstream("first", &upstream.uri).unwrap();
    gateway
        .register_passthrough_endpoint("direct", "first")
        .unwrap();
    assert!(matches!(
        gateway.list_resources("direct", None).await,
        Err(GatewayError::Bridge(BridgeError::Upstream(error))) if error.code.0 == -32603
    ));
    let requests = upstream.state.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].1["method"], "resources/list");
}

#[test]
fn passthrough_registration_is_atomic_and_shares_endpoint_identity() {
    let mut gateway = Gateway::new();
    gateway
        .register_upstream("first", "http://127.0.0.1:1/mcp")
        .unwrap();
    assert!(matches!(
        gateway.register_passthrough_endpoint("direct", "missing"),
        Err(GatewayError::UnknownUpstream(_))
    ));
    gateway
        .register_passthrough_endpoint("direct", "first")
        .unwrap();
    assert!(matches!(
        gateway.register_endpoint("direct", &[("a", "first")]),
        Err(GatewayError::DuplicateEndpoint(_))
    ));
    assert!(matches!(
        gateway.register_passthrough_endpoint("direct", "first"),
        Err(GatewayError::DuplicateEndpoint(_))
    ));
}

#[tokio::test]
async fn direct_reads_and_prompt_gets_preserve_input_required_without_discovery() {
    let a = start_fixture(false).await;
    let b = start_fixture(false).await;
    let gateway = gateway(&a, &b);
    let prompt = gateway
        .get_prompt("combined", GetPromptRequestParams::new("b__interactive"))
        .await
        .unwrap();
    assert!(
        matches!(prompt, GetPromptResponse::InputRequired(result) if result.request_state.as_deref() == Some("prompt-state"))
    );
    let resource = gateway
        .read_resource(
            "combined",
            ReadResourceRequestParams::new("b+file:///interactive"),
        )
        .await
        .unwrap();
    assert!(
        matches!(resource, ReadResourceResponse::InputRequired(result) if result.request_state.as_deref() == Some("resource-state"))
    );
    let tool = gateway
        .call_tool("combined", CallToolRequestParams::new("b__linked"))
        .await
        .unwrap();
    let CallToolResponse::Complete(tool) = tool else {
        panic!("expected tool response")
    };
    assert_eq!(
        serde_json::to_value(tool.content).unwrap()[0]["uri"],
        "b+file:///linked"
    );
    assert!(a.state.requests.lock().unwrap().is_empty());
    let requests = b.state.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .map(|(_, body)| body["method"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["prompts/get", "resources/read", "tools/call"]
    );
}

#[tokio::test]
async fn mixed_capabilities_skip_unsupported_tools_and_reject_bad_routes() {
    let a = start_fixture_with_capabilities(false, json!({"resources": {}})).await;
    let b = start_fixture_with_capabilities(false, json!({"tools": {}})).await;
    let gateway = gateway(&a, &b);
    let tools = gateway.list_tools("combined", None).await.unwrap();
    assert!(tools.tools.iter().all(|tool| tool.name.starts_with("b__")));
    assert!(matches!(
        gateway
            .read_resource(
                "combined",
                ReadResourceRequestParams::new("file:///no-namespace")
            )
            .await,
        Err(GatewayError::Bridge(BridgeError::InvalidResourceUri))
    ));
    assert!(matches!(
        gateway
            .read_resource(
                "combined",
                ReadResourceRequestParams::new("unknown+file:///x")
            )
            .await,
        Err(GatewayError::Bridge(BridgeError::UnknownNamespace(_)))
    ));
    for uri in ["b+file:///bad%xx", "b+file:///bad path", "b+relative/path"] {
        assert!(matches!(
            gateway
                .read_resource("combined", ReadResourceRequestParams::new(uri))
                .await,
            Err(GatewayError::Bridge(BridgeError::InvalidResourceUri))
        ));
    }
    assert!(matches!(
        gateway
            .get_prompt("combined", GetPromptRequestParams::new("review"))
            .await,
        Err(GatewayError::Bridge(BridgeError::InvalidPromptName))
    ));
    assert!(
        a.state
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|(_, body)| body["method"] == "server/discover")
    );
}

#[tokio::test]
async fn new_catalogs_collect_all_pages_and_fail_without_partial_results() {
    let a =
        start_configured_fixture(false, json!({"resources": {}, "prompts": {}}), false, true).await;
    let b =
        start_configured_fixture(false, json!({"resources": {}, "prompts": {}}), true, false).await;
    let mut gateway = Gateway::new();
    gateway.register_upstream("first", &a.uri).unwrap();
    gateway.register_upstream("second", &b.uri).unwrap();
    gateway
        .register_endpoint("first", &[("a", "first")])
        .unwrap();
    gateway
        .register_endpoint("both", &[("a", "first"), ("b", "second")])
        .unwrap();

    assert_eq!(
        gateway
            .list_prompts("first", None)
            .await
            .unwrap()
            .prompts
            .len(),
        2
    );
    assert_eq!(
        gateway
            .list_resources("first", None)
            .await
            .unwrap()
            .resources
            .len(),
        2
    );
    assert_eq!(
        gateway
            .list_resource_templates("first", None)
            .await
            .unwrap()
            .resource_templates
            .len(),
        2
    );
    for result in [
        gateway.list_prompts("both", None).await.map(|_| ()),
        gateway.list_resources("both", None).await.map(|_| ()),
        gateway
            .list_resource_templates("both", None)
            .await
            .map(|_| ()),
    ] {
        assert!(matches!(
            result,
            Err(GatewayError::Bridge(BridgeError::ListUpstream { namespace, .. })) if namespace == "b"
        ));
    }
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
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].1["method"], "server/discover");
        assert!(requests[1].1["params"].get("cursor").is_none());
        assert_eq!(requests[2].1["params"]["cursor"], "");
        for (headers, body) in &requests[1..] {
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
    assert_eq!(a.state.requests.lock().unwrap().len(), 3);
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
    let mut events = gateway.subscribe_tool_calls();
    assert!(matches!(
        gateway
            .call_tool("combined", CallToolRequestParams::new("a__tool"))
            .await,
        Err(GatewayError::Bridge(BridgeError::Transport(_)))
    ));
    assert_eq!(a.state.requests.lock().unwrap().len(), 1);
    assert!(b.state.requests.lock().unwrap().is_empty());
    let observed = call_events(&mut events, 3).await;
    assert!(matches!(
        observed[1].kind,
        ToolCallEventKind::DispatchStarted { .. }
    ));
    assert!(matches!(
        observed[2].kind,
        ToolCallEventKind::CallFinished {
            outcome: ToolCallOutcome::GatewayFailed {
                stage: ToolCallFailureStage::UpstreamExchange,
                reason: ToolCallFailureReason::Transport,
            },
            ..
        }
    ));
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
