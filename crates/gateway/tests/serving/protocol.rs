use axum::{
    http::{StatusCode, header},
    response::IntoResponse,
};
use mbrid_gateway::{Failure, Outcome};
use reqwest::RequestBuilder;
use serde_json::{Value, json};

use super::fixture::{Host, assert_pending, bounded};

fn request(host: &Host, method: &str, mut params: Value) -> RequestBuilder {
    let mut request = host.post(method);
    if let Some(name) = params.get("name").or_else(|| params.get("uri")) {
        request = request.header("mcp-name", name.as_str().unwrap());
    }
    params["_meta"] = json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {"elicitation": {"form": {}}},
        "traceparent": "trace"
    });
    request.body(
        json!({
            "jsonrpc": "2.0", "id": 42, "method": method, "params": params
        })
        .to_string(),
    )
}

async fn check_forwarding(host: &mut Host, method: &str, params: Value, result: Value) {
    let request = request(host, method, params.clone());
    let (pending, response) = host.begin_request(request).await;
    let received: Value = serde_json::from_str(&pending.body).unwrap();
    assert_eq!(received["method"], method);
    assert_eq!(pending.headers["mcp-method"], method);
    assert_eq!(pending.headers["mcp-protocol-version"], "2026-07-28");
    assert_eq!(
        pending.headers.get("mcp-name").map(|v| v.to_str().unwrap()),
        params
            .get("name")
            .or_else(|| params.get("uri"))
            .and_then(Value::as_str)
    );
    let mut actual = received["params"].clone();
    let meta = actual.as_object_mut().unwrap().remove("_meta").unwrap();
    assert_eq!(meta["traceparent"], "trace");
    assert_eq!(
        meta["io.modelcontextprotocol/clientCapabilities"],
        json!({"elicitation":{"form":{}}})
    );
    assert_eq!(actual, params);
    pending.result(&result.to_string());
    let reply: Value = serde_json::from_str(&bounded(response).await.unwrap()).unwrap();
    assert_eq!(reply, json!({"jsonrpc":"2.0", "id":42, "result":result}));
}

#[tokio::test]
async fn discovery_describes_the_gateway_without_probing_the_upstream() {
    let host = Host::start().await;
    let response = request(&host, "server/discover", json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
    assert_eq!(reply["id"], 42);
    let result = &reply["result"];
    assert_eq!(result["resultType"], "complete");
    assert_eq!(result["supportedVersions"], json!(["2026-07-28"]));
    assert_eq!(
        result["capabilities"],
        json!({"tools":{}, "prompts":{}, "resources":{}})
    );
    assert_eq!(result["ttlMs"], 0);
    assert_eq!(result["cacheScope"], "private");
    assert_eq!(
        result["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
        "mbrid"
    );
    assert!(host.window().list().is_empty());
    host.shutdown().await;
}

#[tokio::test]
async fn rejects_malformed_parameters_and_mismatched_resource_headers_before_forwarding() {
    let host = Host::start().await;
    for (request, code) in [
        (request(&host, "tools/list", json!({"cursor":7})), -32602),
        (
            request(
                &host,
                "prompts/get",
                json!({"name":"review","arguments":[]}),
            ),
            -32602,
        ),
        (
            request(&host, "resources/read", json!({"name":"readme"})),
            -32602,
        ),
        (
            request(&host, "resources/read", json!({"uri":"file:///readme"}))
                .header("mcp-name", "file:///other"),
            -32020,
        ),
    ] {
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let reply: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
        assert_eq!(reply["id"], 42);
        assert_eq!(reply["error"]["code"], code);
    }
    assert!(host.window().list().is_empty());
    host.shutdown().await;
}

#[tokio::test]
async fn each_catalog_request_forwards_one_page_including_empty_cursors() {
    let mut host = Host::start().await;
    for (method, field, item, cursor, second) in [
        (
            "tools/list",
            "tools",
            json!({
                "name":"lookup__more", "inputSchema":{"type":"object","properties":{"query":{"type":"string"}}},
                "_meta":{"example":"retained"}
            }),
            "",
            json!({"name":"another","inputSchema":{"type":"object"}}),
        ),
        (
            "prompts/list",
            "prompts",
            json!({
                "name":"review","arguments":[{"name":"code","required":true}]
            }),
            "next",
            json!({"name":"second"}),
        ),
        (
            "resources/list",
            "resources",
            json!({
                "name":"readme","uri":"file:///readme?x=1#section","mimeType":"text/plain"
            }),
            "next",
            json!({"name":"second","uri":"file:///second"}),
        ),
        (
            "resources/templates/list",
            "resourceTemplates",
            json!({
                "name":"docs","uriTemplate":"file:///docs/{path}"
            }),
            "next",
            json!({"name":"second","uriTemplate":"file:///second/{id}"}),
        ),
    ] {
        check_forwarding(
            &mut host,
            method,
            json!({}),
            json!({
                "resultType":"complete", (field):[item], "nextCursor":cursor,
                "_meta":{"fixture":"preserved"}, "ttlMs":1234, "cacheScope":"private"
            }),
        )
        .await;
        check_forwarding(
            &mut host,
            method,
            json!({"cursor":cursor}),
            json!({
                "resultType":"complete", (field):[second]
            }),
        )
        .await;
    }
    assert!(host.window().list().is_empty());
    host.shutdown().await;
}

#[tokio::test]
async fn preserves_names_links_opaque_state_and_contentless_results() {
    let mut host = Host::start().await;
    check_forwarding(&mut host, "prompts/get", json!({
        "name":"review", "arguments":{"code":"42"}
    }), json!({
        "resultType":"complete", "messages":[
            {"role":"user","content":{"type":"resource_link","uri":"file:///readme?x=1#section","name":"readme"}},
            {"role":"user","content":{"type":"resource","resource":{"uri":"file:///embedded","text":"embedded"}}}
        ]
    })).await;
    check_forwarding(&mut host, "resources/read", json!({"uri":"file:///docs/x%20y?x=1#s"}), json!({
        "resultType":"complete", "contents":[{"uri":"file:///docs/x%20y?x=1#s","text":"content"}],
        "ttlMs":0,"cacheScope":"private"
    })).await;
    for (method, params, state) in [
        ("prompts/get", json!({"name":"interactive"}), "prompt-state"),
        (
            "resources/read",
            json!({"uri":"file:///interactive"}),
            "resource-state",
        ),
        ("tools/call", json!({"name":"interactive"}), "opaque-state"),
    ] {
        check_forwarding(
            &mut host,
            method,
            params,
            json!({
                "resultType":"input_required", "requestState":state
            }),
        )
        .await;
    }
    check_forwarding(&mut host, "tools/call", json!({
        "name":"search__more","arguments":{"query":"hello"},
        "inputResponses":{"approval":{"action":"accept"}},"requestState":"opaque-state"
    }), json!({
        "resultType":"complete","content":[{"type":"resource_link","uri":"file:///linked","name":"linked"}]
    })).await;
    check_forwarding(
        &mut host,
        "tools/call",
        json!({"name":"empty"}),
        json!({"_meta":{"note":"fixture"}}),
    )
    .await;
    assert_eq!(host.window().list().len(), 3);
    host.shutdown().await;
}

#[tokio::test]
async fn draining_waits_for_a_catalog_error_without_recording_a_tool_call() {
    let mut host = Host::start().await;
    let request = request(&host, "resources/list", json!({}));
    let (pending, response) = host.begin_request(request).await;
    assert_eq!(pending.headers["mcp-method"], "resources/list");
    host.active.request_stop();
    assert_pending(host.active.wait_stopped()).await;
    let error = json!({"code":-32603,"message":"catalog failed"});
    pending.respond("error", &error.to_string(), false);
    let reply: Value = serde_json::from_str(&bounded(response).await.unwrap()).unwrap();
    assert_eq!(reply, json!({"jsonrpc":"2.0", "id":42, "error":error}));
    bounded(host.active.wait_stopped()).await;
    assert!(host.window().list().is_empty());
    host.shutdown().await;
}

#[tokio::test]
async fn redirects_do_not_replay_the_request() {
    let mut host = Host::start().await;
    let (pending, response) = host.begin_call("redirect", "{}").await;
    pending
        .release
        .send((StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, "/mcp")]).into_response())
        .unwrap();
    let reply: Value = serde_json::from_str(&bounded(response).await.unwrap()).unwrap();
    assert_eq!(reply["error"]["code"], -32603);
    assert_eq!(
        host.window().list()[0].outcome,
        Some(Outcome::Failed(Failure::UpstreamHttp(307)))
    );
    host.shutdown().await;
}
