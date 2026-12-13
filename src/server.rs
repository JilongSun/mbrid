use std::{borrow::Cow, sync::Arc};

use axum::Router;
use mbrid_gateway::{
    BridgeError, CallToolRequestParams, CallToolResponse, Gateway, GatewayError,
    GetPromptRequestParams, GetPromptResponse, ListPromptsResult, ListResourceTemplatesResult,
    ListResourcesResult, ListToolsResult, PaginatedRequestParams, ReadResourceRequestParams,
    ReadResourceResponse,
};
use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    model::{Implementation, ProtocolVersion, ServerCapabilities, ServerConfig},
    service::RequestContext,
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    },
};

use crate::config::Config;

#[derive(Clone)]
/// Adapts one registered Gateway endpoint to rmcp's downstream server contract.
struct EndpointHandler {
    gateway: Arc<Gateway>,
    endpoint: String,
}

impl ServerHandler for EndpointHandler {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_prompts()
                .enable_resources()
                .build(),
        )
        .with_server_info(Implementation::new("mbrid", env!("CARGO_PKG_VERSION")))
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(&[ProtocolVersion::V_2026_07_28])
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        self.gateway
            .list_tools(&self.endpoint, request)
            .await
            .map_err(|error| gateway_error(error, "Gateway could not list tools"))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        self.gateway
            .call_tool(&self.endpoint, request)
            .await
            .map_err(|error| gateway_error(error, "Gateway could not complete the tool call"))
    }

    async fn list_prompts(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListPromptsResult, ErrorData> {
        self.gateway
            .list_prompts(&self.endpoint, request)
            .await
            .map_err(|error| gateway_error(error, "Gateway could not list prompts"))
    }

    async fn list_resources(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, ErrorData> {
        self.gateway
            .list_resources(&self.endpoint, request)
            .await
            .map_err(|error| gateway_error(error, "Gateway could not list resources"))
    }

    async fn list_resource_templates(
        &self,
        request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, ErrorData> {
        self.gateway
            .list_resource_templates(&self.endpoint, request)
            .await
            .map_err(|error| gateway_error(error, "Gateway could not list resource templates"))
    }

    async fn get_prompt(
        &self,
        request: GetPromptRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<GetPromptResponse, ErrorData> {
        self.gateway
            .get_prompt(&self.endpoint, request)
            .await
            .map_err(|error| gateway_error(error, "Gateway could not get prompt"))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, ErrorData> {
        self.gateway
            .read_resource(&self.endpoint, request)
            .await
            .map_err(|error| gateway_error(error, "Gateway could not read resource"))
    }
}

fn gateway_error(error: GatewayError, message: &'static str) -> ErrorData {
    match error {
        GatewayError::Bridge(BridgeError::Upstream(error)) => error,
        GatewayError::Bridge(
            BridgeError::InvalidToolName
            | BridgeError::InvalidPromptName
            | BridgeError::InvalidResourceUri
            | BridgeError::UnknownNamespace(_)
            | BridgeError::ProgressNotSupported
            | BridgeError::InvalidProtocolVersion
            | BridgeError::InvalidClientCapabilities
            | BridgeError::InvalidListCursor,
        ) => ErrorData::invalid_params(error.to_string(), None),
        GatewayError::Bridge(BridgeError::ListUpstream { namespace, source }) => {
            let message = format!("Could not list upstream catalog for namespace: {namespace}");
            eprintln!("{message}: {source}");
            ErrorData::internal_error(message, None)
        }
        error => {
            eprintln!("{message}: {error}");
            ErrorData::internal_error(message, None)
        }
    }
}

pub fn router(config: &Config, gateway: Gateway) -> Router {
    let gateway = Arc::new(gateway);
    let mut router = Router::new();
    for endpoint in &config.endpoints {
        let handler = EndpointHandler {
            gateway: gateway.clone(),
            endpoint: endpoint.id.clone(),
        };
        let service: StreamableHttpService<EndpointHandler, LocalSessionManager> =
            StreamableHttpService::new(
                move || Ok(handler.clone()),
                Default::default(),
                StreamableHttpServerConfig::default()
                    .with_legacy_session_mode(false)
                    .with_stateless_protocol_metadata_required(true)
                    .with_json_response(true)
                    .enforce_origin_validation(),
            );
        router = router.route_service(&format!("/mcp/{}", endpoint.id), service);
    }
    router
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    use axum::{Json, Router, extract::State, routing::post};
    use mbrid_gateway::{
        ToolCallEvent, ToolCallEventKind, ToolCallFailureReason, ToolCallFailureStage,
        ToolCallOutcome, ToolCallSubscription, UpstreamToolCallReply,
    };
    use serde_json::{Value, json};
    use tokio::{net::TcpListener, task::JoinHandle};

    use super::router;
    use crate::config::Config;

    struct Server {
        uri: String,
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
            uri: format!("http://{address}"),
            task,
        }
    }

    async fn upstream(
        State(requests): State<Arc<Mutex<Vec<Value>>>>,
        Json(request): Json<Value>,
    ) -> Json<Value> {
        requests.lock().unwrap().push(request.clone());
        if request["method"] == "server/discover" {
            return Json(json!({
                "jsonrpc": "2.0", "id": request["id"],
                "result": {
                    "resultType": "complete", "supportedVersions": ["2026-07-28"],
                    "capabilities": {"tools": {}, "resources": {}, "prompts": {}}, "ttlMs": 0, "cacheScope": "private"
                }
            }));
        }
        if request["method"] == "tools/list" {
            let mut result = json!({"resultType": "complete", "tools": [{
                "name": "lookup", "inputSchema": {"type": "object"}
            }]});
            if request["params"]["cursor"] == "page-2" {
                result["nextCursor"] = json!("page-3");
            }
            return Json(json!({
                "jsonrpc": "2.0", "id": request["id"],
                "result": result
            }));
        }
        let result = match request["method"].as_str().unwrap() {
            "prompts/list" => Some(json!({"resultType":"complete", "prompts":[{"name":"review"}]})),
            "prompts/get" => Some(
                json!({"resultType":"complete", "messages":[{"role":"user","content":{"type":"resource_link", "uri":"file:///readme","name":"readme"}}]}),
            ),
            "resources/list" => Some(
                json!({"resultType":"complete", "resources":[{"name":"readme","uri":"file:///readme"}]}),
            ),
            "resources/templates/list" => Some(
                json!({"resultType":"complete","resourceTemplates":[{"name":"docs","uriTemplate":"file:///docs/{path}"}]}),
            ),
            "resources/read" => Some(
                json!({"resultType":"complete","contents":[{"uri":request["params"]["uri"],"text":"ok"}],"ttlMs":0,"cacheScope":"private"}),
            ),
            _ => None,
        };
        if let Some(result) = result {
            return Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result}));
        }
        if request["params"]["name"] == "error" {
            return Json(json!({
                "jsonrpc": "2.0", "id": request["id"],
                "error": {"code": -32602, "message": "upstream", "data": {"source": "fixture"}}
            }));
        }
        if request["params"]["name"] == "interactive" {
            return Json(json!({
                "jsonrpc": "2.0", "id": request["id"],
                "result": {"resultType": "input_required", "requestState": "opaque-state"}
            }));
        }
        Json(json!({
            "jsonrpc": "2.0", "id": request["id"],
            "result": {"resultType": "complete", "content": [{"type": "text", "text": "ok"}]}
        }))
    }

    async fn post_mcp(client: &reqwest::Client, url: &str, method: &str, params: Value) -> Value {
        let mut request = client
            .post(url)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-protocol-version", "2026-07-28")
            .header("mcp-method", method);
        if let Some(name) = params
            .get("name")
            .or_else(|| params.get("uri"))
            .and_then(Value::as_str)
        {
            request = request.header("mcp-name", name);
        }
        let response = request
            .body(
                json!({"jsonrpc": "2.0", "id": 42, "method": method, "params": params}).to_string(),
            )
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body = response.bytes().await.unwrap();
        assert!(
            status.is_success(),
            "{status}: {}",
            String::from_utf8_lossy(&body)
        );
        serde_json::from_slice(&body).unwrap()
    }

    fn metadata() -> Value {
        json!({
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {}
        })
    }

    async fn next_event(events: &mut ToolCallSubscription) -> Arc<ToolCallEvent> {
        tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn configured_server_routes_calls_and_preserves_upstream_errors() {
        let requests_a = Arc::new(Mutex::new(Vec::new()));
        let requests_b = Arc::new(Mutex::new(Vec::new()));
        let a = start(
            Router::new()
                .route("/mcp", post(upstream))
                .with_state(requests_a.clone()),
        )
        .await;
        let b = start(
            Router::new()
                .route("/mcp", post(upstream))
                .with_state(requests_b.clone()),
        )
        .await;
        let config: Config = toml::from_str(&format!(
            r#"
                listen = "127.0.0.1:0"
                [[upstreams]]
                id = "first"
                uri = "{}/mcp"
                [[upstreams]]
                id = "second"
                uri = "{}/mcp"
                [[endpoints]]
                id = "combined"
                [[endpoints.bindings]]
                namespace = "a"
                upstream = "first"
                [[endpoints.bindings]]
                namespace = "b"
                upstream = "second"
                [[endpoints]]
                id = "direct"
                mode = "passthrough"
                upstream = "second"
            "#,
            a.uri, b.uri
        ))
        .unwrap();
        let gateway = config.gateway().unwrap();
        let mut events = gateway.subscribe_tool_calls();
        let server = start(router(&config, gateway)).await;
        let url = format!("{}/mcp/combined", server.uri);
        let client = reqwest::Client::new();
        let call =
            |name| json!({"name": name, "arguments": {"query": "hello"}, "_meta": metadata()});

        let response = post_mcp(&client, &url, "tools/call", call("b__lookup")).await;
        assert_eq!(response["id"], 42);
        assert_eq!(response["result"]["content"][0]["text"], "ok");
        assert!(requests_a.lock().unwrap().is_empty());
        assert_eq!(requests_b.lock().unwrap().len(), 1);
        assert_eq!(requests_b.lock().unwrap()[0]["params"]["name"], "lookup");
        assert_eq!(
            requests_b.lock().unwrap()[0]["params"]["arguments"]["query"],
            "hello"
        );
        for _ in 0..4 {
            next_event(&mut events).await;
        }

        let response = post_mcp(&client, &url, "tools/call", call("a__error")).await;
        assert_eq!(response["error"]["code"], -32602);
        assert_eq!(response["error"]["data"]["source"], "fixture");
        assert_eq!(requests_a.lock().unwrap().len(), 1);
        assert_eq!(requests_b.lock().unwrap().len(), 1);
        for _ in 0..2 {
            next_event(&mut events).await;
        }
        let replied = next_event(&mut events).await;
        assert!(matches!(
            replied.kind,
            ToolCallEventKind::UpstreamResponded {
                reply: UpstreamToolCallReply::RpcError { code: -32602 }
            }
        ));
        let finished = next_event(&mut events).await;
        assert_eq!(replied.call_id, finished.call_id);
        assert!(matches!(
            finished.kind,
            ToolCallEventKind::CallFinished {
                outcome: ToolCallOutcome::UpstreamRpcError { code: -32602 },
                ..
            }
        ));

        let response = post_mcp(&client, &url, "tools/call", call("unknown__tool")).await;
        assert_eq!(response["error"]["code"], -32602);
        assert_eq!(requests_a.lock().unwrap().len(), 1);
        assert_eq!(requests_b.lock().unwrap().len(), 1);
        let rejected = next_event(&mut events).await;
        let finished = next_event(&mut events).await;
        assert!(matches!(
            rejected.kind,
            ToolCallEventKind::CallStarted { .. }
        ));
        assert_eq!(rejected.call_id, finished.call_id);
        assert!(matches!(
            finished.kind,
            ToolCallEventKind::CallFinished {
                target: None,
                outcome: ToolCallOutcome::GatewayFailed {
                    stage: ToolCallFailureStage::Routing,
                    reason: ToolCallFailureReason::UnknownNamespace,
                },
            }
        ));

        let response = post_mcp(&client, &url, "tools/call", call("a__interactive")).await;
        assert_eq!(response["result"]["resultType"], "input_required");
        assert_eq!(response["result"]["requestState"], "opaque-state");
        assert_eq!(requests_a.lock().unwrap().len(), 2);
        assert_eq!(requests_b.lock().unwrap().len(), 1);

        let response = post_mcp(
            &client,
            &url,
            "server/discover",
            json!({"_meta": metadata()}),
        )
        .await;
        assert_eq!(
            response["result"]["supportedVersions"],
            json!(["2026-07-28"])
        );
        assert_eq!(
            response["result"]["capabilities"],
            json!({"tools": {}, "resources": {}, "prompts": {}})
        );
        assert_eq!(requests_a.lock().unwrap().len(), 2);
        assert_eq!(requests_b.lock().unwrap().len(), 1);

        let response = post_mcp(&client, &url, "tools/list", json!({"_meta": metadata()})).await;
        assert_eq!(
            response["result"]["tools"],
            json!([
                {"name": "a__lookup", "inputSchema": {"type": "object"}},
                {"name": "b__lookup", "inputSchema": {"type": "object"}}
            ])
        );
        assert_eq!(requests_a.lock().unwrap()[2]["method"], "server/discover");
        assert_eq!(requests_a.lock().unwrap()[3]["method"], "tools/list");
        assert_eq!(requests_b.lock().unwrap()[1]["method"], "server/discover");
        assert_eq!(requests_b.lock().unwrap()[2]["method"], "tools/list");

        let prompts = post_mcp(&client, &url, "prompts/list", json!({"_meta":metadata()})).await;
        assert_eq!(prompts["result"]["prompts"][0]["name"], "a__review");
        assert_eq!(prompts["result"]["prompts"][1]["name"], "b__review");
        let prompt = post_mcp(
            &client,
            &url,
            "prompts/get",
            json!({"name":"b__review","_meta":metadata()}),
        )
        .await;
        assert_eq!(
            prompt["result"]["messages"][0]["content"]["uri"],
            "b+file:///readme"
        );
        let resources =
            post_mcp(&client, &url, "resources/list", json!({"_meta":metadata()})).await;
        assert_eq!(
            resources["result"]["resources"][1]["uri"],
            "b+file:///readme"
        );
        let templates = post_mcp(
            &client,
            &url,
            "resources/templates/list",
            json!({"_meta":metadata()}),
        )
        .await;
        assert_eq!(
            templates["result"]["resourceTemplates"][1]["uriTemplate"],
            "b+file:///docs/{path}"
        );
        let resource = post_mcp(
            &client,
            &url,
            "resources/read",
            json!({"uri":"b+file:///readme","_meta":metadata()}),
        )
        .await;
        assert_eq!(resource["result"]["contents"][0]["uri"], "b+file:///readme");
        assert_eq!(resource["result"]["contents"][0]["text"], "ok");

        let direct = format!("{}/mcp/direct", server.uri);
        let before = requests_b.lock().unwrap().len();
        let discovery = post_mcp(
            &client,
            &direct,
            "server/discover",
            json!({"_meta": metadata()}),
        )
        .await;
        assert_eq!(
            discovery["result"]["capabilities"],
            json!({"tools": {}, "resources": {}, "prompts": {}})
        );
        assert_eq!(requests_b.lock().unwrap().len(), before);
        let page = post_mcp(
            &client,
            &direct,
            "tools/list",
            json!({"cursor":"page-2", "_meta":metadata()}),
        )
        .await;
        assert_eq!(page["result"]["tools"][0]["name"], "lookup");
        assert_eq!(page["result"]["nextCursor"], "page-3");
        let prompt = post_mcp(
            &client,
            &direct,
            "prompts/get",
            json!({"name":"review", "_meta":metadata()}),
        )
        .await;
        assert_eq!(
            prompt["result"]["messages"][0]["content"]["uri"],
            "file:///readme"
        );
        let resource = post_mcp(
            &client,
            &direct,
            "resources/read",
            json!({"uri":"file:///readme", "_meta":metadata()}),
        )
        .await;
        assert_eq!(resource["result"]["contents"][0]["uri"], "file:///readme");
        let requests = requests_b.lock().unwrap();
        assert_eq!(requests.len(), before + 3);
        assert_eq!(requests[before]["params"]["cursor"], "page-2");
        assert_eq!(requests[before + 1]["params"]["name"], "review");
        assert_eq!(requests[before + 2]["params"]["uri"], "file:///readme");
    }
}
