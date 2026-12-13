//! Executes requests against one stateless Streamable HTTP upstream.

use rmcp::{
    model::{
        CallToolRequest, CallToolRequestParams, CallToolResponse, CallToolResult,
        ClientCapabilities, ClientJsonRpcMessage, ClientRequest, DEFAULT_LIST_ALL_MAX_PAGES,
        DiscoverRequest, DiscoverRequestParams, GetPromptRequest, GetPromptRequestParams,
        GetPromptResponse, ListPromptsRequest, ListPromptsResult, ListResourceTemplatesRequest,
        ListResourceTemplatesResult, ListResourcesRequest, ListResourcesResult, ListToolsRequest,
        ListToolsResult, MetaObject, NumberOrString, PaginatedRequestParams, Prompt,
        ProtocolVersion, ReadResourceRequest, ReadResourceRequestParams, ReadResourceResponse,
        RequestMetaObject, Resource, ResourceTemplate, ServerCapabilities, ServerJsonRpcMessage,
        ServerResult, Tool,
    },
    transport::{
        StreamableHttpClientTransport, Transport,
        streamable_http_client::StreamableHttpClientTransportConfig,
    },
};

use crate::BridgeError;

#[derive(Debug)]
pub struct Upstream {
    id: String,
    uri: String,
}

impl Upstream {
    pub fn new(id: &str, uri: &str) -> Self {
        Self {
            id: id.to_owned(),
            uri: uri.to_owned(),
        }
    }

    pub(super) fn uri(&self) -> &str {
        &self.uri
    }
}

pub enum ToolCallStep<'a> {
    Routed {
        upstream_id: &'a str,
        tool_name: &'a str,
    },
    DispatchStarted,
    UpstreamResponded(Result<&'a ServerResult, i32>),
}

pub type ToolCallObserver<'a> = dyn FnMut(ToolCallStep<'_>) + Send + 'a;

pub(super) fn prepare_meta(meta: &mut Option<RequestMetaObject>) -> Result<(), BridgeError> {
    let meta = meta.get_or_insert_default();
    if meta.0.0.contains_key("progressToken") {
        return Err(BridgeError::ProgressNotSupported);
    }
    let [version_key, capabilities_key] = RequestMetaObject::DRAFT_REQUIRED_KEYS;
    if meta.0.0.contains_key(version_key) {
        if meta.protocol_version() != Some(ProtocolVersion::V_2026_07_28) {
            return Err(BridgeError::InvalidProtocolVersion);
        }
    } else {
        meta.set_protocol_version(ProtocolVersion::V_2026_07_28);
    }
    if meta.0.0.contains_key(capabilities_key) {
        if meta.client_capabilities().is_none() {
            return Err(BridgeError::InvalidClientCapabilities);
        }
    } else {
        meta.set_client_capabilities(ClientCapabilities::default());
    }
    Ok(())
}

pub(super) trait Catalog: Sized {
    type Result;

    fn supported(capabilities: &ServerCapabilities) -> bool;
    fn request(params: PaginatedRequestParams) -> ClientRequest;
    fn result(result: ServerResult) -> Result<Self::Result, BridgeError>;
    fn page(result: ServerResult) -> Result<(Vec<Self>, Option<String>), BridgeError>;
}

macro_rules! catalog {
    ($item:ty, $capability:ident, $request:ident, $variant:ident, $field:ident) => {
        impl Catalog for $item {
            type Result = $variant;

            fn supported(capabilities: &ServerCapabilities) -> bool {
                capabilities.$capability.is_some()
            }

            fn request(params: PaginatedRequestParams) -> ClientRequest {
                ClientRequest::$request($request::with_param(params))
            }

            fn result(result: ServerResult) -> Result<Self::Result, BridgeError> {
                match result {
                    ServerResult::$variant(page) => Ok(page),
                    _ => Err(BridgeError::UnexpectedResponse),
                }
            }

            fn page(result: ServerResult) -> Result<(Vec<Self>, Option<String>), BridgeError> {
                let page = Self::result(result)?;
                Ok((page.$field, page.next_cursor))
            }
        }
    };
}

catalog!(Tool, tools, ListToolsRequest, ListToolsResult, tools);
catalog!(
    Prompt,
    prompts,
    ListPromptsRequest,
    ListPromptsResult,
    prompts
);
catalog!(
    Resource,
    resources,
    ListResourcesRequest,
    ListResourcesResult,
    resources
);
catalog!(
    ResourceTemplate,
    resources,
    ListResourceTemplatesRequest,
    ListResourceTemplatesResult,
    resource_templates
);

pub(super) async fn list_page<T: Catalog>(
    uri: &str,
    mut params: PaginatedRequestParams,
) -> Result<T::Result, BridgeError> {
    prepare_meta(&mut params.meta)?;
    T::result(exchange(uri, T::request(params), None).await?)
}

pub(super) async fn list<T: Catalog>(
    uri: &str,
    mut params: PaginatedRequestParams,
) -> Result<Vec<T>, BridgeError> {
    let mut discover = DiscoverRequest::new(DiscoverRequestParams {});
    discover
        .extensions
        .insert(params.meta.clone().unwrap_or_default());
    let ServerResult::DiscoverResult(discovery) =
        exchange(uri, ClientRequest::DiscoverRequest(discover), None).await?
    else {
        return Err(BridgeError::UnexpectedResponse);
    };
    if !discovery
        .supported_versions
        .contains(&ProtocolVersion::V_2026_07_28)
    {
        return Err(BridgeError::InvalidProtocolVersion);
    }
    if !T::supported(&discovery.capabilities) {
        return Ok(Vec::new());
    }

    let mut items = Vec::new();
    for _ in 0..DEFAULT_LIST_ALL_MAX_PAGES {
        let (page, cursor) = T::page(exchange(uri, T::request(params.clone()), None).await?)?;
        items.extend(page);
        let Some(cursor) = cursor else {
            return Ok(items);
        };
        params.cursor = Some(cursor);
    }
    Err(BridgeError::ListPageLimit(DEFAULT_LIST_ALL_MAX_PAGES))
}

pub(super) async fn get_prompt(
    uri: &str,
    mut params: GetPromptRequestParams,
) -> Result<GetPromptResponse, BridgeError> {
    prepare_meta(&mut params.meta)?;
    match exchange(
        uri,
        ClientRequest::GetPromptRequest(GetPromptRequest::new(params)),
        None,
    )
    .await?
    {
        ServerResult::GetPromptResult(result) => Ok(GetPromptResponse::Complete(result)),
        ServerResult::InputRequiredResult(result) => Ok(GetPromptResponse::InputRequired(result)),
        _ => Err(BridgeError::UnexpectedResponse),
    }
}

pub(super) async fn read_resource(
    uri: &str,
    mut params: ReadResourceRequestParams,
) -> Result<ReadResourceResponse, BridgeError> {
    prepare_meta(&mut params.meta)?;
    match exchange(
        uri,
        ClientRequest::ReadResourceRequest(ReadResourceRequest::new(params)),
        None,
    )
    .await?
    {
        ServerResult::ReadResourceResult(result) => Ok(ReadResourceResponse::Complete(result)),
        ServerResult::InputRequiredResult(result) => {
            Ok(ReadResourceResponse::InputRequired(result))
        }
        _ => Err(BridgeError::UnexpectedResponse),
    }
}

pub(super) async fn call_tool(
    upstream: &Upstream,
    mut params: CallToolRequestParams,
    observe: &mut ToolCallObserver<'_>,
) -> Result<CallToolResponse, BridgeError> {
    observe(ToolCallStep::Routed {
        upstream_id: &upstream.id,
        tool_name: &params.name,
    });
    prepare_meta(&mut params.meta)?;
    let request = ClientRequest::CallToolRequest(CallToolRequest::new(params));
    match exchange(upstream.uri(), request, Some(observe)).await? {
        ServerResult::CallToolResult(result) => Ok(CallToolResponse::Complete(result)),
        ServerResult::InputRequiredResult(result) => Ok(CallToolResponse::InputRequired(result)),
        ServerResult::CreateTaskResult(result) => Ok(CallToolResponse::Task(result)),
        ServerResult::EmptyResult(_) => {
            let mut result = CallToolResult::default();
            result.result_type = None;
            Ok(CallToolResponse::Complete(result))
        }
        ServerResult::TaskAckResult(ack) => {
            let mut result = CallToolResult::default();
            result.result_type = Some(ack.result_type);
            result.meta = ack.meta;
            Ok(CallToolResponse::Complete(result))
        }
        ServerResult::CustomResult(custom) => {
            let object = custom
                .0
                .as_object()
                .ok_or(BridgeError::UnexpectedResponse)?;
            let meta = object
                .get("_meta")
                .and_then(|value| value.as_object())
                .filter(|_| object.len() == 1)
                .ok_or(BridgeError::UnexpectedResponse)?;
            let mut result = CallToolResult::default();
            result.result_type = None;
            result.meta = Some(MetaObject(meta.clone()));
            Ok(CallToolResponse::Complete(result))
        }
        _ => Err(BridgeError::UnexpectedResponse),
    }
}

async fn exchange(
    uri: &str,
    request: ClientRequest,
    mut observe: Option<&mut ToolCallObserver<'_>>,
) -> Result<ServerResult, BridgeError> {
    let config =
        StreamableHttpClientTransportConfig::with_uri(uri).reinit_on_expired_session(false);
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
        .map_err(|error| BridgeError::Transport(Box::new(error)))?;
    let mut transport = StreamableHttpClientTransport::with_client(client, config);
    let id = NumberOrString::Number(1);
    if let Some(observe) = &mut observe {
        observe(ToolCallStep::DispatchStarted);
    }
    transport
        .send(ClientJsonRpcMessage::request(request, id.clone()))
        .await
        .map_err(|error| BridgeError::Transport(Box::new(error)))?;
    let response = match transport.receive().await {
        Some(ServerJsonRpcMessage::Response(response)) if response.id == id => Ok(response.result),
        Some(ServerJsonRpcMessage::Error(error))
            if error.id.as_ref().is_none_or(|value| *value == id) =>
        {
            Err(BridgeError::Upstream(error.error))
        }
        Some(ServerJsonRpcMessage::Response(_) | ServerJsonRpcMessage::Error(_)) => {
            Err(BridgeError::UnexpectedResponseId)
        }
        Some(_) => Err(BridgeError::UnexpectedResponse),
        None => Err(BridgeError::ConnectionClosed),
    };
    if let Some(observe) = observe {
        match &response {
            Ok(result) => observe(ToolCallStep::UpstreamResponded(Ok(result))),
            Err(BridgeError::Upstream(error)) => {
                observe(ToolCallStep::UpstreamResponded(Err(error.code.0)))
            }
            Err(_) => {}
        }
    }
    transport
        .close()
        .await
        .map_err(|error| BridgeError::Transport(Box::new(error)))?;
    response
}
