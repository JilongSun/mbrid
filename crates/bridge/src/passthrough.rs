use rmcp::model::{Prompt, Resource, ResourceTemplate, Tool};

use crate::{
    BridgeError, CallToolRequestParams, CallToolResponse, GetPromptRequestParams,
    GetPromptResponse, ListPromptsResult, ListResourceTemplatesResult, ListResourcesResult,
    ListToolsResult, PaginatedRequestParams, ReadResourceRequestParams, ReadResourceResponse,
    ToolCallObserver, Upstream, upstream,
};

/// Forwards supported operations to one upstream without namespacing or discovery.
#[derive(Debug)]
pub struct Passthrough {
    upstream: Upstream,
}

impl Passthrough {
    pub fn new(upstream: Upstream) -> Self {
        Self { upstream }
    }

    pub async fn list_tools(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListToolsResult, BridgeError> {
        upstream::list_page::<Tool>(self.upstream.uri(), params).await
    }

    pub async fn list_prompts(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListPromptsResult, BridgeError> {
        upstream::list_page::<Prompt>(self.upstream.uri(), params).await
    }

    pub async fn list_resources(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListResourcesResult, BridgeError> {
        upstream::list_page::<Resource>(self.upstream.uri(), params).await
    }

    pub async fn list_resource_templates(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListResourceTemplatesResult, BridgeError> {
        upstream::list_page::<ResourceTemplate>(self.upstream.uri(), params).await
    }

    pub async fn call_tool(
        &self,
        params: CallToolRequestParams,
        observe: &mut ToolCallObserver<'_>,
    ) -> Result<CallToolResponse, BridgeError> {
        upstream::call_tool(&self.upstream, params, observe).await
    }

    pub async fn get_prompt(
        &self,
        params: GetPromptRequestParams,
    ) -> Result<GetPromptResponse, BridgeError> {
        upstream::get_prompt(self.upstream.uri(), params).await
    }

    pub async fn read_resource(
        &self,
        params: ReadResourceRequestParams,
    ) -> Result<ReadResourceResponse, BridgeError> {
        upstream::read_resource(self.upstream.uri(), params).await
    }
}
