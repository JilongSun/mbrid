use rmcp::model::{Prompt, Resource, ResourceTemplate, Tool};

use crate::{
    BridgeError, CallToolRequestParams, CallToolResponse, GetPromptRequestParams,
    GetPromptResponse, ListPromptsResult, ListResourceTemplatesResult, ListResourcesResult,
    ListToolsResult, PaginatedRequestParams, ReadResourceRequestParams, ReadResourceResponse,
    upstream,
};

/// Forwards supported operations to one upstream without namespacing or discovery.
#[derive(Debug)]
pub struct Passthrough {
    uri: String,
}

impl Passthrough {
    pub fn new(uri: String) -> Self {
        Self { uri }
    }

    pub async fn list_tools(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListToolsResult, BridgeError> {
        upstream::list_page::<Tool>(&self.uri, params).await
    }

    pub async fn list_prompts(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListPromptsResult, BridgeError> {
        upstream::list_page::<Prompt>(&self.uri, params).await
    }

    pub async fn list_resources(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListResourcesResult, BridgeError> {
        upstream::list_page::<Resource>(&self.uri, params).await
    }

    pub async fn list_resource_templates(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListResourceTemplatesResult, BridgeError> {
        upstream::list_page::<ResourceTemplate>(&self.uri, params).await
    }

    pub async fn call_tool(
        &self,
        params: CallToolRequestParams,
    ) -> Result<CallToolResponse, BridgeError> {
        upstream::call_tool(&self.uri, params).await
    }

    pub async fn get_prompt(
        &self,
        params: GetPromptRequestParams,
    ) -> Result<GetPromptResponse, BridgeError> {
        upstream::get_prompt(&self.uri, params).await
    }

    pub async fn read_resource(
        &self,
        params: ReadResourceRequestParams,
    ) -> Result<ReadResourceResponse, BridgeError> {
        upstream::read_resource(&self.uri, params).await
    }
}
