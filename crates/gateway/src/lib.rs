//! A Rust SDK for registering upstreams and gateway endpoints.

use std::collections::{BTreeMap, HashMap};

use mbrid_bridge::{Aggregate, Passthrough};
pub use mbrid_bridge::{
    BridgeError, CallToolRequestParams, CallToolResponse, GetPromptRequestParams,
    GetPromptResponse, ListPromptsResult, ListResourceTemplatesResult, ListResourcesResult,
    ListToolsResult, PaginatedRequestParams, ReadResourceRequestParams, ReadResourceResponse,
    model,
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("upstream is already registered: {0}")]
    DuplicateUpstream(String),
    #[error("endpoint is already registered: {0}")]
    DuplicateEndpoint(String),
    #[error("upstream is not registered: {0}")]
    UnknownUpstream(String),
    #[error("endpoint is not registered: {0}")]
    UnknownEndpoint(String),
    #[error("invalid namespace: {0}")]
    InvalidNamespace(String),
    #[error("duplicate namespace: {0}")]
    DuplicateNamespace(String),
    #[error(transparent)]
    Bridge(#[from] BridgeError),
}

/// Registration is performed before sharing the gateway for calls.
#[derive(Debug, Default)]
pub struct Gateway {
    upstreams: HashMap<String, String>,
    endpoints: HashMap<String, Endpoint>,
}

/// Routes an endpoint using its registered, immutable mode.
#[derive(Debug)]
enum Endpoint {
    Aggregate(Aggregate),
    Passthrough(Passthrough),
}

impl Gateway {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register_upstream(&mut self, id: &str, uri: &str) -> Result<(), GatewayError> {
        if self.upstreams.contains_key(id) {
            return Err(GatewayError::DuplicateUpstream(id.to_owned()));
        }
        self.upstreams.insert(id.to_owned(), uri.to_owned());
        Ok(())
    }

    pub fn register_endpoint(
        &mut self,
        id: &str,
        bindings: &[(&str, &str)],
    ) -> Result<(), GatewayError> {
        if self.endpoints.contains_key(id) {
            return Err(GatewayError::DuplicateEndpoint(id.to_owned()));
        }
        let mut routes = BTreeMap::new();
        for &(namespace, upstream) in bindings {
            let mut chars = namespace.chars();
            if !chars.next().is_some_and(|c| c.is_ascii_lowercase())
                || !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
            {
                return Err(GatewayError::InvalidNamespace(namespace.to_owned()));
            }
            let uri = self
                .upstreams
                .get(upstream)
                .ok_or_else(|| GatewayError::UnknownUpstream(upstream.to_owned()))?;
            if routes.insert(namespace.to_owned(), uri.clone()).is_some() {
                return Err(GatewayError::DuplicateNamespace(namespace.to_owned()));
            }
        }
        self.endpoints
            .insert(id.to_owned(), Endpoint::Aggregate(Aggregate::new(routes)));
        Ok(())
    }

    /// Register a single-upstream endpoint without namespacing.
    pub fn register_passthrough_endpoint(
        &mut self,
        id: &str,
        upstream: &str,
    ) -> Result<(), GatewayError> {
        if self.endpoints.contains_key(id) {
            return Err(GatewayError::DuplicateEndpoint(id.to_owned()));
        }
        let uri = self
            .upstreams
            .get(upstream)
            .ok_or_else(|| GatewayError::UnknownUpstream(upstream.to_owned()))?;
        self.endpoints.insert(
            id.to_owned(),
            Endpoint::Passthrough(Passthrough::new(uri.clone())),
        );
        Ok(())
    }

    /// List tools according to the endpoint's routing mode.
    pub async fn list_tools(
        &self,
        endpoint: &str,
        params: Option<PaginatedRequestParams>,
    ) -> Result<ListToolsResult, GatewayError> {
        let params = params.unwrap_or_default();
        Ok(match self.endpoint(endpoint)? {
            Endpoint::Aggregate(endpoint) => endpoint.list_tools(params).await?,
            Endpoint::Passthrough(endpoint) => endpoint.list_tools(params).await?,
        })
    }

    /// List prompts according to the endpoint's routing mode.
    pub async fn list_prompts(
        &self,
        endpoint: &str,
        params: Option<PaginatedRequestParams>,
    ) -> Result<ListPromptsResult, GatewayError> {
        let params = params.unwrap_or_default();
        Ok(match self.endpoint(endpoint)? {
            Endpoint::Aggregate(endpoint) => endpoint.list_prompts(params).await?,
            Endpoint::Passthrough(endpoint) => endpoint.list_prompts(params).await?,
        })
    }

    /// List resources according to the endpoint's routing mode.
    pub async fn list_resources(
        &self,
        endpoint: &str,
        params: Option<PaginatedRequestParams>,
    ) -> Result<ListResourcesResult, GatewayError> {
        let params = params.unwrap_or_default();
        Ok(match self.endpoint(endpoint)? {
            Endpoint::Aggregate(endpoint) => endpoint.list_resources(params).await?,
            Endpoint::Passthrough(endpoint) => endpoint.list_resources(params).await?,
        })
    }

    /// List resource templates according to the endpoint's routing mode.
    pub async fn list_resource_templates(
        &self,
        endpoint: &str,
        params: Option<PaginatedRequestParams>,
    ) -> Result<ListResourceTemplatesResult, GatewayError> {
        let params = params.unwrap_or_default();
        Ok(match self.endpoint(endpoint)? {
            Endpoint::Aggregate(endpoint) => endpoint.list_resource_templates(params).await?,
            Endpoint::Passthrough(endpoint) => endpoint.list_resource_templates(params).await?,
        })
    }

    /// Get a prompt from its explicitly selected upstream.
    pub async fn get_prompt(
        &self,
        endpoint: &str,
        params: GetPromptRequestParams,
    ) -> Result<GetPromptResponse, GatewayError> {
        Ok(match self.endpoint(endpoint)? {
            Endpoint::Aggregate(endpoint) => endpoint.get_prompt(params).await?,
            Endpoint::Passthrough(endpoint) => endpoint.get_prompt(params).await?,
        })
    }

    /// Read a resource according to the endpoint's routing mode.
    pub async fn read_resource(
        &self,
        endpoint: &str,
        params: ReadResourceRequestParams,
    ) -> Result<ReadResourceResponse, GatewayError> {
        Ok(match self.endpoint(endpoint)? {
            Endpoint::Aggregate(endpoint) => endpoint.read_resource(params).await?,
            Endpoint::Passthrough(endpoint) => endpoint.read_resource(params).await?,
        })
    }

    pub async fn call_tool(
        &self,
        endpoint: &str,
        params: CallToolRequestParams,
    ) -> Result<CallToolResponse, GatewayError> {
        Ok(match self.endpoint(endpoint)? {
            Endpoint::Aggregate(endpoint) => endpoint.call_tool(params).await?,
            Endpoint::Passthrough(endpoint) => endpoint.call_tool(params).await?,
        })
    }

    fn endpoint(&self, endpoint: &str) -> Result<&Endpoint, GatewayError> {
        self.endpoints
            .get(endpoint)
            .ok_or_else(|| GatewayError::UnknownEndpoint(endpoint.to_owned()))
    }
}
