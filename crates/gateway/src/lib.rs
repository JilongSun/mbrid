//! A Rust SDK for registering upstreams and aggregate endpoints.

use std::collections::{BTreeMap, HashMap};

use mbrid_bridge::Aggregate;
pub use mbrid_bridge::{
    BridgeError, CallToolRequestParams, CallToolResponse, ListToolsResult, PaginatedRequestParams,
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
    endpoints: HashMap<String, Aggregate>,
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
        self.endpoints.insert(id.to_owned(), Aggregate::new(routes));
        Ok(())
    }

    /// List the namespaced tools from all upstreams bound to the endpoint.
    pub async fn list_tools(
        &self,
        endpoint: &str,
        params: Option<PaginatedRequestParams>,
    ) -> Result<ListToolsResult, GatewayError> {
        Ok(self
            .endpoint(endpoint)?
            .list_tools(params.unwrap_or_default())
            .await?)
    }

    pub async fn call_tool(
        &self,
        endpoint: &str,
        params: CallToolRequestParams,
    ) -> Result<CallToolResponse, GatewayError> {
        Ok(self.endpoint(endpoint)?.call_tool(params).await?)
    }

    fn endpoint(&self, endpoint: &str) -> Result<&Aggregate, GatewayError> {
        self.endpoints
            .get(endpoint)
            .ok_or_else(|| GatewayError::UnknownEndpoint(endpoint.to_owned()))
    }
}
