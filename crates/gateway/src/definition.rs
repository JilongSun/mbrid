use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::http::{HeaderMap, HeaderName, HeaderValue};
use mbrid_bridge::exchange::HttpUpstream;
use thiserror::Error;
use url::Url;

use crate::{InstanceId, Observations};

/// All connection settings belong to the definition, not to a mount.
#[non_exhaustive]
pub struct Upstream {
    url: String,
    timeout: Duration,
    headers: Vec<(String, String)>,
}

impl Upstream {
    pub fn new(url: impl Into<String>, timeout: Duration) -> Self {
        Self {
            url: url.into(),
            timeout,
            headers: Vec::new(),
        }
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    fn validate(self, id: &str) -> Result<Connection, DefinitionError> {
        let invalid = || DefinitionError::InvalidUpstream(id.to_owned());
        let url = Url::parse(&self.url).map_err(|_| invalid())?;
        if id.trim().is_empty()
            || self.timeout.is_zero()
            || !matches!(url.scheme(), "http" | "https")
            || !url.has_host()
            || url.fragment().is_some()
        {
            return Err(invalid());
        }
        let mut headers = HeaderMap::new();
        for (name, value) in self.headers {
            let name = HeaderName::try_from(name).map_err(|_| invalid())?;
            // Framing, routing and MCP headers come from the actual exchange.
            if name.as_str().starts_with("mcp-")
                || matches!(
                    name.as_str(),
                    "accept"
                        | "content-type"
                        | "content-length"
                        | "host"
                        | "transfer-encoding"
                        | "connection"
                )
                || headers.contains_key(&name)
            {
                return Err(invalid());
            }
            let mut value = HeaderValue::try_from(value).map_err(|_| invalid())?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        Ok(Connection {
            url,
            timeout: self.timeout,
            headers,
        })
    }
}

struct Connection {
    url: Url,
    timeout: Duration,
    headers: HeaderMap,
}

/// Invalid configuration or failure to initialize an upstream client.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum DefinitionError {
    #[error("invalid upstream settings for {0}")]
    InvalidUpstream(String),
    #[error("duplicate upstream: {0}")]
    DuplicateUpstream(String),
    #[error("invalid endpoint: {0}")]
    InvalidEndpoint(String),
    #[error("duplicate endpoint: {0}")]
    DuplicateEndpoint(String),
    #[error("unknown upstream: {0}")]
    UnknownUpstream(String),
    #[error("could not create HTTP client for upstream {0}")]
    Client(String, #[source] Box<dyn std::error::Error + Send + Sync>),
}

pub(crate) fn valid_segment(id: &str) -> bool {
    let mut bytes = id.bytes();
    bytes.next().is_some_and(|c| c.is_ascii_lowercase())
        && bytes.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
}

/// Collect upstreams and endpoints in any order, then validate them with [`Self::build`].
#[derive(Default)]
#[non_exhaustive]
pub struct DefinitionBuilder {
    upstreams: Vec<(String, Upstream)>,
    endpoints: Vec<(String, String)>,
}

impl DefinitionBuilder {
    pub fn upstream(mut self, id: impl Into<String>, upstream: Upstream) -> Self {
        self.upstreams.push((id.into(), upstream));
        self
    }

    pub fn endpoint(mut self, id: impl Into<String>, upstream: impl Into<String>) -> Self {
        self.endpoints.push((id.into(), upstream.into()));
        self
    }

    /// Validate the complete topology locally, independent of declaration order.
    pub fn build(self) -> Result<GatewayDefinition, DefinitionError> {
        let mut upstreams = HashMap::new();
        for (id, upstream) in self.upstreams {
            if upstreams.contains_key(&id) {
                return Err(DefinitionError::DuplicateUpstream(id));
            }
            let connection = upstream.validate(&id)?;
            upstreams.insert(id, connection);
        }
        let mut endpoints = HashMap::new();
        for (id, upstream) in self.endpoints {
            if !valid_segment(&id) {
                return Err(DefinitionError::InvalidEndpoint(id));
            }
            if !upstreams.contains_key(&upstream) {
                return Err(DefinitionError::UnknownUpstream(upstream));
            }
            if endpoints.insert(id.clone(), upstream).is_some() {
                return Err(DefinitionError::DuplicateEndpoint(id));
            }
        }
        Ok(GatewayDefinition {
            upstreams,
            endpoints,
        })
    }
}

/// A reusable, validated set of endpoints. Building or instantiating it does not probe servers.
#[non_exhaustive]
pub struct GatewayDefinition {
    upstreams: HashMap<String, Connection>,
    endpoints: HashMap<String, String>,
}

impl GatewayDefinition {
    pub fn builder() -> DefinitionBuilder {
        DefinitionBuilder::default()
    }

    pub fn create(&self) -> Result<GatewayInstance, DefinitionError> {
        let mut targets = HashMap::new();
        for (id, connection) in &self.upstreams {
            let http = HttpUpstream::new(
                connection.url.clone(),
                connection.headers.clone(),
                connection.timeout,
            )
            .map_err(|error| DefinitionError::Client(id.clone(), Box::new(error)))?;
            targets.insert(
                id,
                Arc::new(Target {
                    id: Arc::from(id.as_str()),
                    http,
                }),
            );
        }
        let endpoints = self
            .endpoints
            .iter()
            .map(|(name, upstream)| (name.clone(), targets[upstream].clone()))
            .collect();
        Ok(GatewayInstance {
            endpoints,
            observations: Observations::new(),
        })
    }
}

pub(crate) struct Target {
    pub id: Arc<str>,
    pub http: HttpUpstream,
}

/// A fresh environment. Mounting takes ownership; only its read handle is cloneable.
#[non_exhaustive]
pub struct GatewayInstance {
    pub(crate) endpoints: HashMap<String, Arc<Target>>,
    pub(crate) observations: Observations,
}

impl GatewayInstance {
    pub fn id(&self) -> InstanceId {
        self.observations.id()
    }

    pub fn observations(&self) -> Observations {
        self.observations.clone()
    }
}

impl std::fmt::Debug for GatewayInstance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayInstance")
            .field("id", &self.id())
            .finish_non_exhaustive()
    }
}
