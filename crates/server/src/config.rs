use std::{collections::BTreeMap, net::SocketAddr, path::Path, time::Duration};

use mbrid_gateway::{GatewayDefinition, Upstream};
use serde::Deserialize;

use crate::ServerError;

pub(super) struct Config {
    pub listen: SocketAddr,
    pub mount: String,
    pub definition: GatewayDefinition,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FileConfig {
    listen: SocketAddr,
    mount: String,
    upstreams: Vec<Connection>,
    endpoints: Vec<Endpoint>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Connection {
    id: String,
    uri: String,
    timeout_ms: u64,
    #[serde(default)]
    headers: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    id: String,
    upstream: String,
}

pub(super) async fn load(path: &Path) -> Result<Config, ServerError> {
    let contents = tokio::fs::read_to_string(path)
        .await
        .map_err(ServerError::Read)?;
    parse(&contents)
}

fn parse(contents: &str) -> Result<Config, ServerError> {
    let file: FileConfig = toml::from_str(contents).map_err(|error| {
        // Do not include source lines that may contain credentials.
        let offset = error.span().map_or(0, |span| span.start);
        ServerError::Config {
            line: 1 + contents[..offset].matches('\n').count(),
            message: error.message().to_owned(),
        }
    })?;
    let mut builder = GatewayDefinition::builder();
    for connection in file.upstreams {
        let mut upstream =
            Upstream::new(connection.uri, Duration::from_millis(connection.timeout_ms));
        for (name, value) in connection.headers {
            upstream = upstream.header(name, value);
        }
        builder = builder.upstream(connection.id, upstream);
    }
    for endpoint in file.endpoints {
        builder = builder.endpoint(endpoint.id, endpoint.upstream);
    }
    Ok(Config {
        listen: file.listen,
        mount: file.mount,
        definition: builder.build()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_builds_without_connecting() {
        parse(include_str!("../../../mbrid.example.toml")).unwrap();
    }

    #[test]
    fn rejects_modes_bindings_and_unknown_settings() {
        let example = include_str!("../../../mbrid.example.toml");
        for extra in [
            "mode = \"passthrough\"",
            "mode = \"aggregate\"",
            "[[endpoints.bindings]]\nnamespace = \"a\"\nupstream = \"first\"",
            "unknown = true",
        ] {
            assert!(matches!(
                parse(&format!("{example}\n{extra}")),
                Err(ServerError::Config { .. })
            ));
        }
    }
}
