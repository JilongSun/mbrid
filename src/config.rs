use std::{error::Error, fs, net::SocketAddr, path::Path};

use mbrid_gateway::Gateway;
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    upstreams: Vec<Upstream>,
    pub endpoints: Vec<Endpoint>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Upstream {
    id: String,
    uri: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    pub id: String,
    #[serde(default)]
    mode: EndpointMode,
    bindings: Option<Vec<Binding>>,
    upstream: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "lowercase")]
enum EndpointMode {
    #[default]
    Aggregate,
    Passthrough,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    namespace: String,
    upstream: String,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self, Box<dyn Error>> {
        let contents = fs::read_to_string(path)?;
        Ok(toml::from_str(&contents)?)
    }

    pub fn gateway(&self) -> Result<Gateway, Box<dyn Error>> {
        let mut gateway = Gateway::new();
        for upstream in &self.upstreams {
            gateway.register_upstream(&upstream.id, &upstream.uri)?;
        }
        for endpoint in &self.endpoints {
            let mut chars = endpoint.id.chars();
            if !chars.next().is_some_and(|c| c.is_ascii_lowercase())
                || !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
            {
                return Err(format!("invalid endpoint id: {}", endpoint.id).into());
            }
            match (&endpoint.mode, &endpoint.bindings, &endpoint.upstream) {
                (EndpointMode::Aggregate, Some(bindings), None) => {
                    let bindings: Vec<_> = bindings
                        .iter()
                        .map(|binding| (binding.namespace.as_str(), binding.upstream.as_str()))
                        .collect();
                    gateway.register_endpoint(&endpoint.id, &bindings)?;
                }
                (EndpointMode::Passthrough, None, Some(upstream)) => {
                    gateway.register_passthrough_endpoint(&endpoint.id, upstream)?;
                }
                (EndpointMode::Aggregate, _, _) => {
                    return Err(format!(
                        "aggregate endpoint {} requires bindings and cannot define upstream",
                        endpoint.id
                    )
                    .into());
                }
                (EndpointMode::Passthrough, _, _) => {
                    return Err(format!(
                        "passthrough endpoint {} requires one upstream and cannot define bindings",
                        endpoint.id
                    )
                    .into());
                }
            }
        }
        Ok(gateway)
    }
}

#[cfg(test)]
mod tests {
    use super::Config;

    #[test]
    fn example_registers_without_connecting() {
        let config: Config = toml::from_str(include_str!("../mbrid.example.toml")).unwrap();
        config.gateway().unwrap();
        assert_eq!(config.endpoints[0].id, "combined");
    }

    #[test]
    fn invalid_configurations_fail_before_listening() {
        let template = r#"
            listen = "127.0.0.1:0"
            [[upstreams]]
            id = "first"
            uri = "http://127.0.0.1:1/mcp"
            [[endpoints]]
            id = "combined"
            [[endpoints.bindings]]
            namespace = "a"
            upstream = "first"
        "#;
        for invalid in [
            template.replace("id = \"combined\"", "id = \"bad/id\""),
            template.replace("upstream = \"first\"", "upstream = \"missing\""),
            format!(
                "{template}\n[[upstreams]]\nid = \"first\"\nuri = \"http://127.0.0.1:2/mcp\"\n"
            ),
        ] {
            let config: Config = toml::from_str(&invalid).unwrap();
            assert!(config.gateway().is_err());
        }
        assert!(toml::from_str::<Config>(&format!("{template}\nunknown = true")).is_err());
    }

    #[test]
    fn passthrough_requires_exactly_one_registered_upstream_and_no_bindings() {
        let template = r#"
            listen = "127.0.0.1:0"
            [[upstreams]]
            id = "first"
            uri = "http://127.0.0.1:1/mcp"
            [[endpoints]]
            id = "direct"
            mode = "passthrough"
            upstream = "first"
        "#;
        let config: Config = toml::from_str(template).unwrap();
        config.gateway().unwrap();
        for invalid in [
            template.replace("upstream = \"first\"", "upstream = \"missing\""),
            template.replace("upstream = \"first\"", ""),
            format!(
                "{template}\n[[endpoints.bindings]]\nnamespace = \"a\"\nupstream = \"first\"\n"
            ),
            template.replace("mode = \"passthrough\"", "mode = \"aggregate\""),
        ] {
            let config: Config = toml::from_str(&invalid).unwrap();
            assert!(config.gateway().is_err());
        }
    }
}
