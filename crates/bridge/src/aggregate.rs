use std::collections::BTreeMap;

use rmcp::model::CacheScope;

use crate::{
    BridgeError, CallToolRequestParams, CallToolResponse, ListToolsResult, PaginatedRequestParams,
    upstream,
};

const NAMESPACE_SEPARATOR: &str = "__";

/// Routes tools for one endpoint using its configured namespace bindings.
///
/// The list and call paths share names, not discovery state: a call resolves
/// directly to one upstream even before the endpoint has listed tools.
#[derive(Debug)]
pub struct Aggregate {
    bindings: BTreeMap<String, String>,
}

impl Aggregate {
    pub fn new(bindings: BTreeMap<String, String>) -> Self {
        Self { bindings }
    }

    /// Return a complete, sorted catalog or fail if a binding cannot be listed.
    pub async fn list_tools(
        &self,
        mut params: PaginatedRequestParams,
    ) -> Result<ListToolsResult, BridgeError> {
        if params.cursor.is_some() {
            return Err(BridgeError::InvalidListCursor);
        }
        upstream::prepare_meta(&mut params.meta)?;

        let mut tools = Vec::new();
        for (namespace, uri) in &self.bindings {
            let upstream_tools =
                upstream::list_tools(uri, params.clone())
                    .await
                    .map_err(|source| BridgeError::ListUpstream {
                        namespace: namespace.clone(),
                        source: Box::new(source),
                    })?;
            for mut tool in upstream_tools {
                if tool.name.is_empty() {
                    return Err(BridgeError::EmptyListedToolName);
                }
                tool.name = format!("{namespace}{NAMESPACE_SEPARATOR}{}", tool.name).into();
                tools.push(tool);
            }
        }
        tools.sort_unstable_by(|a, b| a.name.cmp(&b.name));
        if let Some(pair) = tools.windows(2).find(|pair| pair[0].name == pair[1].name) {
            return Err(BridgeError::DuplicateListedTool(pair[0].name.to_string()));
        }

        Ok(ListToolsResult::with_all_items(tools)
            .with_ttl_ms(0)
            .with_cache_scope(CacheScope::Private))
    }

    /// Forward one tool call without performing discovery or listing tools.
    pub async fn call_tool(
        &self,
        mut params: CallToolRequestParams,
    ) -> Result<CallToolResponse, BridgeError> {
        let (namespace, name) = params
            .name
            .split_once(NAMESPACE_SEPARATOR)
            .filter(|(namespace, name)| !namespace.is_empty() && !name.is_empty())
            .ok_or(BridgeError::InvalidToolName)?;
        let uri = self
            .bindings
            .get(namespace)
            .ok_or_else(|| BridgeError::UnknownNamespace(namespace.to_owned()))?;
        params.name = name.to_owned().into();
        upstream::call_tool(uri, params).await
    }
}
