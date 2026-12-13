use std::collections::BTreeMap;

use iri_string::{template::UriTemplateStr, types::UriStr};
use rmcp::model::{
    CacheScope, ContentBlock, Prompt, Resource, ResourceContents, ResourceTemplate, Tool,
};

use crate::{
    BridgeError, CallToolRequestParams, CallToolResponse, GetPromptRequestParams,
    GetPromptResponse, ListPromptsResult, ListResourceTemplatesResult, ListResourcesResult,
    ListToolsResult, PaginatedRequestParams, ReadResourceRequestParams, ReadResourceResponse,
    ToolCallObserver, Upstream,
    upstream::{self, Catalog},
};

const NAMESPACE_SEPARATOR: &str = "__";

/// Routes the endpoint's primitives to configured, namespaced upstreams.
///
/// Reads and calls resolve directly; they do not depend on prior discovery.
#[derive(Debug)]
pub struct Aggregate {
    bindings: BTreeMap<String, Upstream>,
}

trait AggregateItem: Catalog {
    fn rewrite(&mut self, namespace: &str) -> Result<(), BridgeError>;
    fn key(&self) -> &str;
    fn kind() -> &'static str;
}

impl AggregateItem for Tool {
    fn rewrite(&mut self, namespace: &str) -> Result<(), BridgeError> {
        if self.name.is_empty() {
            return Err(BridgeError::EmptyListedToolName);
        }
        self.name = format!("{namespace}{NAMESPACE_SEPARATOR}{}", self.name).into();
        Ok(())
    }
    fn key(&self) -> &str {
        &self.name
    }
    fn kind() -> &'static str {
        "tool"
    }
}

impl AggregateItem for Prompt {
    fn rewrite(&mut self, namespace: &str) -> Result<(), BridgeError> {
        if self.name.is_empty() {
            return Err(BridgeError::InvalidCatalogEntry(Self::kind()));
        }
        self.name = format!("{namespace}{NAMESPACE_SEPARATOR}{}", self.name);
        Ok(())
    }
    fn key(&self) -> &str {
        &self.name
    }
    fn kind() -> &'static str {
        "prompt"
    }
}

impl AggregateItem for Resource {
    fn rewrite(&mut self, namespace: &str) -> Result<(), BridgeError> {
        self.uri = public_uri(namespace, &self.uri)?;
        Ok(())
    }
    fn key(&self) -> &str {
        &self.uri
    }
    fn kind() -> &'static str {
        "resource URI"
    }
}

impl AggregateItem for ResourceTemplate {
    fn rewrite(&mut self, namespace: &str) -> Result<(), BridgeError> {
        UriTemplateStr::new(&self.uri_template)
            .map_err(|_| BridgeError::InvalidUpstreamResourceUri(self.uri_template.clone()))?;
        self.uri_template = format!("{namespace}+{}", self.uri_template);
        Ok(())
    }
    fn key(&self) -> &str {
        &self.uri_template
    }
    fn kind() -> &'static str {
        "resource template URI"
    }
}

impl Aggregate {
    pub fn new(bindings: BTreeMap<String, Upstream>) -> Self {
        Self { bindings }
    }

    async fn list<T: AggregateItem>(
        &self,
        mut params: PaginatedRequestParams,
    ) -> Result<Vec<T>, BridgeError> {
        if params.cursor.is_some() {
            return Err(BridgeError::InvalidListCursor);
        }
        upstream::prepare_meta(&mut params.meta)?;
        let mut items = Vec::new();
        for (namespace, upstream) in &self.bindings {
            let upstream_items = upstream::list::<T>(upstream.uri(), params.clone())
                .await
                .map_err(|source| BridgeError::ListUpstream {
                    namespace: namespace.clone(),
                    source: Box::new(source),
                })?;
            for mut item in upstream_items {
                item.rewrite(namespace)?;
                items.push(item);
            }
        }
        items.sort_unstable_by(|a, b| a.key().cmp(b.key()));
        if let Some(pair) = items.windows(2).find(|pair| pair[0].key() == pair[1].key()) {
            if T::kind() == "tool" {
                return Err(BridgeError::DuplicateListedTool(pair[0].key().to_owned()));
            }
            return Err(BridgeError::InvalidCatalogEntry(T::kind()));
        }
        Ok(items)
    }

    pub async fn list_tools(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListToolsResult, BridgeError> {
        Ok(ListToolsResult::with_all_items(self.list(params).await?)
            .with_ttl_ms(0)
            .with_cache_scope(CacheScope::Private))
    }

    pub async fn list_prompts(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListPromptsResult, BridgeError> {
        Ok(ListPromptsResult::with_all_items(self.list(params).await?)
            .with_ttl_ms(0)
            .with_cache_scope(CacheScope::Private))
    }

    pub async fn list_resources(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListResourcesResult, BridgeError> {
        Ok(
            ListResourcesResult::with_all_items(self.list(params).await?)
                .with_ttl_ms(0)
                .with_cache_scope(CacheScope::Private),
        )
    }

    pub async fn list_resource_templates(
        &self,
        params: PaginatedRequestParams,
    ) -> Result<ListResourceTemplatesResult, BridgeError> {
        Ok(
            ListResourceTemplatesResult::with_all_items(self.list(params).await?)
                .with_ttl_ms(0)
                .with_cache_scope(CacheScope::Private),
        )
    }

    fn route_name<'a, 'b>(
        &'a self,
        name: &'b str,
        invalid: BridgeError,
    ) -> Result<(&'a str, &'a Upstream, &'b str), BridgeError> {
        let (namespace, name) = name
            .split_once(NAMESPACE_SEPARATOR)
            .filter(|(namespace, name)| !namespace.is_empty() && !name.is_empty())
            .ok_or(invalid)?;
        let (namespace, upstream) = self
            .bindings
            .get_key_value(namespace)
            .ok_or_else(|| BridgeError::UnknownNamespace(namespace.to_owned()))?;
        Ok((namespace, upstream, name))
    }

    pub async fn call_tool(
        &self,
        mut params: CallToolRequestParams,
        observe: &mut ToolCallObserver<'_>,
    ) -> Result<CallToolResponse, BridgeError> {
        let (namespace, upstream, name) =
            self.route_name(&params.name, BridgeError::InvalidToolName)?;
        params.name = name.to_owned().into();
        let mut response = upstream::call_tool(upstream, params, observe).await?;
        if let CallToolResponse::Complete(result) = &mut response {
            for content in &mut result.content {
                rewrite_content(namespace, content)?;
            }
        }
        Ok(response)
    }

    pub async fn get_prompt(
        &self,
        mut params: GetPromptRequestParams,
    ) -> Result<GetPromptResponse, BridgeError> {
        let (namespace, upstream, name) =
            self.route_name(&params.name, BridgeError::InvalidPromptName)?;
        params.name = name.to_owned();
        let mut response = upstream::get_prompt(upstream.uri(), params).await?;
        if let GetPromptResponse::Complete(result) = &mut response {
            for message in &mut result.messages {
                rewrite_content(namespace, &mut message.content)?;
            }
        }
        Ok(response)
    }

    pub async fn read_resource(
        &self,
        mut params: ReadResourceRequestParams,
    ) -> Result<ReadResourceResponse, BridgeError> {
        let (namespace, original) = params
            .uri
            .split_once('+')
            .ok_or(BridgeError::InvalidResourceUri)?;
        if UriStr::new(original).is_err() || UriStr::new(&params.uri).is_err() {
            return Err(BridgeError::InvalidResourceUri);
        }
        let upstream = self
            .bindings
            .get(namespace)
            .ok_or_else(|| BridgeError::UnknownNamespace(namespace.to_owned()))?;
        let namespace = namespace.to_owned();
        params.uri = original.to_owned();
        let mut response = upstream::read_resource(upstream.uri(), params).await?;
        if let ReadResourceResponse::Complete(result) = &mut response {
            for content in &mut result.contents {
                rewrite_resource_contents(&namespace, content)?;
            }
        }
        Ok(response)
    }
}

fn public_uri(namespace: &str, uri: &str) -> Result<String, BridgeError> {
    UriStr::new(uri).map_err(|_| BridgeError::InvalidUpstreamResourceUri(uri.to_owned()))?;
    Ok(format!("{namespace}+{uri}"))
}

fn rewrite_resource_contents(
    namespace: &str,
    content: &mut ResourceContents,
) -> Result<(), BridgeError> {
    match content {
        ResourceContents::TextResourceContents { uri, .. }
        | ResourceContents::BlobResourceContents { uri, .. } => *uri = public_uri(namespace, uri)?,
        _ => return Err(BridgeError::UnexpectedResponse),
    }
    Ok(())
}

fn rewrite_content(namespace: &str, content: &mut ContentBlock) -> Result<(), BridgeError> {
    match content {
        ContentBlock::ResourceLink(resource) => {
            resource.uri = public_uri(namespace, &resource.uri)?
        }
        ContentBlock::Resource(resource) => {
            rewrite_resource_contents(namespace, &mut resource.resource)?
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_resource_uris_and_templates() {
        assert_eq!(
            public_uri("a", "custom+scheme://host/a%20b?x=1#fragment").unwrap(),
            "a+custom+scheme://host/a%20b?x=1#fragment"
        );
        for uri in ["relative/path", "file:///bad%xx", "file:///bad path"] {
            assert!(matches!(
                public_uri("a", uri),
                Err(BridgeError::InvalidUpstreamResourceUri(_))
            ));
        }
        for uri in ["file:///docs/{path}{?query}", "{scheme}://host/{path}"] {
            let mut template = ResourceTemplate::new(uri, "test");
            template.rewrite("a").unwrap();
            assert_eq!(template.uri_template, format!("a+{uri}"));
        }
        let mut template = ResourceTemplate::new("file:///docs/{unclosed", "test");
        assert!(matches!(
            template.rewrite("a"),
            Err(BridgeError::InvalidUpstreamResourceUri(_))
        ));
    }
}
