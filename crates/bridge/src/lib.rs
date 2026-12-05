//! MCP protocol bridging and aggregate routing.
//!
//! Aggregation combines configured upstreams under one endpoint and applies
//! necessary namespacing. A call is forwarded only to its selected upstream.
