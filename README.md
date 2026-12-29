# mbrid

mbrid is a Rust SDK for running a local Model Context Protocol (MCP) gateway inside
your application. Point an MCP client at the gateway to see which tools it calls,
inspect requests while they are in flight, and check the upstream replies after
the client finishes. No log parsing or live subscription is required.

## Installation

mbrid is distributed through Git, not crates.io. Add these dependencies to
your application's `Cargo.toml`. Replace `<full-commit-sha>` with the full SHA
of a revision that contains the `mbrid` library.

```toml
[dependencies]
mbrid = { git = "https://github.com/JilongSun/mbrid.git", rev = "<full-commit-sha>" }
tokio = { version = "1", features = ["macros", "net", "rt-multi-thread", "signal"] }
```

For a release, use a Git tag instead of a revision (for example,
`tag = "v0.2.0"` once that tag exists). Keep the application's `Cargo.lock` and
update the dependency explicitly rather than following a branch.

## Quick start

This example exposes one upstream as `library`. It listens on a free loopback port
and prints a summary of the tool calls when you press Ctrl+C. Save it as
`src/main.rs` in the application.

```rust no_run
use std::{error::Error, time::Duration};

use mbrid::{GatewayDefinition, Serving, Upstream};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let url = std::env::args().nth(1).ok_or("pass an upstream MCP URL")?;
    let definition = GatewayDefinition::builder()
        .upstream("books", Upstream::new(url, Duration::from_secs(10)))
        .endpoint("library", "books")
        .build()?;

    let instance = definition.create()?;
    let observations = instance.observations();
    let begin = observations.mark();

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (serving, controller) = Serving::new(listener);
    let task = tokio::spawn(serving.run());
    let active = controller.mount("local", instance).await?;
    println!("Connect your MCP client to http://{address}/mcp/local/library");

    let signal = tokio::signal::ctrl_c().await;
    active.request_stop();
    let end = observations.mark();
    active.wait_stopped().await;
    controller.shutdown();
    task.await??;
    signal?;

    let calls = observations.between(begin, end)?;
    calls.wait_ready().await?;
    for call in calls.list() {
        println!("{}: {:?}", call.tool, call.outcome);
    }
    Ok(())
}
```

Run the application with your upstream's full MCP URL, for example:

```sh
cargo run -- http://127.0.0.1:8769/mcp
```

Connect a compatible client to the **printed URL**, call a tool, then press Ctrl+C
in the application. For example, if a `renew` tool returns `isError: true`, the
summary shows `renew: Some(ToolError)`. The gateway received a tool-level refusal,
not a transport failure.

## Core concepts

- **Definition and instance.** A `GatewayDefinition` validates the configuration
  locally. Each call to `create()` produces an independent `GatewayInstance`.
  Each endpoint maps to one upstream, without renaming tools or combining pages.
- **Serving.** The host supplies the listener and drives `Serving::run`. Mounting
  takes ownership of the instance and exposes `/mcp/{mount}/{endpoint}`.
  `request_stop()` closes admission to that instance; `wait_stopped()` waits for
  its in-flight requests to drain.
- **Observations.** Take an `Observations` handle before mounting. Two marks from
  the same instance select a `Window` of calls admitted after the first mark and
  through the second. Membership stays fixed while calls finish. `wait_ready()`
  waits for final records, not successful calls. Use `calls.get(call.id)` to
  inspect the full parameters and any upstream reply.

## Current limitations

- Use stateless Streamable HTTP with MCP `2026-07-28`. Discovery describes the
  gateway, not upstream availability. The gateway forwards tool, prompt, and
  resource operations, but records only `tools/call`.
- Use a trusted loopback interface. There is no downstream authentication.
  Requests with a browser `Origin` header or a progress token are rejected.
- Records stay in memory while the instance or its readers retain them. They can
  contain sensitive business data and do not survive process exit.
- A notification before the final SSE reply can cause the gateway to miss that
  reply. An upstream RPC error with a missing or null ID can appear to match
  the request even when the upstream did not identify it.

## Versioning

The SDK does not promise a stable API before 1.0. Releases use immutable
`vX.Y.Z` Git tags. For `0.y.z`, compatible changes increment `z`; breaking
changes increment `y` and reset `z` to zero. Changes to window membership or
failure classification can break compatibility even when Rust signatures
stay the same. Breaking releases include migration guidance.

When moving from the 0.1 prototype, depend on `mbrid` and import from `mbrid::`.
Public SDK structs and enums are non-exhaustive. Use the SDK's constructors and
builders, include `..` when destructuring records, and leave a wildcard arm when
matching enums.

## License

[Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
