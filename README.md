<h1 align="center">mbrid</h1>

<p align="center">
  <img src="https://img.shields.io/badge/version-0.2.0-2563eb" alt="Version 0.2.0" />
  <img src="https://img.shields.io/badge/MCP-2026--07--28-0f766e" alt="MCP 2026-07-28" />
  <img src="https://img.shields.io/badge/Rust-edition_2024-b45309?logo=rust&amp;logoColor=white" alt="Rust edition 2024" />
  <img src="https://img.shields.io/badge/license-Apache--2.0-6554ac" alt="Apache License 2.0" />
</p>

Built for **Mabrid**, mbrid is a Rust SDK for controlling and observing local
Model Context Protocol (MCP) test environments. Each gateway endpoint routes to
one upstream, so clients see the original tool names, resource URIs, and
pagination cursors.

Your application can run several instances on one listener, stop each one
independently, and inspect its tool calls in flight or after shutdown.
No log parsing or live subscription is required.

## Quick start

You'll need an MCP client and an upstream server that support stateless
Streamable HTTP with MCP `2026-07-28`. The SDK example below exposes a
`library` endpoint and prints a summary of tool calls when you press Ctrl+C.

Add these dependencies to your application's `Cargo.toml`. The SDK comes from
Git, not crates.io.

```toml
[dependencies]
mbrid = { git = "https://github.com/JilongSun/mbrid.git", rev = "784c82a4988ae27c8138e0085229141f6dde7d64" }
tokio = { version = "1", features = ["macros", "net", "rt-multi-thread", "signal"] }
```

Copy the Rust blocks below into `src/main.rs` in order. They form one program.

### 1. Create and observe an SDK instance

**Define the environment.** Map the client-facing endpoint `library` to the
`books` upstream. Each call to `create()` starts a fresh observation history.
Nothing is listening yet.

```rust no_run
use std::time::Duration;

use mbrid::{DefinitionError, GatewayDefinition, GatewayInstance, Upstream};

fn library(url: String) -> Result<GatewayInstance, DefinitionError> {
    let definition = GatewayDefinition::builder()
        .upstream("books", Upstream::new(url, Duration::from_secs(10)))
        .endpoint("library", "books")
        .build()?;
    definition.create()
}
```

**Read the calls.** A mark records a position in one instance's history.
Take a second mark to select the calls admitted since the first. Wait for
their outcomes before printing the summary.

```rust no_run
use mbrid::{Mark, ObservationError, Observations};

async fn report(
    observations: &Observations,
    begin: Mark,
) -> Result<(), ObservationError> {
    let end = observations.mark();
    let calls = observations.between(begin, end)?;
    calls.wait_ready().await?;
    for call in calls.list() {
        println!("{}: {:?}", call.tool, call.outcome);
    }
    Ok(())
}
```

### 2. Mount the instance with Tokio

**Serve the endpoint.** Bind a free loopback port and run the listener in a
Tokio task. Mounting takes ownership of the instance. On Ctrl+C, stop accepting
new requests and let in-flight requests finish before closing the listener.

```rust no_run
use std::error::Error;

use mbrid::Serving;
use tokio::net::TcpListener;

async fn serve(
    instance: mbrid::GatewayInstance,
) -> Result<(), Box<dyn Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (serving, controller) = Serving::new(listener);
    let task = tokio::spawn(serving.run());
    let active = controller.mount("local", instance).await?;
    println!("MCP endpoint: http://{address}/mcp/local/library");

    let signal = tokio::signal::ctrl_c().await;
    active.request_stop();
    active.wait_stopped().await;
    controller.shutdown();
    task.await??;
    signal?;
    Ok(())
}
```

**Run and observe.** Keep the observation handle before handing the instance
to `serve`. You can still read the same history after the listener shuts down.

```rust ignore
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let url = std::env::args().nth(1).ok_or("pass an upstream MCP URL")?;
    let instance = library(url)?;
    let observations = instance.observations();
    let begin = observations.mark();

    serve(instance).await?;
    report(&observations, begin).await?;
    Ok(())
}
```

Run the application with your upstream's full MCP URL, for example:

```sh
cargo run -- http://127.0.0.1:8769/mcp
```

Connect an MCP client to the **printed URL**, call a tool, then press Ctrl+C
in the application. If a `renew` tool returns `isError: true`, the summary shows
`renew: Some(ToolError)`. The tool reported an error; the transport worked.

### Optional: Run the standalone CLI

To forward requests without embedding the SDK, run the CLI from the repository
root. Pass a TOML configuration file as its only argument:

```sh
cargo run --locked -- mbrid.example.toml
```

The example exposes two endpoints. Point your MCP client at the gateway URL,
not the upstream URL:

| Gateway URL | Upstream URL |
| --- | --- |
| `http://127.0.0.1:8780/mcp/local/library` | `http://127.0.0.1:8769/mcp` |
| `http://127.0.0.1:8780/mcp/local/reference` | `http://127.0.0.1:8770/mcp` |

For other upstreams, edit a copy of `mbrid.example.toml` and pass its path
instead. Press Ctrl+C to stop accepting requests and drain in-flight work.
The CLI doesn't print call summaries; use the SDK to inspect observations.

## Core concepts

- **Definition and instance.** A `GatewayDefinition` validates the configuration
  locally. Each call to `create()` reuses those settings but produces an
  independent `GatewayInstance` with its own observation history.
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

- The SDK does not promise a stable API before 1.0. Public structs and enums
  are non-exhaustive. Use constructors and builders, include `..` when
  destructuring records, and leave a wildcard arm when matching enums.
- Use stateless Streamable HTTP with MCP `2026-07-28`. Discovery describes the
  gateway, not upstream availability. The gateway forwards tool, prompt, and
  resource operations, but records only `tools/call`.
- Use a trusted loopback interface. There is no downstream authentication.
  Requests with a browser `Origin` header or a progress token are rejected.
- Records stay in memory while the instance or its readers retain them. They can
  contain sensitive business data and do not survive process exit.


## License

[Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0).
