use std::{future::ready, io::Write, net::SocketAddr, time::Duration};

use axum::{Json, Router, http::HeaderMap, routing::post};
use mbrid_gateway::DefinitionError;
use mbrid_server::{ServerError, run};
use serde_json::{Value, json};
use tempfile::NamedTempFile;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};

fn config(listen: SocketAddr, upstream: SocketAddr, endpoints: &str) -> NamedTempFile {
    let mut file = NamedTempFile::new().unwrap();
    writeln!(
        file,
        r#"
        listen = "{listen}"
        mount = "local"
        [[upstreams]]
        id = "books"
        uri = "http://{upstream}/catalog"
        timeout_ms = 3000
        headers = {{ "x-tenant" = "fixture" }}
        {endpoints}
    "#
    )
    .unwrap();
    file
}

const ENDPOINT: &str = r#"
    [[endpoints]]
    id = "library"
    upstream = "books"
"#;

#[tokio::test]
async fn rejects_invalid_definitions_before_binding() {
    // A bind attempted before definition validation would fail with AddrInUse.
    let occupied = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = occupied.local_addr().unwrap();
    for (endpoints, duplicate) in [
        (format!("{ENDPOINT}\n{ENDPOINT}"), true),
        (ENDPOINT.replace("books", "missing"), false),
    ] {
        let file = config(address, address, &endpoints);
        let error = run(file.path(), |_| panic!("unexpected listener"), ready(()))
            .await
            .unwrap_err();
        match error {
            ServerError::Definition(DefinitionError::DuplicateEndpoint(id)) if duplicate => {
                assert_eq!(id, "library");
            }
            ServerError::Definition(DefinitionError::UnknownUpstream(id)) if !duplicate => {
                assert_eq!(id, "missing");
            }
            other => panic!("unexpected error: {other}"),
        }
    }
}

#[tokio::test]
async fn serves_the_configured_mount_and_drains_before_exit() {
    timeout(Duration::from_secs(5), async {
        let (arrived, mut requests) = mpsc::unbounded_channel();
        let router = Router::new().route(
            "/catalog",
            post(
                move |headers: HeaderMap, Json(body): Json<Value>| async move {
                    let (release, wait) = oneshot::channel();
                    arrived.send((headers, body, release)).unwrap();
                    Json(wait.await.unwrap())
                },
            ),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let file = config(
            "127.0.0.1:0".parse().unwrap(),
            listener.local_addr().unwrap(),
            ENDPOINT,
        );
        let upstream = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let (started, address) = oneshot::channel();
        let (stop, shutdown) = oneshot::channel();
        let server = run(file.path(), |addr| started.send(addr).unwrap(), async {
            shutdown.await.unwrap();
        });
        tokio::pin!(server);
        let exercise = async {
            let url = format!("http://{}/mcp/local/library", address.await.unwrap());
            let request = reqwest::Client::new()
                .post(url)
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("mcp-protocol-version", "2026-07-28")
                .header("mcp-method", "tools/call")
                .header("mcp-name", "renew")
                .body(
                    json!({
                        "jsonrpc":"2.0","id":42,"method":"tools/call",
                        "params":{"name":"renew","arguments":{"book_id":"B-42"},"_meta":{
                            "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                            "io.modelcontextprotocol/clientCapabilities":{}
                        }}
                    })
                    .to_string(),
                );
            let client = tokio::spawn(request.send());
            let (headers, body, release) = requests.recv().await.unwrap();
            assert_eq!(headers["x-tenant"], "fixture");
            assert_eq!(body["method"], "tools/call");
            assert_eq!(body["params"]["name"], "renew");
            assert_eq!(body["params"]["arguments"]["book_id"], "B-42");
            stop.send(()).unwrap();
            (client, release)
        };
        let (client, release) = tokio::select! {
            result = &mut server => panic!("server exited early: {result:?}"),
            exchange = exercise => exchange,
        };
        // Poll the shutdown path while the fixture still holds the reply.
        tokio::select! {
            biased;
            result = &mut server => panic!("server skipped draining: {result:?}"),
            _ = ready(()) => {}
        }
        let reply = json!({"jsonrpc":"2.0","id":42,"result":{
            "resultType":"complete","content":[{"type":"text","text":"renewed"}]
        }});
        release.send(reply.clone()).unwrap();
        server.await.unwrap();
        let response = client.await.unwrap().unwrap().error_for_status().unwrap();
        let received: Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
        assert_eq!(received, reply);
        assert!(requests.try_recv().is_err(), "unexpected upstream request");
        upstream.abort();
    })
    .await
    .expect("standalone host timed out");
}
