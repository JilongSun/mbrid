use std::{convert::Infallible, future::ready, time::Duration};

use axum::{
    Router,
    body::Body,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use futures_util::{StreamExt, stream};
use mbrid::{
    Active, Controller, GatewayDefinition, InstanceId, Mark, Observations, Serving, Upstream,
    Window,
};
use reqwest::{Client, RequestBuilder};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::timeout,
};

pub const LOG: &str = r#"{"jsonrpc":"2.0","method":"notifications/message","params":{"level":"info","logger":"fixture","data":"starting lookup"}}"#;
pub const LIMIT: Duration = Duration::from_secs(5);

pub async fn bounded<T>(future: impl Future<Output = T>) -> T {
    timeout(LIMIT, future).await.expect("fixture timed out")
}

/// Poll once while the fixture still owns the reply, without a scheduling delay.
pub async fn assert_pending(future: impl Future) {
    tokio::select! {
        biased;
        _ = future => panic!("completed before the upstream was released"),
        _ = ready(()) => {}
    }
}

pub struct Pending {
    pub headers: HeaderMap,
    pub body: String,
    pub release: oneshot::Sender<Response>,
}

impl Pending {
    /// Send chunks independently. Keeping the sender alive holds the stream open.
    pub fn open_sse(self) -> mpsc::Sender<String> {
        let (tx, mut rx) = mpsc::channel(1);
        let chunks = stream::poll_fn(move |cx| rx.poll_recv(cx)).map(Ok::<_, Infallible>);
        let body = Body::from_stream(chunks);
        self.release
            .send(([(header::CONTENT_TYPE, "text/event-stream")], body).into_response())
            .unwrap();
        tx
    }

    pub fn respond(self, field: &str, value: &str, sse: bool) {
        // Only the correlation id comes from the request; never echo business values.
        #[derive(Deserialize)]
        struct Id<'a> {
            #[serde(borrow)]
            id: &'a RawValue,
        }
        let id = serde_json::from_str::<Id>(&self.body).unwrap().id;
        let reply = format!(r#"{{"jsonrpc":"2.0","id":{id},"{field}":{value}}}"#);
        let response = if sse {
            let data = reply.replace('\n', "\ndata: ");
            let stream = format!(": keep-alive\n\nevent: message\ndata: {data}\n\n");
            ([(header::CONTENT_TYPE, "text/event-stream")], stream)
        } else {
            ([(header::CONTENT_TYPE, "application/json")], reply)
        };
        self.release.send(response.into_response()).unwrap();
    }

    pub fn result(self, value: &str) {
        self.respond("result", value, false);
    }
}

pub struct Host {
    pub definition: GatewayDefinition,
    pub controller: Controller,
    pub active: Active,
    pub id: InstanceId,
    pub observations: Observations,
    pub begin: Mark,
    pub url: String,
    client: Client,
    serving: JoinHandle<std::io::Result<()>>,
    upstream: JoinHandle<()>,
    arrivals: mpsc::UnboundedReceiver<Pending>,
}

impl Host {
    pub async fn start() -> Self {
        Self::with_timeout(Duration::from_secs(3)).await
    }

    pub async fn with_timeout(upstream_timeout: Duration) -> Self {
        let (tx, arrivals) = mpsc::unbounded_channel();
        let upstream = Router::new().route(
            "/mcp",
            post(move |headers: HeaderMap, body: String| async move {
                let (release, response) = oneshot::channel();
                tx.send(Pending {
                    headers,
                    body,
                    release,
                })
                .unwrap();
                response
                    .await
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}/mcp", listener.local_addr().unwrap());
        let upstream = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });

        let definition = GatewayDefinition::builder()
            .upstream(
                "catalog",
                Upstream::new(address, upstream_timeout).header("x-tenant", "fixture"),
            )
            .endpoint("library", "catalog")
            .build()
            .unwrap();
        let instance = definition.create().unwrap();
        let id = instance.id();
        let observations = instance.observations();
        let begin = observations.mark();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp/a/library", listener.local_addr().unwrap());
        let (serving, controller) = Serving::new(listener);
        let serving = tokio::spawn(serving.run());
        let active = bounded(controller.mount("a", instance)).await.unwrap();
        Self {
            definition,
            controller,
            active,
            id,
            observations,
            begin,
            url,
            client: Client::builder().timeout(LIMIT).build().unwrap(),
            serving,
            upstream,
            arrivals,
        }
    }

    pub fn post(&self, method: &str) -> RequestBuilder {
        self.client
            .post(&self.url)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("mcp-method", method)
            .header("mcp-protocol-version", "2026-07-28")
            .header("authorization", "Bearer fixture-only")
    }

    pub fn request(&self, name: &str, args: &str) -> RequestBuilder {
        self.post("tools/call")
            .header("mcp-name", name)
            .body(body(name, args))
    }

    pub async fn lookup(&mut self) -> (Pending, JoinHandle<String>, Window) {
        let mut rpc: Value = serde_json::from_str(&body("lookup", "{}")).unwrap();
        rpc["id"] = json!(42);
        rpc["params"]["_meta"]["io.modelcontextprotocol/logLevel"] = json!("info");
        let request = self
            .post("tools/call")
            .header("mcp-name", "lookup")
            .body(rpc.to_string());
        let before = self.observations.mark();
        let (pending, response) = self.begin_request(request).await;
        assert_eq!(serde_json::from_str::<Value>(&pending.body).unwrap(), rpc);
        let window = self
            .observations
            .between(before, self.observations.mark())
            .unwrap();
        (pending, response, window)
    }

    pub async fn begin_call(&mut self, name: &str, args: &str) -> (Pending, JoinHandle<String>) {
        self.begin_request(self.request(name, args)).await
    }

    pub async fn begin_request(
        &mut self,
        request: RequestBuilder,
    ) -> (Pending, JoinHandle<String>) {
        let client = tokio::spawn(async move {
            request
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .text()
                .await
                .unwrap()
        });
        let pending = bounded(self.arrivals.recv()).await.unwrap();
        (pending, client)
    }

    pub fn window(&self) -> Window {
        self.observations
            .between(self.begin, self.observations.mark())
            .unwrap()
    }

    pub async fn shutdown(mut self) {
        self.active.request_stop();
        bounded(self.active.wait_stopped()).await;
        self.controller.shutdown();
        bounded(self.serving).await.unwrap().unwrap();
        assert!(
            self.arrivals.try_recv().is_err(),
            "unexpected upstream request"
        );
        self.upstream.abort();
    }
}

pub fn body(name: &str, arguments: &str) -> String {
    format!(
        r#"{{
        "jsonrpc":"2.0","id":"client-42","method":"tools/call",
        "params":{{
            "name":"{name}","arguments":{arguments},
            "_meta":{{
                "io.modelcontextprotocol/protocolVersion":"2026-07-28",
                "io.modelcontextprotocol/clientCapabilities":{{}}
            }}
        }}
    }}"#
    )
}
