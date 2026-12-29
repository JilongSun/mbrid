//! Mount ownership and per-request admission. No registry lock spans an await.

mod http;

use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
};

use axum::http::StatusCode;
use mbrid_bridge::request::McpRequest;
use thiserror::Error;
use tokio::{
    net::TcpListener,
    sync::{Notify, oneshot, watch},
};

use crate::{
    GatewayInstance, InstanceId,
    definition::{Target, valid_segment},
    records::Recording,
};

/// A listener supplied and driven by the host.
#[non_exhaustive]
pub struct Serving {
    listener: TcpListener,
    ready: watch::Sender<Option<Arc<Registry>>>,
    shutdown: oneshot::Receiver<()>,
}

/// Mount instances and signal shutdown of the associated listener.
#[non_exhaustive]
pub struct Controller {
    ready: watch::Receiver<Option<Arc<Registry>>>,
    shutdown: oneshot::Sender<()>,
}

impl Serving {
    pub fn new(listener: TcpListener) -> (Self, Controller) {
        let (ready, running) = watch::channel(None);
        let (stop, shutdown) = oneshot::channel();
        (
            Self {
                listener,
                ready,
                shutdown,
            },
            Controller {
                ready: running,
                shutdown: stop,
            },
        )
    }

    pub async fn run(self) -> io::Result<()> {
        let registry = Arc::new(Registry::default());
        let router = http::router(registry.clone());
        self.ready.send_replace(Some(registry));
        axum::serve(self.listener, router)
            .with_graceful_shutdown(async move {
                let _ = self.shutdown.await;
            })
            .await
    }
}

/// A failed mount retains the instance so the host can retry.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum MountError {
    #[error("invalid mount name")]
    InvalidName(GatewayInstance),
    #[error("mount is occupied or draining")]
    Occupied(GatewayInstance),
    #[error("serving task is not running")]
    Closed(GatewayInstance),
}

impl Controller {
    /// Transfer a fresh instance to a free mount. Drive [`Serving::run`] concurrently.
    /// Failure returns the unmounted instance in the error.
    ///
    /// ```compile_fail,E0382
    /// use mbrid::{Controller, GatewayInstance};
    /// async fn mount_twice(controller: &Controller, instance: GatewayInstance) {
    ///     let first = controller.mount("a", instance).await.unwrap();
    ///     let second = controller.mount("b", instance).await.unwrap();
    /// }
    /// ```
    pub async fn mount(&self, name: &str, instance: GatewayInstance) -> Result<Active, MountError> {
        if !valid_segment(name) {
            return Err(MountError::InvalidName(instance));
        }
        let mut ready = self.ready.clone();
        let Ok(running) = ready.wait_for(Option::is_some).await else {
            return Err(MountError::Closed(instance));
        };
        let registry = running.as_ref().unwrap().clone();
        if self.ready.has_changed().is_err() {
            return Err(MountError::Closed(instance));
        }
        let id = instance.id();
        let name: Arc<str> = Arc::from(name);
        {
            let mut slots = registry.slots.lock().unwrap();
            if slots.contains_key(&name) {
                return Err(MountError::Occupied(instance));
            }
            slots.insert(
                name.clone(),
                Slot {
                    instance,
                    stopping: false,
                    in_flight: 0,
                },
            );
        }
        Ok(Active { registry, name, id })
    }

    /// After stopping the instances, signal listener shutdown and join the host's run task.
    pub fn shutdown(self) {
        let _ = self.shutdown.send(());
    }
}

/// Control is scoped to the original instance, not to future occupants of its mount.
#[non_exhaustive]
pub struct Active {
    registry: Arc<Registry>,
    name: Arc<str>,
    id: InstanceId,
}

impl Active {
    /// After this returns, no new requests can enter this instance.
    pub fn request_stop(&self) {
        let mut slots = self.registry.slots.lock().unwrap();
        if let Some(slot) = slots.get_mut(&self.name)
            && slot.instance.id() == self.id
        {
            slot.stopping = true;
            self.registry.release_if_drained(&mut slots, &self.name);
        }
    }

    pub async fn wait_stopped(&self) {
        loop {
            let released = self.registry.released.notified();
            if !self
                .registry
                .slots
                .lock()
                .unwrap()
                .get(&self.name)
                .is_some_and(|slot| slot.instance.id() == self.id)
            {
                return;
            }
            released.await;
        }
    }
}

struct Slot {
    instance: GatewayInstance,
    stopping: bool,
    in_flight: usize,
}

#[derive(Default)]
struct Registry {
    slots: Mutex<HashMap<Arc<str>, Slot>>,
    released: Notify,
}

impl Registry {
    fn admit(
        self: &Arc<Self>,
        mount: &str,
        endpoint: &str,
        request: &McpRequest,
    ) -> Result<Admission, StatusCode> {
        // Selection, admission order and the in-flight lease are one decision
        // relative to both stop and replacement.
        let mut slots = self.slots.lock().unwrap();
        let slot = slots.get_mut(mount).ok_or(StatusCode::NOT_FOUND)?;
        if slot.stopping {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        let target = slot
            .instance
            .endpoints
            .get(endpoint)
            .ok_or(StatusCode::NOT_FOUND)?
            .clone();
        slot.in_flight += 1;
        let record = request.tool_call().map(|(tool, params)| {
            slot.instance
                .observations
                .admit(endpoint, target.id.clone(), tool, params)
        });
        Ok(Admission {
            record,
            target,
            _lease: Lease {
                registry: self.clone(),
                mount: mount.to_owned(),
            },
        })
    }

    fn release_if_drained(&self, slots: &mut HashMap<Arc<str>, Slot>, name: &str) {
        let slot = &slots[name];
        if slot.stopping && slot.in_flight == 0 {
            slots.remove(name);
            self.released.notify_waiters();
        }
    }
}

struct Admission {
    record: Option<Recording>,
    target: Arc<Target>,
    _lease: Lease,
}

struct Lease {
    registry: Arc<Registry>,
    mount: String,
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut slots = self.registry.slots.lock().unwrap();
        // The slot cannot be removed or reassigned while any lease is live.
        slots.get_mut(self.mount.as_str()).unwrap().in_flight -= 1;
        self.registry.release_if_drained(&mut slots, &self.mount);
    }
}
