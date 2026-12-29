//! Run one configured gateway with a listener owned by the standalone host.

mod config;

use std::{io, net::SocketAddr, path::Path};

use mbrid_gateway::{DefinitionError, MountError, Serving};
use thiserror::Error;
use tokio::net::TcpListener;

#[derive(Debug, Error)]
pub enum ServerError {
    #[error("could not read configuration: {0}")]
    Read(#[source] io::Error),
    #[error("invalid configuration at line {line}: {message}")]
    Config { line: usize, message: String },
    #[error(transparent)]
    Definition(#[from] DefinitionError),
    #[error("could not bind {0}: {1}")]
    Bind(SocketAddr, #[source] io::Error),
    #[error(transparent)]
    Mount(#[from] MountError),
    #[error("listener failed: {0}")]
    Serve(#[source] io::Error),
}

/// Announce the bound address only after mounting. On shutdown, close admission
/// and drain the instance before gracefully closing the listener.
pub async fn run(
    path: impl AsRef<Path>,
    ready: impl FnOnce(SocketAddr),
    shutdown: impl Future<Output = ()>,
) -> Result<(), ServerError> {
    let config = config::load(path.as_ref()).await?;
    let instance = config.definition.create()?;
    let listener = TcpListener::bind(config.listen)
        .await
        .map_err(|error| ServerError::Bind(config.listen, error))?;
    let address = listener.local_addr().map_err(ServerError::Serve)?;
    let (serving, controller) = Serving::new(listener);
    // Drive both futures together so a failed mount cannot leave a detached listener.
    tokio::try_join!(
        async { serving.run().await.map_err(ServerError::Serve) },
        async {
            let active = controller.mount(&config.mount, instance).await?;
            ready(address);
            shutdown.await;
            active.request_stop();
            active.wait_stopped().await;
            controller.shutdown();
            Ok(())
        }
    )?;
    Ok(())
}
