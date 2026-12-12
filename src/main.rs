mod config;
mod server;

use std::{error::Error, path::PathBuf};

use config::Config;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut args = std::env::args_os().skip(1);
    let path = args
        .next()
        .map(PathBuf::from)
        .ok_or("usage: mbrid <config.toml>")?;
    if args.next().is_some() {
        return Err("usage: mbrid <config.toml>".into());
    }
    let config = Config::load(&path)
        .map_err(|error| format!("failed to load configuration {}: {error}", path.display()))?;
    let gateway = config
        .gateway()
        .map_err(|error| format!("invalid gateway configuration: {error}"))?;
    let listener = TcpListener::bind(config.listen).await?;
    eprintln!("Listening on {}", listener.local_addr()?);
    axum::serve(listener, server::router(&config, gateway))
        .with_graceful_shutdown(async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("Failed to listen for shutdown signal: {error}");
            }
        })
        .await?;
    Ok(())
}
