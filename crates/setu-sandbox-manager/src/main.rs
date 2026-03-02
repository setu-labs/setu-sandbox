#[allow(dead_code)]
mod config;
#[allow(dead_code)]
mod docker;

use config::Config;
use docker::DockerRuntime;
use std::path::PathBuf;
use tracing::info;

const VERSION: &str = env!("CARGO_PKG_VERSION");

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    info!("setu-sandbox-manager v{VERSION}");

    // Load config
    let config_path = std::env::args()
        .nth(1)
        .map(PathBuf::from);
    let config = Config::load_or_default(config_path.as_deref())?;
    info!(grpc = %config.manager.grpc_listen, "Config loaded");

    // Init Docker runtime
    let docker = DockerRuntime::new()?;
    let docker_info = docker.check_available().await?;
    info!(
        version = %docker_info.version,
        api = %docker_info.api_version,
        os = %docker_info.os,
        arch = %docker_info.arch,
        running = %docker_info.containers_running,
        "Docker daemon connected"
    );

    info!("Sandbox manager ready. Templates: {:?}", config.templates.keys().collect::<Vec<_>>());

    // TODO: Phase 3 — start gRPC server, warm pool, accept requests

    Ok(())
}
