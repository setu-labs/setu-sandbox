mod agent_client;
mod config;
mod docker;
mod grpc_service;
mod pool;
mod sandbox_state;

use config::Config;
use docker::DockerRuntime;
use grpc_service::SandboxControlService;
use pool::WarmPool;
use setu_sandbox_proto::control::sandbox_control_server::SandboxControlServer;
use std::path::PathBuf;
use std::sync::Arc;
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
    let config_path = std::env::args().nth(1).map(PathBuf::from);
    let config = Config::load_or_default(config_path.as_deref())?;
    let grpc_addr = config.manager.grpc_listen.parse()?;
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

    info!(
        "Sandbox manager ready. Templates: {:?}",
        config.templates.keys().collect::<Vec<_>>()
    );

    // Create gRPC service
    let mut service = SandboxControlService::new(docker, config);

    // Start warm pool
    let pool_config = service.config().clone();
    let pool_docker = service.docker().clone();
    let pool = Arc::new(WarmPool::new(pool_docker, pool_config));
    service.set_pool(pool.clone());

    let service = Arc::new(service);

    // Background: prefetch images + spawn warm containers
    {
        let pool = pool.clone();
        tokio::spawn(async move { pool.prefetch().await });
    }
    {
        let pool = pool.clone();
        tokio::spawn(async move { pool.maintenance_loop().await });
    }

    info!(addr = %grpc_addr, "Starting gRPC server");

    tonic::transport::Server::builder()
        .add_service(SandboxControlServer::from_arc(service))
        .serve(grpc_addr)
        .await?;

    Ok(())
}
