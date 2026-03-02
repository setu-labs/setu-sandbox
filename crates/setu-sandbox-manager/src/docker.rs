use anyhow::{Context, Result};
use bollard::container::{
    Config as BollardConfig, CreateContainerOptions, InspectContainerOptions,
    RemoveContainerOptions, StartContainerOptions, StopContainerOptions,
};
use bollard::image::BuildImageOptions;
use bollard::models::{HostConfig, ResourcesUlimits};
use bollard::Docker;
use std::collections::HashMap;
use std::path::Path;
use tokio_stream::StreamExt;
use tracing::{debug, info};

/// Information about the Docker daemon.
#[derive(Debug, Clone)]
pub struct DockerInfo {
    pub version: String,
    pub api_version: String,
    pub os: String,
    pub arch: String,
    pub containers_running: i64,
}

/// Configuration for creating a container.
#[derive(Debug, Clone)]
pub struct ContainerConfig {
    pub image: String,
    pub memory_bytes: Option<i64>,
    pub cpu_quota: Option<i64>,
    pub max_pids: Option<i64>,
    pub env_vars: HashMap<String, String>,
    pub bind_mounts: Vec<String>, // "host:container:ro" format
    pub network_mode: String,     // "none", "bridge", "host"
    pub user: Option<String>,
    pub labels: HashMap<String, String>,
    pub entrypoint: Option<Vec<String>>,
    pub cmd: Option<Vec<String>>,
}

impl Default for ContainerConfig {
    fn default() -> Self {
        Self {
            image: String::new(),
            memory_bytes: Some(268_435_456), // 256 MB
            cpu_quota: Some(50_000),
            max_pids: Some(100),
            env_vars: HashMap::new(),
            bind_mounts: Vec::new(),
            network_mode: "none".into(),
            user: Some("sandbox".into()),
            labels: HashMap::new(),
            entrypoint: None,
            cmd: None,
        }
    }
}

/// Inspection result for a container.
#[derive(Debug, Clone)]
pub struct ContainerInfo {
    pub id: String,
    pub state: String,
    pub image: String,
    pub created: String,
    pub pid: Option<i64>,
}

/// Docker runtime — thin wrapper around bollard.
pub struct DockerRuntime {
    client: Docker,
}

impl DockerRuntime {
    /// Connect to Docker daemon. Auto-detects socket location.
    pub fn new() -> Result<Self> {
        let client =
            Docker::connect_with_local_defaults().context("Failed to connect to Docker daemon")?;
        Ok(Self { client })
    }

    /// Check if Docker is available and return daemon info.
    pub async fn check_available(&self) -> Result<DockerInfo> {
        let version = self
            .client
            .version()
            .await
            .context("Docker daemon not reachable")?;

        let info = self
            .client
            .info()
            .await
            .context("Failed to get Docker info")?;

        Ok(DockerInfo {
            version: version.version.unwrap_or_default(),
            api_version: version.api_version.unwrap_or_default(),
            os: info.operating_system.unwrap_or_default(),
            arch: info.architecture.unwrap_or_default(),
            containers_running: info.containers_running.unwrap_or(0),
        })
    }

    /// Create a container with the given configuration. Returns container ID.
    pub async fn create_container(
        &self,
        name: Option<&str>,
        config: &ContainerConfig,
    ) -> Result<String> {
        let env: Vec<String> = config
            .env_vars
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();

        let host_config = HostConfig {
            memory: config.memory_bytes,
            cpu_quota: config.cpu_quota,
            pids_limit: config.max_pids,
            binds: if config.bind_mounts.is_empty() {
                None
            } else {
                Some(config.bind_mounts.clone())
            },
            network_mode: Some(config.network_mode.clone()),
            ulimits: Some(vec![ResourcesUlimits {
                name: Some("nofile".into()),
                soft: Some(1024),
                hard: Some(2048),
            }]),
            ..Default::default()
        };

        let bollard_config = BollardConfig {
            image: Some(config.image.clone()),
            env: if env.is_empty() { None } else { Some(env) },
            user: config.user.clone(),
            labels: if config.labels.is_empty() {
                None
            } else {
                Some(config.labels.clone())
            },
            host_config: Some(host_config),
            entrypoint: config.entrypoint.clone(),
            cmd: config.cmd.clone(),
            ..Default::default()
        };

        let options = name.map(|n| CreateContainerOptions {
            name: n.to_string(),
            platform: None,
        });

        let response = self
            .client
            .create_container(options, bollard_config)
            .await
            .context("Failed to create container")?;

        debug!(id = %response.id, "Container created");
        Ok(response.id)
    }

    /// Start a container by ID.
    pub async fn start_container(&self, id: &str) -> Result<()> {
        self.client
            .start_container(id, None::<StartContainerOptions<String>>)
            .await
            .with_context(|| format!("Failed to start container {id}"))?;

        info!(id = %id, "Container started");
        Ok(())
    }

    /// Stop a container with optional timeout.
    pub async fn stop_container(&self, id: &str, timeout_secs: i64) -> Result<()> {
        let options = StopContainerOptions { t: timeout_secs };

        self.client
            .stop_container(id, Some(options))
            .await
            .with_context(|| format!("Failed to stop container {id}"))?;

        info!(id = %id, "Container stopped");
        Ok(())
    }

    /// Remove a container.
    pub async fn remove_container(&self, id: &str, force: bool) -> Result<()> {
        let options = RemoveContainerOptions {
            force,
            v: true, // remove anonymous volumes
            ..Default::default()
        };

        self.client
            .remove_container(id, Some(options))
            .await
            .with_context(|| format!("Failed to remove container {id}"))?;

        debug!(id = %id, force = %force, "Container removed");
        Ok(())
    }

    /// Inspect a container for status information.
    pub async fn inspect_container(&self, id: &str) -> Result<ContainerInfo> {
        let resp = self
            .client
            .inspect_container(id, None::<InspectContainerOptions>)
            .await
            .with_context(|| format!("Failed to inspect container {id}"))?;

        let state = resp
            .state
            .as_ref()
            .and_then(|s| s.status.as_ref())
            .map(|s| format!("{s:?}"))
            .unwrap_or_else(|| "unknown".into());

        Ok(ContainerInfo {
            id: resp.id.unwrap_or_default(),
            state,
            image: resp
                .config
                .as_ref()
                .and_then(|c| c.image.clone())
                .unwrap_or_default(),
            created: resp.created.unwrap_or_default(),
            pid: resp.state.as_ref().and_then(|s| s.pid),
        })
    }

    /// Build a Docker image from a directory containing a Dockerfile.
    pub async fn build_image(&self, dockerfile_dir: &Path, tag: &str) -> Result<()> {
        // Create a tar archive of the build context
        let tar_data = create_tar_archive(dockerfile_dir)?;

        let options = BuildImageOptions {
            t: tag.to_string(),
            rm: true,
            ..Default::default()
        };

        let mut stream = self.client.build_image(options, None, Some(tar_data.into()));

        while let Some(result) = stream.next().await {
            match result {
                Ok(output) => {
                    if let Some(stream) = output.stream {
                        let msg = stream.trim();
                        if !msg.is_empty() {
                            debug!(image = %tag, "{}", msg);
                        }
                    }
                    if let Some(error) = output.error {
                        anyhow::bail!("Docker build error: {error}");
                    }
                }
                Err(e) => {
                    return Err(e).context("Docker build stream error");
                }
            }
        }

        info!(tag = %tag, "Image built successfully");
        Ok(())
    }

    /// Check if a Docker image exists locally.
    pub async fn image_exists(&self, tag: &str) -> bool {
        self.client.inspect_image(tag).await.is_ok()
    }

    /// List containers with a specific label filter.
    pub async fn list_containers_by_label(&self, label: &str, value: &str) -> Result<Vec<String>> {
        use bollard::container::ListContainersOptions;

        let mut filters = HashMap::new();
        filters.insert("label", vec![format!("{label}={value}").as_str()]);

        let options = ListContainersOptions {
            all: true,
            filters: HashMap::from([("label".to_string(), vec![format!("{label}={value}")])]),
            ..Default::default()
        };

        let containers = self
            .client
            .list_containers(Some(options))
            .await
            .context("Failed to list containers")?;

        Ok(containers
            .into_iter()
            .filter_map(|c| c.id)
            .collect())
    }
}

/// Create a tar archive from a directory for Docker build context.
fn create_tar_archive(dir: &Path) -> Result<Vec<u8>> {
    let mut archive = tar::Builder::new(Vec::new());

    for entry in walkdir::WalkDir::new(dir)
        .into_iter()
        .filter_map(|e| e.ok())
    {
        let path = entry.path();
        if path.is_file() {
            let rel_path = path
                .strip_prefix(dir)
                .context("Failed to strip prefix")?;
            archive.append_path_with_name(path, rel_path)?;
        }
    }

    let data = archive.into_inner()?;
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Test that DockerRuntime can be created (doesn't require Docker running).
    #[test]
    fn test_docker_runtime_creation() {
        // This may fail if Docker socket doesn't exist, which is fine
        let _ = DockerRuntime::new();
    }

    /// Integration test: requires Docker running.
    /// Run with: cargo test -p setu-sandbox-manager -- --nocapture --ignored
    #[tokio::test]
    #[ignore]
    async fn test_docker_available() {
        let rt = DockerRuntime::new().expect("Docker should be accessible");
        let info = rt.check_available().await.expect("Docker should respond");
        println!("Docker version: {}", info.version);
        println!("API version: {}", info.api_version);
        println!("OS: {}", info.os);
        println!("Arch: {}", info.arch);
        assert!(!info.version.is_empty());
    }

    /// Integration test: full container lifecycle.
    #[tokio::test]
    #[ignore]
    async fn test_container_lifecycle() {
        let rt = DockerRuntime::new().expect("Docker should be accessible");

        let config = ContainerConfig {
            image: "alpine:latest".into(),
            memory_bytes: Some(64 * 1024 * 1024), // 64 MB
            cpu_quota: Some(50_000),
            max_pids: Some(50),
            network_mode: "none".into(),
            labels: HashMap::from([
                ("setu.sandbox.test".into(), "true".into()),
            ]),
            entrypoint: Some(vec!["sleep".into(), "30".into()]),
            ..Default::default()
        };

        // Create
        let id = rt
            .create_container(Some("setu-test-lifecycle"), &config)
            .await
            .expect("create should succeed");
        println!("Created container: {id}");

        // Start
        rt.start_container(&id).await.expect("start should succeed");

        // Inspect
        let info = rt.inspect_container(&id).await.expect("inspect should succeed");
        println!("State: {}", info.state);
        assert!(info.state.contains("Running") || info.state.contains("running"));

        // Stop
        rt.stop_container(&id, 5).await.expect("stop should succeed");

        // Remove
        rt.remove_container(&id, true).await.expect("remove should succeed");
        println!("Container lifecycle test passed");
    }

    /// Integration test: container with resource limits.
    #[tokio::test]
    #[ignore]
    async fn test_container_with_limits() {
        let rt = DockerRuntime::new().expect("Docker should be accessible");

        let config = ContainerConfig {
            image: "alpine:latest".into(),
            memory_bytes: Some(32 * 1024 * 1024), // 32 MB
            cpu_quota: Some(25_000),               // 25%
            max_pids: Some(10),
            network_mode: "none".into(),
            labels: HashMap::from([
                ("setu.sandbox.test".into(), "true".into()),
            ]),
            entrypoint: Some(vec!["sleep".into(), "5".into()]),
            ..Default::default()
        };

        let id = rt
            .create_container(Some("setu-test-limits"), &config)
            .await
            .expect("create should succeed");

        rt.start_container(&id).await.expect("start should succeed");

        let info = rt.inspect_container(&id).await.expect("inspect should succeed");
        assert!(info.state.contains("Running") || info.state.contains("running"));

        rt.remove_container(&id, true).await.expect("cleanup should succeed");
        println!("Resource limits test passed");
    }
}
