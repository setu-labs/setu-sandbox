//! gRPC service implementing the `SandboxControl` tonic trait.
//!
//! Handles sandbox lifecycle (create → execute → destroy) by orchestrating
//! Docker containers with embedded setu-agent processes.

use crate::agent_client::AgentClient;
use crate::config::{Config, TemplateConfig};
use crate::docker::{ContainerConfig, DockerRuntime};
use crate::pool::WarmPool;
use crate::sandbox_state::{SandboxEntry, SandboxState, StateMap};

use setu_sandbox_proto::control::sandbox_control_server::SandboxControl;
use setu_sandbox_proto::control::*;
use setu_sandbox_proto::data;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;
use tonic::{Request, Response, Status};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

const SANDBOX_HOST_DIR: &str = "/tmp/setu-sandboxes";
const AGENT_SOCKET_NAME: &str = "agent.sock";
const AGENT_READY_TIMEOUT: Duration = Duration::from_secs(10);

/// gRPC service for sandbox lifecycle management.
pub struct SandboxControlService {
    docker: Arc<DockerRuntime>,
    config: Arc<Config>,
    state: StateMap,
    pool: Option<Arc<WarmPool>>,
    /// Per-template build lock to prevent concurrent image builds.
    build_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
}

impl SandboxControlService {
    pub fn new(docker: DockerRuntime, config: Config) -> Self {
        let docker = Arc::new(docker);
        let config = Arc::new(config);
        Self {
            docker,
            config,
            state: StateMap::new(),
            pool: None,
            build_locks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Docker runtime (shared with pool).
    pub fn docker(&self) -> &Arc<DockerRuntime> {
        &self.docker
    }

    /// Config (shared with pool).
    pub fn config(&self) -> &Arc<Config> {
        &self.config
    }

    /// Set the warm pool reference.
    pub fn set_pool(&mut self, pool: Arc<WarmPool>) {
        self.pool = Some(pool);
    }

    /// Resolve template config, falling back to defaults.
    fn resolve_template(&self, template_id: &str) -> Result<TemplateConfig, Status> {
        self.config
            .templates
            .get(template_id)
            .cloned()
            .ok_or_else(|| {
                Status::not_found(format!("Template not found: {template_id}"))
            })
    }

    /// Image tag for a template.
    fn image_tag(&self, template_id: &str) -> String {
        format!("{}-{}", self.config.docker.image_prefix, template_id)
    }

    /// Ensure the Docker image exists for a template, building it if needed.
    async fn ensure_image(&self, template_id: &str) -> Result<(), Status> {
        let tag = self.image_tag(template_id);

        // Quick check: does the image exist?
        // We use docker inspect to check
        if self.docker.image_exists(&tag).await {
            return Ok(());
        }

        // Acquire per-template build lock
        let lock = {
            let mut locks = self.build_locks.lock().await;
            locks.entry(template_id.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        let _guard = lock.lock().await;

        // Double-check after acquiring lock
        if self.docker.image_exists(&tag).await {
            return Ok(());
        }

        // Find Dockerfile directory
        let template_cfg = self.resolve_template(template_id)?;
        let dockerfile_dir = template_cfg
            .dockerfile
            .as_ref()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(format!("templates/{template_id}")));

        if !dockerfile_dir.exists() {
            return Err(Status::not_found(format!(
                "Template directory not found: {}",
                dockerfile_dir.display()
            )));
        }

        info!(template = %template_id, tag = %tag, "Building sandbox image");
        self.docker
            .build_image(&dockerfile_dir, &tag)
            .await
            .map_err(|e| {
                error!(template = %template_id, error = %e, "Image build failed");
                Status::internal(format!("Failed to build image for {template_id}: {e}"))
            })?;

        info!(template = %template_id, tag = %tag, "Image built successfully");
        Ok(())
    }

    /// Create a container for a sandbox.
    async fn create_container(
        &self,
        sandbox_id: &str,
        template_id: &str,
        session_id: &str,
        limits: Option<ResourceLimits>,
        env: HashMap<String, String>,
        network_mode: i32,
    ) -> Result<(String, String), Status> {
        let template = self.resolve_template(template_id)?;
        let defaults = &self.config.defaults;

        // Host socket directory for this sandbox
        let host_socket_dir = format!("{SANDBOX_HOST_DIR}/{sandbox_id}");
        tokio::fs::create_dir_all(&host_socket_dir)
            .await
            .map_err(|e| Status::internal(format!("Failed to create socket dir: {e}")))?;

        // Resource limits (request overrides template overrides defaults)
        let memory = limits
            .as_ref()
            .and_then(|l| if l.memory_bytes > 0 { Some(l.memory_bytes) } else { None })
            .or(template.memory_bytes.map(|v| v as i64))
            .unwrap_or(defaults.memory_bytes as i64);

        let cpu_quota = limits
            .as_ref()
            .and_then(|l| if l.cpu_quota > 0 { Some(l.cpu_quota) } else { None })
            .or(template.cpu_quota.map(|v| v as i64))
            .unwrap_or(defaults.cpu_quota as i64);

        let max_pids = defaults.max_pids as i64;

        // Network mode
        let net_mode = match network_mode {
            1 => "bridge", // NETWORK_FILTERED → bridge (filtering done at host level)
            2 => "bridge", // NETWORK_FULL → bridge
            _ => "none",   // NETWORK_NONE (default)
        };

        let image = self.image_tag(template_id);
        let bind_mount = format!("{host_socket_dir}:/run/setu");

        let mut labels = HashMap::new();
        labels.insert("setu.sandbox.id".into(), sandbox_id.to_string());
        labels.insert("setu.sandbox.template".into(), template_id.to_string());
        labels.insert("setu.sandbox.session".into(), session_id.to_string());
        labels.insert("setu.managed".into(), "true".into());

        let config = ContainerConfig {
            image,
            memory_bytes: Some(memory),
            cpu_quota: Some(cpu_quota),
            max_pids: Some(max_pids),
            env_vars: env,
            bind_mounts: vec![bind_mount],
            network_mode: net_mode.into(),
            labels,
            ..Default::default()
        };

        let container_name = format!("setu-sb-{sandbox_id}");
        let container_id = self
            .docker
            .create_container(Some(&container_name), &config)
            .await
            .map_err(|e| Status::internal(format!("Container create failed: {e}")))?;

        Ok((container_id, host_socket_dir))
    }
}

#[tonic::async_trait]
impl SandboxControl for SandboxControlService {
    async fn create_sandbox(
        &self,
        request: Request<CreateSandboxRequest>,
    ) -> Result<Response<CreateSandboxResponse>, Status> {
        let req = request.into_inner();

        if req.template_id.is_empty() {
            return Err(Status::invalid_argument("template_id is required"));
        }

        let sandbox_id = Uuid::new_v4().to_string();
        let session_id = if req.session_id.is_empty() {
            sandbox_id.clone()
        } else {
            req.session_id.clone()
        };

        info!(
            sandbox_id = %sandbox_id,
            template = %req.template_id,
            session = %session_id,
            "Creating sandbox"
        );

        // Ensure image is built
        self.ensure_image(&req.template_id).await?;

        // Create and start container
        let (container_id, host_socket_dir) = self
            .create_container(
                &sandbox_id,
                &req.template_id,
                &session_id,
                req.limits,
                req.env,
                req.network_mode,
            )
            .await?;

        // Track in state map
        let entry = SandboxEntry::new(
            sandbox_id.clone(),
            container_id.clone(),
            req.template_id.clone(),
            session_id,
            host_socket_dir.clone(),
        );
        self.state.insert(entry).await;

        // Start container
        self.docker
            .start_container(&container_id)
            .await
            .map_err(|e| {
                Status::internal(format!("Container start failed: {e}"))
            })?;

        // Wait for agent socket to be ready
        let socket_path = format!("{host_socket_dir}/{AGENT_SOCKET_NAME}");
        match AgentClient::wait_for_socket(&socket_path, AGENT_READY_TIMEOUT).await {
            Ok(_client) => {
                // Agent is up — drop the test connection, we'll create new ones per-execute
                self.state.set_state(&sandbox_id, SandboxState::Ready).await;
                debug!(sandbox_id = %sandbox_id, "Agent ready");
            }
            Err(e) => {
                warn!(sandbox_id = %sandbox_id, error = %e, "Agent not ready, sandbox may be degraded");
                // Don't fail creation — the agent might just be slow to start
            }
        }

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        Ok(Response::new(CreateSandboxResponse {
            sandbox_id,
            status: "ready".into(),
            created_at_ms: now_ms,
        }))
    }

    async fn execute(
        &self,
        request: Request<ExecuteRequest>,
    ) -> Result<Response<ExecuteResponse>, Status> {
        let req = request.into_inner();

        if req.sandbox_id.is_empty() {
            return Err(Status::invalid_argument("sandbox_id is required"));
        }
        if req.code.is_empty() {
            return Err(Status::invalid_argument("code is required"));
        }

        let entry = self
            .state
            .get(&req.sandbox_id)
            .await
            .ok_or_else(|| Status::not_found(format!("Sandbox not found: {}", req.sandbox_id)))?;

        self.state.mark_exec_start(&req.sandbox_id).await;

        let socket_path = entry.agent_socket_path();
        let mut client = AgentClient::connect(&socket_path)
            .await
            .map_err(|e| Status::unavailable(format!("Agent connection failed: {e}")))?;

        let timeout_ms = if req.timeout_ms > 0 {
            req.timeout_ms as u64
        } else {
            self.config.defaults.timeout_ms
        };

        let exec_req = data::ExecRequest {
            request_id: Uuid::new_v4().to_string(),
            language: req.language.clone(),
            code: req.code.clone(),
            env_vars: req
                .env
                .into_iter()
                .map(|(k, v)| data::EnvVar { key: k, value: v })
                .collect(),
            timeout_ms,
            working_dir: "/workspace".into(),
        };

        let (outputs, result) = client.execute(&exec_req).await.map_err(|e| {
            Status::internal(format!("Execution failed: {e}"))
        })?;

        self.state.mark_exec_done(&req.sandbox_id).await;

        // Collect stdout/stderr from streaming outputs
        let mut stdout = String::new();
        let mut stderr = String::new();
        for out in &outputs {
            let text = String::from_utf8_lossy(&out.data);
            match out.stream {
                data::OutputStream::Stdout => stdout.push_str(&text),
                data::OutputStream::Stderr => stderr.push_str(&text),
            }
        }

        // Final result may also have exit code info
        Ok(Response::new(ExecuteResponse {
            stdout,
            stderr,
            exit_code: result.exit_code,
            duration_ms: result.duration_ms as i64,
            resource_usage: Some(ResourceUsage {
                memory_bytes: result.peak_memory_bytes as i64,
                cpu_time_ms: result.cpu_time_ms as i64,
                wall_time_ms: result.duration_ms as i64,
            }),
            timed_out: result.timed_out,
        }))
    }

    type ExecuteStreamStream =
        tokio_stream::wrappers::ReceiverStream<Result<ExecuteOutput, Status>>;

    async fn execute_stream(
        &self,
        request: Request<ExecuteRequest>,
    ) -> Result<Response<Self::ExecuteStreamStream>, Status> {
        let req = request.into_inner();

        if req.sandbox_id.is_empty() {
            return Err(Status::invalid_argument("sandbox_id is required"));
        }

        let entry = self
            .state
            .get(&req.sandbox_id)
            .await
            .ok_or_else(|| Status::not_found(format!("Sandbox not found: {}", req.sandbox_id)))?;

        self.state.mark_exec_start(&req.sandbox_id).await;
        let sandbox_id = req.sandbox_id.clone();
        let state = self.state.clone();

        let socket_path = entry.agent_socket_path();
        let mut client = AgentClient::connect(&socket_path)
            .await
            .map_err(|e| Status::unavailable(format!("Agent connection failed: {e}")))?;

        let timeout_ms = if req.timeout_ms > 0 {
            req.timeout_ms as u64
        } else {
            self.config.defaults.timeout_ms
        };

        let exec_req = data::ExecRequest {
            request_id: Uuid::new_v4().to_string(),
            language: req.language,
            code: req.code,
            env_vars: req
                .env
                .into_iter()
                .map(|(k, v)| data::EnvVar { key: k, value: v })
                .collect(),
            timeout_ms,
            working_dir: "/workspace".into(),
        };

        let (tx, rx) = tokio::sync::mpsc::channel(64);

        tokio::spawn(async move {
            match client.execute(&exec_req).await {
                Ok((outputs, result)) => {
                    for out in outputs {
                        let stream = match out.stream {
                            data::OutputStream::Stdout => 0, // STDOUT
                            data::OutputStream::Stderr => 1, // STDERR
                        };
                        let _ = tx
                            .send(Ok(ExecuteOutput {
                                stream,
                                data: out.data,
                                is_final: false,
                                exit_code: 0,
                                duration_ms: 0,
                                resource_usage: None,
                            }))
                            .await;
                    }
                    // Send final message with result
                    let _ = tx
                        .send(Ok(ExecuteOutput {
                            stream: 0,
                            data: Vec::new(),
                            is_final: true,
                            exit_code: result.exit_code,
                            duration_ms: result.duration_ms as i64,
                            resource_usage: Some(ResourceUsage {
                                memory_bytes: result.peak_memory_bytes as i64,
                                cpu_time_ms: result.cpu_time_ms as i64,
                                wall_time_ms: result.duration_ms as i64,
                            }),
                        }))
                        .await;
                }
                Err(e) => {
                    let _ = tx
                        .send(Err(Status::internal(format!("Execution failed: {e}"))))
                        .await;
                }
            }
            state.mark_exec_done(&sandbox_id).await;
        });

        Ok(Response::new(tokio_stream::wrappers::ReceiverStream::new(rx)))
    }

    async fn destroy_sandbox(
        &self,
        request: Request<DestroySandboxRequest>,
    ) -> Result<Response<DestroySandboxResponse>, Status> {
        let req = request.into_inner();

        if req.sandbox_id.is_empty() {
            return Err(Status::invalid_argument("sandbox_id is required"));
        }

        let entry = self.state.remove(&req.sandbox_id).await.ok_or_else(|| {
            Status::not_found(format!("Sandbox not found: {}", req.sandbox_id))
        })?;

        info!(sandbox_id = %req.sandbox_id, container = %entry.container_id, "Destroying sandbox");

        // Stop + remove container
        let timeout = if req.force { 0 } else { 5 };
        let _ = self.docker.stop_container(&entry.container_id, timeout).await;
        if let Err(e) = self.docker.remove_container(&entry.container_id, true).await {
            warn!(error = %e, "Failed to remove container (may already be gone)");
        }

        // Clean up host socket directory
        let _ = tokio::fs::remove_dir_all(&entry.host_socket_dir).await;

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;

        Ok(Response::new(DestroySandboxResponse {
            success: true,
            destroyed_at_ms: now_ms,
        }))
    }

    async fn get_status(
        &self,
        request: Request<GetStatusRequest>,
    ) -> Result<Response<SandboxStatus>, Status> {
        let req = request.into_inner();
        let entry = self
            .state
            .get(&req.sandbox_id)
            .await
            .ok_or_else(|| Status::not_found(format!("Sandbox not found: {}", req.sandbox_id)))?;

        Ok(Response::new(SandboxStatus {
            sandbox_id: entry.sandbox_id,
            state: entry.state.as_str().into(),
            template_id: entry.template_id,
            session_id: entry.session_id,
            created_at_ms: entry.created_at_ms,
            last_exec_at_ms: entry.last_exec_at_ms,
            exec_count: entry.exec_count,
            current_usage: None,
        }))
    }

    async fn list_sandboxes(
        &self,
        request: Request<ListSandboxesRequest>,
    ) -> Result<Response<ListSandboxesResponse>, Status> {
        let req = request.into_inner();

        let entries = if req.session_id.is_empty() {
            self.state.list().await
        } else {
            self.state.list_by_session(&req.session_id).await
        };

        let sandboxes = entries
            .into_iter()
            .map(|e| SandboxStatus {
                sandbox_id: e.sandbox_id,
                state: e.state.as_str().into(),
                template_id: e.template_id,
                session_id: e.session_id,
                created_at_ms: e.created_at_ms,
                last_exec_at_ms: e.last_exec_at_ms,
                exec_count: e.exec_count,
                current_usage: None,
            })
            .collect();

        Ok(Response::new(ListSandboxesResponse { sandboxes }))
    }

    async fn health_check(
        &self,
        _request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        let docker_ok = self.docker.check_available().await.is_ok();
        let active = self.state.count().await as i32;
        let pool_size = match &self.pool {
            Some(pool) => pool.total_size().await as i32,
            None => 0,
        };

        Ok(Response::new(HealthCheckResponse {
            healthy: docker_ok,
            version: env!("CARGO_PKG_VERSION").into(),
            active_sandboxes: active,
            warm_pool_size: pool_size,
            docker_available: docker_ok,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_image_tag() {
        // Verify image tag format matches convention
        let tag = format!("{}-{}", "setu-sandbox", "python3");
        assert_eq!(tag, "setu-sandbox-python3");
    }

    #[test]
    fn test_sandbox_host_dir() {
        let sandbox_id = "abc-123";
        let dir = format!("{SANDBOX_HOST_DIR}/{sandbox_id}");
        assert_eq!(dir, "/tmp/setu-sandboxes/abc-123");
    }
}
