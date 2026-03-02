//! Warm pool manager for pre-created sandbox containers.
//!
//! Maintains per-template FIFO queues of ready containers that can be
//! instantly claimed when a CreateSandbox request arrives, avoiding the
//! cold-start latency of image pull + container create + agent startup.

use crate::config::Config;
use crate::docker::{ContainerConfig, DockerRuntime};
use crate::sandbox_state::StateMap;

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

/// A warm container ready to be claimed.
#[derive(Debug)]
pub struct WarmContainer {
    pub container_id: String,
    pub template_id: String,
    pub host_socket_dir: String,
    pub created_at: Instant,
}

/// Per-template pool of warm containers.
pub struct WarmPool {
    docker: Arc<DockerRuntime>,
    config: Arc<Config>,
    pools: Arc<Mutex<HashMap<String, VecDeque<WarmContainer>>>>,
}

impl WarmPool {
    pub fn new(docker: Arc<DockerRuntime>, config: Arc<Config>) -> Self {
        Self {
            docker,
            config,
            pools: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Pre-build images and spawn initial warm containers for prefetch templates.
    pub async fn prefetch(&self) {
        let templates = self.config.pool.prefetch_templates.clone();
        if templates.is_empty() || !self.config.pool.enabled {
            return;
        }

        info!(templates = ?templates, "Prefetching warm pool containers");

        for template_id in &templates {
            let tag = format!("{}-{}", self.config.docker.image_prefix, template_id);

            // Build image if needed
            if !self.docker.image_exists(&tag).await {
                let dockerfile_dir = std::path::PathBuf::from(format!("templates/{template_id}"));
                if dockerfile_dir.exists() {
                    if let Err(e) = self.docker.build_image(&dockerfile_dir, &tag).await {
                        warn!(template = %template_id, error = %e, "Failed to build image for warm pool");
                        continue;
                    }
                }
            }

            // Spawn min_warm containers
            for i in 0..self.config.pool.min_warm {
                match self.spawn_warm(template_id).await {
                    Ok(container) => {
                        let mut pools = self.pools.lock().await;
                        pools.entry(template_id.clone())
                            .or_insert_with(VecDeque::new)
                            .push_back(container);
                        debug!(template = %template_id, idx = i, "Warm container spawned");
                    }
                    Err(e) => {
                        warn!(template = %template_id, error = %e, "Failed to spawn warm container");
                    }
                }
            }
        }

        let total: usize = {
            let pools = self.pools.lock().await;
            pools.values().map(|q| q.len()).sum()
        };
        info!(total = total, "Warm pool prefetch complete");
    }

    /// Claim a warm container for a template, if available.
    pub async fn claim(&self, template_id: &str) -> Option<WarmContainer> {
        let mut pools = self.pools.lock().await;
        pools.get_mut(template_id)?.pop_front()
    }

    /// Return a container to the pool (after session cleanup).
    /// Returns false if pool is at capacity, meaning caller should destroy the container.
    pub async fn reclaim(&self, container: WarmContainer) -> bool {
        let mut pools = self.pools.lock().await;
        let queue = pools.entry(container.template_id.clone())
            .or_insert_with(VecDeque::new);

        if queue.len() >= self.config.pool.max_warm as usize {
            return false;
        }

        queue.push_back(container);
        true
    }

    /// Background maintenance: reap idle containers, replenish below min_warm.
    pub async fn maintenance_loop(&self) {
        if !self.config.pool.enabled {
            return;
        }

        let interval = Duration::from_secs(30);
        let idle_timeout = Duration::from_secs(self.config.pool.idle_timeout_secs);

        loop {
            tokio::time::sleep(interval).await;

            let mut pools = self.pools.lock().await;

            // Reap idle containers
            for (template_id, queue) in pools.iter_mut() {
                let before = queue.len();
                queue.retain(|c| c.created_at.elapsed() < idle_timeout);
                let reaped = before - queue.len();
                if reaped > 0 {
                    debug!(template = %template_id, reaped = reaped, "Reaped idle containers");
                }
            }

            // Replenish below min_warm for prefetch templates
            let prefetch = self.config.pool.prefetch_templates.clone();
            drop(pools); // Release lock before spawning

            for template_id in &prefetch {
                let current = {
                    let pools = self.pools.lock().await;
                    pools.get(template_id.as_str()).map(|q| q.len()).unwrap_or(0)
                };

                if current < self.config.pool.min_warm as usize {
                    let needed = self.config.pool.min_warm as usize - current;
                    for _ in 0..needed {
                        match self.spawn_warm(template_id).await {
                            Ok(container) => {
                                self.pools.lock().await
                                    .entry(template_id.clone())
                                    .or_insert_with(VecDeque::new)
                                    .push_back(container);
                            }
                            Err(e) => {
                                warn!(template = %template_id, error = %e, "Failed to replenish warm container");
                                break;
                            }
                        }
                    }
                }
            }
        }
    }

    /// Total containers across all pools.
    pub async fn total_size(&self) -> usize {
        let pools = self.pools.lock().await;
        pools.values().map(|q| q.len()).sum()
    }

    /// Spawn a single warm container for a template.
    async fn spawn_warm(&self, template_id: &str) -> anyhow::Result<WarmContainer> {
        let sandbox_id = uuid::Uuid::new_v4().to_string();
        let host_socket_dir = format!("/tmp/setu-sandboxes/warm-{sandbox_id}");
        tokio::fs::create_dir_all(&host_socket_dir).await?;

        let image = format!("{}-{}", self.config.docker.image_prefix, template_id);
        let bind_mount = format!("{host_socket_dir}:/run/setu");

        let mut labels = HashMap::new();
        labels.insert("setu.managed".into(), "true".into());
        labels.insert("setu.sandbox.template".into(), template_id.into());
        labels.insert("setu.sandbox.warm".into(), "true".into());

        let config = ContainerConfig {
            image,
            memory_bytes: Some(self.config.defaults.memory_bytes as i64),
            cpu_quota: Some(self.config.defaults.cpu_quota as i64),
            max_pids: Some(self.config.defaults.max_pids as i64),
            bind_mounts: vec![bind_mount],
            network_mode: "none".into(),
            labels,
            ..Default::default()
        };

        let container_name = format!("setu-warm-{}", &sandbox_id[..8]);
        let container_id = self.docker.create_container(Some(&container_name), &config).await?;
        self.docker.start_container(&container_id).await?;

        Ok(WarmContainer {
            container_id,
            template_id: template_id.to_string(),
            host_socket_dir,
            created_at: Instant::now(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_warm_container_fields() {
        let wc = WarmContainer {
            container_id: "abc".into(),
            template_id: "python3".into(),
            host_socket_dir: "/tmp/test".into(),
            created_at: Instant::now(),
        };
        assert_eq!(wc.template_id, "python3");
    }
}
