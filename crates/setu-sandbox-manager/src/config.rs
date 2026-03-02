use serde::Deserialize;
use std::collections::HashMap;
use std::path::Path;

/// Top-level sandbox manager configuration, loaded from TOML.
#[derive(Debug, Deserialize)]
pub struct Config {
    pub manager: ManagerConfig,
    pub docker: DockerConfig,
    pub pool: PoolConfig,
    pub defaults: DefaultsConfig,
    pub agent: AgentConfig,
    #[serde(default)]
    pub templates: HashMap<String, TemplateConfig>,
}

#[derive(Debug, Deserialize)]
pub struct ManagerConfig {
    pub grpc_listen: String,
    #[serde(default = "default_log_level")]
    pub log_level: String,
}

#[derive(Debug, Deserialize)]
pub struct DockerConfig {
    #[serde(default = "default_socket")]
    pub socket: String,
    #[serde(default = "default_api_version")]
    pub api_version: String,
    #[serde(default = "default_image_prefix")]
    pub image_prefix: String,
}

#[derive(Debug, Deserialize)]
pub struct PoolConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_min_warm")]
    pub min_warm: u32,
    #[serde(default = "default_max_warm")]
    pub max_warm: u32,
    #[serde(default = "default_max_total")]
    pub max_total: u32,
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout_secs: u64,
    #[serde(default)]
    pub prefetch_templates: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct DefaultsConfig {
    #[serde(default = "default_memory")]
    pub memory_bytes: u64,
    #[serde(default = "default_cpu_quota")]
    pub cpu_quota: u64,
    #[serde(default = "default_disk")]
    pub disk_bytes: u64,
    #[serde(default = "default_max_pids")]
    pub max_pids: u32,
    #[serde(default = "default_timeout")]
    pub timeout_ms: u64,
    #[serde(default = "default_network_mode")]
    pub network_mode: String,
    #[serde(default = "default_user")]
    pub user: String,
    #[serde(default)]
    pub env: HashMap<String, String>,
}

#[derive(Debug, Deserialize)]
pub struct AgentConfig {
    #[serde(default = "default_agent_socket")]
    pub socket_path: String,
    #[serde(default = "default_max_concurrent")]
    pub max_concurrent: u32,
    #[serde(default = "default_health_interval")]
    pub health_interval_secs: u64,
    #[serde(default = "default_shutdown_timeout")]
    pub shutdown_timeout_secs: u64,
}

/// Per-template configuration from config or templates/*/template.toml.
#[derive(Debug, Clone, Deserialize)]
pub struct TemplateConfig {
    pub image: Option<String>,
    pub dockerfile: Option<String>,
    #[serde(default)]
    pub memory_bytes: Option<u64>,
    #[serde(default)]
    pub cpu_quota: Option<u64>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    // From template.toml files
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub languages: Vec<String>,
}

impl Config {
    /// Load config from a TOML file path.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let content = std::fs::read_to_string(path)?;
        let config: Config = toml::from_str(&content)?;
        Ok(config)
    }

    /// Load with fallback: try given path, then bundled default.
    pub fn load_or_default(path: Option<&Path>) -> anyhow::Result<Self> {
        if let Some(p) = path {
            if p.exists() {
                return Self::load(p);
            }
        }

        // Try default config location relative to binary
        let default_path = Path::new("config/default.toml");
        if default_path.exists() {
            return Self::load(default_path);
        }

        anyhow::bail!("No config file found. Provide --config or create config/default.toml")
    }
}

// Defaults
fn default_log_level() -> String { "info".into() }
fn default_socket() -> String { "auto".into() }
fn default_api_version() -> String { "1.43".into() }
fn default_image_prefix() -> String { "setu-sandbox".into() }
fn default_true() -> bool { true }
fn default_min_warm() -> u32 { 2 }
fn default_max_warm() -> u32 { 10 }
fn default_max_total() -> u32 { 50 }
fn default_idle_timeout() -> u64 { 300 }
fn default_memory() -> u64 { 268_435_456 }
fn default_cpu_quota() -> u64 { 50_000 }
fn default_disk() -> u64 { 536_870_912 }
fn default_max_pids() -> u32 { 100 }
fn default_timeout() -> u64 { 30_000 }
fn default_network_mode() -> String { "none".into() }
fn default_user() -> String { "sandbox".into() }
fn default_agent_socket() -> String { "/run/setu/agent.sock".into() }
fn default_max_concurrent() -> u32 { 5 }
fn default_health_interval() -> u64 { 10 }
fn default_shutdown_timeout() -> u64 { 5 }
