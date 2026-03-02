/// gRPC control plane — generated from `proto/sandbox_control.proto`
pub mod control {
    tonic::include_proto!("setu.sandbox.v1");
}

/// Data plane message types — used over Unix domain sockets between manager ↔ agent.
/// When flatc is available, these are generated from `proto/sandbox_data.fbs`.
/// Otherwise, we use serde_json equivalents defined below.
pub mod data {
    use serde::{Deserialize, Serialize};

    /// Message type bytes for length-prefixed framing protocol.
    pub const MSG_EXEC_REQUEST: u8 = 0x01;
    pub const MSG_EXEC_OUTPUT: u8 = 0x02;
    pub const MSG_EXEC_RESULT: u8 = 0x03;
    pub const MSG_HEALTH_CHECK: u8 = 0x04;
    pub const MSG_HEALTH_RESPONSE: u8 = 0x05;
    pub const MSG_KILL_REQUEST: u8 = 0x06;
    pub const MSG_KILL_RESPONSE: u8 = 0x07;

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ExecRequest {
        pub request_id: String,
        pub language: String,
        pub code: String,
        #[serde(default)]
        pub env_vars: Vec<EnvVar>,
        #[serde(default = "default_timeout")]
        pub timeout_ms: u64,
        #[serde(default)]
        pub working_dir: String,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct EnvVar {
        pub key: String,
        pub value: String,
    }

    #[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
    #[serde(rename_all = "lowercase")]
    pub enum OutputStream {
        Stdout,
        Stderr,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ExecOutput {
        pub request_id: String,
        pub stream: OutputStream,
        pub data: Vec<u8>,
        pub timestamp_ms: u64,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct ExecResult {
        pub request_id: String,
        pub exit_code: i32,
        pub duration_ms: u64,
        #[serde(default)]
        pub peak_memory_bytes: u64,
        #[serde(default)]
        pub cpu_time_ms: u64,
        #[serde(default)]
        pub timed_out: bool,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct HealthCheck {
        pub timestamp_ms: u64,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct HealthResponse {
        pub timestamp_ms: u64,
        pub uptime_ms: u64,
        pub active_executions: u32,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct KillRequest {
        pub request_id: String,
        #[serde(default = "default_signal")]
        pub signal: i32,
    }

    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct KillResponse {
        pub request_id: String,
        pub killed: bool,
    }

    fn default_timeout() -> u64 {
        30_000
    }

    fn default_signal() -> i32 {
        15 // SIGTERM
    }
}
