mod executor;
mod protocol;
mod resource_monitor;

use anyhow::{Context, Result};
use protocol::Message;
use setu_sandbox_proto::data::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use tokio::net::UnixListener;
use tokio::sync::mpsc;
use tracing::{error, info, warn};

const VERSION: &str = env!("CARGO_PKG_VERSION");

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let mut socket_path = "/run/setu/agent.sock".to_string();
    let mut max_concurrent: u32 = 5;

    // Parse CLI args
    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--socket" => {
                i += 1;
                socket_path = args.get(i).cloned().unwrap_or(socket_path);
            }
            "--max-concurrent" => {
                i += 1;
                max_concurrent = args
                    .get(i)
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(max_concurrent);
            }
            "--version" | "-v" => {
                println!("setu-agent v{VERSION}");
                return Ok(());
            }
            _ => {
                warn!("Unknown argument: {}", args[i]);
            }
        }
        i += 1;
    }

    info!("setu-agent v{VERSION}");
    info!(socket = %socket_path, max_concurrent, "Starting agent");

    // Clean up stale socket
    let _ = std::fs::remove_file(&socket_path);

    // Ensure parent directory exists
    if let Some(parent) = std::path::Path::new(&socket_path).parent() {
        std::fs::create_dir_all(parent).ok();
    }

    let listener = UnixListener::bind(&socket_path)
        .with_context(|| format!("Failed to bind Unix socket: {socket_path}"))?;

    info!("Listening on {socket_path}");

    let active_count = Arc::new(AtomicU32::new(0));
    let start_time = std::time::Instant::now();

    // Graceful shutdown
    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            accept_result = listener.accept() => {
                match accept_result {
                    Ok((stream, _addr)) => {
                        let active = active_count.clone();
                        let max = max_concurrent;
                        let start = start_time;

                        tokio::spawn(async move {
                            if let Err(e) = handle_connection(stream, active, max, start).await {
                                error!("Connection handler error: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        error!("Accept error: {e}");
                    }
                }
            }
            _ = &mut shutdown => {
                info!("Received shutdown signal, cleaning up...");
                break;
            }
        }
    }

    // Cleanup
    let _ = std::fs::remove_file(&socket_path);
    info!("Agent stopped");
    Ok(())
}

async fn handle_connection(
    stream: tokio::net::UnixStream,
    active_count: Arc<AtomicU32>,
    max_concurrent: u32,
    start_time: std::time::Instant,
) -> Result<()> {
    let (mut reader, mut writer) = stream.into_split();

    loop {
        let (msg_type, payload) = match protocol::read_message(&mut reader).await {
            Ok(m) => m,
            Err(e) => {
                // Connection closed or read error
                let msg = e.to_string();
                if msg.contains("eof") || msg.contains("broken pipe") || msg.contains("length") {
                    return Ok(());
                }
                return Err(e);
            }
        };

        let message = Message::parse(msg_type, &payload)?;

        match message {
            Message::ExecRequest(req) => {
                let current = active_count.load(Ordering::Relaxed);
                if current >= max_concurrent {
                    let result = ExecResult {
                        request_id: req.request_id,
                        exit_code: 1,
                        duration_ms: 0,
                        peak_memory_bytes: 0,
                        cpu_time_ms: 0,
                        timed_out: false,
                    };
                    protocol::send_exec_result(&mut writer, &result).await?;
                    continue;
                }

                active_count.fetch_add(1, Ordering::Relaxed);

                let (output_tx, mut output_rx) = mpsc::channel(256);

                let env: HashMap<String, String> = req
                    .env_vars
                    .iter()
                    .map(|e| (e.key.clone(), e.value.clone()))
                    .collect();

                // Spawn executor
                let req_id = req.request_id.clone();
                let exec_handle = tokio::spawn(async move {
                    executor::execute(
                        &req_id,
                        &req.language,
                        &req.code,
                        &env,
                        req.timeout_ms,
                        output_tx,
                    )
                    .await
                });

                // Stream output to client
                while let Some(output) = output_rx.recv().await {
                    protocol::send_exec_output(&mut writer, &output).await?;
                }

                // Send final result
                let result = exec_handle.await.context("Executor task panicked")?;
                protocol::send_exec_result(&mut writer, &result).await?;

                active_count.fetch_sub(1, Ordering::Relaxed);
            }

            Message::HealthCheck(_) => {
                let resp = HealthResponse {
                    timestamp_ms: timestamp_ms(),
                    uptime_ms: start_time.elapsed().as_millis() as u64,
                    active_executions: active_count.load(Ordering::Relaxed),
                };
                protocol::send_health_response(&mut writer, &resp).await?;
            }

            Message::KillRequest(req) => {
                // TODO: track running executions by request_id for targeted kill
                let resp = KillResponse {
                    request_id: req.request_id,
                    killed: false,
                };
                protocol::send_kill_response(&mut writer, &resp).await?;
            }

            _ => {
                warn!("Unexpected message type: 0x{msg_type:02x}");
            }
        }
    }
}

fn timestamp_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
