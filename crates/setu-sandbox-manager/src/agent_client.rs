//! Host-side client for the in-container setu-agent's Unix socket protocol.
//!
//! The manager connects to the agent's Unix domain socket (bind-mounted from
//! the host) and sends length-prefixed JSON messages per the data plane protocol.

use anyhow::{Context, Result};
use setu_sandbox_proto::data::*;
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tracing::debug;

/// Client for communicating with a setu-agent inside a container.
pub struct AgentClient {
    stream: UnixStream,
}

impl AgentClient {
    /// Connect to an agent's Unix socket on the host side.
    pub async fn connect(socket_path: &str) -> Result<Self> {
        let stream = UnixStream::connect(socket_path)
            .await
            .with_context(|| format!("Failed to connect to agent at {socket_path}"))?;
        debug!(path = %socket_path, "Connected to agent socket");
        Ok(Self { stream })
    }

    /// Wait for the agent socket to become available (polling).
    pub async fn wait_for_socket(socket_path: &str, timeout: Duration) -> Result<Self> {
        let deadline = tokio::time::Instant::now() + timeout;
        let mut interval = tokio::time::interval(Duration::from_millis(200));

        loop {
            interval.tick().await;
            if tokio::time::Instant::now() > deadline {
                anyhow::bail!(
                    "Agent socket not ready after {}s: {socket_path}",
                    timeout.as_secs()
                );
            }
            if !Path::new(socket_path).exists() {
                continue;
            }
            match UnixStream::connect(socket_path).await {
                Ok(stream) => {
                    debug!(path = %socket_path, "Agent socket ready");
                    return Ok(Self { stream });
                }
                Err(_) => continue,
            }
        }
    }

    /// Execute code via the agent and collect all output + final result.
    pub async fn execute(
        &mut self,
        req: &ExecRequest,
    ) -> Result<(Vec<ExecOutput>, ExecResult)> {
        // Send ExecRequest
        let payload = serde_json::to_vec(req)?;
        write_message(&mut self.stream, MSG_EXEC_REQUEST, &payload).await?;

        // Read responses until we get ExecResult
        let mut outputs = Vec::new();
        loop {
            let (msg_type, data) = read_message(&mut self.stream).await?;
            match msg_type {
                MSG_EXEC_OUTPUT => {
                    let output: ExecOutput = serde_json::from_slice(&data)?;
                    outputs.push(output);
                }
                MSG_EXEC_RESULT => {
                    let result: ExecResult = serde_json::from_slice(&data)?;
                    return Ok((outputs, result));
                }
                other => {
                    debug!(msg_type = other, "Unexpected message type during execute");
                }
            }
        }
    }

    /// Send a health check and return the response.
    pub async fn health_check(&mut self) -> Result<HealthResponse> {
        let check = HealthCheck {
            timestamp_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
        };
        let payload = serde_json::to_vec(&check)?;
        write_message(&mut self.stream, MSG_HEALTH_CHECK, &payload).await?;

        let (msg_type, data) = read_message(&mut self.stream).await?;
        if msg_type != MSG_HEALTH_RESPONSE {
            anyhow::bail!("Expected HealthResponse (0x05), got 0x{msg_type:02x}");
        }
        let resp: HealthResponse = serde_json::from_slice(&data)?;
        Ok(resp)
    }
}

/// Read a framed message: [4 bytes u32 LE length][1 byte type][N bytes JSON payload]
async fn read_message<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<(u8, Vec<u8>)> {
    let mut len_buf = [0u8; 4];
    reader
        .read_exact(&mut len_buf)
        .await
        .context("Failed to read message length")?;
    let payload_len = u32::from_le_bytes(len_buf) as usize;

    if payload_len == 0 {
        anyhow::bail!("Empty message from agent");
    }
    if payload_len > 64 * 1024 * 1024 {
        anyhow::bail!("Message too large: {payload_len} bytes");
    }

    let mut buf = vec![0u8; payload_len];
    reader
        .read_exact(&mut buf)
        .await
        .context("Failed to read message payload")?;

    let msg_type = buf[0];
    let payload = buf[1..].to_vec();
    Ok((msg_type, payload))
}

/// Write a framed message.
async fn write_message<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    msg_type: u8,
    payload: &[u8],
) -> Result<()> {
    let total_len = (1 + payload.len()) as u32;
    writer.write_all(&total_len.to_le_bytes()).await?;
    writer.write_all(&[msg_type]).await?;
    writer.write_all(payload).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[tokio::test]
    async fn test_write_read_roundtrip() {
        let mut buf = Vec::new();
        let payload = b"hello";
        write_message(&mut buf, 0x01, payload).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let (msg_type, data) = read_message(&mut cursor).await.unwrap();
        assert_eq!(msg_type, 0x01);
        assert_eq!(data, b"hello");
    }
}
