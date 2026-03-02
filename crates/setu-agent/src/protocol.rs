//! Length-prefixed framing protocol for manager ↔ agent communication.
//!
//! Wire format: `[4 bytes u32 LE: payload length][1 byte: msg type][N bytes: JSON payload]`
//!
//! Message types:
//! - 0x01: ExecRequest
//! - 0x02: ExecOutput
//! - 0x03: ExecResult
//! - 0x04: HealthCheck
//! - 0x05: HealthResponse
//! - 0x06: KillRequest
//! - 0x07: KillResponse

use anyhow::{Context, Result};
use setu_sandbox_proto::data::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Read a framed message from an async reader.
/// Returns (message_type, raw_payload_bytes).
pub async fn read_message<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<(u8, Vec<u8>)> {
    // Read 4-byte length prefix
    let mut len_buf = [0u8; 4];
    reader
        .read_exact(&mut len_buf)
        .await
        .context("Failed to read message length")?;
    let payload_len = u32::from_le_bytes(len_buf) as usize;

    if payload_len == 0 {
        anyhow::bail!("Empty message");
    }
    if payload_len > 64 * 1024 * 1024 {
        anyhow::bail!("Message too large: {payload_len} bytes");
    }

    // Read 1-byte message type + payload
    let mut buf = vec![0u8; payload_len];
    reader
        .read_exact(&mut buf)
        .await
        .context("Failed to read message payload")?;

    let msg_type = buf[0];
    let payload = buf[1..].to_vec();

    Ok((msg_type, payload))
}

/// Write a framed message to an async writer.
pub async fn write_message<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    msg_type: u8,
    payload: &[u8],
) -> Result<()> {
    let total_len = (1 + payload.len()) as u32;
    writer
        .write_all(&total_len.to_le_bytes())
        .await
        .context("Failed to write length")?;
    writer
        .write_all(&[msg_type])
        .await
        .context("Failed to write msg type")?;
    writer
        .write_all(payload)
        .await
        .context("Failed to write payload")?;
    writer.flush().await.context("Failed to flush")?;
    Ok(())
}

/// Serialize and send a typed message.
#[allow(dead_code)]
pub async fn send_exec_request<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    req: &ExecRequest,
) -> Result<()> {
    let payload = serde_json::to_vec(req)?;
    write_message(writer, MSG_EXEC_REQUEST, &payload).await
}

pub async fn send_exec_output<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    output: &ExecOutput,
) -> Result<()> {
    let payload = serde_json::to_vec(output)?;
    write_message(writer, MSG_EXEC_OUTPUT, &payload).await
}

pub async fn send_exec_result<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    result: &ExecResult,
) -> Result<()> {
    let payload = serde_json::to_vec(result)?;
    write_message(writer, MSG_EXEC_RESULT, &payload).await
}

pub async fn send_health_response<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    resp: &HealthResponse,
) -> Result<()> {
    let payload = serde_json::to_vec(resp)?;
    write_message(writer, MSG_HEALTH_RESPONSE, &payload).await
}

pub async fn send_kill_response<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    resp: &KillResponse,
) -> Result<()> {
    let payload = serde_json::to_vec(resp)?;
    write_message(writer, MSG_KILL_RESPONSE, &payload).await
}

/// Parse a received message based on its type byte.
#[allow(dead_code)]
pub enum Message {
    ExecRequest(ExecRequest),
    ExecOutput(ExecOutput),
    ExecResult(ExecResult),
    HealthCheck(HealthCheck),
    HealthResponse(HealthResponse),
    KillRequest(KillRequest),
    KillResponse(KillResponse),
}

impl Message {
    pub fn parse(msg_type: u8, payload: &[u8]) -> Result<Self> {
        match msg_type {
            MSG_EXEC_REQUEST => Ok(Self::ExecRequest(serde_json::from_slice(payload)?)),
            MSG_EXEC_OUTPUT => Ok(Self::ExecOutput(serde_json::from_slice(payload)?)),
            MSG_EXEC_RESULT => Ok(Self::ExecResult(serde_json::from_slice(payload)?)),
            MSG_HEALTH_CHECK => Ok(Self::HealthCheck(serde_json::from_slice(payload)?)),
            MSG_HEALTH_RESPONSE => Ok(Self::HealthResponse(serde_json::from_slice(payload)?)),
            MSG_KILL_REQUEST => Ok(Self::KillRequest(serde_json::from_slice(payload)?)),
            MSG_KILL_RESPONSE => Ok(Self::KillResponse(serde_json::from_slice(payload)?)),
            _ => anyhow::bail!("Unknown message type: 0x{msg_type:02x}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[tokio::test]
    async fn test_roundtrip_exec_request() {
        let req = ExecRequest {
            request_id: "test-123".into(),
            language: "python".into(),
            code: "print('hello')".into(),
            env_vars: vec![EnvVar {
                key: "FOO".into(),
                value: "bar".into(),
            }],
            timeout_ms: 5000,
            working_dir: "/workspace".into(),
        };

        // Write
        let mut buf = Vec::new();
        send_exec_request(&mut buf, &req).await.unwrap();

        // Read back
        let mut cursor = Cursor::new(buf);
        let (msg_type, payload) = read_message(&mut cursor).await.unwrap();

        assert_eq!(msg_type, MSG_EXEC_REQUEST);

        let parsed: ExecRequest = serde_json::from_slice(&payload).unwrap();
        assert_eq!(parsed.request_id, "test-123");
        assert_eq!(parsed.language, "python");
        assert_eq!(parsed.code, "print('hello')");
        assert_eq!(parsed.timeout_ms, 5000);
        assert_eq!(parsed.env_vars.len(), 1);
        assert_eq!(parsed.env_vars[0].key, "FOO");
    }

    #[tokio::test]
    async fn test_roundtrip_exec_result() {
        let result = ExecResult {
            request_id: "test-456".into(),
            exit_code: 0,
            duration_ms: 150,
            peak_memory_bytes: 1024 * 1024,
            cpu_time_ms: 42,
            timed_out: false,
        };

        let mut buf = Vec::new();
        send_exec_result(&mut buf, &result).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let (msg_type, payload) = read_message(&mut cursor).await.unwrap();

        assert_eq!(msg_type, MSG_EXEC_RESULT);

        let parsed: ExecResult = serde_json::from_slice(&payload).unwrap();
        assert_eq!(parsed.request_id, "test-456");
        assert_eq!(parsed.exit_code, 0);
        assert_eq!(parsed.duration_ms, 150);
        assert!(!parsed.timed_out);
    }

    #[tokio::test]
    async fn test_roundtrip_health() {
        let check = HealthCheck {
            timestamp_ms: 1234567890,
        };

        let payload = serde_json::to_vec(&check).unwrap();
        let mut buf = Vec::new();
        write_message(&mut buf, MSG_HEALTH_CHECK, &payload)
            .await
            .unwrap();

        let mut cursor = Cursor::new(buf);
        let (msg_type, data) = read_message(&mut cursor).await.unwrap();
        assert_eq!(msg_type, MSG_HEALTH_CHECK);

        let parsed: HealthCheck = serde_json::from_slice(&data).unwrap();
        assert_eq!(parsed.timestamp_ms, 1234567890);
    }

    #[tokio::test]
    async fn test_message_parse() {
        let req = ExecRequest {
            request_id: "parse-test".into(),
            language: "bash".into(),
            code: "echo hi".into(),
            env_vars: vec![],
            timeout_ms: 10_000,
            working_dir: String::new(),
        };

        let payload = serde_json::to_vec(&req).unwrap();
        let msg = Message::parse(MSG_EXEC_REQUEST, &payload).unwrap();

        match msg {
            Message::ExecRequest(r) => {
                assert_eq!(r.request_id, "parse-test");
                assert_eq!(r.language, "bash");
            }
            _ => panic!("Expected ExecRequest"),
        }
    }

    #[tokio::test]
    async fn test_unknown_message_type() {
        let result = Message::parse(0xFF, b"{}");
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_multiple_messages() {
        let mut buf = Vec::new();

        let req = ExecRequest {
            request_id: "multi-1".into(),
            language: "python".into(),
            code: "1+1".into(),
            env_vars: vec![],
            timeout_ms: 5000,
            working_dir: String::new(),
        };
        send_exec_request(&mut buf, &req).await.unwrap();

        let result = ExecResult {
            request_id: "multi-1".into(),
            exit_code: 0,
            duration_ms: 10,
            peak_memory_bytes: 0,
            cpu_time_ms: 0,
            timed_out: false,
        };
        send_exec_result(&mut buf, &result).await.unwrap();

        // Read both back
        let mut cursor = Cursor::new(buf);
        let (t1, _) = read_message(&mut cursor).await.unwrap();
        assert_eq!(t1, MSG_EXEC_REQUEST);

        let (t2, _) = read_message(&mut cursor).await.unwrap();
        assert_eq!(t2, MSG_EXEC_RESULT);
    }
}
