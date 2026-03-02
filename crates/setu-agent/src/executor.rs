//! Code executor — spawns language-specific processes, enforces timeouts,
//! streams output, and reports results.

use anyhow::{Context, Result};
use setu_sandbox_proto::data::{ExecOutput, ExecResult, OutputStream};
use std::collections::HashMap;
use std::process::Stdio;
use std::time::Instant;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc;
use tracing::{debug, warn};

use crate::resource_monitor;

/// Execute code in a given language, streaming output and returning a result.
pub async fn execute(
    request_id: &str,
    language: &str,
    code: &str,
    env_vars: &HashMap<String, String>,
    timeout_ms: u64,
    output_tx: mpsc::Sender<ExecOutput>,
) -> ExecResult {
    let start = Instant::now();

    let result = execute_inner(request_id, language, code, env_vars, timeout_ms, &output_tx).await;

    let duration_ms = start.elapsed().as_millis() as u64;

    match result {
        Ok((exit_code, peak_mem)) => ExecResult {
            request_id: request_id.to_string(),
            exit_code,
            duration_ms,
            peak_memory_bytes: peak_mem,
            cpu_time_ms: 0, // TODO: measure per-process CPU time
            timed_out: false,
        },
        Err(e) => {
            let timed_out = e.to_string().contains("timed out");
            // Send error to stderr stream
            let _ = output_tx
                .send(ExecOutput {
                    request_id: request_id.to_string(),
                    stream: OutputStream::Stderr,
                    data: format!("Execution error: {e}\n").into_bytes(),
                    timestamp_ms: timestamp_ms(),
                })
                .await;

            ExecResult {
                request_id: request_id.to_string(),
                exit_code: if timed_out { 124 } else { 1 }, // 124 = timeout convention
                duration_ms,
                peak_memory_bytes: 0,
                cpu_time_ms: 0,
                timed_out,
            }
        }
    }
}

async fn execute_inner(
    request_id: &str,
    language: &str,
    code: &str,
    env_vars: &HashMap<String, String>,
    timeout_ms: u64,
    output_tx: &mpsc::Sender<ExecOutput>,
) -> Result<(i32, u64)> {
    let (program, args, temp_files) = prepare_command(language, code)?;

    debug!(request_id, language, program = %program, "Spawning process");

    let mut cmd = Command::new(&program);
    cmd.args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .envs(env_vars)
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env("PYTHONUNBUFFERED", "1");

    // Create new process group for clean kill
    #[cfg(unix)]
    {
        #[allow(unused_imports)]
        use std::os::unix::process::CommandExt as _;
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
    }

    let mut child = cmd.spawn().context("Failed to spawn process")?;
    let pid = child.id().unwrap_or(0);

    let stdout = child.stdout.take().context("No stdout")?;
    let stderr = child.stderr.take().context("No stderr")?;

    let req_id = request_id.to_string();
    let tx_out = output_tx.clone();
    let stdout_handle = tokio::spawn(async move {
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        while let Ok(n) = reader.read_line(&mut line).await {
            if n == 0 {
                break;
            }
            let _ = tx_out
                .send(ExecOutput {
                    request_id: req_id.clone(),
                    stream: OutputStream::Stdout,
                    data: line.as_bytes().to_vec(),
                    timestamp_ms: timestamp_ms(),
                })
                .await;
            line.clear();
        }
    });

    let req_id = request_id.to_string();
    let tx_err = output_tx.clone();
    let stderr_handle = tokio::spawn(async move {
        let mut reader = BufReader::new(stderr);
        let mut line = String::new();
        while let Ok(n) = reader.read_line(&mut line).await {
            if n == 0 {
                break;
            }
            let _ = tx_err
                .send(ExecOutput {
                    request_id: req_id.clone(),
                    stream: OutputStream::Stderr,
                    data: line.as_bytes().to_vec(),
                    timestamp_ms: timestamp_ms(),
                })
                .await;
            line.clear();
        }
    });

    // Resource monitoring (background sample)
    let peak_mem = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
    let peak_mem_clone = peak_mem.clone();
    let monitor_handle = tokio::spawn(async move {
        resource_monitor::sample_peak_memory(pid, peak_mem_clone).await;
    });

    // Wait with timeout
    let timeout = tokio::time::Duration::from_millis(timeout_ms);
    let exit_status = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(status)) => status,
        Ok(Err(e)) => {
            anyhow::bail!("Process wait failed: {e}");
        }
        Err(_) => {
            // Timeout — kill process group
            warn!(request_id, pid, "Execution timed out after {timeout_ms}ms");
            kill_process_group(pid);
            let _ = child.kill().await;
            anyhow::bail!("Execution timed out after {timeout_ms}ms");
        }
    };

    // Wait for output streams to finish
    let _ = stdout_handle.await;
    let _ = stderr_handle.await;
    monitor_handle.abort();

    // Clean up temp files
    for f in &temp_files {
        let _ = std::fs::remove_file(f);
    }

    let exit_code = exit_status.code().unwrap_or(1);
    let peak = peak_mem.load(std::sync::atomic::Ordering::Relaxed);

    Ok((exit_code, peak))
}

/// Prepare command + args for each supported language.
/// Returns (program, args, temp_files_to_cleanup).
fn prepare_command(language: &str, code: &str) -> Result<(String, Vec<String>, Vec<String>)> {
    match language {
        "python" | "python3" => Ok(("python3".into(), vec!["-c".into(), code.into()], vec![])),

        "javascript" | "node" | "js" => Ok(("node".into(), vec!["-e".into(), code.into()], vec![])),

        "bash" | "sh" => Ok(("bash".into(), vec!["-c".into(), code.into()], vec![])),

        "rust" => {
            let dir = std::env::temp_dir();
            let src = dir.join(format!("setu_exec_{}.rs", uuid::Uuid::new_v4()));
            let bin = dir.join(format!("setu_exec_{}", uuid::Uuid::new_v4()));
            std::fs::write(&src, code)?;

            // Compile first, then run
            let compile_status = std::process::Command::new("rustc")
                .args([
                    src.to_str().unwrap(),
                    "-o",
                    bin.to_str().unwrap(),
                    "--edition",
                    "2021",
                ])
                .status()
                .context("rustc not available")?;

            if !compile_status.success() {
                let _ = std::fs::remove_file(&src);
                anyhow::bail!("Rust compilation failed");
            }

            let cleanup = vec![
                src.to_string_lossy().into(),
                bin.to_string_lossy().into(),
            ];
            Ok((bin.to_string_lossy().into(), vec![], cleanup))
        }

        "go" | "golang" => {
            let dir = std::env::temp_dir();
            let src = dir.join(format!("setu_exec_{}.go", uuid::Uuid::new_v4()));
            std::fs::write(&src, code)?;
            let cleanup = vec![src.to_string_lossy().into()];
            Ok(("go".into(), vec!["run".into(), src.to_string_lossy().into()], cleanup))
        }

        "java" => {
            let dir = std::env::temp_dir().join(format!("setu_java_{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&dir)?;
            let src = dir.join("Main.java");
            std::fs::write(&src, code)?;

            // Compile
            let compile_status = std::process::Command::new("javac")
                .arg(src.to_str().unwrap())
                .status()
                .context("javac not available")?;

            if !compile_status.success() {
                let _ = std::fs::remove_dir_all(&dir);
                anyhow::bail!("Java compilation failed");
            }

            let cleanup = vec![dir.to_string_lossy().into()];
            Ok((
                "java".into(),
                vec!["-cp".into(), dir.to_string_lossy().into(), "Main".into()],
                cleanup,
            ))
        }

        "cpp" | "c++" | "c" => {
            let dir = std::env::temp_dir();
            let ext = if language == "c" { "c" } else { "cpp" };
            let compiler = if language == "c" { "gcc" } else { "g++" };
            let src = dir.join(format!("setu_exec_{}.{ext}", uuid::Uuid::new_v4()));
            let bin = dir.join(format!("setu_exec_{}", uuid::Uuid::new_v4()));
            std::fs::write(&src, code)?;

            let compile_status = std::process::Command::new(compiler)
                .args([
                    src.to_str().unwrap(),
                    "-o",
                    bin.to_str().unwrap(),
                    "-lm", // link math library
                ])
                .status()
                .with_context(|| format!("{compiler} not available"))?;

            if !compile_status.success() {
                let _ = std::fs::remove_file(&src);
                anyhow::bail!("{compiler} compilation failed");
            }

            let cleanup = vec![
                src.to_string_lossy().into(),
                bin.to_string_lossy().into(),
            ];
            Ok((bin.to_string_lossy().into(), vec![], cleanup))
        }

        _ => anyhow::bail!("Unsupported language: {language}"),
    }
}

/// Kill an entire process group.
fn kill_process_group(pid: u32) {
    #[cfg(unix)]
    {
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
}

fn timestamp_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_execute_python() {
        let (tx, mut rx) = mpsc::channel(100);
        let env = HashMap::new();

        let result = execute("test-py", "python3", "print('hello world')", &env, 10_000, tx).await;

        assert_eq!(result.exit_code, 0);
        assert!(!result.timed_out);
        assert!(result.duration_ms < 10_000);

        // Check output
        let mut stdout = String::new();
        while let Ok(output) = rx.try_recv() {
            if output.stream == OutputStream::Stdout {
                stdout.push_str(&String::from_utf8_lossy(&output.data));
            }
        }
        assert!(stdout.contains("hello world"));
    }

    #[tokio::test]
    async fn test_execute_python_error() {
        let (tx, mut rx) = mpsc::channel(100);
        let env = HashMap::new();

        let result =
            execute("test-py-err", "python3", "raise ValueError('boom')", &env, 10_000, tx).await;

        assert_ne!(result.exit_code, 0);

        let mut stderr = String::new();
        while let Ok(output) = rx.try_recv() {
            if output.stream == OutputStream::Stderr {
                stderr.push_str(&String::from_utf8_lossy(&output.data));
            }
        }
        assert!(stderr.contains("ValueError") || stderr.contains("boom"));
    }

    #[tokio::test]
    async fn test_execute_bash() {
        let (tx, mut rx) = mpsc::channel(100);
        let env = HashMap::new();

        let result = execute("test-bash", "bash", "echo 42", &env, 10_000, tx).await;
        assert_eq!(result.exit_code, 0);

        let mut stdout = String::new();
        while let Ok(output) = rx.try_recv() {
            if output.stream == OutputStream::Stdout {
                stdout.push_str(&String::from_utf8_lossy(&output.data));
            }
        }
        assert!(stdout.contains("42"));
    }

    #[tokio::test]
    async fn test_execute_with_env() {
        let (tx, mut rx) = mpsc::channel(100);
        let env = HashMap::from([("MY_VAR".into(), "test_value".into())]);

        let result = execute(
            "test-env",
            "python3",
            "import os; print(os.environ['MY_VAR'])",
            &env,
            10_000,
            tx,
        )
        .await;

        assert_eq!(result.exit_code, 0);

        let mut stdout = String::new();
        while let Ok(output) = rx.try_recv() {
            if output.stream == OutputStream::Stdout {
                stdout.push_str(&String::from_utf8_lossy(&output.data));
            }
        }
        assert!(stdout.contains("test_value"));
    }

    #[tokio::test]
    async fn test_execute_timeout() {
        let (tx, _rx) = mpsc::channel(100);
        let env = HashMap::new();

        let result = execute(
            "test-timeout",
            "python3",
            "import time; time.sleep(60)",
            &env,
            500, // 500ms timeout
            tx,
        )
        .await;

        assert!(result.timed_out);
        assert_eq!(result.exit_code, 124);
        assert!(result.duration_ms >= 400); // should be ~500ms
        assert!(result.duration_ms < 5000); // shouldn't take way longer
    }

    #[tokio::test]
    async fn test_unsupported_language() {
        let (tx, _rx) = mpsc::channel(100);
        let env = HashMap::new();

        let result = execute("test-unsupported", "brainfuck", "+++++++.", &env, 5000, tx).await;
        assert_ne!(result.exit_code, 0);
    }

    #[tokio::test]
    async fn test_execute_node() {
        let (tx, mut rx) = mpsc::channel(100);
        let env = HashMap::new();

        let result = execute(
            "test-node",
            "javascript",
            "console.log(2 + 2)",
            &env,
            10_000,
            tx,
        )
        .await;

        // Node may not be installed, so just check it doesn't hang
        if result.exit_code == 0 {
            let mut stdout = String::new();
            while let Ok(output) = rx.try_recv() {
                if output.stream == OutputStream::Stdout {
                    stdout.push_str(&String::from_utf8_lossy(&output.data));
                }
            }
            assert!(stdout.contains("4"));
        }
    }
}
