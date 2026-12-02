use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_core::{AgentError, AgentEvent, ExecutionContext, OutputStream};
use nix::errno::Errno;
use nix::sys::signal::{killpg, Signal};
use nix::unistd::Pid;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::task::JoinHandle;

pub const DEFAULT_MAX_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
pub const STDOUT_TAIL_MAX_BYTES: usize = 256 * 1024;
const PIPE_DRAIN_TIMEOUT: Duration = Duration::from_millis(200);
const READ_CHUNK_SIZE: usize = 8192;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CommandSpec {
    pub program: String,
    pub args: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub cwd: Option<PathBuf>,
    pub stdin: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CommandOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
    pub stdout_truncated: bool,
    pub stdout_tail: String,
}

#[async_trait::async_trait]
pub trait CommandRunner: Send + Sync {
    async fn run(
        &self,
        spec: CommandSpec,
        ctx: ExecutionContext,
        grace_period: Duration,
    ) -> Result<CommandOutput, AgentError>;
}

#[derive(Clone, Debug)]
pub struct LocalCommandRunner {
    max_output_bytes: usize,
}

impl Default for LocalCommandRunner {
    fn default() -> Self {
        Self {
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
        }
    }
}

impl LocalCommandRunner {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_output_bytes(max_output_bytes: usize) -> Self {
        Self { max_output_bytes }
    }
}

struct ProcessGroupGuard {
    pgid: Option<i32>,
    reaped: bool,
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        if !self.reaped {
            send_process_group_signal(self.pgid, Signal::SIGKILL);
        }
    }
}

fn send_process_group_signal(pgid: Option<i32>, signal: Signal) {
    let Some(raw_pgid) = pgid.filter(|&id| id > 0) else {
        return;
    };
    #[cfg(unix)]
    {
        if let Err(err) = killpg(Pid::from_raw(raw_pgid), signal) {
            if err != Errno::ESRCH {
                tracing::warn!(pgid = raw_pgid, ?signal, %err, "failed to signal process group");
            }
        }
    }
}

fn append_capped(target: &mut String, chunk: &str, max_bytes: usize) {
    if target.len() >= max_bytes {
        return;
    }
    let remaining = max_bytes - target.len();
    if chunk.len() <= remaining {
        target.push_str(chunk);
    } else {
        let mut end = remaining;
        while end > 0 && !chunk.is_char_boundary(end) {
            end -= 1;
        }
        target.push_str(&chunk[..end]);
    }
}

fn append_tail(target: &mut String, chunk: &str, max_bytes: usize) {
    if max_bytes == 0 {
        return;
    }
    if chunk.len() >= max_bytes {
        let mut start = chunk.len() - max_bytes;
        while start < chunk.len() && !chunk.is_char_boundary(start) {
            start += 1;
        }
        target.clear();
        target.push_str(&chunk[start..]);
    } else {
        target.push_str(chunk);
        if target.len() > max_bytes {
            let mut start = target.len() - max_bytes;
            while start < target.len() && !target.is_char_boundary(start) {
                start += 1;
            }
            target.drain(..start);
        }
    }
}

#[derive(Default)]
struct OutputCapture {
    text: String,
    tail: String,
    truncated: bool,
    track_tail: bool,
}

impl OutputCapture {
    fn new(track_tail: bool) -> Self {
        Self {
            text: String::new(),
            tail: String::new(),
            truncated: false,
            track_tail,
        }
    }

    fn push(&mut self, chunk: &str, max_bytes: usize) {
        if self.truncated || self.text.len() >= max_bytes {
            if !chunk.is_empty() {
                self.truncated = true;
            }
        } else if self.text.len() + chunk.len() <= max_bytes {
            self.text.push_str(chunk);
        } else {
            self.truncated = true;
            append_capped(&mut self.text, chunk, max_bytes);
        }
        if self.track_tail {
            append_tail(&mut self.tail, chunk, STDOUT_TAIL_MAX_BYTES);
        }
    }
}

fn decode_utf8_chunk(pending: &mut Vec<u8>, input: &[u8]) -> String {
    pending.extend_from_slice(input);
    let mut out = String::new();
    let mut offset = 0;

    while offset < pending.len() {
        match std::str::from_utf8(&pending[offset..]) {
            Ok(valid) => {
                out.push_str(valid);
                offset = pending.len();
                break;
            }
            Err(err) => {
                let valid_up_to = err.valid_up_to();
                if valid_up_to > 0 {
                    let valid = std::str::from_utf8(&pending[offset..offset + valid_up_to])
                        .expect("valid_up_to guarantees valid UTF-8 prefix");
                    out.push_str(valid);
                    offset += valid_up_to;
                }
                match err.error_len() {
                    None => break,
                    Some(invalid_len) => {
                        out.push('\u{FFFD}');
                        offset += invalid_len;
                    }
                }
            }
        }
    }

    if offset >= pending.len() {
        pending.clear();
    } else {
        let remaining = pending.len() - offset;
        pending.copy_within(offset.., 0);
        pending.truncate(remaining);
    }

    out
}

async fn emit_decoded_chunk(
    chunk: String,
    stream: OutputStream,
    ctx: &ExecutionContext,
    max_output_bytes: usize,
    acc: &Arc<Mutex<OutputCapture>>,
) {
    if chunk.is_empty() {
        return;
    }
    {
        let mut guard = acc.lock().unwrap_or_else(|e| e.into_inner());
        guard.push(&chunk, max_output_bytes);
    }
    ctx.emit(AgentEvent::OutputChunk {
        execution_id: ctx.execution_id.clone(),
        stream,
        chunk,
    })
    .await;
}

fn spawn_output_reader<R>(
    mut reader: R,
    stream: OutputStream,
    ctx: ExecutionContext,
    max_output_bytes: usize,
    acc: Arc<Mutex<OutputCapture>>,
) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut buf = [0u8; READ_CHUNK_SIZE];
        let mut pending = Vec::new();
        loop {
            match reader.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => {
                    let chunk = decode_utf8_chunk(&mut pending, &buf[..n]);
                    emit_decoded_chunk(chunk, stream, &ctx, max_output_bytes, &acc).await;
                }
                Err(err) => {
                    tracing::debug!(?stream, error = %err, "subprocess output read ended");
                    break;
                }
            }
        }
        if !pending.is_empty() {
            let trailing = String::from_utf8_lossy(&pending).into_owned();
            emit_decoded_chunk(trailing, stream, &ctx, max_output_bytes, &acc).await;
        }
    })
}

async fn drain_handle(mut handle: JoinHandle<()>, timeout: Duration) {
    if tokio::time::timeout(timeout, &mut handle).await.is_err() {
        tracing::debug!("bounded pipe drain expired; aborting pipe task");
        handle.abort();
        let _ = handle.await;
    }
}

async fn drain_opt_handle(handle: Option<JoinHandle<()>>, timeout: Duration) {
    if let Some(h) = handle {
        drain_handle(h, timeout).await;
    }
}

fn exit_status_to_code(status: std::process::ExitStatus) -> i32 {
    if let Some(code) = status.code() {
        return code;
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(sig) = status.signal() {
            return 128 + sig;
        }
    }
    -1
}

#[async_trait::async_trait]
impl CommandRunner for LocalCommandRunner {
    async fn run(
        &self,
        spec: CommandSpec,
        ctx: ExecutionContext,
        grace_period: Duration,
    ) -> Result<CommandOutput, AgentError> {
        if ctx.cancel_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }

        let mut cmd = Command::new(&spec.program);
        cmd.args(&spec.args);
        cmd.envs(&spec.env);
        if let Some(cwd) = &spec.cwd {
            cmd.current_dir(cwd);
        }
        if spec.stdin.is_some() {
            cmd.stdin(Stdio::piped());
        } else {
            cmd.stdin(Stdio::null());
        }
        cmd.stdout(Stdio::piped());
        cmd.stderr(Stdio::piped());

        #[cfg(unix)]
        {
            cmd.process_group(0);
        }

        let mut child = cmd.spawn().map_err(|err| {
            AgentError::Process(format!("failed to spawn '{}': {err}", spec.program))
        })?;

        // Capture PGID immediately so ProcessGroupGuard can kill the whole group even on task abort.
        let pgid = child.id().and_then(|id| i32::try_from(id).ok());
        let mut guard = ProcessGroupGuard {
            pgid,
            reaped: false,
        };

        let mut stdin_task = match (child.stdin.take(), spec.stdin) {
            (Some(mut pipe), Some(input)) => Some(tokio::spawn(async move {
                if let Err(err) = pipe.write_all(input.as_bytes()).await {
                    if err.kind() != ErrorKind::BrokenPipe {
                        tracing::warn!(error = %err, "subprocess stdin write failed");
                    }
                }
                let _ = pipe.shutdown().await;
                drop(pipe);
            })),
            _ => None,
        };

        let stdout_buf = Arc::new(Mutex::new(OutputCapture::new(true)));
        let stderr_buf = Arc::new(Mutex::new(OutputCapture::new(false)));

        let stdout_pipe = child
            .stdout
            .take()
            .ok_or_else(|| AgentError::Internal("missing piped stdout handle".into()))?;
        let stderr_pipe = child
            .stderr
            .take()
            .ok_or_else(|| AgentError::Internal("missing piped stderr handle".into()))?;

        let stdout_task = spawn_output_reader(
            stdout_pipe,
            OutputStream::Stdout,
            ctx.clone(),
            self.max_output_bytes,
            Arc::clone(&stdout_buf),
        );
        let stderr_task = spawn_output_reader(
            stderr_pipe,
            OutputStream::Stderr,
            ctx.clone(),
            self.max_output_bytes,
            Arc::clone(&stderr_buf),
        );

        enum WaitOutcome {
            Exited(std::io::Result<std::process::ExitStatus>),
            Cancelled,
        }

        let outcome = tokio::select! {
            biased;
            _ = ctx.cancel_token.cancelled() => WaitOutcome::Cancelled,
            res = child.wait() => WaitOutcome::Exited(res),
        };

        match outcome {
            WaitOutcome::Cancelled => {
                if let Some(task) = stdin_task.take() {
                    task.abort();
                    let _ = task.await;
                }
                send_process_group_signal(guard.pgid, Signal::SIGTERM);
                let timed_out = tokio::time::timeout(grace_period, child.wait())
                    .await
                    .is_err();
                if timed_out {
                    tracing::debug!(pgid = ?guard.pgid, "grace period elapsed; sending SIGKILL");
                }
                send_process_group_signal(guard.pgid, Signal::SIGKILL);
                if timed_out {
                    let _ = child.wait().await;
                }
                guard.reaped = true;
                tokio::join!(
                    drain_handle(stdout_task, PIPE_DRAIN_TIMEOUT),
                    drain_handle(stderr_task, PIPE_DRAIN_TIMEOUT),
                );
                Err(AgentError::Cancelled)
            }
            WaitOutcome::Exited(wait_res) => {
                let status = wait_res.map_err(|err| {
                    AgentError::Process(format!("failed waiting for '{}': {err}", spec.program))
                })?;
                guard.reaped = true;
                tokio::join!(
                    drain_opt_handle(stdin_task, PIPE_DRAIN_TIMEOUT),
                    drain_handle(stdout_task, PIPE_DRAIN_TIMEOUT),
                    drain_handle(stderr_task, PIPE_DRAIN_TIMEOUT),
                );
                let stdout_guard = stdout_buf.lock().unwrap_or_else(|e| e.into_inner());
                let stderr_guard = stderr_buf.lock().unwrap_or_else(|e| e.into_inner());
                Ok(CommandOutput {
                    stdout: stdout_guard.text.clone(),
                    stderr: stderr_guard.text.clone(),
                    exit_code: exit_status_to_code(status),
                    stdout_truncated: stdout_guard.truncated,
                    stdout_tail: stdout_guard.tail.clone(),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::decode_utf8_chunk;

    #[test]
    fn decode_utf8_chunk_buffers_split_multibyte_and_replaces_invalid() {
        let mut pending = Vec::new();

        // 4-byte emoji "🦀" = F0 9F A6 80 split 1 + 2 + 1
        assert_eq!(decode_utf8_chunk(&mut pending, b"hi\xF0"), "hi");
        assert_eq!(pending, b"\xF0");

        assert_eq!(decode_utf8_chunk(&mut pending, b"\x9F\xA6"), "");
        assert_eq!(pending, b"\xF0\x9F\xA6");

        assert_eq!(decode_utf8_chunk(&mut pending, b"\x80!"), "🦀!");
        assert!(pending.is_empty());

        // Invalid byte followed by trailing incomplete sequence
        assert_eq!(decode_utf8_chunk(&mut pending, b"a\xFFb\xC3"), "a\u{FFFD}b");
        assert_eq!(pending, b"\xC3");

        assert_eq!(decode_utf8_chunk(&mut pending, b"\xA9"), "é");
        assert!(pending.is_empty());
    }
}

#[cfg(test)]
mod output_capture_tests {
    use super::OutputCapture;

    #[test]
    fn chunks_after_a_truncation_are_never_spliced_into_the_head() {
        let mut capture = OutputCapture::new(false);
        capture.push("abcd", 5);
        capture.push("é", 5);
        capture.push("x", 5);
        assert!(capture.truncated);
        assert_eq!(capture.text, "abcd");
    }
}
