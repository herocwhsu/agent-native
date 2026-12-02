use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use agent_adapter_subprocess::{
    CommandOutput, CommandRunner, CommandSpec, LocalCommandRunner, SubprocessAdapter,
    SubprocessConfig, DEFAULT_GRACE_PERIOD, DEFAULT_MAX_OUTPUT_BYTES,
};
use agent_core::{
    AgentAdapter, AgentError, AgentEvent, AgentId, AgentRequest, ExecutionContext, ExecutionId,
    FinishReason, OutputStream,
};
use nix::errno::Errno;
use nix::sys::signal::{kill, Signal};
use nix::unistd::Pid;
use tokio::sync::{mpsc, Notify};
use tokio_util::sync::CancellationToken;

fn sh_config(script: &str) -> SubprocessConfig {
    let mut config = SubprocessConfig::new("test-sh", "sh");
    config.base_args = vec!["-c".to_owned(), script.to_owned()];
    config
}

fn sh_spec(script: &str) -> CommandSpec {
    CommandSpec {
        program: "sh".to_owned(),
        args: vec!["-c".to_owned(), script.to_owned()],
        env: BTreeMap::new(),
        cwd: None,
        stdin: None,
    }
}

async fn wait_for_pid_from_stdout(rx: &mut mpsc::Receiver<AgentEvent>) -> i32 {
    let mut buf = String::new();
    let deadline = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(deadline);

    loop {
        tokio::select! {
            _ = &mut deadline => panic!("timed out waiting for PID on stdout; buffered: {buf:?}"),
            maybe_event = rx.recv() => {
                let event = maybe_event.expect("event channel closed before PID was emitted");
                if let AgentEvent::OutputChunk { stream: OutputStream::Stdout, chunk, .. } = event {
                    buf.push_str(&chunk);
                    if let Some(line) = buf.lines().next() {
                        if buf.contains('\n') {
                            return line.trim().parse::<i32>().expect("stdout line should be a PID");
                        }
                    }
                }
            }
        }
    }
}

async fn assert_process_dead(pid: i32) {
    let deadline = Instant::now() + Duration::from_millis(500);
    loop {
        match kill(Pid::from_raw(pid), None) {
            Err(Errno::ESRCH) => return,
            Ok(()) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => panic!("expected process {pid} to be dead (ESRCH), got {other:?}"),
        }
    }
}

#[test]
fn subprocess_config_defaults_and_capabilities() {
    assert_eq!(DEFAULT_GRACE_PERIOD, Duration::from_secs(1));
    assert_eq!(DEFAULT_MAX_OUTPUT_BYTES, 4 * 1024 * 1024);

    let config = SubprocessConfig {
        agent_id: AgentId::new("cli-agent"),
        name: "CLI Agent".to_owned(),
        program: "cat".to_owned(),
        tags: vec!["local".to_owned(), "cli".to_owned()],
        ..Default::default()
    };

    assert_eq!(config.grace_period, Duration::from_secs(1));
    assert_eq!(config.max_output_bytes, 4 * 1024 * 1024);
    assert!(!config.pass_prompt_via_stdin);

    let adapter = SubprocessAdapter::new(config);
    let caps = adapter.capabilities();
    assert_eq!(caps.agent_id, AgentId::new("cli-agent"));
    assert_eq!(caps.name, "CLI Agent");
    assert!(caps.supports_streaming);
    assert!(caps.supports_cancellation);
    assert!(caps.confirms_remote_cancel);
    assert!(!caps.supports_tools);
    assert_eq!(caps.tags, vec!["local".to_owned(), "cli".to_owned()]);
    assert_eq!(caps.max_concurrency, None);
}

#[tokio::test]
async fn streams_stdout_stderr_partial_lines_and_lossy_utf8() {
    let mut config =
        sh_config(r#"printf "part1"; sleep 0.05; printf "part2"; printf "\377\376" >&2"#);
    config.pass_prompt_via_stdin = true;
    let adapter = SubprocessAdapter::new(config);

    let (tx, mut rx) = mpsc::channel(64);
    let request = AgentRequest::new("ignored");
    let ctx = ExecutionContext::new(request.execution_id.clone()).with_event_tx(tx);

    let response = adapter
        .execute(request, ctx.clone())
        .await
        .expect("command should succeed");

    assert_eq!(response.execution_id, ctx.execution_id);
    assert_eq!(response.finish_reason, FinishReason::Completed);
    assert_eq!(response.output, "part1part2");

    let mut stdout_chunks = Vec::new();
    let mut stderr_combined = String::new();
    while let Ok(event) = rx.try_recv() {
        if let AgentEvent::OutputChunk { stream, chunk, .. } = event {
            match stream {
                OutputStream::Stdout => stdout_chunks.push(chunk),
                OutputStream::Stderr => stderr_combined.push_str(&chunk),
                OutputStream::Assistant => panic!("unexpected Assistant stream from subprocess"),
            }
        }
    }

    assert_eq!(stdout_chunks.concat(), "part1part2");
    assert!(
        stdout_chunks.len() >= 2,
        "expected partial lines without newline to stream separately, got {stdout_chunks:?}"
    );
    assert!(
        stderr_combined.contains('\u{FFFD}'),
        "expected lossy UTF-8 replacement char in stderr, got {stderr_combined:?}"
    );
}

#[tokio::test]
async fn non_zero_exit_and_signal_exit_mapping() {
    let mut config = sh_config(r#"echo "bad failure" >&2; exit 42"#);
    config.pass_prompt_via_stdin = true;
    let adapter = SubprocessAdapter::new(config);

    let request = AgentRequest::new("");
    let ctx = ExecutionContext::new(request.execution_id.clone());
    let err = adapter
        .execute(request, ctx)
        .await
        .expect_err("non-zero exit should fail");
    match err {
        AgentError::Process(msg) => {
            assert!(msg.contains("exit code 42"), "unexpected message: {msg}");
            assert!(msg.contains("bad failure"), "unexpected message: {msg}");
        }
        other => panic!("expected AgentError::Process, got {other:?}"),
    }

    let runner = LocalCommandRunner::new();
    let ctx = ExecutionContext::new(ExecutionId::new());
    let out = runner
        .run(sh_spec("kill -9 $$"), ctx, Duration::from_secs(1))
        .await
        .expect("signal exit should return CommandOutput with 128 + signal");
    assert_eq!(out.exit_code, 128 + 9);

    let mut sig_config = sh_config("kill -9 $$");
    sig_config.pass_prompt_via_stdin = true;
    let sig_adapter = SubprocessAdapter::new(sig_config);
    let sig_req = AgentRequest::new("");
    let sig_ctx = ExecutionContext::new(sig_req.execution_id.clone());
    let sig_err = sig_adapter
        .execute(sig_req, sig_ctx)
        .await
        .expect_err("signal exit should fail adapter execute");
    assert!(
        matches!(sig_err, AgentError::Process(ref m) if m.contains("exit code 137")),
        "expected exit code 137 error, got {sig_err:?}"
    );
}

#[tokio::test]
async fn cancel_via_context_token_kills_grandchild_process_group() {
    let mut config = sh_config("sleep 30 & echo $!; wait");
    config.pass_prompt_via_stdin = true;
    let adapter = Arc::new(SubprocessAdapter::new(config));

    let (tx, mut rx) = mpsc::channel(32);
    let token = CancellationToken::new();
    let request = AgentRequest::new("");
    let ctx = ExecutionContext::new(request.execution_id.clone())
        .with_cancel_token(token.clone())
        .with_event_tx(tx);

    let adapter_clone = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_clone.execute(request, ctx).await });

    let grandchild_pid = wait_for_pid_from_stdout(&mut rx).await;
    token.cancel();

    let res = handle.await.expect("task should not panic");
    assert_eq!(res, Err(AgentError::Cancelled));
    assert_process_dead(grandchild_pid).await;
}

#[tokio::test]
async fn cancel_via_adapter_cancel_kills_grandchild_and_isolates_caller_token() {
    let mut config = sh_config("sleep 30 & echo $!; wait");
    config.pass_prompt_via_stdin = true;
    let adapter = Arc::new(SubprocessAdapter::new(config));

    let (tx, mut rx) = mpsc::channel(32);
    let caller_token = CancellationToken::new();
    let request = AgentRequest::new("");
    let exec_id = request.execution_id.clone();
    let ctx = ExecutionContext::new(exec_id.clone())
        .with_cancel_token(caller_token.clone())
        .with_event_tx(tx);

    let adapter_clone = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_clone.execute(request, ctx).await });

    let grandchild_pid = wait_for_pid_from_stdout(&mut rx).await;
    adapter
        .cancel(&exec_id)
        .await
        .expect("adapter.cancel should succeed");

    let res = handle.await.expect("task should not panic");
    assert_eq!(res, Err(AgentError::Cancelled));
    assert!(
        !caller_token.is_cancelled(),
        "adapter.cancel must not mutate caller's cancel_token"
    );
    assert_process_dead(grandchild_pid).await;
}

#[tokio::test]
async fn drop_guard_on_task_abort_kills_sigterm_ignoring_process_group() {
    let runner = LocalCommandRunner::new();
    let (tx, mut rx) = mpsc::channel(32);
    let ctx = ExecutionContext::new(ExecutionId::new()).with_event_tx(tx);
    let spec = sh_spec("trap '' TERM; sleep 30 & echo $!; wait");

    let handle = tokio::spawn(async move { runner.run(spec, ctx, Duration::from_secs(5)).await });

    let grandchild_pid = wait_for_pid_from_stdout(&mut rx).await;
    handle.abort();
    let join_err = handle
        .await
        .expect_err("aborted task should return JoinError");
    assert!(join_err.is_cancelled());

    assert_process_dead(grandchild_pid).await;
}

#[tokio::test]
async fn concurrent_stdin_over_64kb_does_not_deadlock() {
    let mut config = SubprocessConfig::new("cat-agent", "cat");
    config.pass_prompt_via_stdin = true;
    let adapter = SubprocessAdapter::new(config);

    let payload = "a".repeat(256 * 1024);
    let request = AgentRequest::new(payload.clone());
    let ctx = ExecutionContext::new(request.execution_id.clone());

    let response = tokio::time::timeout(Duration::from_secs(5), adapter.execute(request, ctx))
        .await
        .expect("execution should not deadlock")
        .expect("cat should succeed");

    assert_eq!(response.output.len(), payload.len());
    assert_eq!(response.output, payload);
}

#[tokio::test]
async fn broken_pipe_ignored_when_child_exits_without_reading_stdin() {
    let mut config = sh_config("echo ok; exit 0");
    config.pass_prompt_via_stdin = true;
    let adapter = SubprocessAdapter::new(config);

    let payload = "b".repeat(256 * 1024);
    let request = AgentRequest::new(payload);
    let ctx = ExecutionContext::new(request.execution_id.clone());

    let response = adapter
        .execute(request, ctx)
        .await
        .expect("BrokenPipe on early child exit should be ignored");

    assert_eq!(response.output, "ok\n");
}

#[tokio::test]
async fn max_output_bytes_caps_accumulated_stdout_and_stderr() {
    let script = r#"i=0; while [ $i -lt 512 ]; do printf "0123456789abcdef"; printf "FEDCBA9876543210" >&2; i=$((i+1)); done"#;

    let runner = LocalCommandRunner::with_max_output_bytes(1024);
    let out = runner
        .run(
            sh_spec(script),
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .expect("command should succeed with capped output");
    assert_eq!(out.exit_code, 0);
    assert_eq!(out.stdout.len(), 1024);
    assert_eq!(out.stderr.len(), 1024);

    let mut config = sh_config(script);
    config.pass_prompt_via_stdin = true;
    config.max_output_bytes = 512;
    let adapter = SubprocessAdapter::new(config);
    let req = AgentRequest::new("");
    let ctx = ExecutionContext::new(req.execution_id.clone());
    let resp = adapter
        .execute(req, ctx)
        .await
        .expect("adapter should cap output");
    assert_eq!(resp.output.len(), 512);
}

#[tokio::test]
async fn bounded_drain_returns_promptly_when_descendant_holds_pipes_open() {
    let mut config = sh_config("sleep 5 & echo $!; exit 0");
    config.pass_prompt_via_stdin = true;
    let adapter = SubprocessAdapter::new(config);

    let request = AgentRequest::new("");
    let ctx = ExecutionContext::new(request.execution_id.clone());

    let start = Instant::now();
    let response = adapter
        .execute(request, ctx)
        .await
        .expect("execute should return after bounded drain");
    let elapsed = start.elapsed();

    let bg_pid: i32 = response
        .output
        .trim()
        .parse()
        .expect("should capture output emitted before child exited");
    let _ = kill(Pid::from_raw(bg_pid), Signal::SIGKILL);

    assert!(
        elapsed < Duration::from_millis(1500),
        "expected bounded ~200ms drain, took {elapsed:?}"
    );
}

#[derive(Default)]
struct RecordingRunner {
    recorded: Mutex<Vec<(CommandSpec, ExecutionId, Duration, bool)>>,
    next_output: Mutex<Option<CommandOutput>>,
}

#[async_trait::async_trait]
impl CommandRunner for RecordingRunner {
    async fn run(
        &self,
        spec: CommandSpec,
        ctx: ExecutionContext,
        grace_period: Duration,
    ) -> Result<CommandOutput, AgentError> {
        let is_cancelled = ctx.cancel_token.is_cancelled();
        self.recorded
            .lock()
            .unwrap()
            .push((spec, ctx.execution_id, grace_period, is_cancelled));
        Ok(self
            .next_output
            .lock()
            .unwrap()
            .take()
            .unwrap_or(CommandOutput {
                stdout: "mock-out".to_owned(),
                stderr: String::new(),
                exit_code: 0,
                ..Default::default()
            }))
    }
}

#[tokio::test]
async fn command_spec_mapping_and_runner_di_with_mock() {
    let runner = Arc::new(RecordingRunner::default());

    let mut env = BTreeMap::new();
    env.insert("CUSTOM_KEY".to_owned(), "custom-val".to_owned());

    let config_args = SubprocessConfig {
        agent_id: AgentId::new("mocked-cli"),
        name: "Mocked CLI".to_owned(),
        program: "/usr/bin/my-agent".to_owned(),
        base_args: vec!["--flag".to_owned()],
        env: env.clone(),
        cwd: Some("/tmp".into()),
        grace_period: Duration::from_millis(750),
        pass_prompt_via_stdin: false,
        max_output_bytes: 2048,
        tags: vec![],
        ..Default::default()
    };

    let adapter_args = SubprocessAdapter::with_runner(config_args, Arc::clone(&runner) as _);
    let mut req1 = AgentRequest::new("hello arg");
    req1.idempotency_key = Some("idem-123".to_owned());
    req1.system_prompt = Some("be concise".to_owned());
    let ctx1 = ExecutionContext::new(req1.execution_id.clone());

    let resp1 = adapter_args
        .execute(req1.clone(), ctx1.clone())
        .await
        .unwrap();
    assert_eq!(resp1.output, "mock-out");

    let config_stdin = SubprocessConfig {
        pass_prompt_via_stdin: true,
        ..SubprocessConfig::new("mocked-stdin", "/usr/bin/my-agent")
    };
    let adapter_stdin = SubprocessAdapter::with_runner(config_stdin, Arc::clone(&runner) as _);
    let req2 = AgentRequest::new("hello stdin");
    let ctx2 = ExecutionContext::new(req2.execution_id.clone());
    adapter_stdin
        .execute(req2.clone(), ctx2.clone())
        .await
        .unwrap();

    let calls = runner.recorded.lock().unwrap();
    assert_eq!(calls.len(), 2);

    let (spec1, id1, grace1, _) = &calls[0];
    assert_eq!(id1, &ctx1.execution_id);
    assert_eq!(*grace1, Duration::from_millis(750));
    assert_eq!(spec1.program, "/usr/bin/my-agent");
    assert_eq!(spec1.args, vec!["--flag", "hello arg"]);
    assert_eq!(spec1.stdin, None);
    assert_eq!(spec1.cwd.as_deref(), Some(std::path::Path::new("/tmp")));
    assert_eq!(
        spec1.env.get("CUSTOM_KEY").map(String::as_str),
        Some("custom-val")
    );
    assert_eq!(
        spec1.env.get("AGENT_EXECUTION_ID").map(String::as_str),
        Some(ctx1.execution_id.as_str())
    );
    assert_eq!(
        spec1.env.get("AGENT_IDEMPOTENCY_KEY").map(String::as_str),
        Some("idem-123")
    );
    assert_eq!(
        spec1.env.get("AGENT_SYSTEM_PROMPT").map(String::as_str),
        Some("be concise")
    );

    let (spec2, id2, grace2, _) = &calls[1];
    assert_eq!(id2, &ctx2.execution_id);
    assert_eq!(*grace2, Duration::from_secs(1));
    assert!(spec2.args.is_empty());
    assert_eq!(spec2.stdin.as_deref(), Some("hello stdin"));
    assert_eq!(
        spec2.env.get("AGENT_EXECUTION_ID").map(String::as_str),
        Some(ctx2.execution_id.as_str())
    );
    assert!(!spec2.env.contains_key("AGENT_IDEMPOTENCY_KEY"));
    assert!(!spec2.env.contains_key("AGENT_SYSTEM_PROMPT"));
}

struct BlockingRunner {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait::async_trait]
impl CommandRunner for BlockingRunner {
    async fn run(
        &self,
        _spec: CommandSpec,
        ctx: ExecutionContext,
        _grace_period: Duration,
    ) -> Result<CommandOutput, AgentError> {
        self.started.notify_one();
        tokio::select! {
            _ = ctx.cancel_token.cancelled() => Err(AgentError::Cancelled),
            _ = self.release.notified() => Ok(CommandOutput {
                stdout: "done".to_owned(),
                stderr: String::new(),
                exit_code: 0,
                ..Default::default()
            }),
        }
    }
}

#[tokio::test]
async fn duplicate_active_execution_id_rejected_and_drop_cleanup_and_idempotent_cancel() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let runner = Arc::new(BlockingRunner {
        started: Arc::clone(&started),
        release: Arc::clone(&release),
    });

    let adapter = Arc::new(SubprocessAdapter::with_runner(
        SubprocessConfig::new("blocking", "noop"),
        runner,
    ));

    adapter
        .cancel(&ExecutionId::from("unknown-exec-id"))
        .await
        .expect("cancel on unknown id must be idempotent Ok(())");

    let shared_id = ExecutionId::from("dup-exec-1");
    let req1 = AgentRequest {
        execution_id: shared_id.clone(),
        ..AgentRequest::new("first")
    };
    let ctx1 = ExecutionContext::new(shared_id.clone());

    let adapter_clone = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_clone.execute(req1, ctx1).await });
    started.notified().await;

    let req_dup = AgentRequest {
        execution_id: shared_id.clone(),
        ..AgentRequest::new("second")
    };
    let ctx_dup = ExecutionContext::new(shared_id.clone());
    let dup_err = adapter
        .execute(req_dup, ctx_dup)
        .await
        .expect_err("duplicate active execution_id must be rejected");
    assert!(matches!(dup_err, AgentError::InvalidRequest(_)));

    handle.abort();
    let _ = handle.await;

    release.notify_one();
    let req_retry = AgentRequest {
        execution_id: shared_id.clone(),
        ..AgentRequest::new("after-abort")
    };
    let ctx_retry = ExecutionContext::new(shared_id.clone());
    let resp = adapter
        .execute(req_retry, ctx_retry)
        .await
        .expect("RAII drop guard should have cleaned active map on abort");
    assert_eq!(resp.output, "done");

    adapter
        .cancel(&shared_id)
        .await
        .expect("cancel on already-finished id must be idempotent Ok(())");
}

#[tokio::test]
async fn cancel_escalates_to_sigkill_after_grace_period_when_sigterm_ignored() {
    let mut config = sh_config("trap '' TERM; sleep 30 & echo $!; wait");
    config.pass_prompt_via_stdin = true;
    config.grace_period = Duration::from_millis(50);
    let adapter = Arc::new(SubprocessAdapter::new(config));

    let (tx, mut rx) = mpsc::channel(32);
    let token = CancellationToken::new();
    let request = AgentRequest::new("");
    let ctx = ExecutionContext::new(request.execution_id.clone())
        .with_cancel_token(token.clone())
        .with_event_tx(tx);

    let adapter_clone = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_clone.execute(request, ctx).await });

    let grandchild_pid = wait_for_pid_from_stdout(&mut rx).await;
    let start = Instant::now();
    token.cancel();

    let res = handle.await.expect("task should not panic");
    assert_eq!(res, Err(AgentError::Cancelled));
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "grace period escalation to SIGKILL should finish promptly"
    );
    assert_process_dead(grandchild_pid).await;
}

#[tokio::test]
async fn spawn_failure_returns_process_error_and_cleans_active_map() {
    let config = SubprocessConfig::new("missing-bin", "/nonexistent/agent-native-binary-xyz");
    let adapter = SubprocessAdapter::new(config);
    let exec_id = ExecutionId::from("spawn-fail-1");

    let req1 = AgentRequest {
        execution_id: exec_id.clone(),
        ..AgentRequest::new("hello")
    };
    let err = adapter
        .execute(req1, ExecutionContext::new(exec_id.clone()))
        .await
        .expect_err("missing binary should fail");
    assert!(matches!(err, AgentError::Process(_)));

    let req2 = AgentRequest {
        execution_id: exec_id.clone(),
        ..AgentRequest::new("hello")
    };
    let err2 = adapter
        .execute(req2, ExecutionContext::new(exec_id))
        .await
        .expect_err("active entry must be cleaned after spawn failure");
    assert!(matches!(err2, AgentError::Process(_)));
}

#[tokio::test]
async fn max_output_bytes_respects_multibyte_utf8_boundaries() {
    let runner = LocalCommandRunner::with_max_output_bytes(5);
    let out = runner
        .run(
            sh_spec(r#"printf "\303\251\303\251\303\251""#),
            ExecutionContext::new(ExecutionId::new()),
            Duration::from_secs(1),
        )
        .await
        .expect("multibyte output should truncate cleanly");
    assert_eq!(out.stdout, "éé");
    assert!(out.stdout.len() <= 5);
}

struct KillProcessOnDrop(i32);

impl Drop for KillProcessOnDrop {
    fn drop(&mut self) {
        let _ = kill(Pid::from_raw(self.0), Signal::SIGKILL);
    }
}

#[tokio::test]
async fn cancel_kills_sigterm_ignoring_grandchild_when_direct_child_exits_on_sigterm() {
    let mut config = sh_config(r#"sh -c 'trap "" TERM; echo $$; exec sleep 30' & wait"#);
    config.pass_prompt_via_stdin = true;
    config.grace_period = Duration::from_millis(50);
    let adapter = Arc::new(SubprocessAdapter::new(config));

    let (tx, mut rx) = mpsc::channel(32);
    let request = AgentRequest::new("");
    let exec_id = request.execution_id.clone();
    let ctx = ExecutionContext::new(exec_id.clone()).with_event_tx(tx);

    let adapter_clone = Arc::clone(&adapter);
    let handle = tokio::spawn(async move { adapter_clone.execute(request, ctx).await });

    let grandchild_pid = wait_for_pid_from_stdout(&mut rx).await;
    let _cleanup = KillProcessOnDrop(grandchild_pid);

    adapter
        .cancel(&exec_id)
        .await
        .expect("adapter.cancel should succeed");

    let res = handle.await.expect("task should not panic");
    assert_eq!(res, Err(AgentError::Cancelled));
    assert_process_dead(grandchild_pid).await;
}

#[tokio::test]
async fn utf8_multibyte_split_across_8kib_read_boundary_is_not_corrupted() {
    let mut config = SubprocessConfig::new("cat-utf8", "cat");
    config.pass_prompt_via_stdin = true;
    let adapter = SubprocessAdapter::new(config);

    let expected = format!("{}é{}🦀", "a".repeat(8191), "b".repeat(8190));
    let (tx, mut rx) = mpsc::channel(64);
    let request = AgentRequest::new(expected.clone());
    let ctx = ExecutionContext::new(request.execution_id.clone()).with_event_tx(tx);

    let response = adapter
        .execute(request, ctx)
        .await
        .expect("cat should succeed");

    let mut streamed = String::new();
    while let Ok(event) = rx.try_recv() {
        if let AgentEvent::OutputChunk {
            stream: OutputStream::Stdout,
            chunk,
            ..
        } = event
        {
            streamed.push_str(&chunk);
        }
    }

    assert!(!streamed.contains('\u{FFFD}'));
    assert!(!response.output.contains('\u{FFFD}'));
    assert_eq!(streamed, expected);
    assert_eq!(response.output, expected);
}

#[tokio::test]
async fn truncated_utf8_at_eof_flushes_replacement_character() {
    let runner = LocalCommandRunner::new();
    let (tx, mut rx) = mpsc::channel(16);
    let ctx = ExecutionContext::new(ExecutionId::new()).with_event_tx(tx);

    let out = runner
        .run(sh_spec(r#"printf "ok\303""#), ctx, Duration::from_secs(1))
        .await
        .expect("command with truncated UTF-8 at EOF should succeed lossily");

    assert_eq!(out.stdout, "ok\u{FFFD}");

    let mut streamed = String::new();
    while let Ok(event) = rx.try_recv() {
        if let AgentEvent::OutputChunk {
            stream: OutputStream::Stdout,
            chunk,
            ..
        } = event
        {
            streamed.push_str(&chunk);
        }
    }
    assert_eq!(streamed, "ok\u{FFFD}");
}
