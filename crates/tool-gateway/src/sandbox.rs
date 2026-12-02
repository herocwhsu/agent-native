use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use agent_adapter_subprocess::{CommandOutput, CommandRunner, CommandSpec};
use agent_core::{AgentError, ExecutionContext, ExecutionId};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::error::ToolError;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum NetworkMode {
    #[default]
    None,
    Bridge,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MountMode {
    #[default]
    ReadOnly,
    ReadWrite,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SandboxConfig {
    pub image: String,
    pub network: NetworkMode,
    pub mount_mode: MountMode,
    pub allowed_host_roots: Vec<PathBuf>,
    pub env_allowlist: Vec<String>,
    pub forward_agent_env: bool,
    pub memory_mb: u64,
    pub cpus: f64,
    pub pids_limit: u32,
    pub read_only_root: bool,
    pub drop_all_caps: bool,
    pub no_new_privileges: bool,
    pub user: Option<String>,
    pub execution_timeout: Option<Duration>,
    pub cleanup_timeout: Duration,
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            image: "alpine:3.20".to_owned(),
            network: NetworkMode::None,
            mount_mode: MountMode::ReadOnly,
            allowed_host_roots: Vec::new(),
            env_allowlist: Vec::new(),
            forward_agent_env: true,
            memory_mb: 512,
            cpus: 1.0,
            pids_limit: 128,
            read_only_root: true,
            drop_all_caps: true,
            no_new_privileges: true,
            user: Some("65534:65534".to_owned()),
            execution_timeout: None,
            cleanup_timeout: Duration::from_secs(5),
        }
    }
}

struct ContainerCleanupGuard {
    inner: Arc<dyn CommandRunner>,
    container_name: String,
    cleanup_timeout: Duration,
    armed: bool,
}

impl ContainerCleanupGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ContainerCleanupGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let inner = Arc::clone(&self.inner);
        let container_name = self.container_name.clone();
        let cleanup_timeout = self.cleanup_timeout;
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                run_container_cleanup(&inner, &container_name, cleanup_timeout).await;
            });
        }
    }
}

pub struct DockerCommandRunner {
    config: SandboxConfig,
    canonical_roots: Vec<PathBuf>,
    inner: Arc<dyn CommandRunner>,
}

impl fmt::Debug for DockerCommandRunner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DockerCommandRunner")
            .field("config", &self.config)
            .field("canonical_roots", &self.canonical_roots)
            .finish_non_exhaustive()
    }
}

impl DockerCommandRunner {
    pub fn try_new(
        config: SandboxConfig,
        inner: Arc<dyn CommandRunner>,
    ) -> Result<Self, ToolError> {
        validate_safe_token(&config.image, "image", false)?;
        if config.memory_mb == 0 {
            return Err(ToolError::InvalidConfig("memory_mb must be > 0".into()));
        }
        if !config.cpus.is_finite() || config.cpus <= 0.0 {
            return Err(ToolError::InvalidConfig(
                "cpus must be finite and > 0.0".into(),
            ));
        }
        if config.pids_limit == 0 {
            return Err(ToolError::InvalidConfig("pids_limit must be > 0".into()));
        }
        if config.cleanup_timeout.is_zero() {
            return Err(ToolError::InvalidConfig(
                "cleanup_timeout must be > 0".into(),
            ));
        }
        if let Some(user) = &config.user {
            validate_safe_token(user, "user", false)?;
        }
        for key in &config.env_allowlist {
            validate_safe_token(key, "env_allowlist entry", true)?;
        }

        let mut canonical_roots = Vec::with_capacity(config.allowed_host_roots.len());
        for root in &config.allowed_host_roots {
            let raw_str = validate_mount_path_str(root).map_err(ToolError::InvalidConfig)?;
            let canonical = std::fs::canonicalize(root).map_err(|e| {
                ToolError::InvalidConfig(format!(
                    "failed to canonicalize allowed_host_root '{}': {e}",
                    raw_str
                ))
            })?;
            if !canonical.is_dir() {
                return Err(ToolError::InvalidConfig(format!(
                    "allowed_host_root '{}' is not a directory",
                    canonical.display()
                )));
            }
            validate_mount_path_str(&canonical).map_err(ToolError::InvalidConfig)?;
            canonical_roots.push(canonical);
        }

        Ok(Self {
            config,
            canonical_roots,
            inner,
        })
    }

    pub fn config(&self) -> &SandboxConfig {
        &self.config
    }

    pub fn canonical_roots(&self) -> &[PathBuf] {
        &self.canonical_roots
    }

    fn resolve_mount_cwd(&self, cwd: &Path) -> Result<String, AgentError> {
        if self.canonical_roots.is_empty() {
            return Err(AgentError::InvalidRequest(
                "host cwd mounts are disabled (allowed_host_roots is empty)".into(),
            ));
        }
        validate_mount_path_str(cwd).map_err(AgentError::InvalidRequest)?;
        let canonical = std::fs::canonicalize(cwd).map_err(|e| {
            AgentError::InvalidRequest(format!("invalid cwd '{}': {e}", cwd.display()))
        })?;
        if !canonical.is_dir() {
            return Err(AgentError::InvalidRequest(format!(
                "cwd '{}' is not a directory",
                canonical.display()
            )));
        }
        let canonical_str = validate_mount_path_str(&canonical)
            .map_err(AgentError::InvalidRequest)?
            .to_owned();
        if !self
            .canonical_roots
            .iter()
            .any(|root| canonical.starts_with(root))
        {
            return Err(AgentError::InvalidRequest(format!(
                "cwd '{}' escapes allowed_host_roots",
                canonical.display()
            )));
        }
        Ok(canonical_str)
    }
}

#[async_trait::async_trait]
impl CommandRunner for DockerCommandRunner {
    async fn run(
        &self,
        spec: CommandSpec,
        ctx: ExecutionContext,
        grace_period: Duration,
    ) -> Result<CommandOutput, AgentError> {
        if ctx.cancel_token.is_cancelled() {
            return Err(AgentError::Cancelled);
        }
        if spec.program.trim().is_empty() || spec.program.contains('\0') {
            return Err(AgentError::InvalidRequest(
                "command program must be non-empty without NUL bytes".into(),
            ));
        }
        if spec.args.iter().any(|a| a.contains('\0')) {
            return Err(AgentError::InvalidRequest(
                "command args must not contain NUL bytes".into(),
            ));
        }

        let mount_source = match &spec.cwd {
            Some(cwd) => Some(self.resolve_mount_cwd(cwd)?),
            None => None,
        };

        let mut forwarded_env = BTreeMap::new();
        for (key, value) in &spec.env {
            let allowed = self.config.env_allowlist.iter().any(|k| k == key)
                || (self.config.forward_agent_env && is_agent_env_key(key));
            if !allowed {
                continue;
            }
            if value.contains('\0') {
                return Err(AgentError::InvalidRequest(format!(
                    "environment variable '{key}' value contains NUL byte"
                )));
            }
            forwarded_env.insert(key.clone(), value.clone());
        }

        let container_name = format!("agent-native-sbx-{}", uuid::Uuid::new_v4());
        let mut docker_args = vec!["run".to_owned(), "--rm".to_owned(), "--init".to_owned()];
        if spec.stdin.is_some() {
            docker_args.push("-i".to_owned());
        }
        docker_args.push("--name".to_owned());
        docker_args.push(container_name.clone());
        docker_args.push("--network".to_owned());
        docker_args.push(
            match self.config.network {
                NetworkMode::None => "none",
                NetworkMode::Bridge => "bridge",
            }
            .to_owned(),
        );

        if self.config.read_only_root {
            docker_args.push("--read-only".to_owned());
        }
        if self.config.drop_all_caps {
            docker_args.push("--cap-drop=ALL".to_owned());
        }
        if self.config.no_new_privileges {
            docker_args.push("--security-opt=no-new-privileges:true".to_owned());
        }

        docker_args.push("--memory".to_owned());
        docker_args.push(format!("{}m", self.config.memory_mb));
        docker_args.push("--cpus".to_owned());
        docker_args.push(self.config.cpus.to_string());
        docker_args.push("--pids-limit".to_owned());
        docker_args.push(self.config.pids_limit.to_string());

        if let Some(user) = &self.config.user {
            docker_args.push("--user".to_owned());
            docker_args.push(user.clone());
        }

        if let Some(source) = mount_source {
            let mount_arg = match self.config.mount_mode {
                MountMode::ReadOnly => {
                    format!("type=bind,source={source},target=/workspace,readonly")
                }
                MountMode::ReadWrite => {
                    format!("type=bind,source={source},target=/workspace")
                }
            };
            docker_args.push("--mount".to_owned());
            docker_args.push(mount_arg);
            docker_args.push("-w".to_owned());
            docker_args.push("/workspace".to_owned());
        }

        if self.config.read_only_root {
            docker_args.push("--tmpfs".to_owned());
            docker_args.push("/tmp:rw,noexec,nosuid,size=64m".to_owned());
        }

        // Pass only `-e KEY` in argv so secret values remain exclusively in process env.
        for key in forwarded_env.keys() {
            docker_args.push("-e".to_owned());
            docker_args.push(key.clone());
        }

        docker_args.push(self.config.image.clone());
        docker_args.push(spec.program);
        docker_args.extend(spec.args);

        let docker_spec = CommandSpec {
            program: "docker".to_owned(),
            args: docker_args,
            env: forwarded_env,
            cwd: None,
            stdin: spec.stdin,
        };

        let mut cleanup_guard = ContainerCleanupGuard {
            inner: Arc::clone(&self.inner),
            container_name: container_name.clone(),
            cleanup_timeout: self.config.cleanup_timeout,
            armed: true,
        };

        let exec_cancel = ctx.cancel_token.child_token();
        let inner_ctx = ExecutionContext {
            execution_id: ctx.execution_id,
            cancel_token: exec_cancel.clone(),
            timeout: self.config.execution_timeout.or(ctx.timeout),
            event_tx: ctx.event_tx,
        };

        let result = match self.config.execution_timeout {
            Some(timeout) => {
                match tokio::time::timeout(
                    timeout,
                    self.inner.run(docker_spec, inner_ctx, grace_period),
                )
                .await
                {
                    Ok(res) => res,
                    Err(_) => {
                        exec_cancel.cancel();
                        Err(AgentError::TimedOut(timeout))
                    }
                }
            }
            None => self.inner.run(docker_spec, inner_ctx, grace_period).await,
        };

        let needs_cleanup = matches!(
            &result,
            Err(AgentError::Cancelled | AgentError::TimedOut(_))
        ) || ctx.cancel_token.is_cancelled();
        if needs_cleanup {
            run_container_cleanup(&self.inner, &container_name, self.config.cleanup_timeout).await;
        }
        cleanup_guard.disarm();

        result
    }
}

async fn run_container_cleanup(
    inner: &Arc<dyn CommandRunner>,
    container_name: &str,
    cleanup_timeout: Duration,
) {
    let cleanup_cancel = CancellationToken::new();
    let rm_spec = CommandSpec {
        program: "docker".to_owned(),
        args: vec!["rm".to_owned(), "-f".to_owned(), container_name.to_owned()],
        env: BTreeMap::new(),
        cwd: None,
        stdin: None,
    };
    let rm_ctx = ExecutionContext::new(ExecutionId::new())
        .with_cancel_token(cleanup_cancel.clone())
        .with_timeout(cleanup_timeout);
    if tokio::time::timeout(cleanup_timeout, inner.run(rm_spec, rm_ctx, cleanup_timeout))
        .await
        .is_err()
    {
        cleanup_cancel.cancel();
        tracing::warn!(
            container = container_name,
            "timed out removing sandbox container"
        );
    }
}

fn validate_safe_token(value: &str, field: &str, reject_equals: bool) -> Result<(), ToolError> {
    if value.trim().is_empty()
        || value.chars().any(char::is_whitespace)
        || value.contains('\0')
        || value.starts_with('-')
        || (reject_equals && value.contains('='))
    {
        return Err(ToolError::InvalidConfig(format!(
            "invalid {field}: '{value}'"
        )));
    }
    Ok(())
}

fn validate_mount_path_str(path: &Path) -> Result<&str, String> {
    let s = path
        .to_str()
        .ok_or_else(|| format!("mount path '{}' is not valid UTF-8", path.display()))?;
    if s.contains(':') || s.contains(',') || s.contains('\0') {
        return Err(format!(
            "mount path '{}' contains forbidden character (':' / ',' / NUL)",
            s
        ));
    }
    Ok(s)
}

fn is_agent_env_key(key: &str) -> bool {
    matches!(
        key,
        "AGENT_EXECUTION_ID" | "AGENT_IDEMPOTENCY_KEY" | "AGENT_SYSTEM_PROMPT"
    )
}
