use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use agent_native_worker::{
    parse_agents_config, register_configured_agents, run_postgres_worker, WorkerConfig,
    WorkerShutdownMode,
};
use agent_runtime::AgentRuntime;
use clap::{Parser, ValueEnum};
use state_store::{PostgresStateStore, StateStore};
use tokio_util::sync::CancellationToken;
use workflow_engine::{setup_postgres_queue, WorkflowExecutor};

#[derive(Clone, Copy, Debug, ValueEnum)]
enum ShutdownModeArg {
    CancelInFlight,
    DrainAndRelease,
}

impl From<ShutdownModeArg> for WorkerShutdownMode {
    fn from(value: ShutdownModeArg) -> Self {
        match value {
            ShutdownModeArg::CancelInFlight => Self::CancelInFlight,
            ShutdownModeArg::DrainAndRelease => Self::DrainAndRelease,
        }
    }
}

#[derive(Debug, Parser)]
#[command(name = "agent-native-worker")]
struct Cli {
    #[arg(long, env = "DATABASE_URL")]
    database_url: String,
    #[arg(long, default_value = "agent_native_workflows")]
    queue_name: String,
    #[arg(long, default_value_t = default_worker_id())]
    worker_id: String,
    #[arg(long, default_value_t = 4)]
    concurrency: usize,
    #[arg(long, value_enum, default_value_t = ShutdownModeArg::DrainAndRelease)]
    shutdown_mode: ShutdownModeArg,
    #[arg(long, default_value_t = 30)]
    drain_timeout_secs: u64,
    #[arg(long, default_value_t = 15)]
    sweep_interval_secs: u64,
    #[arg(long, default_value_t = 60)]
    stale_after_secs: u64,
    #[arg(long)]
    migrate: bool,
    #[arg(long)]
    agents_config: Option<PathBuf>,
}

fn default_worker_id() -> String {
    WorkerConfig::default().worker_id
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let store = PostgresStateStore::connect(&cli.database_url).await?;
    if cli.migrate {
        store.migrate().await?;
        setup_postgres_queue(store.pool()).await?;
    }

    let runtime = Arc::new(AgentRuntime::default());
    if let Some(path) = cli.agents_config {
        let source = tokio::fs::read_to_string(&path).await?;
        let document = parse_agents_config(&source)?;
        register_configured_agents(runtime.as_ref(), document).await?;
    }

    let mut config = WorkerConfig {
        worker_id: cli.worker_id,
        queue_name: cli.queue_name,
        concurrency: cli.concurrency,
        shutdown_mode: cli.shutdown_mode.into(),
        drain_timeout: Duration::from_secs(cli.drain_timeout_secs),
        stale_sweep_interval: Duration::from_secs(cli.sweep_interval_secs),
        stale_after: Duration::from_secs(cli.stale_after_secs),
        ..WorkerConfig::default()
    };
    config.validate()?;

    let pool = store.pool().clone();
    let store: Arc<dyn StateStore> = Arc::new(store);
    let executor = Arc::new(WorkflowExecutor::new(
        runtime,
        Arc::clone(&store),
        config.executor_config.clone(),
    )?);
    let shutdown = CancellationToken::new();
    let signal_token = shutdown.clone();
    let signal = tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        signal_token.cancel();
    });

    tracing::info!(worker_id = %config.worker_id, "starting workflow worker");
    let result = run_postgres_worker(config, executor, store, &pool, shutdown).await;
    signal.abort();
    result.map_err(Into::into)
}

#[cfg(unix)]
async fn wait_for_shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};

    let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = sigterm.recv() => {}
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}
