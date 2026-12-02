use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use agent_core::AgentId;
use agent_native_server::{
    build_router, ServerAuditLog, ServerConfig, ServerState, WorkflowDispatcher,
};
use agent_native_worker::{parse_agents_config, register_configured_agents, PostgresJobEnqueuer};
use agent_runtime::AgentRuntime;
use clap::Parser;
use policy_engine::{BudgetConfig, BudgetTracker, InteractiveApprovalGate};
use state_store::{InMemoryStateStore, PostgresStateStore, StateStore};
use workflow_engine::{
    postgres_storage, setup_postgres_queue, WorkflowExecutor, WorkflowExecutorConfig,
};
use workflow_evaluator::{CriteriaEvaluator, Criterion};
use workflow_planner::{
    AgentWorkflowPlanner, AgentWorkflowPlannerConfig, GoalRunner, GoalRunnerConfig,
};

#[derive(Debug, Parser)]
#[command(name = "agent-native-server")]
struct Cli {
    #[arg(long, default_value = "127.0.0.1:8080")]
    bind: SocketAddr,
    #[arg(long, default_value = "agent_native_workflows")]
    queue_name: String,
    #[arg(long, env = "AGENT_NATIVE_TOKEN")]
    api_token: Option<String>,
    #[arg(long)]
    protect_metrics: bool,
    #[arg(long)]
    migrate: bool,
    #[arg(long)]
    agents_config: Option<PathBuf>,
    #[arg(long, env = "DATABASE_URL")]
    database_url: Option<String>,
    #[arg(long, env = "AGENT_NATIVE_PLANNER_AGENT")]
    planner_agent: Option<String>,
    #[arg(long, env = "AGENT_NATIVE_NO_FAIL_FAST")]
    no_fail_fast: bool,
}

fn build_executor_config(no_fail_fast: bool) -> WorkflowExecutorConfig {
    WorkflowExecutorConfig {
        fail_fast: !no_fail_fast,
        ..WorkflowExecutorConfig::default()
    }
}

fn build_server_state(
    config: ServerConfig,
    runtime: Arc<AgentRuntime>,
    store: Arc<dyn StateStore>,
    dispatcher: WorkflowDispatcher,
    executor_config: WorkflowExecutorConfig,
    planner_agent: Option<&str>,
) -> Result<ServerState, Box<dyn std::error::Error>> {
    let approval_gate = Arc::new(InteractiveApprovalGate::default());
    let budget = Arc::new(BudgetTracker::new(BudgetConfig::default()));
    let audit = Arc::new(ServerAuditLog::try_new(config.max_audit_query_limit, None)?);
    let mut state = ServerState::new(config, Arc::clone(&runtime), Arc::clone(&store), dispatcher)?
        .with_governance(approval_gate, budget, audit);

    if let Some(planner_agent) = planner_agent {
        let planner = Arc::new(AgentWorkflowPlanner::try_new(
            Arc::clone(&runtime),
            AgentId::new(planner_agent),
            AgentWorkflowPlannerConfig::default(),
        )?);
        let evaluator = Arc::new(CriteriaEvaluator::try_new(vec![
            Criterion::RequireAllNodesCompleted,
        ])?);
        let runner = GoalRunner::try_new(
            runtime,
            store,
            executor_config,
            None,
            planner,
            evaluator,
            GoalRunnerConfig::default(),
        )?;
        state = state.with_goal_runner(Arc::new(runner));
    }

    Ok(state)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let config = ServerConfig {
        bind_addr: cli.bind,
        queue_name: cli.queue_name,
        api_token: cli.api_token,
        protect_metrics: cli.protect_metrics,
        ..ServerConfig::default()
    };
    config.validate()?;

    let runtime = Arc::new(AgentRuntime::default());
    if let Some(path) = cli.agents_config {
        let source = tokio::fs::read_to_string(path).await?;
        register_configured_agents(runtime.as_ref(), parse_agents_config(&source)?).await?;
    }

    let executor_config = build_executor_config(cli.no_fail_fast);
    let (store, dispatcher): (Arc<dyn StateStore>, WorkflowDispatcher) =
        if let Some(database_url) = cli.database_url {
            let postgres = PostgresStateStore::connect(&database_url).await?;
            if cli.migrate {
                postgres.migrate().await?;
                setup_postgres_queue(postgres.pool()).await?;
            }
            let enqueuer =
                PostgresJobEnqueuer::new(postgres_storage(postgres.pool(), &config.queue_name));
            let store: Arc<dyn StateStore> = Arc::new(postgres);
            let dispatcher = WorkflowDispatcher::queue(
                enqueuer,
                Arc::clone(&store),
                executor_config.context_config.clone(),
                config.max_tracked_workflows,
            );
            (store, dispatcher)
        } else {
            if cli.migrate {
                return Err("--migrate requires DATABASE_URL or --database-url".into());
            }
            let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
            let executor = Arc::new(WorkflowExecutor::new(
                Arc::clone(&runtime),
                Arc::clone(&store),
                executor_config.clone(),
            )?);
            let dispatcher = WorkflowDispatcher::direct(
                executor,
                Arc::clone(&store),
                executor_config.context_config.clone(),
                config.max_tracked_workflows,
            );
            (store, dispatcher)
        };

    let state = Arc::new(build_server_state(
        config.clone(),
        Arc::clone(&runtime),
        store,
        dispatcher,
        executor_config,
        cli.planner_agent.as_deref(),
    )?);
    let listener = tokio::net::TcpListener::bind(config.bind_addr).await?;
    tracing::info!(bind = %config.bind_addr, "starting agent-native server");
    axum::serve(listener, build_router(Arc::clone(&state)))
        .with_graceful_shutdown(shutdown_signal(Arc::clone(&state)))
        .await?;
    state.dispatcher.active_runs().cancel_all();
    runtime.shutdown(Duration::from_secs(30)).await?;
    Ok(())
}

async fn shutdown_signal(state: Arc<ServerState>) {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut sigterm = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    state.set_ready(false);
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use agent_native_server::{build_router, ServerConfig, WorkflowDispatcher};
    use agent_runtime::AgentRuntime;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use clap::Parser;
    use state_store::{InMemoryStateStore, StateStore};
    use tower::ServiceExt;
    use workflow_engine::{WorkflowExecutor, WorkflowExecutorConfig};

    use super::{build_executor_config, build_server_state, Cli};

    #[test]
    fn parses_server_flags() {
        let cli = Cli::try_parse_from([
            "agent-native-server",
            "--bind",
            "0.0.0.0:9090",
            "--queue-name",
            "jobs",
            "--api-token",
            "secret",
            "--protect-metrics",
            "--migrate",
            "--agents-config",
            "agents.json",
            "--planner-agent",
            "planner",
        ])
        .unwrap();
        assert_eq!(cli.bind, "0.0.0.0:9090".parse::<SocketAddr>().unwrap());
        assert_eq!(cli.queue_name, "jobs");
        assert_eq!(cli.api_token.as_deref(), Some("secret"));
        assert!(cli.protect_metrics);
        assert!(cli.migrate);
        assert_eq!(cli.agents_config.unwrap().to_str(), Some("agents.json"));
        assert_eq!(cli.planner_agent.as_deref(), Some("planner"));
        assert!(!cli.no_fail_fast);
    }

    #[test]
    fn no_fail_fast_flag_disables_fail_fast_in_executor_config() {
        let default_cli = Cli::try_parse_from(["agent-native-server"]).unwrap();
        assert!(!default_cli.no_fail_fast);
        assert!(build_executor_config(default_cli.no_fail_fast).fail_fast);

        let cli = Cli::try_parse_from(["agent-native-server", "--no-fail-fast"]).unwrap();
        assert!(cli.no_fail_fast);
        assert!(!build_executor_config(cli.no_fail_fast).fail_fast);
    }

    #[tokio::test]
    async fn build_server_state_wires_governance_routes_by_default() {
        let config = ServerConfig::default();
        let runtime = Arc::new(AgentRuntime::default());
        let store: Arc<dyn StateStore> = Arc::new(InMemoryStateStore::new());
        let executor_config = WorkflowExecutorConfig::default();
        let executor = Arc::new(
            WorkflowExecutor::new(runtime.clone(), store.clone(), executor_config.clone()).unwrap(),
        );
        let dispatcher = WorkflowDispatcher::direct(
            executor,
            store.clone(),
            executor_config.context_config.clone(),
            config.max_tracked_workflows,
        );
        let state = Arc::new(
            build_server_state(config, runtime, store, dispatcher, executor_config, None).unwrap(),
        );
        assert!(state.approval_gate.is_some());
        assert!(state.budget.is_some());
        assert!(state.audit_log.is_some());
        let app = build_router(state);

        for path in ["/api/v1/approvals", "/api/v1/budget", "/api/v1/audit"] {
            let response = app
                .clone()
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{path}");
        }
    }
}
