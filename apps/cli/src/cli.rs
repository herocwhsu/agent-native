use std::fmt;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};
use url::Url;

#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for Secret {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
pub enum OutputFormat {
    #[default]
    Table,
    Json,
}

#[derive(Debug, Parser)]
#[command(
    name = "agent-native",
    version,
    about = "Agent Native control-plane client"
)]
pub struct CliArgs {
    #[arg(
        long,
        env = "AGENT_NATIVE_SERVER",
        default_value = "http://127.0.0.1:8080",
        global = true
    )]
    pub server: Url,
    #[arg(long, env = "AGENT_NATIVE_TOKEN", value_parser = parse_secret, global = true)]
    pub token: Option<Secret>,
    #[arg(short, long, value_enum, default_value_t, global = true)]
    pub output: OutputFormat,
    #[arg(long, default_value_t = 30, global = true)]
    pub timeout_secs: u64,
    #[command(subcommand)]
    pub command: Command,
}

impl CliArgs {
    pub fn poll_interval_ms(&self) -> Option<u64> {
        match &self.command {
            Command::Workflow(WorkflowCommand {
                command: WorkflowSubcommand::Run(args),
            }) => Some(args.poll_interval_ms.max(50)),
            _ => None,
        }
    }
}

fn parse_secret(value: &str) -> Result<Secret, String> {
    Ok(Secret::from(value.to_owned()))
}

#[derive(Debug, Subcommand)]
pub enum Command {
    Health,
    Ready,
    Agents(AgentsCommand),
    Workflow(WorkflowCommand),
    Goal(GoalCommand),
    Approvals(ApprovalsCommand),
    Budget(BudgetArgs),
    Audit(AuditArgs),
    Events(EventsArgs),
}

#[derive(Debug, Args)]
pub struct AgentsCommand {
    #[command(subcommand)]
    pub command: AgentsSubcommand,
}

#[derive(Debug, Subcommand)]
pub enum AgentsSubcommand {
    List,
    RegisterA2a(RegisterA2aArgs),
    Remove { agent_id: String },
}

#[derive(Debug, Args)]
pub struct RegisterA2aArgs {
    #[arg(long)]
    pub id: String,
    #[arg(long)]
    pub name: String,
    #[arg(long)]
    pub url: Url,
    #[arg(long)]
    pub tag: Vec<String>,
}

#[derive(Debug, Args)]
pub struct WorkflowCommand {
    #[command(subcommand)]
    pub command: WorkflowSubcommand,
}

#[derive(Debug, Subcommand)]
pub enum WorkflowSubcommand {
    Run(WorkflowRunArgs),
    Status { run_id: String },
    Record(WorkflowRecordArgs),
    Cancel { run_id: String },
}

#[derive(Debug, Args)]
pub struct WorkflowRecordArgs {
    pub run_id: String,
    #[arg(long)]
    pub out: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct WorkflowRunArgs {
    #[arg(long)]
    pub file: PathBuf,
    #[arg(long)]
    pub context: Option<PathBuf>,
    #[arg(long)]
    pub wait: bool,
    #[arg(long, default_value_t = 250)]
    pub poll_interval_ms: u64,
}

#[derive(Debug, Args)]
pub struct GoalCommand {
    #[command(subcommand)]
    pub command: GoalSubcommand,
}

#[derive(Debug, Subcommand)]
pub enum GoalSubcommand {
    Run(GoalRunArgs),
}

#[derive(Debug, Args)]
pub struct GoalRunArgs {
    #[arg(long)]
    pub file: PathBuf,
    #[arg(long)]
    pub context: Option<PathBuf>,
}

#[derive(Debug, Args)]
pub struct ApprovalsCommand {
    #[command(subcommand)]
    pub command: ApprovalsSubcommand,
}

#[derive(Debug, Subcommand)]
pub enum ApprovalsSubcommand {
    List,
    Approve {
        request_id: String,
        #[arg(long)]
        approver: String,
        #[arg(long)]
        comment: Option<String>,
    },
    Reject {
        request_id: String,
        #[arg(long)]
        approver: String,
        #[arg(long)]
        reason: String,
    },
}

#[derive(Debug, Args)]
pub struct BudgetArgs {
    #[arg(long)]
    pub agent_id: Option<String>,
}

#[derive(Debug, Args)]
pub struct AuditArgs {
    #[arg(long)]
    pub limit: Option<usize>,
}

#[derive(Debug, Args)]
pub struct EventsArgs {
    #[arg(long)]
    pub limit: Option<usize>,
}
