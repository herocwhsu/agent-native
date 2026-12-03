//! Subprocess agent adapter with process-group isolation and runner DI.

mod adapter;
mod agy_json;
mod bounds;
mod parser;
mod runner;
mod stream_json;

pub use adapter::{OutputFormat, SubprocessAdapter, SubprocessConfig, DEFAULT_GRACE_PERIOD};
pub use parser::{AgyJson, ClaudeStreamJson, PlainText, UsageParser};
pub use runner::{
    CommandOutput, CommandRunner, CommandSpec, LocalCommandRunner, DEFAULT_MAX_OUTPUT_BYTES,
    STDOUT_TAIL_MAX_BYTES,
};
