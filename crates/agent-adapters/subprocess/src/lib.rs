//! Subprocess agent adapter with process-group isolation and runner DI.

mod adapter;
mod runner;

pub use adapter::{SubprocessAdapter, SubprocessConfig, DEFAULT_GRACE_PERIOD};
pub use runner::{
    CommandOutput, CommandRunner, CommandSpec, LocalCommandRunner, DEFAULT_MAX_OUTPUT_BYTES,
};
