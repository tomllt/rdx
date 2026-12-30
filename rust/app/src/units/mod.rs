//! Unit dispatch for `rust/app`.

pub mod core_cli;

use std::ffi::OsString;
use std::process::ExitCode;

pub fn dispatch_argv(raw_args: &[OsString]) -> ExitCode {
    core_cli::run_cli(raw_args)
}
