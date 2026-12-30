mod cli;
mod plugins;
mod units;

use std::ffi::OsString;
use std::process::ExitCode;

fn main() -> ExitCode {
    let argv: Vec<OsString> = std::env::args_os().collect();
    let _ = cli::command();
    units::dispatch_argv(&argv[1..])
}
