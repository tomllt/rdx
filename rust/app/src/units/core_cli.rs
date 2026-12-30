//! Pure-Rust CLI handler matching `bin/addax.sh` and `com.wgzhao.addax.core.Engine`.

use std::collections::HashMap;
use std::io::{self, Write};
use std::path::Path;
use std::process::ExitCode;

use rdx_compress_gen::template_gen::run_gen;
use rdx_config::StrUtil;
use rdx_runtime::{Engine, LogLevel, RuntimeLogger};

use crate::plugins::build_plugin_registry;

const ADDAX_VERSION: &str = "6.5.2-SNAPSHOT";

const HELP_TEXT: &str = "\
Usage: addax.sh [options] job-url-or-path

Options:
  -h, --help                  This help text
  -v, --version               Show version number and quit
  -j, --jvm <jvm parameters>  Set extra java jvm parameters if necessary.
  -p, --params <parameter>    Set job parameter, e.g., -p\"-DtableName=your-table-name\".
  -l, --logdir <log directory> The directory where logs are written to
  -d, --debug                 Enable remote debug mode.
  -L, --loglevel <log level>  Set log level (e.g., debug, info, warn, error, all).

Usage: addax.sh gen [options]

  Generate job template file
Options:
  -r specify reader plugin name
  -w specify writer plugin name
  -l [r|w] list all reader/writer plugin names
";

#[derive(Debug, Default)]
struct ParsedArgs {
    help: bool,
    version: bool,
    params: Vec<String>,
    log_level: Option<String>,
    job_file: Option<String>,
}

/// Runs the pure-Rust Addax CLI (no JVM fallback).
pub fn run_cli(raw_args: &[std::ffi::OsString]) -> ExitCode {
    let mut args = Vec::with_capacity(raw_args.len());
    for a in raw_args {
        let Some(s) = a.to_str() else {
            let _ = writeln!(io::stdout(), "Error: non-UTF-8 command-line argument");
            return ExitCode::from(2);
        };
        args.push(s.to_owned());
    }

    if args.is_empty() {
        let _ = io::stdout().write_all(HELP_TEXT.as_bytes());
        return ExitCode::from(1);
    }

    if args[0] == "gen" {
        let refs: Vec<&str> = args[1..].iter().map(String::as_str).collect();
        let out = run_gen(&refs);
        if !out.stdout.is_empty() {
            let _ = io::stdout().write_all(out.stdout.as_bytes());
        }
        if !out.stderr.is_empty() {
            let _ = io::stderr().write_all(out.stderr.as_bytes());
        }
        let code = u8::try_from(out.exit_code.clamp(0, 255)).unwrap_or(1);
        return ExitCode::from(code);
    }

    if args[0] == "server" {
        return run_server_cmd(&args[1..]);
    }

    let parsed = match parse_args(&args) {
        Ok(p) => p,
        Err(msg) => {
            let _ = writeln!(io::stdout(), "{msg}");
            return ExitCode::from(1);
        }
    };

    if parsed.help {
        let _ = io::stdout().write_all(HELP_TEXT.as_bytes());
        return ExitCode::from(1);
    }

    if parsed.version {
        // Matches recorded macOS `/bin/sh` `echo -n` behavior in `rust/app-cases/version.stdout`.
        let _ = writeln!(io::stdout(), "-n Addax version: \n{ADDAX_VERSION}");
        return ExitCode::SUCCESS;
    }

    let Some(job_file) = parsed.job_file else {
        let _ = io::stdout().write_all(HELP_TEXT.as_bytes());
        return ExitCode::from(1);
    };

    let lower = job_file.to_ascii_lowercase();
    let is_remote = lower.starts_with("http://") || lower.starts_with("https://");

    let log_level = parsed
        .log_level
        .as_deref()
        .map(parse_log_level)
        .unwrap_or(LogLevel::Info);

    let mut props: HashMap<String, String> = HashMap::new();
    for raw in &parsed.params {
        for (k, v) in StrUtil::parse_cli_params(raw) {
            props.insert(k, v);
        }
    }

    let logger = RuntimeLogger::stdout(log_level);
    let registry = build_plugin_registry(logger.clone());
    let engine = Engine::with_logger(logger.clone()).with_version(ADDAX_VERSION);

    let result = if is_remote {
        let (body, is_yaml) = match fetch_remote_job(&job_file) {
            Ok(v) => v,
            Err(msg) => {
                logger.error("main", "Engine", &format!("AddaxException: {msg}"));
                return ExitCode::from(2);
            }
        };
        engine.run_job_str(&body, is_yaml, &props, &registry)
    } else {
        let path = Path::new(&job_file);
        if !path.is_file() {
            let _ = writeln!(
                io::stdout(),
                "Error: The job file '{job_file}' does not exist"
            );
            return ExitCode::from(2);
        }
        engine.run_job_file(path, &props, &registry)
    };

    match result {
        Ok(_) => ExitCode::SUCCESS,
        Err(err) => {
            logger.error(
                "main",
                "Engine",
                &format!("AddaxException: {}", err.message()),
            );
            ExitCode::from(2)
        }
    }
}

fn fetch_remote_job(url: &str) -> Result<(String, bool), String> {
    let client = reqwest::blocking::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .map_err(|e| format!("Failed to build HTTP client for '{url}': {e}"))?;
    let resp = client
        .get(url)
        .send()
        .map_err(|e| format!("Failed to fetch remote job '{url}': {e}"))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!(
            "Failed to fetch remote job '{url}': HTTP status {status}"
        ));
    }
    let content_type = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    let url_path = url.split('?').next().unwrap_or(url).to_ascii_lowercase();
    let is_yaml =
        url_path.ends_with(".yaml") || url_path.ends_with(".yml") || content_type.contains("yaml");
    let body = resp
        .text()
        .map_err(|e| format!("Failed to read remote job body from '{url}': {e}"))?;
    Ok((body, is_yaml))
}

struct EngineTaskExecutor;

impl rdx_server::TaskExecutor for EngineTaskExecutor {
    fn execute(
        &self,
        job_content: &str,
        is_yaml: bool,
        params: &HashMap<String, String>,
        cancelled: &std::sync::atomic::AtomicBool,
    ) -> Result<(), String> {
        if cancelled.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("Task cancelled before execution".to_owned());
        }
        let logger = RuntimeLogger::stdout(LogLevel::Info);
        let registry = build_plugin_registry(logger.clone());
        let engine = Engine::with_logger(logger).with_version(ADDAX_VERSION);
        engine
            .run_job_str(job_content, is_yaml, params, &registry)
            .map(|_| ())
            .map_err(|e| e.message().to_owned())
    }
}

fn run_server_cmd(args: &[String]) -> ExitCode {
    let mut cfg = rdx_server::ServerConfig::default();
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => {
                let _ = writeln!(
                    io::stdout(),
                    "Usage: addax server [--host 127.0.0.1] [--port 8080] [--max-concurrency 4] [--auth-token TOKEN]"
                );
                return ExitCode::SUCCESS;
            }
            "--host" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    let _ = writeln!(io::stdout(), "Error: --host requires an argument");
                    return ExitCode::from(1);
                };
                cfg.host = val.clone();
            }
            "--port" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    let _ = writeln!(io::stdout(), "Error: --port requires an argument");
                    return ExitCode::from(1);
                };
                match val.parse::<u16>() {
                    Ok(p) => cfg.port = p,
                    Err(_) => {
                        let _ = writeln!(io::stdout(), "Error: invalid --port '{val}'");
                        return ExitCode::from(1);
                    }
                }
            }
            "--max-concurrency" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    let _ = writeln!(
                        io::stdout(),
                        "Error: --max-concurrency requires an argument"
                    );
                    return ExitCode::from(1);
                };
                match val.parse::<usize>() {
                    Ok(n) if n > 0 => cfg.max_concurrency = n,
                    _ => {
                        let _ = writeln!(io::stdout(), "Error: invalid --max-concurrency '{val}'");
                        return ExitCode::from(1);
                    }
                }
            }
            "--auth-token" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    let _ = writeln!(io::stdout(), "Error: --auth-token requires an argument");
                    return ExitCode::from(1);
                };
                cfg.auth_token = Some(val.clone());
            }
            other => {
                let _ = writeln!(io::stdout(), "Unknown server option: {other}");
                return ExitCode::from(1);
            }
        }
        i += 1;
    }

    let executor = std::sync::Arc::new(EngineTaskExecutor);
    let server = match rdx_server::AddaxServer::bind(cfg, executor) {
        Ok(s) => s,
        Err(e) => {
            let _ = writeln!(io::stdout(), "Error: failed to bind Addax server: {e}");
            return ExitCode::from(2);
        }
    };
    if let Ok(addr) = server.local_addr() {
        let _ = writeln!(io::stdout(), "Addax server listening on http://{addr}");
        let _ = io::stdout().flush();
    }
    let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    if let Err(e) = server.serve_until(shutdown) {
        let _ = writeln!(io::stdout(), "Error: Addax server failed: {e}");
        return ExitCode::from(2);
    }
    ExitCode::SUCCESS
}

fn parse_log_level(raw: &str) -> LogLevel {
    match raw.trim().to_ascii_lowercase().as_str() {
        "all" | "trace" | "debug" => LogLevel::Debug,
        "info" => LogLevel::Info,
        "warn" | "warning" => LogLevel::Warn,
        "error" => LogLevel::Error,
        "off" => LogLevel::Off,
        _ => LogLevel::Info,
    }
}

fn parse_args(args: &[String]) -> Result<ParsedArgs, String> {
    let mut parsed = ParsedArgs::default();
    let mut i = 0usize;
    let mut end_of_opts = false;

    while i < args.len() {
        let arg = &args[i];
        if end_of_opts {
            if parsed.job_file.is_none() {
                parsed.job_file = Some(arg.clone());
            }
            i += 1;
            continue;
        }
        match arg.as_str() {
            "--" => end_of_opts = true,
            "-h" | "--help" => parsed.help = true,
            "-v" | "--version" => parsed.version = true,
            "-d" | "--debug" => {}
            "-j" | "--jvm" | "-l" | "--logdir" => {
                i += 1;
                if i >= args.len() {
                    return Err(format!("Error: option '{arg}' requires an argument"));
                }
            }
            "-p" | "--params" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err(format!("Error: option '{arg}' requires an argument"));
                };
                parsed.params.push(val.clone());
            }
            "-L" | "--loglevel" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err(format!("Error: option '{arg}' requires an argument"));
                };
                parsed.log_level = Some(val.clone());
            }
            s if s.starts_with("-p") && s.len() > 2 => {
                parsed.params.push(s[2..].to_owned());
            }
            s if s.starts_with("--params=") => {
                parsed.params.push(s["--params=".len()..].to_owned());
            }
            s if s.starts_with("-L") && s.len() > 2 => {
                parsed.log_level = Some(s[2..].to_owned());
            }
            s if s.starts_with("--loglevel=") => {
                parsed.log_level = Some(s["--loglevel=".len()..].to_owned());
            }
            s if s.starts_with("-j") && s.len() > 2 => {}
            s if s.starts_with("-l") && s.len() > 2 => {}
            s if s.starts_with('-') && s != "-" => {
                return Err(format!("Unknown option: {s}"));
            }
            _ => {
                if parsed.job_file.is_none() {
                    parsed.job_file = Some(arg.clone());
                }
            }
        }
        i += 1;
    }

    Ok(parsed)
}
