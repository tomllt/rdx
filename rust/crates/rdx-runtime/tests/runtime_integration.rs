//! Integration and unit test suite for `rdx-runtime` covering full JobContainer/Engine
//! lifecycle, multi-channel splits, 1:1 split mismatch, ErrorLimit enforcement,
//! transformer pipeline accounting, MemoryChannel backpressure & interrupt shutdown,
//! JobAssignUtil fair striping, failover retries, and Addax log/banner/summary formatting.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use rdx_config::Configuration;
use rdx_core_types::{AddaxException, ErrorCode};
use rdx_element::{Column, DefaultRecord, RecordItem};
use rdx_runtime::{
    BufferedRecordExchanger, ChannelConfig, Communication, Engine, ErrorRecordChecker,
    JobAssignUtil, LOAD_BALANCE_RESOURCE_MARK, LogLevel, MemoryChannel, PluginContext,
    PluginRegistry, ReaderJob, ReaderTask, RecordReceiver, RecordSender, RuntimeLogger,
    RuntimeResult, StdoutPluginCollector, SummaryStats, TaskConfig, TaskPluginCollector, WriterJob,
    WriterTask, format_banner, format_stats_line, format_summary_table, format_unit_time,
};
use serde_json::json;

// ---------------------------------------------------------------------------
// Shared Log Capture Buffer
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct SharedBuf(Arc<Mutex<Vec<u8>>>);

impl SharedBuf {
    fn as_string(&self) -> String {
        let guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        String::from_utf8_lossy(&guard).into_owned()
    }
}

impl Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut guard = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Mock Reader & Writer Plugins
// ---------------------------------------------------------------------------

#[derive(Default)]
struct LifecycleState {
    events: Mutex<Vec<String>>,
    written_rows: Mutex<Vec<Vec<Option<String>>>>,
    post_messages: Mutex<HashMap<String, Vec<String>>>,
}

impl LifecycleState {
    fn push_event(&self, name: &str) {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(name.to_owned());
    }

    fn events(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn written_rows(&self) -> Vec<Vec<Option<String>>> {
        self.written_rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn post_messages(&self) -> HashMap<String, Vec<String>> {
        self.post_messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

struct MockReaderJob {
    state: Arc<LifecycleState>,
    split_count: Option<usize>,
    rows_per_slice: usize,
    fail_on_prepare: bool,
}

impl ReaderJob for MockReaderJob {
    fn init(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        self.state.push_event("reader.job.init");
        Ok(())
    }

    fn pre_check(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        self.state.push_event("reader.job.pre_check");
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        self.state.push_event("reader.job.prepare");
        if self.fail_on_prepare {
            return Err(AddaxException::new(
                ErrorCode::ExecuteFail,
                "Simulated reader prepare failure",
            ));
        }
        Ok(())
    }

    fn split(&mut self, advice_number: usize) -> RuntimeResult<Vec<Configuration>> {
        self.state.push_event("reader.job.split");
        let n = self.split_count.unwrap_or(advice_number);
        let mut out = Vec::with_capacity(n);
        for slice_id in 0..n {
            out.push(Configuration::from_value(json!({
                "sliceId": slice_id,
                "rows": self.rows_per_slice,
            })));
        }
        Ok(out)
    }

    fn post(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        self.state.push_event("reader.job.post");
        let msgs = ctx.job_plugin_collector.get_messages();
        *self
            .state
            .post_messages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = msgs;
        Ok(())
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        self.state.push_event("reader.job.destroy");
        Ok(())
    }
}

struct MockReaderTask {
    slice_id: usize,
    rows: usize,
    collector: Option<Arc<dyn TaskPluginCollector>>,
}

impl ReaderTask for MockReaderTask {
    fn init(
        &mut self,
        task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        self.slice_id =
            usize::try_from(task_conf.get_int_or("sliceId", 0).unwrap_or(0)).unwrap_or(0);
        self.rows = usize::try_from(task_conf.get_int_or("rows", 0).unwrap_or(0)).unwrap_or(0);
        self.collector = Some(collector);
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        if let Some(c) = &self.collector {
            c.collect_message("slice", &format!("slice-{}", self.slice_id));
        }
        for i in 0..self.rows {
            let mut rec = sender.create_record();
            rec.add_column(Column::from_string(Some(format!(
                "s{}-r{i}",
                self.slice_id
            ))));
            rec.add_column(Column::from_i64(Some(i64::try_from(i).unwrap_or(0))));
            sender.send_to_writer(rec)?;
        }
        Ok(())
    }
}

struct MockWriterJob {
    state: Arc<LifecycleState>,
    override_split_count: Option<usize>,
}

impl WriterJob for MockWriterJob {
    fn init(&mut self, ctx: &PluginContext) -> RuntimeResult<()> {
        assert_eq!(ctx.peer_plugin_name.as_deref(), Some("mockreader"));
        self.state.push_event("writer.job.init");
        Ok(())
    }

    fn pre_check(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        self.state.push_event("writer.job.pre_check");
        Ok(())
    }

    fn prepare(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        self.state.push_event("writer.job.prepare");
        Ok(())
    }

    fn split(&mut self, mandatory_number: usize) -> RuntimeResult<Vec<Configuration>> {
        self.state.push_event("writer.job.split");
        let n = self.override_split_count.unwrap_or(mandatory_number);
        Ok((0..n)
            .map(|i| Configuration::from_value(json!({ "writerSlice": i })))
            .collect())
    }

    fn post(&mut self, _ctx: &PluginContext) -> RuntimeResult<()> {
        self.state.push_event("writer.job.post");
        Ok(())
    }

    fn destroy(&mut self) -> RuntimeResult<()> {
        self.state.push_event("writer.job.destroy");
        Ok(())
    }
}

struct MockWriterTask {
    state: Arc<LifecycleState>,
    collector: Option<Arc<dyn TaskPluginCollector>>,
    dirty_every_record: bool,
    fail_over_attempts: Option<Arc<AtomicUsize>>,
}

impl WriterTask for MockWriterTask {
    fn init(
        &mut self,
        _task_conf: &Configuration,
        collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        self.collector = Some(collector);
        Ok(())
    }

    fn start_write(&mut self, receiver: &mut dyn RecordReceiver) -> RuntimeResult<()> {
        if let Some(attempts) = &self.fail_over_attempts {
            let attempt = attempts.fetch_add(1, Ordering::AcqRel);
            if attempt == 0 {
                if let Some(c) = &self.collector {
                    let mut dirty = DefaultRecord::new();
                    dirty.add_column(Column::from_string(Some("transient-dirty".to_owned())));
                    c.collect_dirty_record_with_msg(
                        Some(&dirty),
                        None,
                        Some("transient error before failover"),
                    )?;
                }
                return Err(AddaxException::new(
                    ErrorCode::ExecuteFail,
                    "Transient writer failure on attempt 1",
                ));
            }
        }

        let mut local_rows = Vec::new();
        while let Some(rec) = receiver.get_from_reader()? {
            if self.dirty_every_record {
                if let Some(c) = &self.collector {
                    let ex = AddaxException::new(ErrorCode::ExecuteFail, "Simulated dirty row");
                    c.collect_dirty_record_with_msg(Some(&rec), Some(&ex), Some("bad sink row"))?;
                }
                continue;
            }
            let mut row = Vec::with_capacity(rec.column_number());
            for i in 0..rec.column_number() {
                let s = rec
                    .get_column(i)
                    .and_then(|col| col.as_string().ok().flatten());
                row.push(s);
            }
            local_rows.push(row);
        }

        self.state
            .written_rows
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend(local_rows);
        Ok(())
    }

    fn support_fail_over(&self) -> bool {
        self.fail_over_attempts.is_some()
    }
}

fn build_mock_registry(state: Arc<LifecycleState>, rows_per_slice: usize) -> PluginRegistry {
    let mut registry = PluginRegistry::new();
    let r_state = Arc::clone(&state);
    registry.register_reader(
        "mockreader",
        move || {
            Box::new(MockReaderJob {
                state: Arc::clone(&r_state),
                split_count: None,
                rows_per_slice,
                fail_on_prepare: false,
            })
        },
        || {
            Box::new(MockReaderTask {
                slice_id: 0,
                rows: 0,
                collector: None,
            })
        },
    );

    let w_state = Arc::clone(&state);
    let wt_state = Arc::clone(&state);
    registry.register_writer(
        "mockwriter",
        move || {
            Box::new(MockWriterJob {
                state: Arc::clone(&w_state),
                override_split_count: None,
            })
        },
        move || {
            Box::new(MockWriterTask {
                state: Arc::clone(&wt_state),
                collector: None,
                dirty_every_record: false,
                fail_over_attempts: None,
            })
        },
    );
    registry
}

// ---------------------------------------------------------------------------
// 1. Full Lifecycle, Hook Ordering, JobPluginCollector, dryRun, and destroy-on-error
// ---------------------------------------------------------------------------

#[test]
fn test_full_lifecycle_hook_order_and_messages() -> RuntimeResult<()> {
    let state = Arc::new(LifecycleState::default());
    let registry = build_mock_registry(Arc::clone(&state), 5);
    let buf = SharedBuf::default();
    let logger = RuntimeLogger::writer(buf.clone(), LogLevel::Info);
    let engine = Engine::with_logger(logger).with_version("6.0.9");

    let job_json = r#"{
        "job": {
            "setting": {
                "speed": { "channel": 1 },
                "errorLimit": { "record": 0 }
            },
            "content": {
                "reader": {
                    "name": "mockreader",
                    "parameter": { "password": "top-secret-password" }
                },
                "writer": {
                    "name": "mockwriter",
                    "parameter": {}
                }
            }
        }
    }"#;

    let report = engine.run_job_str(job_json, false, &HashMap::new(), &registry)?;

    assert_eq!(report.summary.total_read_records, 5);
    assert_eq!(report.summary.total_error_records, 0);
    assert_eq!(state.written_rows().len(), 5);

    // Exact hook ordering: init R->W, prepare R->W, split R->W, post W->R, destroy W->R.
    assert_eq!(
        state.events(),
        vec![
            "reader.job.init",
            "writer.job.init",
            "reader.job.prepare",
            "writer.job.prepare",
            "reader.job.split",
            "writer.job.split",
            "writer.job.post",
            "reader.job.post",
            "writer.job.destroy",
            "reader.job.destroy",
        ]
    );

    // Task message propagated to Job::post via JobPluginCollector.
    let msgs = state.post_messages();
    assert_eq!(msgs.get("slice"), Some(&vec!["slice-0".to_owned()]));

    // Log output contains banner, masked password, lifecycle lines, and summary table.
    let log_out = buf.as_string();
    assert!(log_out.contains(":: Addax version ::    (v6.0.9)"));
    assert!(log_out.contains("\"password\":\"*****\""));
    assert!(!log_out.contains("top-secret-password"));
    assert!(log_out.contains("The jobContainer begins to process the job."));
    assert!(log_out.contains("Job set Channel-Number to 1 channel(s)."));
    assert!(log_out.contains("Job start  at             :"));
    assert!(log_out.contains("Number of rec             :"));
    Ok(())
}

#[test]
fn test_dry_run_executes_pre_check_and_skips_transfer() -> RuntimeResult<()> {
    let state = Arc::new(LifecycleState::default());
    let registry = build_mock_registry(Arc::clone(&state), 10);
    let engine = Engine::with_logger(RuntimeLogger::silent());

    let job_json = r#"{
        "job": {
            "setting": { "dryRun": true },
            "content": {
                "reader": { "name": "mockreader", "parameter": {} },
                "writer": { "name": "mockwriter", "parameter": {} }
            }
        }
    }"#;

    let report = engine.run_job_str(job_json, false, &HashMap::new(), &registry)?;
    assert_eq!(report.summary.total_read_records, 0);
    assert!(state.written_rows().is_empty());
    assert_eq!(
        state.events(),
        vec![
            "reader.job.init",
            "writer.job.init",
            "reader.job.pre_check",
            "writer.job.pre_check",
            "writer.job.destroy",
            "reader.job.destroy",
        ]
    );
    Ok(())
}

#[test]
fn test_destroy_always_runs_on_prepare_failure() {
    let state = Arc::new(LifecycleState::default());
    let mut registry = PluginRegistry::new();
    let r_state = Arc::clone(&state);
    registry.register_reader(
        "mockreader",
        move || {
            Box::new(MockReaderJob {
                state: Arc::clone(&r_state),
                split_count: None,
                rows_per_slice: 1,
                fail_on_prepare: true,
            })
        },
        || {
            Box::new(MockReaderTask {
                slice_id: 0,
                rows: 0,
                collector: None,
            })
        },
    );
    let w_state = Arc::clone(&state);
    let wt_state = Arc::clone(&state);
    registry.register_writer(
        "mockwriter",
        move || {
            Box::new(MockWriterJob {
                state: Arc::clone(&w_state),
                override_split_count: None,
            })
        },
        move || {
            Box::new(MockWriterTask {
                state: Arc::clone(&wt_state),
                collector: None,
                dirty_every_record: false,
                fail_over_attempts: None,
            })
        },
    );

    let engine = Engine::with_logger(RuntimeLogger::silent());
    let job_json = r#"{
        "job": {
            "content": {
                "reader": { "name": "mockreader", "parameter": {} },
                "writer": { "name": "mockwriter", "parameter": {} }
            }
        }
    }"#;

    let res = engine.run_job_str(job_json, false, &HashMap::new(), &registry);
    assert!(matches!(res, Err(e) if e.error_code() == ErrorCode::ExecuteFail));
    assert_eq!(
        state.events(),
        vec![
            "reader.job.init",
            "writer.job.init",
            "reader.job.prepare",
            "writer.job.destroy",
            "reader.job.destroy",
        ]
    );
}

// ---------------------------------------------------------------------------
// 2. Multi-Channel Split & Speed-Based Channel Calculation
// ---------------------------------------------------------------------------

#[test]
fn test_multi_channel_split_across_multiple_task_groups() -> RuntimeResult<()> {
    let state = Arc::new(LifecycleState::default());
    let registry = build_mock_registry(Arc::clone(&state), 25);
    let engine = Engine::with_logger(RuntimeLogger::silent());

    // 4 channels total, 2 channels per taskGroup -> 2 taskGroups, 4 tasks, 100 rows total.
    let job_json = r#"{
        "core": {
            "container": {
                "taskGroup": { "channel": 2, "sleepInterval": 5 },
                "job": { "sleepInterval": 10 }
            }
        },
        "job": {
            "setting": {
                "speed": { "channel": 4 }
            },
            "content": {
                "reader": { "name": "mockreader", "parameter": {} },
                "writer": { "name": "mockwriter", "parameter": {} }
            }
        }
    }"#;

    let report = engine.run_job_str(job_json, false, &HashMap::new(), &registry)?;
    assert_eq!(report.summary.total_read_records, 100);
    assert_eq!(report.communication.write_succeed_records(), 100);
    assert_eq!(state.written_rows().len(), 100);

    let msgs = state.post_messages();
    let mut slices = msgs.get("slice").cloned().unwrap_or_default();
    slices.sort();
    assert_eq!(slices, vec!["slice-0", "slice-1", "slice-2", "slice-3"]);
    Ok(())
}

#[test]
fn test_speed_limit_requires_positive_channel_limit() {
    let state = Arc::new(LifecycleState::default());
    let registry = build_mock_registry(state, 1);
    let engine = Engine::with_logger(RuntimeLogger::silent());

    // Global byte speed set, per-channel byte speed still -1 -> ConfigError.
    let job_json = r#"{
        "job": {
            "setting": {
                "speed": { "byte": 1048576 }
            },
            "content": {
                "reader": { "name": "mockreader", "parameter": {} },
                "writer": { "name": "mockwriter", "parameter": {} }
            }
        }
    }"#;

    let res = engine.run_job_str(job_json, false, &HashMap::new(), &registry);
    assert!(matches!(
        res,
        Err(e) if e.error_code() == ErrorCode::ConfigError
            && e.message().contains("bps value of a single channel")
    ));
}

// ---------------------------------------------------------------------------
// 3. 1:1 Split Mismatch & Empty Split Failures
// ---------------------------------------------------------------------------

#[test]
fn test_split_mismatch_and_empty_split_fail() {
    // 3a: Reader 3 vs Writer 2 -> ConfigError
    let state = Arc::new(LifecycleState::default());
    let mut registry = PluginRegistry::new();
    let r_state = Arc::clone(&state);
    registry.register_reader(
        "mockreader",
        move || {
            Box::new(MockReaderJob {
                state: Arc::clone(&r_state),
                split_count: Some(3),
                rows_per_slice: 1,
                fail_on_prepare: false,
            })
        },
        || {
            Box::new(MockReaderTask {
                slice_id: 0,
                rows: 0,
                collector: None,
            })
        },
    );
    let w_state = Arc::clone(&state);
    let wt_state = Arc::clone(&state);
    registry.register_writer(
        "mockwriter",
        move || {
            Box::new(MockWriterJob {
                state: Arc::clone(&w_state),
                override_split_count: Some(2),
            })
        },
        move || {
            Box::new(MockWriterTask {
                state: Arc::clone(&wt_state),
                collector: None,
                dirty_every_record: false,
                fail_over_attempts: None,
            })
        },
    );

    let engine = Engine::with_logger(RuntimeLogger::silent());
    let job_json = r#"{
        "job": {
            "content": {
                "reader": { "name": "mockreader", "parameter": {} },
                "writer": { "name": "mockwriter", "parameter": {} }
            }
        }
    }"#;

    let res = engine.run_job_str(job_json, false, &HashMap::new(), &registry);
    assert!(matches!(
        res,
        Err(e) if e.error_code() == ErrorCode::ConfigError
            && e.message() == "Number of reader tasks (3) does not match writer tasks (2)"
    ));

    // 3b: Reader returns 0 splits -> ExecuteFail
    let state2 = Arc::new(LifecycleState::default());
    let mut registry2 = PluginRegistry::new();
    let r_state2 = Arc::clone(&state2);
    registry2.register_reader(
        "mockreader",
        move || {
            Box::new(MockReaderJob {
                state: Arc::clone(&r_state2),
                split_count: Some(0),
                rows_per_slice: 1,
                fail_on_prepare: false,
            })
        },
        || {
            Box::new(MockReaderTask {
                slice_id: 0,
                rows: 0,
                collector: None,
            })
        },
    );
    let w_state2 = Arc::clone(&state2);
    let wt_state2 = Arc::clone(&state2);
    registry2.register_writer(
        "mockwriter",
        move || {
            Box::new(MockWriterJob {
                state: Arc::clone(&w_state2),
                override_split_count: None,
            })
        },
        move || {
            Box::new(MockWriterTask {
                state: Arc::clone(&wt_state2),
                collector: None,
                dirty_every_record: false,
                fail_over_attempts: None,
            })
        },
    );

    let res2 = engine.run_job_str(job_json, false, &HashMap::new(), &registry2);
    assert!(matches!(
        res2,
        Err(e) if e.error_code() == ErrorCode::ExecuteFail
            && e.message().contains("reader's job cannot be less than or equal to zero")
    ));
}

// ---------------------------------------------------------------------------
// 4. ErrorLimit Record & Percentage Checks (Unit + Live Abort)
// ---------------------------------------------------------------------------

#[test]
fn test_error_limit_precedence_and_percentage() -> RuntimeResult<()> {
    // Neither configured -> unlimited
    let unlimited = ErrorRecordChecker::new(None, None)?;
    let comm = Communication::new();
    comm.add_read_succeed_records(10);
    comm.add_read_failed_records(100);
    unlimited.check_limit(&comm)?;

    // Record limit takes precedence over percentage limit
    let rec_checker = ErrorRecordChecker::new(Some(2), Some(0.01))?;
    let comm2 = Communication::new();
    comm2.add_read_succeed_records(10);
    comm2.add_read_failed_records(2);
    rec_checker.check_limit(&comm2)?; // 2 <= 2 passes even though 2/12 > 0.01
    comm2.add_read_failed_records(1);
    let err = rec_checker.check_limit(&comm2);
    assert!(matches!(
        err,
        Err(e) if e.error_code() == ErrorCode::OverLimitError
            && e.message().contains("dirty data records")
            && e.message().contains("The limit is [2] records")
    ));

    // Percentage limit only
    let pct_checker = ErrorRecordChecker::new(None, Some(0.25))?;
    let comm3 = Communication::new();
    comm3.add_read_succeed_records(3);
    comm3.add_read_failed_records(1); // 1/4 = 0.25 -> ok
    pct_checker.check_limit(&comm3)?;
    comm3.add_read_failed_records(1); // 2/5 = 0.40 > 0.25 -> OverLimitError
    let err_pct = pct_checker.check_limit(&comm3);
    assert!(matches!(
        err_pct,
        Err(e) if e.error_code() == ErrorCode::OverLimitError
            && e.message().contains("percentage")
    ));
    Ok(())
}

#[test]
fn test_error_limit_live_abort_in_engine() {
    let state = Arc::new(LifecycleState::default());
    let mut registry = PluginRegistry::new();
    let r_state = Arc::clone(&state);
    registry.register_reader(
        "mockreader",
        move || {
            Box::new(MockReaderJob {
                state: Arc::clone(&r_state),
                split_count: Some(1),
                rows_per_slice: 10,
                fail_on_prepare: false,
            })
        },
        || {
            Box::new(MockReaderTask {
                slice_id: 0,
                rows: 0,
                collector: None,
            })
        },
    );
    let w_state = Arc::clone(&state);
    let wt_state = Arc::clone(&state);
    registry.register_writer(
        "mockwriter",
        move || {
            Box::new(MockWriterJob {
                state: Arc::clone(&w_state),
                override_split_count: None,
            })
        },
        move || {
            Box::new(MockWriterTask {
                state: Arc::clone(&wt_state),
                collector: None,
                dirty_every_record: true,
                fail_over_attempts: None,
            })
        },
    );

    let engine = Engine::with_logger(RuntimeLogger::silent());
    let job_json = r#"{
        "core": {
            "container": {
                "taskGroup": { "sleepInterval": 5 },
                "job": { "sleepInterval": 10 }
            }
        },
        "job": {
            "setting": {
                "errorLimit": { "record": 2 }
            },
            "content": {
                "reader": { "name": "mockreader", "parameter": {} },
                "writer": { "name": "mockwriter", "parameter": {} }
            }
        }
    }"#;

    let res = engine.run_job_str(job_json, false, &HashMap::new(), &registry);
    assert!(matches!(res, Err(e) if e.error_code() == ErrorCode::OverLimitError));
}

// ---------------------------------------------------------------------------
// 5. Transformer Pipeline Pass / Filter / Dirty-Record Accounting
// ---------------------------------------------------------------------------

struct CustomRowsReaderTask {
    rows: Vec<(&'static str, &'static str)>,
}

impl ReaderTask for CustomRowsReaderTask {
    fn init(
        &mut self,
        _task_conf: &Configuration,
        _collector: Arc<dyn TaskPluginCollector>,
    ) -> RuntimeResult<()> {
        Ok(())
    }

    fn start_read(&mut self, sender: &mut dyn RecordSender) -> RuntimeResult<()> {
        for &(k, v) in &self.rows {
            let mut rec = sender.create_record();
            rec.add_column(Column::from_string(Some(k.to_owned())));
            rec.add_column(Column::from_string(Some(v.to_owned())));
            sender.send_to_writer(rec)?;
        }
        Ok(())
    }
}

#[test]
fn test_transformer_pipeline_pass_filter_and_dirty_accounting() -> RuntimeResult<()> {
    let state = Arc::new(LifecycleState::default());
    let mut registry = PluginRegistry::new();
    let r_state = Arc::clone(&state);
    registry.register_reader(
        "mockreader",
        move || {
            Box::new(MockReaderJob {
                state: Arc::clone(&r_state),
                split_count: Some(1),
                rows_per_slice: 0,
                fail_on_prepare: false,
            })
        },
        || {
            Box::new(CustomRowsReaderTask {
                rows: vec![
                    ("drop", "10"),     // filtered by dx_filter
                    ("a", "10"),        // passes: padded to "000a", mapped 10+5 = 15
                    ("b", "not_a_num"), // dirty in dx_map
                    ("c", "20"),        // passes: padded to "000c", mapped 20+5 = 25
                ],
            })
        },
    );
    let w_state = Arc::clone(&state);
    let wt_state = Arc::clone(&state);
    registry.register_writer(
        "mockwriter",
        move || {
            Box::new(MockWriterJob {
                state: Arc::clone(&w_state),
                override_split_count: None,
            })
        },
        move || {
            Box::new(MockWriterTask {
                state: Arc::clone(&wt_state),
                collector: None,
                dirty_every_record: false,
                fail_over_attempts: None,
            })
        },
    );

    let engine = Engine::with_logger(RuntimeLogger::silent());
    let job_json = r#"{
        "core": {
            "container": {
                "taskGroup": { "sleepInterval": 5 },
                "job": { "sleepInterval": 10 }
            }
        },
        "job": {
            "setting": {
                "errorLimit": { "record": 5 }
            },
            "content": {
                "reader": { "name": "mockreader", "parameter": {} },
                "writer": { "name": "mockwriter", "parameter": {} },
                "transformer": [
                    { "name": "dx_filter", "parameter": { "idx": 0, "operator": "=", "expr": "drop" } },
                    { "name": "dx_pad", "parameter": { "idx": 0, "flag": "l", "length": 4, "chr": "0" } },
                    { "name": "dx_map", "parameter": { "idx": 1, "operator": "+", "value": "5" } }
                ]
            }
        }
    }"#;

    let report = engine.run_job_str(job_json, false, &HashMap::new(), &registry)?;
    assert_eq!(report.summary.transformer_succeed_records, 2);
    assert_eq!(report.summary.transformer_filter_records, 1);
    assert_eq!(report.summary.transformer_failed_records, 1);
    assert_eq!(report.summary.total_error_records, 1);

    let written = state.written_rows();
    assert_eq!(
        written,
        vec![
            vec![Some("000a".to_owned()), Some("15".to_owned())],
            vec![Some("000c".to_owned()), Some("25".to_owned())],
        ]
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// 6. Channel Backpressure, Oversize Guard & Interrupt Shutdown
// ---------------------------------------------------------------------------

#[test]
fn test_channel_backpressure_oversize_and_interrupt() -> RuntimeResult<()> {
    // 6a: Tiny capacity=2 concurrent producer/consumer transfers 50 records cleanly.
    let comm = Arc::new(Communication::new());
    let cfg = ChannelConfig {
        capacity: 2,
        byte_capacity: 4096,
        buffer_size: 4,
        byte_speed: -1,
        record_speed: -1,
        flow_control_interval_ms: 1000,
    };
    let channel = Arc::new(MemoryChannel::new(cfg, Arc::clone(&comm)));
    let prod_ch = Arc::clone(&channel);

    let producer = thread::spawn(move || -> RuntimeResult<()> {
        for i in 0..50_i64 {
            let mut rec = DefaultRecord::new();
            rec.add_column(Column::from_i64(Some(i)));
            prod_ch.push(rec)?;
        }
        prod_ch.push_terminate()?;
        Ok(())
    });

    let mut received = Vec::new();
    let mut batch = Vec::new();
    loop {
        channel.pull_all(&mut batch)?;
        let mut done = false;
        for item in batch.drain(..) {
            match item {
                RecordItem::Data(r) => received.push(r),
                RecordItem::Terminate(_) => {
                    done = true;
                    break;
                }
            }
        }
        if done {
            break;
        }
    }

    let prod_res = producer
        .join()
        .map_err(|_| AddaxException::new(ErrorCode::RuntimeError, "producer thread panicked"))?;
    prod_res?;
    assert_eq!(received.len(), 50);

    // 6b: Oversize record guard returns OverLimitError.
    let tiny_comm = Arc::new(Communication::new());
    let tiny_cfg = ChannelConfig {
        capacity: 4,
        byte_capacity: 16,
        buffer_size: 2,
        byte_speed: -1,
        record_speed: -1,
        flow_control_interval_ms: 1000,
    };
    let tiny_channel = Arc::new(MemoryChannel::new(tiny_cfg, Arc::clone(&tiny_comm)));
    let collector: Arc<dyn TaskPluginCollector> = Arc::new(StdoutPluginCollector::new(
        rdx_core_types::PluginType::Reader,
        Arc::clone(&tiny_comm),
        10,
        None,
        None,
        RuntimeLogger::silent(),
    ));
    let mut exchanger = BufferedRecordExchanger::new(tiny_channel, collector);
    let mut big_rec = DefaultRecord::new();
    big_rec.add_column(Column::from_string(Some("x".repeat(100))));
    let oversize_err = exchanger.send_to_writer(big_rec);
    assert!(matches!(
        oversize_err,
        Err(e) if e.error_code() == ErrorCode::OverLimitError
    ));

    // 6c: Interrupt wakes a blocked consumer with ShutDownTask.
    let block_comm = Arc::new(Communication::new());
    let block_ch = Arc::new(MemoryChannel::new(ChannelConfig::default(), block_comm));
    let ch_for_waiter = Arc::clone(&block_ch);
    let waiter = thread::spawn(move || -> RuntimeResult<()> {
        let mut buf = Vec::new();
        ch_for_waiter.pull_all(&mut buf)
    });
    thread::sleep(Duration::from_millis(20));
    block_ch.interrupt();
    let waiter_res = waiter
        .join()
        .map_err(|_| AddaxException::new(ErrorCode::RuntimeError, "waiter thread panicked"))?;
    assert!(matches!(
        waiter_res,
        Err(e) if e.error_code() == ErrorCode::ShutDownTask
    ));
    Ok(())
}

// ---------------------------------------------------------------------------
// 7. JobAssignUtil Fair Round-Robin Resource-Mark Striping & Channel Quotas
// ---------------------------------------------------------------------------

#[test]
fn test_job_assign_util_fair_striping_and_quotas() -> RuntimeResult<()> {
    let base_conf = Configuration::new_default();
    let marks = ["db_a", "db_a", "db_a", "db_a", "db_b", "db_b"];
    let tasks: Vec<TaskConfig> = marks
        .iter()
        .enumerate()
        .map(|(task_id, mark)| TaskConfig {
            task_id,
            reader_name: "mockreader".to_owned(),
            reader_parameter: Configuration::from_value(json!({
                LOAD_BALANCE_RESOURCE_MARK: mark,
            })),
            writer_name: "mockwriter".to_owned(),
            writer_parameter: Configuration::new_default(),
            transformers: Vec::new(),
        })
        .collect();

    // 3 channels, 2 channels/TG -> 2 task groups with quotas [2, 1].
    let groups = JobAssignUtil::assign_fairly(&base_conf, &tasks, 3, 2)?;
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].channel_number, 2);
    assert_eq!(groups[1].channel_number, 1);

    // Column-major order: [db_a(0), db_b(4), db_a(1), db_b(5), db_a(2), db_a(3)]
    // Round-robin into 2 groups -> group 0 gets [0, 1, 2], group 1 gets [4, 5, 3].
    let g0_ids: Vec<usize> = groups[0].tasks.iter().map(|t| t.task_id).collect();
    let g1_ids: Vec<usize> = groups[1].tasks.iter().map(|t| t.task_id).collect();
    assert_eq!(g0_ids, vec![0, 1, 2]);
    assert_eq!(g1_ids, vec![4, 5, 3]);
    Ok(())
}

// ---------------------------------------------------------------------------
// 8. Failover Retry & Exact Logger Banner / Stats / Summary Formatting
// ---------------------------------------------------------------------------

#[test]
fn test_failover_retry_discards_failed_attempt_errors() -> RuntimeResult<()> {
    let state = Arc::new(LifecycleState::default());
    let attempts = Arc::new(AtomicUsize::new(0));
    let mut registry = PluginRegistry::new();

    let r_state = Arc::clone(&state);
    registry.register_reader(
        "mockreader",
        move || {
            Box::new(MockReaderJob {
                state: Arc::clone(&r_state),
                split_count: Some(1),
                rows_per_slice: 4,
                fail_on_prepare: false,
            })
        },
        || {
            Box::new(MockReaderTask {
                slice_id: 0,
                rows: 0,
                collector: None,
            })
        },
    );

    let w_state = Arc::clone(&state);
    let wt_state = Arc::clone(&state);
    let wt_attempts = Arc::clone(&attempts);
    registry.register_writer(
        "mockwriter",
        move || {
            Box::new(MockWriterJob {
                state: Arc::clone(&w_state),
                override_split_count: None,
            })
        },
        move || {
            Box::new(MockWriterTask {
                state: Arc::clone(&wt_state),
                collector: None,
                dirty_every_record: false,
                fail_over_attempts: Some(Arc::clone(&wt_attempts)),
            })
        },
    );

    let engine = Engine::with_logger(RuntimeLogger::silent());
    let job_json = r#"{
        "core": {
            "container": {
                "task": {
                    "failOver": {
                        "maxRetryTimes": 2,
                        "retryIntervalInMsec": 10
                    }
                },
                "taskGroup": { "sleepInterval": 5 },
                "job": { "sleepInterval": 10 }
            }
        },
        "job": {
            "setting": {
                "errorLimit": { "record": 1 }
            },
            "content": {
                "reader": { "name": "mockreader", "parameter": {} },
                "writer": { "name": "mockwriter", "parameter": {} }
            }
        }
    }"#;

    let report = engine.run_job_str(job_json, false, &HashMap::new(), &registry)?;
    assert_eq!(attempts.load(Ordering::Acquire), 2);
    assert_eq!(report.summary.total_read_records, 4);
    assert_eq!(report.summary.total_error_records, 0);
    assert_eq!(state.written_rows().len(), 4);
    Ok(())
}

#[test]
fn test_exact_banner_log_line_stats_and_summary_table() {
    let banner = format_banner("6.0.9");
    let expected_banner = concat!(
        "\n",
        "  ___      _     _            \n",
        " / _ \\    | |   | |           \n",
        "/ /_\\ \\ __| | __| | __ ___  __\n",
        "|  _  |/ _` |/ _` |/ _` \\ \\/ /\n",
        "| | | | (_| | (_| | (_| |>  < \n",
        "\\_| |_/\\__,_|\\__,_|\\__,_/_/\\_\\\n",
        ":: Addax version ::    (v6.0.9)"
    );
    assert_eq!(banner, expected_banner);

    let log_line = RuntimeLogger::format_line(
        "2026-04-21 10:15:32.226",
        "main",
        LogLevel::Info,
        "JobContainer",
        "Job set Channel-Number to 1 channel(s).",
    );
    assert_eq!(
        log_line,
        "2026-04-21 10:15:32.226 [        main] INFO  JobContainer         - Job set Channel-Number to 1 channel(s)."
    );

    assert_eq!(format_unit_time(0), "0.000s");
    assert_eq!(format_unit_time(1_234_567_000_000), "1,234.567s");

    let comm = Communication::new();
    comm.add_read_succeed_records(5);
    comm.add_read_succeed_bytes(175);
    comm.set_byte_speed(175);
    comm.set_record_speed(5);
    comm.set_percentage(1.0);
    assert_eq!(
        format_stats_line(&comm),
        "Total 5 records, 175 bytes | Speed 175B/s, 5 records/s | Error 0 records, 0 bytes |  All Task WaitWriterTime 0.000s |  All Task WaitReaderTime 0.000s | Percentage 100.00%"
    );

    let summary = SummaryStats {
        start_timestamp_ms: 1_700_000_000_000,
        end_timestamp_ms: 1_700_000_000_000,
        total_costs_secs: 0,
        total_bytes: 175,
        byte_speed_per_sec: 175,
        record_speed_per_sec: 5,
        total_read_records: 5,
        total_error_records: 0,
        transformer_succeed_records: 0,
        transformer_failed_records: 0,
        transformer_filter_records: 0,
    };
    let table = format_summary_table(&summary);
    assert!(table.contains("Job took secs             :                  0s\n"));
    assert!(table.contains("Total   bytes             :                 175\n"));
    assert!(table.contains("Average   bps             :              175B/s\n"));
    assert!(table.contains("Average   rps             :              5rec/s\n"));
    assert!(table.contains("Number of rec             :                   5\n"));
    assert!(table.contains("Failed record             :                   0\n"));
    assert!(!table.contains("Transformer success rec"));
}
