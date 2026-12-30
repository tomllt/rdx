# Glossary (`Addax` Java → `rdx` Rust)

Domain terminology mapping shared across all `rdx` crates and parallel workers. Update as new units introduce terms.

| Addax (Java) | Meaning | Planned Rust Name |
| --- | --- | --- |
| `Engine` | Top-level CLI bootstrap, config loading, container dispatch | `rdx_core::engine::Engine` |
| `Configuration` | Hierarchical JSON/YAML config tree with dot/bracket path access & `${var}` interpolation | `rdx_core::config::Configuration` |
| `ConfigParser` | Merges job config, `conf/core.json`, and plugin `plugin.json` descriptors | `rdx_core::config::ConfigParser` |
| `JobContainer` | Orchestrates job lifecycle: preHandle → init → prepare → split → schedule → post → postHandle → destroy | `rdx_core::job::JobContainer` |
| `TaskGroupContainer` | Runs assigned tasks concurrently with retries, failover, and stats aggregation | `rdx_core::taskgroup::TaskGroupContainer` |
| `TaskExecutor` | Pairs one `Reader::Task` and one `Writer::Task` across a `Channel` (writer starts first) | `rdx_core::taskgroup::TaskExecutor` |
| `Column` | Typed nullable cell (`Long`, `Double`, `String`, `Date`, `Bytes`, `Bool`, `Timestamp`, `Null`, `Bad`) | `rdx_core::element::Column` |
| `Record` / `DefaultRecord` | Ordered row of `Column` values plus tracked byte size and memory size | `rdx_core::element::Record` |
| `Channel` | Bounded FIFO queue connecting reader and writer with byte/record throttling | `rdx_core::transport::Channel` |
| `RecordSender` / `RecordReceiver` | Buffered exchanger endpoints wrapping `Channel` plus transformer execution and metrics | `rdx_core::transport::{RecordSender, RecordReceiver}` |
| `TaskPluginCollector` | Collects dirty/failed records with configurable print cap (default 128, negative = unlimited) | `rdx_core::statistics::TaskPluginCollector` |
| `Transformer` | Row-level transform (`evaluate(record, params) -> Option<Record>`, `None` filters, error records dirty row) | `rdx_core::transformer::Transformer` |
| `Communication` | Task/TaskGroup/Job state machine (`WAITING`/`RUNNING`/`SUCCEEDED`/`FAILED`/`KILLED`) and counters | `rdx_core::statistics::Communication` |
| `ErrorLimit` | Job-level dirty-record threshold (`record` takes precedence over `percentage`; neither set = no check) | `rdx_core::statistics::ErrorLimit` |
| `Reader::Job` / `Reader::Task` | Source plugin job splitter and per-task record producer | `rdx_core::spi::{ReaderJob, ReaderTask}` |
| `Writer::Job` / `Writer::Task` | Sink plugin job splitter and per-task record consumer | `rdx_core::spi::{WriterJob, WriterTask}` |
| `PluginRegistry` | Static compile-time replacement for Java `JarLoader` | `rdx_app::registry::PluginRegistry` |
| `addax-gen` | Template generator CLI (`gen -r/-w/-l`) | `rdx_gen` |
| `addax-storage` | Shared text/CSV/compression reader & writer utilities | `rdx_storage` |
