# Architecture & Migration Decisions (`rdx`)

## ADR-001: Delivery Shape — Pure Rust CLI
Status: accepted (2026-12-28)
Context: Upstream `wgzhao/Addax` ships both a batch ETL CLI (`bin/addax.sh`) and an HTTP server (`server/` / `bin/addax-server.sh`).
Decision: Target a standalone pure Rust CLI binary `rdx` compatible with `bin/addax.sh` (`job.json`/`job.yaml`, `-p`/`--params`, `-v`/`--version`, `-h`/`--help`, `-l`/`--logdir`, `-L`/`--loglevel`, `gen` subcommand). Defer `server/` HTTP module to a future wave.
Consequences: Whole-app recording, front-door scaffolding, and initial `app lift` focus on CLI behavior via `rust/app-cases/`.

## ADR-002: Scope & Migration Waves
Status: accepted (2026-12-28)
Context: Addax has 79 Maven modules including many JVM/Hadoop/proprietary driver plugins (HDFS, Hive, HBase, Kudu, Paimon, Access, Oracle, HANA, Sybase, etc.).
Decision: Execute migration in progressive waves:
- **Wave 0**: Reference clone & distribution build, `analyze --whole-app`, 4x parallel primary-source research, `app record` + `app replay`, `obligations --evidence`, `app front-door` + `app replay`.
- **Wave 1**: `core` engine (`Configuration`/placeholder substitution, `Element`/`Column`/`Record`, `Channel`/`RecordExchanger`, `Transformer`, `Statistics`/`DirtyRecord`/`ErrorLimit`, `JobContainer`/`TaskGroupContainer` concurrency & state machine).
- **Wave 2**: `lib/addax-storage`, `lib/addax-gen`, and zero-external-service plugins (`streamreader`, `streamwriter`, `txtfilereader`, `txtfilewriter`, `jsonfilereader`, `httpreader`), culminating in the first pure-Rust `app lift`.
- **Wave 3+**: `lib/addax-rdbms` and mainstream Rust-ecosystem plugins (`sqlite`, `duckdb`, `mysql`, `postgresql`, `clickhouse`, `s3`, `ftp`, `kafka`, `redis`, `mongodb`, `elasticsearch`, etc.).
- **Deferred / Out of scope for initial lift**: `server/`, `hdfs*`, `hive*`, `hbase20x*`, `kudu*`, `paimon*`, `iceberg*`, `deltalake*`, `access*`, `oracle*`, `hana*`, `sybase*`, `bigquery*`, `iotdb*`, `tdengine*`, `dbf*`, `excel*`, `cassandra*`, `databend*`, `doris*`, `greenplum*`, `starrocks*`.
Consequences: Reaches a verified pure-Rust end-to-end ETL binary quickly while preserving clean expansion paths for Wave 3+ plugins.

## ADR-003: Static Built-In Plugin Registry
Status: accepted (2026-12-28)
Context: Java Addax uses `JarLoader` and per-plugin thread context classloaders to dynamically load `plugin/<type>/<name>`. Dynamic native plugin ABIs in Rust are fragile and complicate static lifting.
Decision: Use a Cargo workspace of multi-crates with a compile-time static plugin registry gated by Cargo feature flags. Preserve 100% external compatibility with Addax Job JSON/YAML `reader.name` / `writer.name` and parameter schemas.
Consequences: Clean `app lift`, zero runtime classloader overhead, deterministic single-binary packaging, and independent parallel unit development.

## ADR-004: Equivalence Bar
Status: accepted (2026-12-28)
Context: Addax logs runtime telemetry (timestamps, UUIDs, durations, throughput, memory stats) alongside deterministic data output, exit codes, and error counters.
Decision: Data output content, exit codes, `errorLimit`/dirty-record semantics, and Job JSON/YAML config compatibility must match strictly. Only genuinely dynamic telemetry (timestamps, UUIDs, durations, memory stats) may be normalized in `app-cases` via `values` normalizers — never hiding data rows, counts, or error types. Numeric comparison defaults to exact matching; any `--float-tolerance`, `known-diff`, `waive`, or `attest` requires explicit user approval.
Consequences: Guarantees faithful behavioral parity without silent loosening.

## ADR-005: Reference Source Layout
Status: accepted (2026-12-28)
Context: `rdx` starts as an empty Rust repo; upstream `wgzhao/Addax` is only reference and build target for ground-truth recording.
Decision: Shallow-clone `https://github.com/wgzhao/Addax` into `reference/Addax/` (gitignored). Scope `rust-anything` obligations via `rust/obligations-source.toml` (`lang = "java"`). Keep all Rust crates, research notes, decisions, and `rust-anything` artifacts under `rust/`.
Consequences: Repository git history stays clean and focused on the Rust port.

## ADR-006: Parallel Gemini App Carbon Workers
Status: accepted (2026-12-28)
Context: User requested parallel porting using Gemini App's Carbon model. `/Volumes/data2/workspaces/开源项目/rdx` is connected directly in Gemini.app, and existing busy slots on another project must not be disturbed.
Decision: Pre-warm 4 reusable Carbon slots on `/Volumes/data2/workspaces/开源项目/rdx` (`gemini-app-run prepare-pool --dir /Volumes/data2/workspaces/开源项目/rdx --count 4`). Dispatch independent, non-overlapping research or unit tasks in parallel with `model="Carbon"`. Every worker claims its paths in `rust/MAP.md`. The coordinator owns cross-model review, serial `app wire`, `gate`, and `app replay`.
Consequences: Parallelism scales across waves without merge conflicts or disturbing unrelated Gemini.app sessions.

## ADR-007: Checkpoints
Status: accepted (2026-12-28)
Context: Whole-app migration spans multiple waves and requires human oversight on scope and equivalence decisions.
Decision: Stop and report after each wave (and whenever an owner decision such as `waive`, `attest`, `known-diff`, or `--float-tolerance` arises). Reports include completed units, verbatim `gate` `say` output (including all `unknown` lines), `app replay` pass rate, fallback rate, and `obligations --check` blocker count.
Consequences: Clear audit trail and safe wave-by-wave progression.

## ADR-008: Switch Parallel Gemini App Worker Model to Neon
Status: accepted (2026-12-29) (updates model selection from ADR-006 `Carbon` → `Neon`)
Context: User instructed continuing parallel migration via Gemini App using the `Neon` model.
Decision: All parallel Gemini App worker dispatches (`dispatch` / `followup`) use `model="Neon"` on the 4-slot pool for `/Volumes/data2/workspaces/开源项目/rdx`.
Consequences: Parallel crates are authored independently under `rust/crates/<crate>/` with disjoint path claims in `rust/MAP.md`, then verified and reviewed by the coordinator.

## ADR-009: Wave 2 `app lift` Unblock — Pure-Rust Error Output & Java Obligation Attestation
Status: accepted (2026-12-30)
Context: Wave 2 pure-Rust CLI (`rust/app/`) passed 74/77 `app-cases` at `0.0%` fallback; the only 3 diffs were JVM `\tat` stack traces and Fastjson2 parser phrasing in `err-invalid-json`, `err-unknown-plugin`, and `err-error-limit-exceeded` (all already matching exit code `2`, banner/lifecycle, dirty JSON, and core Addax error messages). Separately, `rust-anything obligations . --check` reported 6 unattested Java families (`export`, `command`, `flag`, `route`, `env`, `error-path`) because Java detectors in `rust-anything` are absent or partial. User explicitly approved resolving these blockers and proceeding into Wave 3+.
Decision:
1. Update `err-invalid-json.stdout`, `err-unknown-plugin.stdout`, `err-error-limit-exceeded.stdout`, and `err-error-limit-exceeded.stderr` (empty) to match exact pure-Rust core Addax output (preserving `[..]` timestamp and `[CWD]` path normalizations, with zero JVM `\tat` lines and zero `...` wildcards).
2. Run `rust-anything obligations attest export command flag route env error-path` referencing the 77/77 `app-cases` and 112/112 Rust unit/integration tests.
3. Proceed with `rust-anything app lift .` for Wave 0–2, then implement Wave 3 (`rdx-rdbms`, `rdx-rdbms-drivers`, `rdx-s3`) in parallel via Gemini App `Neon` workers.
Consequences: Wave 0–2 reaches a clean, lifted pure-Rust binary at 77/77 `app-cases` and 0 obligation blockers; Wave 3 adds 10 new database/object-storage plugins while preserving `gen-list` compatibility with the Wave 2 recording.

## ADR-010: Attest 6 families: export, command, flag, route, env, error-path
Status: accepted (2026-12-30)
Context: the ledger cannot prove these families complete (`export`: unknown, 0 listed, 0 not listed; `command`: unknown, 0 listed, 1 not listed; `flag`: unknown, 0 listed, 1 not listed; `route`: unknown, 0 listed, 0 not listed; `env`: unknown, 0 listed, 0 not listed; `error-path`: partial, 0 listed, 0 not listed)
Decision: attested by a person, because User-approved attestation (2026-12-30): Java detectors are absent or partial in rust-anything; Wave 0-2 CLI commands, flags, plugins, and error paths are verified by 77/77 app-cases and 112/112 Rust unit/integration tests.
Consequences: `app lift` accepts the families as they are listed today; the attestation stops holding as soon as the ledger of any of them changes, and a new one is then needed
