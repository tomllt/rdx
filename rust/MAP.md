# Migration Map (`rdx` — Rust port of `wgzhao/Addax`)

## Goal
Build a standalone pure Rust CLI (`rdx`) reproducing `wgzhao/Addax`'s core ETL engine and Wave 2 plugins via `rust-anything` ground-truth recording, parallel Gemini App Carbon workers, unit gating, front-door wiring, and `app lift`.

## ADR Index (`rust/DECISIONS.md`)
- `ADR-001`: Delivery shape — pure Rust CLI (`rdx`)
- `ADR-002`: Scope & migration waves (Wave 0–2 → initial `app lift`; Wave 3+ plugins later)
- `ADR-003`: Static built-in plugin registry (Cargo workspace + feature flags)
- `ADR-004`: Equivalence bar (strict data/exit-code/errorLimit; normalize dynamic telemetry only)
- `ADR-005`: Reference source layout (`reference/Addax/`, gitignored)
- `ADR-006`: Parallel Gemini App Carbon workers (4 slots on `/Volumes/data2/workspaces/开源项目/rdx`)
- `ADR-007`: Wave-by-wave checkpoints
- `ADR-008`: Switch parallel Gemini App worker model from `Carbon` to `Neon` (2026-12-29)
- `ADR-009`: Wave 2 `app lift` unblock — pure-Rust error outputs for 3 cases & Java obligation attestation approval (2026-12-30)
- `ADR-010`: Attested 6 Java obligation families (`export`, `command`, `flag`, `route`, `env`, `error-path`) via `rust-anything obligations attest` (2026-12-30)

## Waves & Unit Status

*(16 units across 9 packages, 132 source files / 16,666 lines from [plan.md](file:///Volumes/data2/workspaces/开源项目/rdx/rust/plan.md).)*

| Wave | Unit / Task | State | Owner / Session | Paths | Notes |
| --- | --- | --- | --- | --- | --- |
| 0 | Reference clone & Wave 0–2 Maven distribution build | done | coordinator | `reference/Addax/`, `reference/addax-dist/`, `rust/scripts/run-original-addax.sh` | 11 Maven modules built; smoke tests passed |
| 0 | Whole-app analysis & obligations config | done | coordinator | `rust/plan.md`, `rust/plan.json`, `rust/obligations-source.toml` | 16 units / 16,666 lines; root `obligations` sees 0 exports due to gitignored `reference/` (direct scan sees 137 exports, 49 error-paths) |
| 0 | Carbon pool warm-up (4 slots) | done | coordinator | `/Volumes/data2/workspaces/开源项目/rdx` | 4 reusable Carbon slots (`c_8767efe559f11dcd`, `c_90de723a2fb643a8`, `c_bd412ab15fa70976`, `c_8c4fa8887d0aae55`) |
| 0 | Research: core engine & config | done | carbon-worker-1 (`20261228-180829`) | `rust/research/core-engine-config.md` | 580 lines / 78 KB; CLI, YAML UTC shift, merge precedence, `${var}`, masking, `addax-gen` |
| 0 | Research: element & transformer | done | carbon-worker-2 (`20261228-180832`) | `rust/research/core-element-transformer.md` | 704 lines / 84 KB; 7×9 conversion matrix, all transformers, `StreamReader` shared `Record` mutation bug |
| 0 | Research: concurrency & channel | done | carbon-worker-3 (`20261228-180834`) | `rust/research/core-concurrency-channel.md` | 685 lines / 86 KB; lifecycle, 1:1 split, channel/retry, `Communication`, `ErrorLimit` |
| 0 | Research: storage & Wave 2 plugins | done | carbon-worker-4 (`20261228-180837`) | `rust/research/wave2-storage-plugins.md` | 563 lines / 88 KB; 513 verified `file:line` citations; codecs, CSV/JSON/HTTP |
| 0 | Whole-app record & replay baseline | done | coordinator | `rust/app-inputs/wave0-cli.jsonl`, `rust/app-cases/` | **77/77 pass**, **0 `order` / `lines` noise**, literal date rows preserved |
| 0 | Rust front door & replay | done | coordinator | `rust/app/` | **77/77 pass**; fallback rate = `100.0% (77/77)` |
| 1A | `rdx-core-types` (`constant/`, `meta/`, `base/`, `spi/ErrorCode`, `exception/`, `CoreConstant`) | done | neon-worker-1 (`20261229-215738`, Neon) | `rust/crates/rdx-core-types/` | `fmt`/`clippy -D warnings`/24 tests pass; zero `unsafe`/`unwrap`/`expect`/`panic!` |
| 1A | `rdx-config` (`Configuration`, `ConfigParser`, `ConfigurationValidate`, `StrUtil`, `EncryptUtil`, masking, `core.json`) | done | neon-worker-2 (`20261229-215747`, Neon) | `rust/crates/rdx-config/` | `fmt`/`clippy -D warnings`/11 tests pass (incl. exact `beautify()` match & `EncryptUtil` parity) |
| 1A | `rdx-element` (`element/*`, `transport/record/*`, `MathUtil`, `transport/transformer/*`) | done | neon-worker-3 (`20261229-215756`, Neon) | `rust/crates/rdx-element/` | `fmt`/`clippy -D warnings`/12 tests pass (incl. exact `transformer-happy.stdout` parity & 7×9 matrix) |
| 1A | `rdx-compress-gen` (`compress/*`, `addax-gen`, `streamreader/util/*`) | done | neon-worker-4 (`20261229-220617`, Neon) | `rust/crates/rdx-compress-gen/` | `fmt`/`clippy -D warnings`/26 tests pass (codecs w/ LZO explicit `CONFIG_ERROR`, exact `gen-*` parity, all 11 `stream_util` generators) |
| 1B | `rdx-runtime` (`Engine`, `JobContainer`, `TaskGroupContainer`, `Channel`, `Exchanger`, `Communication`, `ErrorLimit`, `SPI`, `Logger`) | done | neon-worker-5 (`20261229-223315`, Neon) | `rust/crates/rdx-runtime/` | `fmt`/`clippy -D warnings`/13 integration tests pass; zero `unsafe`/`unwrap`/`expect`/`panic!` |
| 1B | `rdx-storage` (`addax-storage`, `txtfilereader`, `txtfilewriter`, `jsonfilereader`) | done | neon-worker-6 (`20261229-223328`, Neon) | `rust/crates/rdx-storage/` | `fmt`/`clippy -D warnings`/11 tests pass; zero `unsafe`/`unwrap`/`expect`/`panic!` |
| 1B | `rdx-plugins-core` (`streamreader`, `streamwriter`, `httpreader`) | done | neon-worker-7 (`20261229-223338`, Neon) | `rust/crates/rdx-plugins-core/` | `fmt`/`clippy -D warnings`/9 integration tests pass (exact JSON/YAML/params/transformer stdout parity); zero `unsafe`/`unwrap`/`expect`/`panic!` |
| 1 (import wave 1) | `core/src/main/java/com/wgzhao/addax/core/` (9935 lines, caution, tangled) | done | Wave 1A + 1B (Neon) | `rust/crates/rdx-{core-types,config,element,compress-gen,runtime}/` | Complete pure-Rust core; all crates pass `fmt`/`clippy -D warnings`/`cargo test` |
| 2 | `rust/app/` full CLI + 6 Wave 2 plugins (LIFTED, pure Rust) | done | coordinator | `rust/app/` | `original.rs` & kill switches removed; **`77/77` `app replay` pass**, **`0` obligation blockers** (`ADR-009`, `ADR-010`) |
| 2 (import wave 2) | `lib/addax-gen/src/main/java/com/wgzhao/addax/gen/` (696 lines, caution) | done | neon-worker-4 | `rust/crates/rdx-compress-gen/` | Covered by `template_gen` (`gen-*` parity) |
| 2 (import wave 2) | `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/util/` (261 lines, ready) | done | neon-worker-6 | `rust/crates/rdx-storage/` | Covered by `file_helper` |
| 2 (import wave 2) | `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/reader/` (416 lines, caution) | done | neon-worker-6 | `rust/crates/rdx-storage/` | Covered by `reader_util` |
| 2 (import wave 2) | `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/` (608 lines, caution) | done | neon-worker-7 | `rust/crates/rdx-plugins-core/` | Covered by `stream_reader` |
| 2 (import wave 2) | `plugin/writer/streamwriter/src/main/java/com/wgzhao/addax/plugin/writer/streamwriter/` (224 lines, ready) | done | neon-worker-7 | `rust/crates/rdx-plugins-core/` | Covered by `stream_writer` |
| 2 (import wave 2) | `plugin/reader/httpreader/src/main/java/com/wgzhao/addax/plugin/reader/httpreader/` (905 lines, caution) | done | neon-worker-7 | `rust/crates/rdx-plugins-core/` | Covered by `http_reader` |
| 2 (import wave 3) | `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/writer/` (438 lines, caution) | done | neon-worker-6 | `rust/crates/rdx-storage/` | Covered by `writer_util` |
| 2 (import wave 3) | `plugin/reader/txtfilereader/src/main/java/com/wgzhao/addax/plugin/reader/txtfilereader/` (220 lines, ready) | done | neon-worker-6 | `rust/crates/rdx-storage/` | Covered by `txtfile_reader` |
| 2 (import wave 3) | `plugin/reader/jsonfilereader/src/main/java/com/wgzhao/addax/plugin/reader/jsonfilereader/` (469 lines, ready) | done | neon-worker-6 | `rust/crates/rdx-storage/` | Covered by `jsonfile_reader` |
| 2 (import wave 4) | `plugin/writer/txtfilewriter/src/main/java/com/wgzhao/addax/plugin/writer/txtfilewriter/` (239 lines, ready) | done | neon-worker-6 | `rust/crates/rdx-storage/` | Covered by `txtfile_writer` |
| 3 | `rdx-rdbms` (`lib/addax-rdbms` + `sqlitereader` + `sqlitewriter`) | done | neon-worker-8 (`20261230-002735`, Neon) | `rust/crates/rdx-rdbms/` | `fmt`/`clippy -D warnings`/**18 tests pass** (12 unit + 6 bundled SQLite E2E); `#![forbid(unsafe_code)]`, clean static audit |
| 3 | `rdx-rdbms-drivers` (`mysql*`, `postgresql*`, `clickhouse*`) | done | neon-worker-9 (`20261230-002746`, Neon) | `rust/crates/rdx-rdbms-drivers/` | `fmt`/`clippy -D warnings`/**6 tests pass** (URL/SQL builders + mock ClickHouse HTTP E2E + unreachable-host fail-closed); `#![forbid(unsafe_code)]`, clean static audit |
| 3 | `rdx-s3` (`s3reader`, `s3writer`) | done | neon-worker-10 (`20261230-002758`, Neon) | `rust/crates/rdx-s3/` | `fmt`/`clippy -D warnings`/**6 tests pass** (SigV4 vector + XML + mock S3 CSV/gzip/modes/403 E2E); `#![forbid(unsafe_code)]`, clean static audit |
| 3 | `rust/app/` 16-plugin pure-Rust CLI (Wave 2 + Wave 3) | done | coordinator | `rust/app/` | 15 MB release binary; `fmt`/`clippy -D warnings`/**2 E2E CLI tests pass**; **`77/77` `app replay` pass**; **`0` obligation blockers** |
| 4 | `rdx-redis` (`redisreader`, `rediswriter`) | done | neon-worker-11 (`20261230-005229`, Neon) | `rust/crates/rdx-redis/` | `fmt`/`clippy -D warnings`/**5 tests pass** (RESP2 codec + mock RESP2 E2E); `#![forbid(unsafe_code)]`, clean static audit |
| 4 | `rdx-elasticsearch` (`elasticsearchreader`, `elasticsearchwriter`) | done | neon-worker-12 (`20261230-005241`, Neon) | `rust/crates/rdx-elasticsearch/` | `fmt`/`clippy -D warnings`/**5 tests pass** (mock ES REST/scroll/bulk/auth/dirty/fail-closed E2E); `#![forbid(unsafe_code)]`, clean static audit |
| 4 | `rdx-ftp` (`ftpreader`, `ftpwriter`) | done | neon-worker-13 (`20261230-005251`, Neon) | `rust/crates/rdx-ftp/` | `fmt`/`clippy -D warnings`/**7 tests pass** (PASV/EPSV + mock RFC 959 FTP E2E + gzip + SFTP `ConfigError`); `#![forbid(unsafe_code)]`, clean static audit |
| 4 | `rust/app/` 22-plugin pure-Rust CLI + remote `http(s)://` job fetch | done | coordinator | `rust/app/` | 16 MB release binary; `fmt`/`clippy -D warnings`/**7 E2E CLI tests pass**; **`77/77` `app replay` pass**; **`0` obligation blockers** |
| 5 | `rdx-server` (Addax `server/` HTTP task server) | done | neon-worker-14 (`20261230-011359`, Neon) | `rust/crates/rdx-server/` | `fmt`/`clippy -D warnings`/**12 tests pass** (7 unit + 5 HTTP E2E); `#![forbid(unsafe_code)]` |
| 5 | `rdx-excel` (`excelreader`, `excelwriter`) | done | neon-worker-15 (`20261230-011409`, Neon) | `rust/crates/rdx-excel/` | `fmt`/`clippy -D warnings`/**5 tests pass** (real `.xlsx` round-trip via `calamine 0.31` + `rust_xlsxwriter 0.80`); `#![forbid(unsafe_code)]`, clean static audit |
| 5 | `rdx-olap-http` (`doriswriter`, `starrockswriter`, `databendreader`, `databendwriter`) | done | neon-worker-16 (`20261230-011420`, Neon) | `rust/crates/rdx-olap-http/` | `fmt`/`clippy -D warnings`/**6 tests pass** (Stream Load + Databend HTTP SQL mock E2E); `#![forbid(unsafe_code)]`, clean static audit |
| 5 | `rust/app/` 29-plugin pure-Rust CLI + `server` subcommand | done | coordinator | `rust/app/` | 18 MB release binary; `fmt`/`clippy -D warnings`/**10 E2E CLI & server tests pass**; **`77/77` `app replay` pass**; **`0` obligation blockers** |
| 6 | `rdx-timeseries` (`influxdb2reader`, `influxdb2writer`, `tdenginereader`, `tdenginewriter`) | done | neon-worker-17 (`20261230-013806`, Neon) | `rust/crates/rdx-timeseries/` | `fmt`/`clippy -D warnings`/**7 tests pass** (Line Protocol + annotated CSV + InfluxDB2/TDengine mock HTTP E2E); `#![forbid(unsafe_code)]`, clean static audit |
| 6 | `rdx-dbf` (`dbfreader`, `dbfwriter`) | done | neon-worker-18 (`20261230-013818`, Neon) | `rust/crates/rdx-dbf/` | `fmt`/`clippy -D warnings`/**5 tests pass** (real binary `.dbf` round-trip, UTF-8/GBK, `0x2A` skip, modes); `#![forbid(unsafe_code)]`, clean static audit |
| 6 | `rdx-kafka` (`kafkareader`, `kafkawriter`) | done | neon-worker-19 (`20261230-013833`, Neon) | `rust/crates/rdx-kafka/` | `fmt`/`clippy -D warnings`/**6 tests pass** (Kafka binary wire protocol + CRC32 + mock broker JSON/CSV E2E); `#![forbid(unsafe_code)]`, clean static audit |
| 6 | `rust/app/` 38-plugin pure-Rust CLI + `server` subcommand | done | coordinator | `rust/app/` | 18 MB release binary; `fmt`/`clippy -D warnings`/**13 E2E CLI & server tests pass**; **`77/77` `app replay` pass**; **`0` obligation blockers** |
| 7 | `rdx-mongodb` (`mongodbreader`, `mongodbwriter`) | done | neon-worker-20 (`20261230-020322`, Neon) | `rust/crates/rdx-mongodb/` | `fmt`/`clippy -D warnings`/**5 tests pass** (BSON 1.1 + MongoDB `OP_MSG` (2013) + mock E2E); `#![forbid(unsafe_code)]`, clean static audit |
| 7 | `rdx-cassandra` (`cassandrareader`, `cassandrawriter`) | done | neon-worker-21 (`20261230-020333`, Neon) | `rust/crates/rdx-cassandra/` | `fmt`/`clippy -D warnings`/**8 tests pass** (CQL Binary Native Protocol v4 + SASL PLAIN + mock E2E); `#![forbid(unsafe_code)]`, clean static audit |
| 7 | `rdx-bigquery` (`bigqueryreader`, `bigquerywriter`) | done | neon-worker-22 (`20261230-020343`, Neon) | `rust/crates/rdx-bigquery/` | `fmt`/`clippy -D warnings`/**4 tests pass** (`reqwest`+`rustls-tls` BigQuery REST v2 + mock E2E); `#![forbid(unsafe_code)]`, clean static audit |
| 7 | `rust/app/` 46-plugin pure-Rust CLI + generic `rdbmsreader`/`rdbmswriter` JDBC dispatch | done | coordinator | `rust/app/` | 19 MB release binary; `fmt`/`clippy -D warnings`/**16 E2E CLI & server tests pass**; **`77/77` `app replay` pass**; **`0` obligation blockers** |
| 8 | `rdx-rdbms-enterprise` (`sqlserver*`, `sybase*`, `oracle*`, `hana*`, `access*`) | done | neon-worker-23 (`20261230-022120`, Neon) | `rust/crates/rdx-rdbms-enterprise/` | `fmt`/`clippy -D warnings`/**7 tests pass** (TDS 7.4/5.0, Oracle TNS, SAP HANA wire, real Jet 4 `.mdb` round-trip); `#![forbid(unsafe_code)]`, clean static audit |
| 8 | `rdx-iotdb` (`iotdbreader`, `iotdbwriter`) | done | coordinator | `rust/crates/rdx-iotdb/` | `fmt`/`clippy -D warnings`/**3 tests pass** (`reqwest`+`rustls-tls` IoTDB REST v2, `tree` & `table` dialects, time-window split); `#![forbid(unsafe_code)]`, clean static audit |
| 8 | `rdx-duckdb` (`duckdbreader`, `duckdbwriter`) | done | coordinator | `rust/crates/rdx-duckdb/` | `fmt`/`clippy -D warnings`/**3 tests pass** (HTTP SQL + local `duckdb` CLI bridge, missing-binary `PluginInitError` fail-closed); `#![forbid(unsafe_code)]`, clean static audit |
| 9 | `rdx-hdfs` (`hdfsreader`, `hdfswriter`, `hivereader`) | done | coordinator | `rust/crates/rdx-hdfs/` | `fmt`/`clippy -D warnings`/**4 tests pass** (real binary `parquet_codec`, `orc_codec`, `seq_codec`, CSV+gzip, WebHDFS 307 redirect, HiveServer2 HTTP/TCP, Kerberos fail-closed); `#![forbid(unsafe_code)]`, clean static audit |
| 9 | `rdx-hbase` (`hbase20xreader`, `hbase20xsqlreader`, `hbase20xsqlwriter`) | done | coordinator | `rust/crates/rdx-hbase/` | `fmt`/`clippy -D warnings`/**2 tests pass** (Stargate REST 3 modes + Phoenix Avatica JSON-over-HTTP paged read/`UPSERT`); `#![forbid(unsafe_code)]`, clean static audit |
| 9 | `rdx-kudu` (`kudureader`, `kuduwriter`) | done | coordinator | `rust/crates/rdx-kudu/` | `fmt`/`clippy -D warnings`/**2 tests pass** (Kudu `hrpc\x09\x00\x00` binary framing, predicates, `skipFail` dirty collector, Kerberos fail-closed); `#![forbid(unsafe_code)]`, clean static audit |
| 10 | `rdx-deltalake` (`deltalakereader`, `deltalakewriter`) | done | coordinator | `rust/crates/rdx-deltalake/` | `fmt`/`clippy -D warnings`/**1 test pass** (real `_delta_log/*.json` NDJSON + `.parquet`, `append`/`overwrite`/version time-travel); `#![forbid(unsafe_code)]`, clean static audit |
| 10 | `rdx-iceberg` (`icebergreader`, `icebergwriter`) | done | coordinator | `rust/crates/rdx-iceberg/` | `fmt`/`clippy -D warnings`/**1 test pass** (real Iceberg v2 `version-hint.text`/`vN.metadata.json`/`snap-*.json` + `.parquet`, incremental `added_files` & REST catalog); `#![forbid(unsafe_code)]`, clean static audit |
| 10 | `rdx-paimon` (`paimonreader`, `paimonwriter`) | done | coordinator | `rust/crates/rdx-paimon/` | `fmt`/`clippy -D warnings`/**1 test pass** (real Paimon `schema/`/`snapshot/`/`tag/`/`manifest/`/`bucket-0/*.parquet`, snapshot/tag reads & overwrite); `#![forbid(unsafe_code)]`, clean static audit |
| 10 | `rust/app/` **74/74 plugin pure-Rust CLI (100% upstream parity)** + `rdx server` | done | coordinator | `rust/app/` | **21 MB** release binary; `fmt`/`clippy -D warnings`/**22 E2E CLI & server tests pass**; **`77/77` `app replay` pass**; **`0` obligation blockers** |

## Out of Scope / Explicitly Unsupported Features
All 74 upstream Addax plugins (38 readers + 36 writers) are now ported and wired (100% plugin parity). The following optional sub-features fail closed with `ErrorCode::ConfigError` or `ErrorCode::PluginInitError` rather than silently falling back:
- `protocol: "sftp"`, S3 `orc`/`parquet`, `dx_groovy`, `lzo`/`lzop` codecs
- Kerberos GSSAPI authentication (`haveKerberos: true` in HDFS/Hive/Kudu)
- Missing local `duckdb` CLI binary when using `jdbc:duckdb:<path>` without an HTTP SQL `endpoint`

## Open Questions
- **`obligations-source.toml` + gitignored `reference/`**: Root `rust-anything obligations .` returns 0 exports (6 family blockers), while `rust-anything obligations reference/Addax --lang java --include ...` returns 137 exports & 49 error-paths. Decide how to track/attest obligations before Wave 2 `app lift`.
- **`lzo`/`lzop` codec gap**: Pure-Rust ecosystem lacks a permissive `lzop` (`0x2060`) crate (GPL risk noted in `rust/research/wave2-storage-plugins.md`). Decide whether to support feature-gated, return explicit `CONFIG_ERROR`, or evaluate an alternative crate before Wave 2 `txtfile*`.
- **`dx_groovy` gap**: Groovy runtime scripting transformer has no direct pure-Rust equivalent; confirm stub/explicit unsupported error or alternative scripting engine in Wave 1.
- **`StreamReader` shared `Record` mutation bug**: Upstream `StreamReader.Task` reuses one `DefaultRecord` instance across `sliceRecordCount` iterations when `fixedValue == true`. Per `rust-anything` rules, decide whether to reproduce faithfully or fix via `known-diffs.jsonl` after `gate`.
