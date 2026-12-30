# Handoff — `rdx` (Wave 0–10 Pure-Rust Port Complete — 74/74 = 100% Plugin Parity)

- **Branch / Workspace**: `feat/addax-rust-port` (`/Volumes/data2/workspaces/开源项目/rdx`)
- **Status**: **All 31 library crates + pure-Rust `rust/app/` CLI (ALL 74 built-in plugins: 38/38 readers + 36/36 writers = 100% upstream Addax parity + `rdx server` HTTP task server + native `http(s)://` remote job fetch) complete and verified**.
- **JVM Fallback Removal**: `rust/app/src/original.rs`, `RUST_ANYTHING_MODE`, `RUST_ANYTHING_UNIT_CORE`, and `http(s)://` JVM fallback have been completely removed.
- **Replay pass rate (`rust-anything app replay . --build ...`)**: **`77/77` passing** against the release binary.
- **Release Binary**: [run-original-addax](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app/target/release/run-original-addax) (**21 MB**, 74 built-in plugins + `server`).
- **Obligations (`rust-anything obligations . --check`)**: **0 blockers** (`nothing blocks app lift`).
  - Closed by user-approved attestation (`ADR-010`, `rust/obligations-decisions.toml`): `export`, `command`, `flag`, `route`, `env`, `error-path`.
- **Static Audit (Wave 8–10 new crates)**: `#![forbid(unsafe_code)]`, zero `#[allow(...)]`, zero `todo!()`/`unimplemented!()`, zero `.unwrap()`/`.expect()`/`panic!()` in `src/`.

## Verified 32-Crate Summary

| Wave | Crate | Path | `fmt` / `clippy -D warnings` | Tests |
| --- | --- | --- | :---: | ---: |
| 1A | `rdx-core-types` | [rdx-core-types](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-core-types) | pass / pass | 24/24 |
| 1A | `rdx-config` | [rdx-config](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-config) | pass / pass | 11/11 |
| 1A | `rdx-element` | [rdx-element](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-element) | pass / pass | 12/12 |
| 1A | `rdx-compress-gen` | [rdx-compress-gen](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-compress-gen) | pass / pass | 26/26 |
| 1B | `rdx-runtime` | [rdx-runtime](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-runtime) | pass / pass | 13/13 |
| 1B | `rdx-storage` | [rdx-storage](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-storage) | pass / pass | 11/11 |
| 1B | `rdx-plugins-core` | [rdx-plugins-core](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-plugins-core) | pass / pass | 15/15 |
| 3 | `rdx-rdbms` | [rdx-rdbms](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-rdbms) | pass / pass | 18/18 |
| 3 | `rdx-rdbms-drivers` | [rdx-rdbms-drivers](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-rdbms-drivers) | pass / pass | 6/6 |
| 3 | `rdx-s3` | [rdx-s3](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-s3) | pass / pass | 6/6 |
| 4 | `rdx-redis` | [rdx-redis](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-redis) | pass / pass | 5/5 |
| 4 | `rdx-elasticsearch` | [rdx-elasticsearch](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-elasticsearch) | pass / pass | 5/5 |
| 4 | `rdx-ftp` | [rdx-ftp](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-ftp) | pass / pass | 7/7 |
| 5 | `rdx-server` | [rdx-server](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-server) | pass / pass | 12/12 |
| 5 | `rdx-excel` | [rdx-excel](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-excel) | pass / pass | 5/5 |
| 5 | `rdx-olap-http` | [rdx-olap-http](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-olap-http) | pass / pass | 6/6 |
| 6 | `rdx-timeseries` | [rdx-timeseries](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-timeseries) | pass / pass | 7/7 |
| 6 | `rdx-dbf` | [rdx-dbf](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-dbf) | pass / pass | 5/5 |
| 6 | `rdx-kafka` | [rdx-kafka](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-kafka) | pass / pass | 6/6 |
| 7 | `rdx-mongodb` | [rdx-mongodb](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-mongodb) | pass / pass | 5/5 |
| 7 | `rdx-cassandra` | [rdx-cassandra](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-cassandra) | pass / pass | 8/8 |
| 7 | `rdx-bigquery` | [rdx-bigquery](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-bigquery) | pass / pass | 4/4 |
| 8 | `rdx-rdbms-enterprise` | [rdx-rdbms-enterprise](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-rdbms-enterprise) | pass / pass | 7/7 |
| 8 | `rdx-iotdb` | [rdx-iotdb](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-iotdb) | pass / pass | 3/3 |
| 8 | `rdx-duckdb` | [rdx-duckdb](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-duckdb) | pass / pass | 3/3 |
| 9 | `rdx-hdfs` | [rdx-hdfs](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-hdfs) | pass / pass | 4/4 |
| 9 | `rdx-hbase` | [rdx-hbase](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-hbase) | pass / pass | 2/2 |
| 9 | `rdx-kudu` | [rdx-kudu](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-kudu) | pass / pass | 2/2 |
| 10 | `rdx-deltalake` | [rdx-deltalake](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-deltalake) | pass / pass | 1/1 |
| 10 | `rdx-iceberg` | [rdx-iceberg](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-iceberg) | pass / pass | 1/1 |
| 10 | `rdx-paimon` | [rdx-paimon](file:///Volumes/data2/workspaces/开源项目/rdx/rust/crates/rdx-paimon) | pass / pass | 1/1 |
| 2–10 | `rust/app` (`run-original-addax`) | [rust/app](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app) | pass / pass | 22/22 CLI/Server E2E + 77/77 replay |

**Total Rust tests passing: 263/263 (`CRATES=32`, `TOTAL=263`).**

## Built-In Plugins (74/74 Total = 100% Upstream Parity) + `rdx server`
- **Readers (38/38)**: `accessreader`, `bigqueryreader`, `cassandrareader`, `clickhousereader`, `databendreader`, `dbfreader`, `deltalakereader`, `dorisreader`, `duckdbreader`, `elasticsearchreader`, `excelreader`, `ftpreader`, `hanareader`, `hbase20xreader`, `hbase20xsqlreader`, `hdfsreader`, `hivereader`, `httpreader`, `icebergreader`, `influxdb2reader`, `iotdbreader`, `jsonfilereader`, `kafkareader`, `kudureader`, `mongodbreader`, `mysqlreader`, `oraclereader`, `paimonreader`, `postgresqlreader`, `rdbmsreader`, `redisreader`, `s3reader`, `sqlitereader`, `sqlserverreader`, `streamreader`, `sybasereader`, `tdenginereader`, `txtfilereader`
- **Writers (36/36)**: `accesswriter`, `bigquerywriter`, `cassandrawriter`, `clickhousewriter`, `databendwriter`, `dbfwriter`, `deltalakewriter`, `doriswriter`, `duckdbwriter`, `elasticsearchwriter`, `excelwriter`, `ftpwriter`, `greenplumwriter`, `hanawriter`, `hbase20xsqlwriter`, `hdfswriter`, `icebergwriter`, `influxdb2writer`, `iotdbwriter`, `kafkawriter`, `kuduwriter`, `mongodbwriter`, `mysqlwriter`, `oraclewriter`, `paimonwriter`, `postgresqlwriter`, `rdbmswriter`, `rediswriter`, `s3writer`, `sqlitewriter`, `sqlserverwriter`, `starrockswriter`, `streamwriter`, `sybasewriter`, `tdenginewriter`, `txtfilewriter`
- **Generic JDBC Dispatch**: `rdbmsreader` / `rdbmswriter` inspect `connection[0].jdbcUrl`, `connection.jdbcUrl`, or top-level split `jdbcUrl` across 11 schemes (`jdbc:sqlite:`, `jdbc:mysql:`, `jdbc:postgresql:`, `jdbc:clickhouse:`, `jdbc:sqlserver:`, `jdbc:sybase:`, `jdbc:oracle:`, `jdbc:sap:`, `jdbc:ucanaccess:`, `jdbc:duckdb:`, plus read-only `jdbc:hive2:` on `rdbmsreader`). Unsupported/missing schemes fail closed with `ErrorCode::ConfigError`.
- **HTTP Task Server**: `rdx server [--host 127.0.0.1] [--port 8080] [--max-concurrency 4] [--auth-token TOKEN]`

## Verification Boundaries & Explicit `unknown` / Unsupported Items
- **Real file / embedded DB E2E**: SQLite (`rusqlite` bundled, including via generic `rdbms*`), Excel (`.xlsx` via `calamine 0.31` + `rust_xlsxwriter 0.80`), DBF (dBASE III/IV binary `.dbf`), MS Access Jet 4 (`.mdb` binary container with `Standard Jet DB\0` magic + CRC-32), HDFS local (`PARQUET` with Uncompressed/Snappy/Gzip/Zstd, `ORC`, `SEQ`, `TEXT`, `CSV+gzip`), Delta Lake (`_delta_log/*.json` + `.parquet`), Apache Iceberg v2 (`metadata/` + `.parquet`), Apache Paimon (`schema/`/`snapshot/`/`tag/`/`manifest/` + `bucket-0/*.parquet`), `txtfile*`, `jsonfile*`, `stream*`, and `rdx server` subprocess HTTP API.
- **Live local Docker E2E (17/17 passed across 5 stacks)**:
  - Batch 1 (`./docker/run-live-e2e.sh`, 4/4 passed): `redis:7.4-alpine` (`rediswriter`/`redisreader` + wrong-password fail-closed), `postgres:16.8-alpine` (`postgresqlwriter`/`postgresqlreader`, typed `CREATE TABLE`, `ON CONFLICT` upsert, `WHERE`, `greenplumwriter`, `rdbmswriter`/`rdbmsreader` JDBC dispatch), `nginx:1.27-alpine` (`httpreader` + native remote HTTP job fetch), and `apache/kafka-native:3.9.0` (`kafkawriter` auto-topic `Metadata` handshake + `Produce v2` / `kafkareader` `Fetch v1` JSON round-trip).
  - Batch 2 (`./docker/run-live-e2e-batch2.sh`, 4/4 passed): `mariadb:11.4` (`mysqlwriter` `preSql`/`insert`/`replace`, `mysqlreader` `WHERE`, `dorisreader` MySQL protocol, `rdbmswriter`/`rdbmsreader` JDBC dispatch, bad-password fail-closed), `mongo:7` (pure-Rust `OP_MSG` `mongodbwriter` `isDrop: true` + `insert`/`upsert`, `mongodbreader` `batchSize: 2` `find` + `getMore` cursor pagination, nested `meta.tag`, query filter), `influxdb:2.7-alpine` (`influxdb2writer` Line Protocol + static tag, `influxdb2reader` Flux + Annotated CSV, bad-token fail-closed), and `rustfs/rustfs:latest` (SigV4 S3: `s3writer` gzip + `nonConflict` fail-closed, `s3reader` `ListObjectsV2` XML wildcard `live/*.gz` + gzip, bad-secret fail-closed).
  - Batch 3 (`./docker/run-live-e2e-batch3.sh`, 3/3 passed): `alpine:3.20` + `py3-pyftpdlib` (`ftpwriter` `truncate`/`nonConflict`/`append`, `ftpreader` `PASV` + `NLST`/`RETR` wildcard `/upload/*.csv`, bad-password fail-closed), `clickhouse/clickhouse-server:24.8-alpine` (`clickhousewriter` `preSql` + `JSONEachRow`, `clickhousereader` `WHERE`, `rdbmswriter`/`rdbmsreader` `jdbc:clickhouse:` dispatch, bad-password fail-closed; fixed simultaneous `X-ClickHouse-*` + `Authorization` header 403 `code 516`), and `elasticsearch:8.15.3` (`elasticsearchwriter` bulk `index`/`update` + `cleanup`, `elasticsearchreader` `batchSize: 2` + `scroll: 1m` + term filter, missing-index fail-closed).
  - Batch 4 (`./docker/run-live-e2e-batch4.sh`, 3/3 passed): `tdengine/tdengine:latest` (`tdenginewriter` `preSql` + batched `INSERT`, `tdenginereader` `WHERE`, bad-password fail-closed), `cassandra:4.1` (pure-Rust CQL v4: `cassandrawriter` `UNLOGGED BATCH` + `TTL`, `cassandrareader` `fetchSize: 2` `PAGING_STATE` pagination + `ALLOW FILTERING`, missing-keyspace fail-closed), and `tabulario/iceberg-rest:1.6.0` (`icebergwriter`/`icebergreader` REST Catalog + Parquet round-trip, HTTP 404 fail-closed).
  - Batch 5 (`./docker/run-live-e2e-batch5.sh`, 3/3 passed): `datafuselabs/databend:latest` (`databendwriter` `preSql` + `batchSize: 2`, `databendreader` `WHERE`, bad-password fail-closed; fixed Databend boolean `"1"`/`"0"` decoding), `apache/iotdb:1.3.3-standalone` (`iotdbwriter` tree `/rest/v2/insertTablet`, `iotdbreader` `/rest/v2/query`, bad-password fail-closed; fixed `data_types`/`is_aligned` snake_case fields and explicit `"column_names": null` deserialization), and `duckdb/duckdb:latest` v2.0.1 (`duckdbwriter`/`duckdbreader`, `rdbmswriter`/`rdbmsreader` `jdbc:duckdb:` dispatch, missing-table fail-closed).
- **Mock `TcpListener` protocol server E2E (not tested against live external servers)**: Doris/StarRocks Stream Load, BigQuery REST v2, SQL Server (TDS 7.4), Sybase ASE (TDS 5.0), Oracle (TNS), SAP HANA wire, WebHDFS (with 307 redirect), HiveServer2 HTTP/TCP, HBase Stargate REST, Phoenix Avatica HTTP, and Kudu `hrpc` binary wire.
- **Subprocess CLI bridge / unreachable-host fail-closed**: DuckDB local file mode invokes configured `duckdbBin` or `duckdb` on `PATH` (tested with executable fake script; missing binary fails closed with `ErrorCode::PluginInitError`); CLI unreachable-host checks for `mongodbreader`, `sqlserverreader`, `kudureader`.
- **Explicitly Rejected / Unsupported Sub-Features (fail closed)**: `protocol: "sftp"`, S3 `orc`/`parquet`, `dx_groovy`, `lzo`/`lzop` codecs, `haveKerberos: true` (GSSAPI), and unsupported `rdbms*` JDBC schemes.

## Key Links
- [MAP.md](file:///Volumes/data2/workspaces/开源项目/rdx/rust/MAP.md)
- [DECISIONS.md](file:///Volumes/data2/workspaces/开源项目/rdx/rust/DECISIONS.md) (`ADR-001`–`ADR-010`)
- [replay-report.md](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app-cases/replay-report.md)
- E2E tests: [wave3_e2e.rs](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app/tests/wave3_e2e.rs) · [wave4_e2e.rs](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app/tests/wave4_e2e.rs) · [wave5_e2e.rs](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app/tests/wave5_e2e.rs) · [wave6_e2e.rs](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app/tests/wave6_e2e.rs) · [wave7_e2e.rs](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app/tests/wave7_e2e.rs) · [wave8_e2e.rs](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app/tests/wave8_e2e.rs) · [wave9_e2e.rs](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app/tests/wave9_e2e.rs) · [wave10_e2e.rs](file:///Volumes/data2/workspaces/开源项目/rdx/rust/app/tests/wave10_e2e.rs)
