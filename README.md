# rdx

`rdx` 是开源数据同步工具 [wgzhao/Addax](https://github.com/wgzhao/Addax)（`6.5.2-SNAPSHOT`）的**纯 Rust 复刻版本**，目标是在零 JVM 依赖的前提下，以单个原生可执行文件提供与上游对齐的核心 ETL 引擎、全部 **74 个内置插件（38 Readers + 36 Writers = 100% 插件覆盖）** 以及内置 HTTP 任务服务（`server` 子命令）。

## 核心特性

- **零 JVM 依赖**：单个 release 二进制（macOS arm64 实测约 **21 MB**：`rust/app/target/release/run-original-addax`），启动即跑。
- **100% 上游插件覆盖**：完整复刻并静态注册 **38 个 Reader + 36 个 Writer = 74 个内置插件**，无动态类加载开销。
- **核心引擎等价性**：支持 JSON/YAML 任务解析、`${var}` 与 `-p` 参数替换、Transformer 链、通道限速/重试、`ErrorLimit` 脏数据控制、敏感字段脱敏、原生 `http(s)://` 远程任务拉取与 `gen` 模板生成器。
- **通用 JDBC 分发**：`rdbmsreader` / `rdbmswriter` 自动识别 `connection[0].jdbcUrl`、`connection.jdbcUrl` 或分片顶层 `jdbcUrl`，覆盖 11 种 JDBC scheme。
- **内置 HTTP 任务服务**：提供 `server` 子命令（`/health`、`/api/submit`、`/api/status`、`/api/cancel`），支持并发上限与可选 Bearer Token 鉴权。
- **安全与 Fail-Closed 纪律**：全部 Wave 8–10 新增 crate（及多个核心 crate）声明 `#![forbid(unsafe_code)]`，不支持的可选子特性（如 `sftp`、`dx_groovy`、`lzo`/`lzop`、Kerberos GSSAPI）显式报错拒绝，不做静默回退。
- **验证基准**：
  - **32 个 crate** 全部通过 `cargo fmt --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test`（**263/263** 通过，其中 CLI/Server 端到端测试 **22/22**）。
  - `rust-anything app replay` 基线回放：**77/77** 通过。
  - `rust-anything obligations --check`：**0** 阻塞项（已按 `ADR-010` 完成声明）。
  - **本地低资源 Docker 真实 E2E**：**17/17** 通过（Batch 1：Redis / Postgres / Nginx / Kafka；Batch 2：MariaDB / MongoDB / InfluxDB 2.7 / RustFS S3；Batch 3：FTP / ClickHouse / Elasticsearch；Batch 4：TDengine / Cassandra 4.1 / Iceberg REST；Batch 5：Databend / IoTDB 1.3.3 / DuckDB v2.0.1）。

---

## 目录结构（32 个 Crate）

| 分组 | Crate | 说明 |
| --- | --- | --- |
| **CLI 与主入口** | `rust/app` (`run-original-addax`) | 静态注册全部 74 个插件、CLI 参数解析、远程任务拉取、`server` 子命令 |
| **核心引擎** | `rdx-core-types` | 常量、状态机、`ErrorCode`、`AddaxException` |
| | `rdx-config` | `Configuration`、JSON/YAML 解析、参数替换、敏感字段脱敏、加解密 |
| | `rdx-element` | `Column` / `DefaultRecord`、7×9 类型转换矩阵、Transformer |
| | `rdx-compress-gen` | 压缩编解码、`gen` 模板生成、`streamreader` 数据生成器 |
| | `rdx-runtime` | `Engine`、`JobContainer`、`TaskGroupContainer`、`Channel`、`ErrorLimit`、日志 |
| | `rdx-storage` | 通用文件读写抽象、`txtfilereader`、`txtfilewriter`、`jsonfilereader` |
| | `rdx-plugins-core` | `streamreader`、`streamwriter`、`httpreader` |
| **HTTP 任务服务** | `rdx-server` | 纯 Rust HTTP/1.1 任务调度服务（`server` 子命令） |
| **关系型数据库** | `rdx-rdbms` | RDBMS 公共层、`sqlitereader`、`sqlitewriter`（内嵌 `rusqlite`） |
| | `rdx-rdbms-drivers` | `mysql*`、`postgresql*`、`clickhouse*`（含 `greenplumwriter`/`dorisreader` 复用） |
| | `rdx-rdbms-enterprise` | `sqlserver*`（TDS 7.4）、`sybase*`（TDS 5.0）、`oracle*`（TNS）、`hana*`、`access*`（Jet 4 `.mdb`） |
| | `rdx-duckdb` | `duckdbreader`、`duckdbwriter`（HTTP SQL + 本地 `duckdb` CLI 桥接） |
| **云存储 / NoSQL / 搜索 / 消息** | `rdx-s3` | `s3reader`、`s3writer`（SigV4、`ListObjectsV2`、CSV/gzip） |
| | `rdx-redis` | `redisreader`、`rediswriter`（纯 Rust RESP2） |
| | `rdx-elasticsearch` | `elasticsearchreader`、`elasticsearchwriter`（REST / scroll / bulk） |
| | `rdx-ftp` | `ftpreader`、`ftpwriter`（纯 Rust RFC 959 FTP） |
| | `rdx-kafka` | `kafkareader`、`kafkawriter`（Kafka 二进制线协议 + CRC32） |
| | `rdx-mongodb` | `mongodbreader`、`mongodbwriter`（BSON 1.1 + `OP_MSG` 2013） |
| | `rdx-cassandra` | `cassandrareader`、`cassandrawriter`（CQL v4 + SASL PLAIN） |
| | `rdx-bigquery` | `bigqueryreader`、`bigquerywriter`（REST v2 + `rustls`） |
| **OLAP / 时序 / 办公与二进制文件** | `rdx-olap-http` | `doriswriter`、`starrockswriter`、`databendreader`、`databendwriter` |
| | `rdx-timeseries` | `influxdb2*`（Line Protocol）、`tdengine*`（REST SQL） |
| | `rdx-iotdb` | `iotdbreader`、`iotdbwriter`（REST v2，`tree` / `table` 方言） |
| | `rdx-excel` | `excelreader`、`excelwriter`（`.xlsx`，`calamine` + `rust_xlsxwriter`） |
| | `rdx-dbf` | `dbfreader`、`dbfwriter`（dBASE III/IV 二进制 `.dbf`，UTF-8/GBK） |
| **Hadoop / HBase / Kudu** | `rdx-hdfs` | `hdfsreader`、`hdfswriter`、`hivereader`，提供可复用 `parquet_codec`、`orc_codec`、`seq_codec`、`webhdfs` |
| | `rdx-hbase` | `hbase20xreader`（Stargate REST）、`hbase20xsql*`（Phoenix Avatica） |
| | `rdx-kudu` | `kudureader`、`kuduwriter`（Kudu `hrpc` 二进制协议） |
| **湖仓格式（Lakehouse）** | `rdx-deltalake` | `deltalakereader`、`deltalakewriter`（`_delta_log/*.json` + `.parquet`） |
| | `rdx-iceberg` | `icebergreader`、`icebergwriter`（Iceberg v2 元数据 + `.parquet` + 可选 REST Catalog） |
| | `rdx-paimon` | `paimonreader`、`paimonwriter`（`schema/`、`snapshot/`、`tag/`、`manifest/` + `.parquet`） |

---

## 内置插件清单（74/74）

- **Readers（38）**
  - 核心/文件：`streamreader`、`txtfilereader`、`jsonfilereader`、`httpreader`、`excelreader`、`dbfreader`
  - 关系型/通用：`rdbmsreader`、`sqlitereader`、`mysqlreader`、`postgresqlreader`、`clickhousereader`、`sqlserverreader`、`sybasereader`、`oraclereader`、`hanareader`、`accessreader`、`duckdbreader`
  - 云/对象存储/FTP：`s3reader`、`ftpreader`、`bigqueryreader`
  - NoSQL/搜索/消息：`redisreader`、`elasticsearchreader`、`kafkareader`、`mongodbreader`、`cassandrareader`
  - OLAP/时序：`dorisreader`、`databendreader`、`influxdb2reader`、`tdenginereader`、`iotdbreader`
  - Hadoop/HBase/Kudu：`hdfsreader`、`hivereader`、`hbase20xreader`、`hbase20xsqlreader`、`kudureader`
  - 湖仓：`deltalakereader`、`icebergreader`、`paimonreader`

- **Writers（36）**
  - 核心/文件：`streamwriter`、`txtfilewriter`、`excelwriter`、`dbfwriter`
  - 关系型/通用：`rdbmswriter`、`sqlitewriter`、`mysqlwriter`、`postgresqlwriter`、`clickhousewriter`、`greenplumwriter`、`sqlserverwriter`、`sybasewriter`、`oraclewriter`、`hanawriter`、`accesswriter`、`duckdbwriter`
  - 云/对象存储/FTP：`s3writer`、`ftpwriter`、`bigquerywriter`
  - NoSQL/搜索/消息：`rediswriter`、`elasticsearchwriter`、`kafkawriter`、`mongodbwriter`、`cassandrawriter`
  - OLAP/时序：`doriswriter`、`starrockswriter`、`databendwriter`、`influxdb2writer`、`tdenginewriter`、`iotdbwriter`
  - Hadoop/HBase/Kudu：`hdfswriter`、`hbase20xsqlwriter`、`kuduwriter`
  - 湖仓：`deltalakewriter`、`icebergwriter`、`paimonwriter`

**`rdbmsreader` / `rdbmswriter` 支持的 11 种 JDBC scheme**：
`jdbc:sqlite:`、`jdbc:mysql:`、`jdbc:postgresql:`、`jdbc:clickhouse:`、`jdbc:sqlserver:`、`jdbc:sybase:`、`jdbc:oracle:`、`jdbc:sap:`、`jdbc:ucanaccess:`、`jdbc:duckdb:`，以及仅用于读取的 `jdbc:hive2:`。缺失或不支持的 scheme 会直接返回 `ErrorCode::ConfigError`。

---

## 快速开始

### 1. 构建 Release 二进制

需要 Rust 工具链（edition 2024，已在 Rust `1.97.0` / macOS arm64 验证）：

```bash
cd rust/app
cargo build --release
```

产物位于：`rust/app/target/release/run-original-addax`。

### 2. 查看帮助、列出插件与生成模板

```bash
BIN=./rust/app/target/release/run-original-addax

# 帮助与版本
"$BIN" --help
"$BIN" --version

# 列出可用插件 / 生成任务模板
"$BIN" gen -l
"$BIN" gen -r streamreader -w txtfilewriter
```

### 3. 运行本地或远程任务

```bash
# 运行本地 JSON / YAML 任务
"$BIN" path/to/job.json

# 传参替换（-p）
"$BIN" -p"-DtableName=items" path/to/job.json

# 原生拉取远程任务配置（无需 JVM）
"$BIN" https://example.com/jobs/demo.json
```

### 4. 最小可运行示例（`streamreader` → `txtfilewriter`）

将以下内容保存为 `demo.json`：

```json
{
  "job": {
    "setting": { "speed": { "channel": 1 } },
    "content": {
      "reader": {
        "name": "streamreader",
        "parameter": {
          "column": [
            { "value": 1, "type": "long" },
            { "value": "hello-rdx", "type": "string" }
          ],
          "sliceRecordCount": 2
        }
      },
      "writer": {
        "name": "txtfilewriter",
        "parameter": {
          "path": "./out",
          "fileName": "demo",
          "writeMode": "truncate",
          "fieldDelimiter": ","
        }
      }
    }
  }
}
```

执行：

```bash
./rust/app/target/release/run-original-addax demo.json
cat ./out/demo.txt
```

### 5. 启动 HTTP 任务服务（`server` 模式）

```bash
./rust/app/target/release/run-original-addax server \
  --host 127.0.0.1 \
  --port 8080 \
  --max-concurrency 4 \
  --auth-token your-secret-token
```

主要接口：
- `GET /health`：健康检查
- `POST /api/submit`：提交 JSON 任务
- `GET /api/status?id=<job_id>`：查询任务状态
- `POST /api/cancel?id=<job_id>`：取消任务

---

## 验证与测试

```bash
# 全量校验 32 个 crate 的格式、Lint 与单元测试/E2E 测试
for d in rust/crates/* rust/app; do
  (cd "$d" && cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test --quiet) || exit 1
done

# 仅跑主 CLI 的端到端测试套件（Wave 3–10 共 22 个测试，17 个 Docker 真实测试默认 ignored）
cd rust/app && cargo test

# 一键启动低资源本地 Docker 栈并运行真实外部服务 E2E 测试（自动清理容器与卷）
./docker/run-live-e2e.sh          # Batch 1：Redis / Postgres / Nginx / Kafka（4/4）
./docker/run-live-e2e-batch2.sh   # Batch 2：MariaDB / MongoDB / InfluxDB 2.7 / RustFS S3（4/4）
./docker/run-live-e2e-batch3.sh   # Batch 3：FTP / ClickHouse / Elasticsearch（3/3）
./docker/run-live-e2e-batch4.sh   # Batch 4：TDengine / Cassandra 4.1 / Iceberg REST（3/3）
./docker/run-live-e2e-batch5.sh   # Batch 5：Databend / IoTDB 1.3.3 / DuckDB v2.0.1（3/3）

# rust-anything 回放与 obligation 检查（需安装 rust-anything CLI）
rust-anything app replay . --build rust/app/target/release/run-original-addax
rust-anything obligations . --check
```

---

## 验证边界与已知限制

为保持透明，以下是当前各插件已验证的测试级别与明确不支持项：

- **真实文件 / 内嵌库 E2E 已验证**：SQLite（含经由 `rdbms*` 分发）、Excel（`.xlsx`）、DBF（`.dbf`）、MS Access Jet 4（`.mdb` 二进制容器 + CRC-32）、HDFS 本地（`PARQUET`/`ORC`/`SEQ`/`TEXT`/`CSV+gzip`）、Delta Lake、Iceberg v2、Paimon、`txtfile*`、`jsonfile*`、`stream*` 及 `rdx server` 子进程 HTTP API。
- **本地真实 Docker 容器 E2E 已验证（共 17/17 通过）**：
  - Batch 1（`./docker/run-live-e2e.sh`，总内存上限 `< 700 MB`）：
    - `redis:7.4-alpine`（`rediswriter` / `redisreader` 读写往返与错误密码 fail-closed）
    - `postgres:16.8-alpine`（`postgresqlwriter` / `postgresqlreader`、`preSql` 建表、多类型、`ON CONFLICT` upsert、`WHERE`、`greenplumwriter`、`rdbmswriter` / `rdbmsreader` JDBC 分发）
    - `nginx:1.27-alpine`（`httpreader` 与原生远程 HTTP 任务配置拉取）
    - `apache/kafka-native:3.9.0`（`kafkawriter` 自动建 topic 与 `Produce v2` / `kafkareader` `Fetch v1` JSON 往返）
  - Batch 2（`./docker/run-live-e2e-batch2.sh`，总内存上限 `896 MB`）：
    - `mariadb:11.4`（`mysqlwriter` `preSql` 建表、`insert`/`replace`、`mysqlreader` `WHERE`、`dorisreader` MySQL 协议、`rdbmswriter` / `rdbmsreader` JDBC 分发与错误密码 fail-closed）
    - `mongo:7`（纯 Rust `OP_MSG` `mongodbwriter` `isDrop: true` + `insert`/`upsert`、`mongodbreader` `batchSize: 2` 真实 `find` + `getMore` 游标分页、嵌套路径 `meta.tag` 与查询过滤）
    - `influxdb:2.7-alpine`（`influxdb2writer` Line Protocol + 静态 tag + RFC3339 时间戳、`influxdb2reader` Flux 查询 + 真实 Annotated CSV 解析与错误 Token fail-closed）
    - `rustfs/rustfs:latest`（AWS SigV4 兼容 S3：`s3writer` gzip 写入与 `nonConflict` fail-closed、`s3reader` `ListObjectsV2` XML 通配符 `live/*.gz` + gzip 解压与错误密钥 fail-closed）
  - Batch 3（`./docker/run-live-e2e-batch3.sh`，总内存上限 `1344 MB`）：
    - `alpine:3.20` + `py3-pyftpdlib`（`ftpwriter` `truncate` / `nonConflict` fail-closed / `append`、`ftpreader` `PASV` + `NLST`/`RETR` 通配符 `/upload/*.csv` 与错误密码 fail-closed）
    - `clickhouse/clickhouse-server:24.8-alpine`（`clickhousewriter` `preSql` + `JSONEachRow`、`clickhousereader` `WHERE`、`rdbmswriter`/`rdbmsreader` `jdbc:clickhouse:` 分发与错误密码 fail-closed；实测修复了同时发送 `X-ClickHouse-*` 与 `Authorization` 导致的 403 `code 516`）
    - `elasticsearch:8.15.3`（`elasticsearchwriter` bulk `index`/`update` + `cleanup`、`elasticsearchreader` `batchSize: 2` + `scroll: 1m` 多页游标 + term 过滤与缺失索引 fail-closed）
  - Batch 4（`./docker/run-live-e2e-batch4.sh`，总内存上限 `1792 MB`）：
    - `tdengine/tdengine:latest`（`tdenginewriter` `preSql` 建库建表 + 批量 `INSERT`、`tdenginereader` `WHERE` 与错误密码 fail-closed）
    - `cassandra:4.1`（纯 Rust CQL v4：`cassandrawriter` `UNLOGGED BATCH` + `TTL`、`cassandrareader` `fetchSize: 2` 真实 `PAGING_STATE` 多页游标 + `ALLOW FILTERING` 与缺失 keyspace fail-closed）
    - `tabulario/iceberg-rest:1.6.0`（`icebergwriter`/`icebergreader` 经由真实 REST Catalog + 共享目录 Parquet 读写往返与缺失表 HTTP 404 fail-closed）
  - Batch 5（`./docker/run-live-e2e-batch5.sh`，总内存上限 `1536 MB` + DuckDB `--rm 128 MB`）：
    - `datafuselabs/databend:latest`（`databendwriter` `preSql` + `batchSize: 2`、`databendreader` `WHERE` 与错误密码 fail-closed；实测修复了 Databend `/v1/query` 返回 `BOOLEAN` 字符串 `"1"`/`"0"` 的解码问题）
    - `apache/iotdb:1.3.3-standalone`（`iotdbwriter` 树模型 `/rest/v2/insertTablet`、`iotdbreader` `/rest/v2/query` 与错误密码 fail-closed；实测修复了 `data_types`/`is_aligned` snake_case 字段与显式 `"column_names": null` 反序列化问题）
    - `duckdb/duckdb:latest` v2.0.1（`duckdbwriter`/`duckdbreader`、`rdbmswriter`/`rdbmsreader` `jdbc:duckdb:` 分发与缺失表 fail-closed）
- **Mock `TcpListener` 协议服务端 E2E 已验证（尚未连接真实外部集群测试）**：Doris/StarRocks Stream Load、BigQuery REST v2、SQL Server TDS 7.4、Sybase TDS 5.0、Oracle TNS、SAP HANA、WebHDFS（含 307 重定向）、HiveServer2 HTTP/TCP、HBase Stargate REST、Phoenix Avatica HTTP、Kudu `hrpc`。
- **CLI 桥接 / 不可达测试**：DuckDB 本地文件模式依赖 `duckdbBin` 或 `PATH` 中的 `duckdb` 可执行文件（已用脚本验证，缺失时返回 `ErrorCode::PluginInitError`）；`mongodbreader`、`sqlserverreader`、`kudureader` 已含 CLI 不可达 fail-closed 测试。
- **明确拒绝并返回错误（Fail-Closed）**：`protocol: "sftp"`、S3 `orc`/`parquet`、`dx_groovy`、`lzo`/`lzop` 编解码、`haveKerberos: true`（GSSAPI）及不支持的 `rdbms*` JDBC scheme。

---

## 相关文档

- [rust/HANDOFF.md](rust/HANDOFF.md)：32 个 crate 测试汇总、74 个插件清单与交接说明
- [rust/MAP.md](rust/MAP.md)：各 Wave 复刻进度与模块映射表
- [rust/DECISIONS.md](rust/DECISIONS.md)：架构决策记录（`ADR-001`–`ADR-010`）
- [rust/app-cases/replay-report.md](rust/app-cases/replay-report.md)：`rust-anything` 回放报告

## 许可证

本项目采用 [MIT License](LICENSE)。
