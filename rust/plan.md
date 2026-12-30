# Rust migration plan: Addax (Java)

9 packages, 132 source files (16666 lines), 0 test files, 0 UI files, grouped into 16 units.

> Planned: what `--package` and `--include` chose. Left out: files `--include` does not match: 240 files (`lib/addax-rdbms/src/main/java/com/wgzhao/addax/rdbms/reader/`, `lib/addax-rdbms/src/main/java/com/wgzhao/addax/rdbms/reader/util/`, `lib/addax-rdbms/src/main/java/com/wgzhao/addax/rdbms/util/`, `lib/addax-rdbms/src/main/java/com/wgzhao/addax/rdbms/writer/`, `lib/addax-rdbms/src/main/java/com/wgzhao/addax/rdbms/writer/util/`). `--package`, `--include` and `--exclude` choose what is planned.

| Ready | Caution | Blocked | Keep in source language |
| ---: | ---: | ---: | ---: |
| 8 | 8 | 0 | 0 |

## Start here

All candidate units are deferred. Resolve parse errors, export name collisions or blocked runtime boundaries before choosing a first port.

## Why these picks, and what is left to decide

- `core/src/main/java/com/wgzhao/addax/core/`: Defer this unit until the checks below are resolved. Runtime wave 1. The import cycle includes `core/src/main/java/com/wgzhao/addax/core/config/`, `core/src/main/java/com/wgzhao/addax/core/container/util/`, `core/src/main/java/com/wgzhao/addax/core/element/`, `core/src/main/java/com/wgzhao/addax/core/exception/` and 21 more. Check `core/src/main/java/com/wgzhao/addax/core/base/`, `core/src/main/java/com/wgzhao/addax/core/constant/`, `core/src/main/java/com/wgzhao/addax/core/meta/` first.
  - `bind` is defined twice. Rename one export. If they are in separate files, you can bridge a file alone.
  - Trace one entry through the cycle and test that boundary before splitting it.
  - Check for shared state on this path. Compare repeated calls and a fresh run.
  - Check for time or randomness on this path. Pin those inputs before recording.
  - Check concurrent access and verify ordering under repeated runs.
  - No Rust crate is known for `com.alibaba`, `com.wgzhao`, `groovy.lang`, `org.codehaus`: find one, or port them first.
  - 116 of 124 exports cannot cross the bridge as declared: `bridge` keeps them in the original and says why.
  - Look at `core/src/main/java/com/wgzhao/addax/core/element/ColumnCast.java:51`, `core/src/main/java/com/wgzhao/addax/core/util/container/LoadUtil.java:58`, `core/src/main/java/com/wgzhao/addax/core/element/ColumnCast.java:238`, `core/src/main/java/com/wgzhao/addax/core/container/util/JobAssignUtil.java:77`, `core/src/main/java/com/wgzhao/addax/core/job/JobContainer.java:61`.
- `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/util/`: Defer this unit until the checks below are resolved. Runtime wave 2. Check `core/src/main/java/com/wgzhao/addax/core/`, `core/src/main/java/com/wgzhao/addax/core/compress/` first.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. `bind` is defined twice. Rename one export. If they are in separate files, you can bridge a file alone.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. Verify the external package boundary before choosing a Rust replacement.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. Trace one entry through the cycle and test that boundary before splitting it.
  - Check for shared state on this path. Compare repeated calls and a fresh run.
  - Check for time or randomness on this path. Pin those inputs before recording.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. Check concurrent access and verify ordering under repeated runs.
  - 4 of 5 exports cannot cross the bridge as declared: `bridge` keeps them in the original and says why.
  - Look at `core/src/main/java/com/wgzhao/addax/core/element/ColumnCast.java:51`, `core/src/main/java/com/wgzhao/addax/core/util/container/LoadUtil.java:58`, `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/util/FileHelper.java:264`, `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/util/FileHelper.java:392`, `core/src/main/java/com/wgzhao/addax/core/job/JobContainer.java:61`.
- `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/writer/`: Defer this unit until the checks below are resolved. Runtime wave 3. Check `core/src/main/java/com/wgzhao/addax/core/`, `core/src/main/java/com/wgzhao/addax/core/base/`, `core/src/main/java/com/wgzhao/addax/core/compress/`, `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/util/` first.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. `bind` is defined twice. Rename one export. If they are in separate files, you can bridge a file alone.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. Trace one entry through the cycle and test that boundary before splitting it.
  - Check for shared state on this path. Compare repeated calls and a fresh run.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. Check for time or randomness on this path. Pin those inputs before recording.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. Check concurrent access and verify ordering under repeated runs.
  - No Rust crate is known for `com.wgzhao`: find one, or port it first.
  - 4 of 5 exports cannot cross the bridge as declared: `bridge` keeps them in the original and says why.
  - Look at `core/src/main/java/com/wgzhao/addax/core/element/ColumnCast.java:51`, `core/src/main/java/com/wgzhao/addax/core/util/container/LoadUtil.java:58`, `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/writer/StorageWriterUtil.java:600`, `core/src/main/java/com/wgzhao/addax/core/container/util/JobAssignUtil.java:77`, `core/src/main/java/com/wgzhao/addax/core/job/JobContainer.java:61`.
- `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/`: Defer this unit until the checks below are resolved. Runtime wave 2. Check `core/src/main/java/com/wgzhao/addax/core/`, `core/src/main/java/com/wgzhao/addax/core/base/`, `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/util/` first.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. `bind` is defined twice. Rename one export. If they are in separate files, you can bridge a file alone.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. Trace one entry through the cycle and test that boundary before splitting it.
  - Check for shared state on this path. Compare repeated calls and a fresh run.
  - Check for time or randomness on this path. Pin those inputs before recording.
  - Runtime dependency `core/src/main/java/com/wgzhao/addax/core/`. Check concurrent access and verify ordering under repeated runs.
  - No Rust crate is known for `com.wgzhao`: find one, or port it first.
  - 2 of 3 exports cannot cross the bridge as declared: `bridge` keeps them in the original and says why.
  - Look at `core/src/main/java/com/wgzhao/addax/core/element/ColumnCast.java:51`, `core/src/main/java/com/wgzhao/addax/core/util/container/LoadUtil.java:58`, `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/ColumnSpec.java:324`, `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/ColumnSpec.java:411`, `core/src/main/java/com/wgzhao/addax/core/job/JobContainer.java:61`.

## Order by package

The full import wave includes type-only dependencies. Use the runtime plan under Start here for port order.

### 1. addax-core (`core`, portable, 0 test files)

| Full import wave | Unit | Status | Lines | Readiness | Bridge | Main risks |
| ---: | --- | --- | ---: | ---: | --- | --- |
| 0 | `core/src/main/java/com/wgzhao/addax/core/constant/` | ready | 20 | 97 | JNI | - |
| 0 | `core/src/main/java/com/wgzhao/addax/core/meta/` | caution | 93 | 88 | JNI | Null references (8); Clock and random numbers (3) |
| 0 | `core/src/main/java/com/wgzhao/addax/core/compress/` | ready | 202 | 64 | JNI | Dynamic typing (5); Integer width and overflow (5) |
| 0 | `core/src/main/java/com/wgzhao/addax/core/base/` | ready | 205 | 58 | JNI | Hash iteration order (3); Integer width and overflow (4) |
| 1 | `core/src/main/java/com/wgzhao/addax/core/` | caution | 9935 | 0 | JNI | String offsets and slicing (34); Hash iteration order (31) |

### 2. addax-gen (`lib/addax-gen`, portable, 0 test files)

| Full import wave | Unit | Status | Lines | Readiness | Bridge | Main risks |
| ---: | --- | --- | ---: | ---: | --- | --- |
| 2 | `lib/addax-gen/src/main/java/com/wgzhao/addax/gen/` | caution | 696 | 24 | JNI | String offsets and slicing (26); Hash iteration order (2) |

### 3. addax-storage (`lib/addax-storage`, portable, 0 test files)

| Full import wave | Unit | Status | Lines | Readiness | Bridge | Main risks |
| ---: | --- | --- | ---: | ---: | --- | --- |
| 2 | `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/util/` | ready | 261 | 60 | JNI | Hash iteration order (3); Null references (5) |
| 2 | `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/reader/` | caution | 416 | 49 | JNI | String offsets and slicing (5); Null references (25) |
| 3 | `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/writer/` | caution | 438 | 37 | JNI | String offsets and slicing (8); Hash iteration order (3) |

### 4. httpreader (`plugin/reader/httpreader`, portable, 0 test files)

| Full import wave | Unit | Status | Lines | Readiness | Bridge | Main risks |
| ---: | --- | --- | ---: | ---: | --- | --- |
| 2 | `plugin/reader/httpreader/src/main/java/com/wgzhao/addax/plugin/reader/httpreader/` | caution | 905 | 17 | JNI | Hash iteration order (2); Null references (64) |

### 5. jsonfilereader (`plugin/reader/jsonfilereader`, portable, 0 test files)

| Full import wave | Unit | Status | Lines | Readiness | Bridge | Main risks |
| ---: | --- | --- | ---: | ---: | --- | --- |
| 3 | `plugin/reader/jsonfilereader/src/main/java/com/wgzhao/addax/plugin/reader/jsonfilereader/` | ready | 469 | 51 | JNI | Null references (29); Dynamic typing (11) |

### 6. streamreader (`plugin/reader/streamreader`, portable, 0 test files)

| Full import wave | Unit | Status | Lines | Readiness | Bridge | Main risks |
| ---: | --- | --- | ---: | ---: | --- | --- |
| 0 | `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/util/` | caution | 1735 | 39 | JNI | String offsets and slicing (3); Division and modulo (2) |
| 2 | `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/` | caution | 608 | 25 | JNI | Hash iteration order (5); String offsets and slicing (1) |

### 7. txtfilereader (`plugin/reader/txtfilereader`, portable, 0 test files)

| Full import wave | Unit | Status | Lines | Readiness | Bridge | Main risks |
| ---: | --- | --- | ---: | ---: | --- | --- |
| 3 | `plugin/reader/txtfilereader/src/main/java/com/wgzhao/addax/plugin/reader/txtfilereader/` | ready | 220 | 67 | JNI | String offsets and slicing (2); Null references (12) |

### 8. streamwriter (`plugin/writer/streamwriter`, portable, 0 test files)

| Full import wave | Unit | Status | Lines | Readiness | Bridge | Main risks |
| ---: | --- | --- | ---: | ---: | --- | --- |
| 2 | `plugin/writer/streamwriter/src/main/java/com/wgzhao/addax/plugin/writer/streamwriter/` | ready | 224 | 61 | JNI | String offsets and slicing (2); Null references (8) |

### 9. txtfilewriter (`plugin/writer/txtfilewriter`, portable, 0 test files)

| Full import wave | Unit | Status | Lines | Readiness | Bridge | Main risks |
| ---: | --- | --- | ---: | ---: | --- | --- |
| 4 | `plugin/writer/txtfilewriter/src/main/java/com/wgzhao/addax/plugin/writer/txtfilewriter/` | ready | 239 | 65 | JNI | Hash iteration order (2); Regexes built at runtime (1) |

## Maven dependencies

| Package | Units | Rust | Fit | Note |
| --- | ---: | --- | --- | --- |
| `com.wgzhao` | 10 | ? | unknown |  |
| `com.alibaba` | 4 | ? | unknown |  |
| `com.jayway` | 1 | ? | unknown |  |
| `groovy.lang` | 1 | ? | unknown |  |
| `org.anarres` | 1 | ? | unknown |  |
| `org.codehaus` | 1 | ? | unknown |  |
| `org.apache.commons` | 11 | std, itertools | partial |  |
| `org.slf4j` | 11 | tracing | good |  |
| `org.yaml` | 1 | serde_yaml_ng | good |  |

Fit is a judgement; no row here was tested. An input in a note shows one known difference, not every one.

## Risk guide

- **String offsets and slicing** (High): Rust slices strings at UTF-8 byte offsets that fall on character boundaries. Convert offsets from the source's indexing units as needed and test with non-ASCII text.
- **Regex features the `regex` crate lacks** (High): Lookaround, backreferences and the `y` flag are not in the `regex` crate. Use `fancy-regex` for those patterns, or rewrite them, and test them on non-ASCII text: `\w`, `\b` and case-insensitive matching differ between engines even where a pattern compiles. JS `/i` without `u` never matches a non-ASCII letter to an ASCII one, Rust `(?i)` does (`ſ` matches `s`, the Kelvin sign `K` matches `k`): write `(?i-u)` or compare with `eq_ignore_ascii_case`.
- **Regexes built at runtime** (High): Patterns come from data or config, in the original language's regex syntax. Rust regex syntax differs, so user-visible behavior can change. Pin it with tests on real patterns.
- **Dynamic typing** (Medium): Values whose shape is checked at runtime need an explicit Rust enum or `serde_json::Value`.
- **Exceptions** (Low): Represent source exceptions with `Result`. Preserve the original exception type and message when errors cross the bridge.
- **Class inheritance** (Medium): Class hierarchies become traits plus composition; `instanceof` checks become enums.
- **Reflection and prototypes** (Medium): Proxy, Reflect, Symbol and prototype tricks need a redesign, not a translation.
- **Callback-shaped APIs** (Medium): Function-typed parameters and methods cross the bridge on every call. Keep boundaries coarse: pass data in, get data out.
- **Integer width and overflow** (Medium): Python ints never overflow; C, Go and Java ints wrap or are undefined on overflow. Pick i64, i128 or a bignum crate deliberately, and use wrapping_* where the source wraps.
- **Division and modulo** (Medium): Java integer `/` and `%` truncate toward zero and the remainder takes the sign of the dividend, like Rust: do not add a floor correction or switch to `div_euclid`, each changes some results when an operand is negative. An integer zero divisor throws ArithmeticException: return `Err`, since `wrapping_div` panics on it too. `MIN_VALUE / -1` wraps to `MIN_VALUE` and `MIN_VALUE % -1` is 0, where Rust panics: use `wrapping_div` and `wrapping_rem` at the source's width (`i32` for an int, short or byte, since Java and Kotlin divide those as int, and `i64` for a long). Float division by zero gives an infinity or NaN, as in Rust.
- **Hash iteration order** (High): Set and map iteration order comes from the source language's hash function. A port cannot reproduce it: sort before output, or make the order part of the contract.
- **Concurrency** (Medium): Threads, goroutines and locks need a design in Rust (channels, Send/Sync), not a line-by-line translation; keep concurrency in the caller where possible.
- **Null references** (Medium): Any reference may be null in the source: decide per parameter whether it is `Option` and what null means, instead of mapping every value to `Option`.
- **Clock and random numbers** (Low): Results that depend on the time or on random numbers differ on every run, so a recording cannot pin them down, and `record` cannot fix the clock or the seed of a Java original. `bridge` keeps a function that takes nothing and reads the clock or randomness in Java, since its one recorded case is one moment. For the others, pass the time and the seed in as parameters, so the same arguments give the same result in the original and in the port.
- **State outside the arguments (globals, environment)** (Medium): A function that reads or changes a module, package or global variable, or reads the environment, does not depend on its arguments alone: a port owns a second copy of the variable (other code of the source module no longer sees its changes) and a recording holds this machine's value. `bridge` keeps such an export in the source language; port it together with the state, or pass the state in as a parameter.
- **Global and app state** (Medium): The result depends on state the running app owns: a singleton reached through a static accessor (`LocaleManager.instance()`, `getInstance()`) or a static field that changes. A port has no such state to read, so `bridge` keeps a function that reads it, directly or through the unit's other functions, in the original. Port the pure part with that state as parameters (the locale, the visitor id) and leave the read in the caller.

## Whole app

Shape: **cli**.

| Entry point | Kind | Found from |
| --- | --- | --- |
| `core/src/main/java/com/wgzhao/addax/core/Engine.java` | cli | `public static void main(` at core/src/main/java/com/wgzhao/addax/core/Engine.java:162 |
| `core/src/main/java/com/wgzhao/addax/core/util/EncryptUtil.java` | cli | `public static void main(` at core/src/main/java/com/wgzhao/addax/core/util/EncryptUtil.java:134 |
| `lib/addax-gen/src/main/java/com/wgzhao/addax/gen/AddaxGen.java` | cli | `public static void main(` at lib/addax-gen/src/main/java/com/wgzhao/addax/gen/AddaxGen.java:111 |

### Every dependency

| Dependency | Declared | Used by | Rust | Fit | Note |
| --- | --- | --- | --- | --- | --- |
| `com.wgzhao` | no | 10 | ? | unknown |  |
| `com.alibaba` | no | 4 | ? | unknown |  |
| `com.jayway` | no | 1 | ? | unknown |  |
| `groovy.lang` | no | 1 | ? | unknown |  |
| `org.anarres` | no | 1 | ? | unknown |  |
| `org.codehaus` | no | 1 | ? | unknown |  |
| `at.yawk.lz4:lz4-java` | yes | 0 | ? | unknown |  |
| `com.alibaba.fastjson2:fastjson2` | yes | 0 | ? | unknown |  |
| `com.alibaba:druid` | yes | 0 | ? | unknown |  |
| `com.amazonaws:aws-java-sdk-s3` | yes | 0 | ? | unknown |  |
| `com.amazonaws:aws-java-sdk-sts` | yes | 0 | ? | unknown |  |
| `com.clickhouse:clickhouse-jdbc` | yes | 0 | ? | unknown |  |
| `com.databend:databend-jdbc` | yes | 0 | ? | unknown |  |
| `com.datastax.cassandra:cassandra-driver-core` | yes | 0 | ? | unknown |  |
| `com.esotericsoftware:kryo` | yes | 0 | ? | unknown |  |
| `com.fasterxml.woodstox:woodstox-core` | yes | 0 | ? | unknown |  |
| `com.github.albfernandez:javadbf` | yes | 0 | ? | unknown |  |
| `com.github.luben:zstd-jni` | yes | 0 | ? | unknown |  |
| `com.github.mwiede:jsch` | yes | 0 | ? | unknown |  |
| `com.google.cloud:google-cloud-bigquery` | yes | 0 | ? | unknown |  |
| `com.ibm.db2.jcc:db2jcc` | yes | 0 | ? | unknown |  |
| `com.influxdb:influxdb-client-java` | yes | 0 | ? | unknown |  |
| `com.jayway.jsonpath:json-path` | yes | 0 | ? | unknown |  |
| `com.microsoft.sqlserver:mssql-jdbc` | yes | 0 | ? | unknown |  |
| `com.moilioncircle:redis-replicator` | yes | 0 | ? | unknown |  |
| `com.oracle.database.jdbc:ojdbc8` | yes | 0 | ? | unknown |  |
| `com.sap.cloud.db.jdbc:ngdbc` | yes | 0 | ? | unknown |  |
| `com.taosdata.jdbc:taos-jdbcdriver` | yes | 0 | ? | unknown |  |
| `com.wgzhao.addax:addax-core` | yes | 0 | ? | unknown |  |
| `com.wgzhao.addax:addax-rdbms` | yes | 0 | ? | unknown |  |
| `com.wgzhao.addax:addax-storage` | yes | 0 | ? | unknown |  |
| `commons-cli:commons-cli` | yes | 0 | ? | unknown |  |
| `commons-codec:commons-codec` | yes | 0 | ? | unknown |  |
| `commons-io:commons-io` | yes | 0 | ? | unknown |  |
| `commons-lang:commons-lang` | yes | 0 | ? | unknown |  |
| `commons-net:commons-net` | yes | 0 | ? | unknown |  |
| `io.airlift:aircompressor` | yes | 0 | ? | unknown |  |
| `io.delta:delta-kernel-api` | yes | 0 | ? | unknown |  |
| `io.delta:delta-kernel-defaults` | yes | 0 | ? | unknown |  |
| `io.github.spannm:ucanaccess` | yes | 0 | ? | unknown |  |
| `io.netty:netty-codec` | yes | 0 | ? | unknown |  |
| `io.netty:netty-common` | yes | 0 | ? | unknown |  |
| `io.netty:netty-handler` | yes | 0 | ? | unknown |  |
| `io.netty:netty-transport` | yes | 0 | ? | unknown |  |
| `jdbc.sybase:jconn4` | yes | 0 | ? | unknown |  |
| `net.minidev:json-smart` | yes | 0 | ? | unknown |  |
| `ognl:ognl` | yes | 0 | ? | unknown |  |
| `oracle:sdoapi` | yes | 0 | ? | unknown |  |
| `org.anarres.lzo:lzo-core` | yes | 0 | ? | unknown |  |
| `org.apache.arrow:flight-sql-jdbc-core` | yes | 0 | ? | unknown |  |
| `org.apache.avro:avro` | yes | 0 | ? | unknown |  |
| `org.apache.curator:curator-framework` | yes | 0 | ? | unknown |  |
| `org.apache.hadoop:hadoop-aws` | yes | 0 | ? | unknown |  |
| `org.apache.hadoop:hadoop-common` | yes | 0 | ? | unknown |  |
| `org.apache.hadoop:hadoop-hdfs-client` | yes | 0 | ? | unknown |  |
| `org.apache.hadoop:hadoop-mapreduce-client-core` | yes | 0 | ? | unknown |  |
| `org.apache.hbase:hbase-client` | yes | 0 | ? | unknown |  |
| `org.apache.hbase:hbase-common` | yes | 0 | ? | unknown |  |
| `org.apache.hive.shims:hive-shims-common` | yes | 0 | ? | unknown |  |
| `org.apache.hive:hive-common` | yes | 0 | ? | unknown |  |
| `org.apache.hive:hive-jdbc` | yes | 0 | ? | unknown |  |
| `org.apache.hive:hive-serde` | yes | 0 | ? | unknown |  |
| `org.apache.hive:hive-service` | yes | 0 | ? | unknown |  |
| `org.apache.hive:hive-service-rpc` | yes | 0 | ? | unknown |  |
| `org.apache.hive:hive-standalone-metastore` | yes | 0 | ? | unknown |  |
| `org.apache.hive:hive-storage-api` | yes | 0 | ? | unknown |  |
| `org.apache.iceberg:iceberg-api` | yes | 0 | ? | unknown |  |
| `org.apache.iceberg:iceberg-arrow` | yes | 0 | ? | unknown |  |
| `org.apache.iceberg:iceberg-aws` | yes | 0 | ? | unknown |  |
| `org.apache.iceberg:iceberg-common` | yes | 0 | ? | unknown |  |
| `org.apache.iceberg:iceberg-core` | yes | 0 | ? | unknown |  |
| `org.apache.iceberg:iceberg-data` | yes | 0 | ? | unknown |  |
| `org.apache.iceberg:iceberg-hive-metastore` | yes | 0 | ? | unknown |  |
| `org.apache.iceberg:iceberg-orc` | yes | 0 | ? | unknown |  |
| `org.apache.iceberg:iceberg-parquet` | yes | 0 | ? | unknown |  |
| `org.apache.iotdb:iotdb-jdbc` | yes | 0 | ? | unknown |  |
| `org.apache.iotdb:iotdb-session` | yes | 0 | ? | unknown |  |
| `org.apache.kudu:kudu-client` | yes | 0 | ? | unknown |  |
| `org.apache.orc:orc-core` | yes | 0 | ? | unknown |  |
| `org.apache.paimon:paimon-core` | yes | 0 | ? | unknown |  |
| `org.apache.paimon:paimon-format` | yes | 0 | ? | unknown |  |
| `org.apache.parquet:parquet-avro` | yes | 0 | ? | unknown |  |
| `org.apache.parquet:parquet-hadoop-bundle` | yes | 0 | ? | unknown |  |
| `org.apache.phoenix:phoenix-queryserver-client` | yes | 0 | ? | unknown |  |
| `org.apache.poi:poi` | yes | 0 | ? | unknown |  |
| `org.apache.poi:poi-ooxml` | yes | 0 | ? | unknown |  |
| `org.apache.thrift:libthrift` | yes | 0 | ? | unknown |  |
| `org.apache.zookeeper:zookeeper` | yes | 0 | ? | unknown |  |
| `org.codehaus.groovy:groovy` | yes | 0 | ? | unknown |  |
| `org.codehaus.janino:janino` | yes | 0 | ? | unknown |  |
| `org.duckdb:duckdb_jdbc` | yes | 0 | ? | unknown |  |
| `org.fusesource.jansi:jansi` | yes | 0 | ? | unknown |  |
| `org.locationtech.jts:jts-core` | yes | 0 | ? | unknown |  |
| `org.mongodb:mongo-java-driver` | yes | 0 | ? | unknown |  |
| `org.tukaani:xz` | yes | 0 | ? | unknown |  |
| `software.amazon.awssdk:s3` | yes | 0 | ? | unknown |  |
| `org.apache.commons:commons-compress` (also `org.apache.commons`, `org.apache.commons:commons-csv`, `org.apache.commons:commons-dbcp2`, `org.apache.commons:commons-exec`, `org.apache.commons:commons-lang3`, `org.apache.commons:commons-text`) | yes | 11 | std, itertools | partial |  |
| `com.google.guava:guava` | yes | 0 | std, itertools, indexmap | partial | Guava spans many crates |
| `org.apache.kafka:kafka-clients` | yes | 0 | rdkafka | partial | librdkafka bindings; the client API differs |
| `ch.qos.logback:logback-classic` (also `ch.qos.logback:logback-core`, `org.apache.logging.log4j:log4j-to-slf4j`, `org.slf4j`, `org.slf4j:log4j-over-slf4j`, `org.slf4j:slf4j-api`) | yes | 11 | tracing | good |  |
| `org.yaml:snakeyaml` (also `org.yaml`) | yes | 1 | serde_yaml_ng | good |  |
| `com.fasterxml.jackson.core:jackson-annotations` (also `com.fasterxml.jackson.core:jackson-core`, `com.fasterxml.jackson.core:jackson-databind`, `com.fasterxml.jackson.datatype:jackson-datatype-jdk8`, `com.fasterxml.jackson.datatype:jackson-datatype-jsr310`, `com.google.code.gson:gson`) | yes | 0 | serde_json | good |  |
| `com.google.protobuf:protobuf-java` | yes | 0 | prost | good |  |
| `com.mysql:mysql-connector-j` | yes | 0 | mysql_async, sqlx | good |  |
| `org.apache.httpcomponents.client5:httpclient5-fluent` (also `org.apache.httpcomponents:httpclient`, `org.apache.httpcomponents:httpcore`) | yes | 0 | reqwest | good |  |
| `org.postgresql:postgresql` | yes | 0 | tokio-postgres, sqlx | good |  |
| `org.xerial.snappy:snappy-java` (also `org.xerial:sqlite-jdbc`) | yes | 0 | rusqlite | good |  |
| `redis.clients:jedis` | yes | 0 | redis | good |  |

Fit is a judgement; no row here was tested. An input in a note shows one known difference, not every one.

### Pieces, in port order

- wave 0: `core/src/main/java/com/wgzhao/addax/core/base/` (205 lines)
- wave 0: `core/src/main/java/com/wgzhao/addax/core/compress/` (202 lines)
- wave 0: `core/src/main/java/com/wgzhao/addax/core/constant/` (20 lines)
- wave 0: `core/src/main/java/com/wgzhao/addax/core/meta/` (93 lines)
- wave 0: `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/util/` (1735 lines)
- wave 1: `core/src/main/java/com/wgzhao/addax/core/`, `core/src/main/java/com/wgzhao/addax/core/config/`, `core/src/main/java/com/wgzhao/addax/core/container/util/`, `core/src/main/java/com/wgzhao/addax/core/element/`, `core/src/main/java/com/wgzhao/addax/core/exception/`, `core/src/main/java/com/wgzhao/addax/core/job/`, `core/src/main/java/com/wgzhao/addax/core/job/scheduler/`, `core/src/main/java/com/wgzhao/addax/core/plugin/`, `core/src/main/java/com/wgzhao/addax/core/spi/`, `core/src/main/java/com/wgzhao/addax/core/statistics/`, `core/src/main/java/com/wgzhao/addax/core/statistics/communication/`, `core/src/main/java/com/wgzhao/addax/core/statistics/container/communicator/`, `core/src/main/java/com/wgzhao/addax/core/statistics/container/communicator/job/`, `core/src/main/java/com/wgzhao/addax/core/statistics/container/communicator/taskgroup/`, `core/src/main/java/com/wgzhao/addax/core/statistics/plugin/`, `core/src/main/java/com/wgzhao/addax/core/statistics/plugin/task/`, `core/src/main/java/com/wgzhao/addax/core/statistics/plugin/task/util/`, `core/src/main/java/com/wgzhao/addax/core/taskgroup/`, `core/src/main/java/com/wgzhao/addax/core/taskgroup/runner/`, `core/src/main/java/com/wgzhao/addax/core/transport/channel/`, `core/src/main/java/com/wgzhao/addax/core/transport/channel/memory/`, `core/src/main/java/com/wgzhao/addax/core/transport/exchanger/`, `core/src/main/java/com/wgzhao/addax/core/transport/record/`, `core/src/main/java/com/wgzhao/addax/core/transport/transformer/`, `core/src/main/java/com/wgzhao/addax/core/util/`, `core/src/main/java/com/wgzhao/addax/core/util/container/`, tangled: one piece (9935 lines)
- wave 2: `lib/addax-gen/src/main/java/com/wgzhao/addax/gen/` (696 lines)
- wave 2: `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/reader/` (416 lines)
- wave 2: `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/util/` (261 lines)
- wave 2: `plugin/reader/httpreader/src/main/java/com/wgzhao/addax/plugin/reader/httpreader/` (905 lines)
- wave 2: `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/` (608 lines)
- wave 2: `plugin/writer/streamwriter/src/main/java/com/wgzhao/addax/plugin/writer/streamwriter/` (224 lines)
- wave 3: `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/writer/` (438 lines)
- wave 3: `plugin/reader/jsonfilereader/src/main/java/com/wgzhao/addax/plugin/reader/jsonfilereader/` (469 lines)
- wave 3: `plugin/reader/txtfilereader/src/main/java/com/wgzhao/addax/plugin/reader/txtfilereader/` (220 lines)
- wave 4: `plugin/writer/txtfilewriter/src/main/java/com/wgzhao/addax/plugin/writer/txtfilewriter/` (239 lines)

### Decisions for the user

**D1** (shape): The app is a cli, entered through core/src/main/java/com/wgzhao/addax/core/Engine.java, core/src/main/java/com/wgzhao/addax/core/util/EncryptUtil.java, lib/addax-gen/src/main/java/com/wgzhao/addax/gen/AddaxGen.java. Port every entry point, in that shape?

> Yes: a clap front door (`app front-door`) takes every command over first

**D2** (error text): `app replay` compares the original's error messages (standard error) byte for byte. Is their exact wording part of the contract (scripts or users match on it)?

> Keep it exact (the default) when anything reads the messages; otherwise record with `--stderr status-only`, so a case that fails with the original's exit code or status passes on other wording

**D3** (dependency com.wgzhao): Which crate replaces com.wgzhao (used by 10 units)?

> Research it against primary sources into rust/research/com.wgzhao.md before porting what uses it

**D4** (dependency com.alibaba): Which crate replaces com.alibaba (used by 4 units)?

> Research it against primary sources into rust/research/com.alibaba.md before porting what uses it

**D5** (dependency com.jayway): Which crate replaces com.jayway (used by 1 unit)?

> Research it against primary sources into rust/research/com.jayway.md before porting what uses it

**D6** (dependency groovy.lang): Which crate replaces groovy.lang (used by 1 unit)?

> Research it against primary sources into rust/research/groovy.lang.md before porting what uses it

**D7** (dependency org.anarres): Which crate replaces org.anarres (used by 1 unit)?

> Research it against primary sources into rust/research/org.anarres.md before porting what uses it

**D8** (dependency org.codehaus): Which crate replaces org.codehaus (used by 1 unit)?

> Research it against primary sources into rust/research/org.codehaus.md before porting what uses it

**D9** (dependency at.yawk.lz4:lz4-java): Which crate replaces at.yawk.lz4:lz4-java (declared, no unit imports it)?

> Research it against primary sources into rust/research/at.yawk.lz4-lz4-java.md before porting what uses it

**D10** (dependency com.alibaba.fastjson2:fastjson2): Which crate replaces com.alibaba.fastjson2:fastjson2 (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.alibaba.fastjson2-fastjson2.md before porting what uses it

**D11** (dependency com.alibaba:druid): Which crate replaces com.alibaba:druid (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.alibaba-druid.md before porting what uses it

**D12** (dependency com.amazonaws:aws-java-sdk-s3): Which crate replaces com.amazonaws:aws-java-sdk-s3 (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.amazonaws-aws-java-sdk-s3.md before porting what uses it

**D13** (dependency com.amazonaws:aws-java-sdk-sts): Which crate replaces com.amazonaws:aws-java-sdk-sts (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.amazonaws-aws-java-sdk-sts.md before porting what uses it

**D14** (dependency com.clickhouse:clickhouse-jdbc): Which crate replaces com.clickhouse:clickhouse-jdbc (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.clickhouse-clickhouse-jdbc.md before porting what uses it

**D15** (dependency com.databend:databend-jdbc): Which crate replaces com.databend:databend-jdbc (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.databend-databend-jdbc.md before porting what uses it

**D16** (dependency com.datastax.cassandra:cassandra-driver-core): Which crate replaces com.datastax.cassandra:cassandra-driver-core (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.datastax.cassandra-cassandra-driver-core.md before porting what uses it

**D17** (dependency com.esotericsoftware:kryo): Which crate replaces com.esotericsoftware:kryo (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.esotericsoftware-kryo.md before porting what uses it

**D18** (dependency com.fasterxml.woodstox:woodstox-core): Which crate replaces com.fasterxml.woodstox:woodstox-core (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.fasterxml.woodstox-woodstox-core.md before porting what uses it

**D19** (dependency com.github.albfernandez:javadbf): Which crate replaces com.github.albfernandez:javadbf (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.github.albfernandez-javadbf.md before porting what uses it

**D20** (dependency com.github.luben:zstd-jni): Which crate replaces com.github.luben:zstd-jni (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.github.luben-zstd-jni.md before porting what uses it

**D21** (dependency com.github.mwiede:jsch): Which crate replaces com.github.mwiede:jsch (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.github.mwiede-jsch.md before porting what uses it

**D22** (dependency com.google.cloud:google-cloud-bigquery): Which crate replaces com.google.cloud:google-cloud-bigquery (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.google.cloud-google-cloud-bigquery.md before porting what uses it

**D23** (dependency com.ibm.db2.jcc:db2jcc): Which crate replaces com.ibm.db2.jcc:db2jcc (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.ibm.db2.jcc-db2jcc.md before porting what uses it

**D24** (dependency com.influxdb:influxdb-client-java): Which crate replaces com.influxdb:influxdb-client-java (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.influxdb-influxdb-client-java.md before porting what uses it

**D25** (dependency com.jayway.jsonpath:json-path): Which crate replaces com.jayway.jsonpath:json-path (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.jayway.jsonpath-json-path.md before porting what uses it

**D26** (dependency com.microsoft.sqlserver:mssql-jdbc): Which crate replaces com.microsoft.sqlserver:mssql-jdbc (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.microsoft.sqlserver-mssql-jdbc.md before porting what uses it

**D27** (dependency com.moilioncircle:redis-replicator): Which crate replaces com.moilioncircle:redis-replicator (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.moilioncircle-redis-replicator.md before porting what uses it

**D28** (dependency com.oracle.database.jdbc:ojdbc8): Which crate replaces com.oracle.database.jdbc:ojdbc8 (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.oracle.database.jdbc-ojdbc8.md before porting what uses it

**D29** (dependency com.sap.cloud.db.jdbc:ngdbc): Which crate replaces com.sap.cloud.db.jdbc:ngdbc (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.sap.cloud.db.jdbc-ngdbc.md before porting what uses it

**D30** (dependency com.taosdata.jdbc:taos-jdbcdriver): Which crate replaces com.taosdata.jdbc:taos-jdbcdriver (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.taosdata.jdbc-taos-jdbcdriver.md before porting what uses it

**D31** (dependency com.wgzhao.addax:addax-core): Which crate replaces com.wgzhao.addax:addax-core (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.wgzhao.addax-addax-core.md before porting what uses it

**D32** (dependency com.wgzhao.addax:addax-rdbms): Which crate replaces com.wgzhao.addax:addax-rdbms (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.wgzhao.addax-addax-rdbms.md before porting what uses it

**D33** (dependency com.wgzhao.addax:addax-storage): Which crate replaces com.wgzhao.addax:addax-storage (declared, no unit imports it)?

> Research it against primary sources into rust/research/com.wgzhao.addax-addax-storage.md before porting what uses it

**D34** (dependency commons-cli:commons-cli): Which crate replaces commons-cli:commons-cli (declared, no unit imports it)?

> Research it against primary sources into rust/research/commons-cli-commons-cli.md before porting what uses it

**D35** (dependency commons-codec:commons-codec): Which crate replaces commons-codec:commons-codec (declared, no unit imports it)?

> Research it against primary sources into rust/research/commons-codec-commons-codec.md before porting what uses it

**D36** (dependency commons-io:commons-io): Which crate replaces commons-io:commons-io (declared, no unit imports it)?

> Research it against primary sources into rust/research/commons-io-commons-io.md before porting what uses it

**D37** (dependency commons-lang:commons-lang): Which crate replaces commons-lang:commons-lang (declared, no unit imports it)?

> Research it against primary sources into rust/research/commons-lang-commons-lang.md before porting what uses it

**D38** (dependency commons-net:commons-net): Which crate replaces commons-net:commons-net (declared, no unit imports it)?

> Research it against primary sources into rust/research/commons-net-commons-net.md before porting what uses it

**D39** (dependency io.airlift:aircompressor): Which crate replaces io.airlift:aircompressor (declared, no unit imports it)?

> Research it against primary sources into rust/research/io.airlift-aircompressor.md before porting what uses it

**D40** (dependency io.delta:delta-kernel-api): Which crate replaces io.delta:delta-kernel-api (declared, no unit imports it)?

> Research it against primary sources into rust/research/io.delta-delta-kernel-api.md before porting what uses it

**D41** (dependency io.delta:delta-kernel-defaults): Which crate replaces io.delta:delta-kernel-defaults (declared, no unit imports it)?

> Research it against primary sources into rust/research/io.delta-delta-kernel-defaults.md before porting what uses it

**D42** (dependency io.github.spannm:ucanaccess): Which crate replaces io.github.spannm:ucanaccess (declared, no unit imports it)?

> Research it against primary sources into rust/research/io.github.spannm-ucanaccess.md before porting what uses it

**D43** (dependency io.netty:netty-codec): Which crate replaces io.netty:netty-codec (declared, no unit imports it)?

> Research it against primary sources into rust/research/io.netty-netty-codec.md before porting what uses it

**D44** (dependency io.netty:netty-common): Which crate replaces io.netty:netty-common (declared, no unit imports it)?

> Research it against primary sources into rust/research/io.netty-netty-common.md before porting what uses it

**D45** (dependency io.netty:netty-handler): Which crate replaces io.netty:netty-handler (declared, no unit imports it)?

> Research it against primary sources into rust/research/io.netty-netty-handler.md before porting what uses it

**D46** (dependency io.netty:netty-transport): Which crate replaces io.netty:netty-transport (declared, no unit imports it)?

> Research it against primary sources into rust/research/io.netty-netty-transport.md before porting what uses it

**D47** (dependency jdbc.sybase:jconn4): Which crate replaces jdbc.sybase:jconn4 (declared, no unit imports it)?

> Research it against primary sources into rust/research/jdbc.sybase-jconn4.md before porting what uses it

**D48** (dependency net.minidev:json-smart): Which crate replaces net.minidev:json-smart (declared, no unit imports it)?

> Research it against primary sources into rust/research/net.minidev-json-smart.md before porting what uses it

**D49** (dependency ognl:ognl): Which crate replaces ognl:ognl (declared, no unit imports it)?

> Research it against primary sources into rust/research/ognl-ognl.md before porting what uses it

**D50** (dependency oracle:sdoapi): Which crate replaces oracle:sdoapi (declared, no unit imports it)?

> Research it against primary sources into rust/research/oracle-sdoapi.md before porting what uses it

**D51** (dependency org.anarres.lzo:lzo-core): Which crate replaces org.anarres.lzo:lzo-core (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.anarres.lzo-lzo-core.md before porting what uses it

**D52** (dependency org.apache.arrow:flight-sql-jdbc-core): Which crate replaces org.apache.arrow:flight-sql-jdbc-core (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.arrow-flight-sql-jdbc-core.md before porting what uses it

**D53** (dependency org.apache.avro:avro): Which crate replaces org.apache.avro:avro (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.avro-avro.md before porting what uses it

**D54** (dependency org.apache.curator:curator-framework): Which crate replaces org.apache.curator:curator-framework (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.curator-curator-framework.md before porting what uses it

**D55** (dependency org.apache.hadoop:hadoop-aws): Which crate replaces org.apache.hadoop:hadoop-aws (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hadoop-hadoop-aws.md before porting what uses it

**D56** (dependency org.apache.hadoop:hadoop-common): Which crate replaces org.apache.hadoop:hadoop-common (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hadoop-hadoop-common.md before porting what uses it

**D57** (dependency org.apache.hadoop:hadoop-hdfs-client): Which crate replaces org.apache.hadoop:hadoop-hdfs-client (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hadoop-hadoop-hdfs-client.md before porting what uses it

**D58** (dependency org.apache.hadoop:hadoop-mapreduce-client-core): Which crate replaces org.apache.hadoop:hadoop-mapreduce-client-core (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hadoop-hadoop-mapreduce-client-core.md before porting what uses it

**D59** (dependency org.apache.hbase:hbase-client): Which crate replaces org.apache.hbase:hbase-client (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hbase-hbase-client.md before porting what uses it

**D60** (dependency org.apache.hbase:hbase-common): Which crate replaces org.apache.hbase:hbase-common (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hbase-hbase-common.md before porting what uses it

**D61** (dependency org.apache.hive.shims:hive-shims-common): Which crate replaces org.apache.hive.shims:hive-shims-common (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hive.shims-hive-shims-common.md before porting what uses it

**D62** (dependency org.apache.hive:hive-common): Which crate replaces org.apache.hive:hive-common (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hive-hive-common.md before porting what uses it

**D63** (dependency org.apache.hive:hive-jdbc): Which crate replaces org.apache.hive:hive-jdbc (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hive-hive-jdbc.md before porting what uses it

**D64** (dependency org.apache.hive:hive-serde): Which crate replaces org.apache.hive:hive-serde (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hive-hive-serde.md before porting what uses it

**D65** (dependency org.apache.hive:hive-service): Which crate replaces org.apache.hive:hive-service (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hive-hive-service.md before porting what uses it

**D66** (dependency org.apache.hive:hive-service-rpc): Which crate replaces org.apache.hive:hive-service-rpc (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hive-hive-service-rpc.md before porting what uses it

**D67** (dependency org.apache.hive:hive-standalone-metastore): Which crate replaces org.apache.hive:hive-standalone-metastore (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hive-hive-standalone-metastore.md before porting what uses it

**D68** (dependency org.apache.hive:hive-storage-api): Which crate replaces org.apache.hive:hive-storage-api (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.hive-hive-storage-api.md before porting what uses it

**D69** (dependency org.apache.iceberg:iceberg-api): Which crate replaces org.apache.iceberg:iceberg-api (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iceberg-iceberg-api.md before porting what uses it

**D70** (dependency org.apache.iceberg:iceberg-arrow): Which crate replaces org.apache.iceberg:iceberg-arrow (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iceberg-iceberg-arrow.md before porting what uses it

**D71** (dependency org.apache.iceberg:iceberg-aws): Which crate replaces org.apache.iceberg:iceberg-aws (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iceberg-iceberg-aws.md before porting what uses it

**D72** (dependency org.apache.iceberg:iceberg-common): Which crate replaces org.apache.iceberg:iceberg-common (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iceberg-iceberg-common.md before porting what uses it

**D73** (dependency org.apache.iceberg:iceberg-core): Which crate replaces org.apache.iceberg:iceberg-core (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iceberg-iceberg-core.md before porting what uses it

**D74** (dependency org.apache.iceberg:iceberg-data): Which crate replaces org.apache.iceberg:iceberg-data (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iceberg-iceberg-data.md before porting what uses it

**D75** (dependency org.apache.iceberg:iceberg-hive-metastore): Which crate replaces org.apache.iceberg:iceberg-hive-metastore (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iceberg-iceberg-hive-metastore.md before porting what uses it

**D76** (dependency org.apache.iceberg:iceberg-orc): Which crate replaces org.apache.iceberg:iceberg-orc (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iceberg-iceberg-orc.md before porting what uses it

**D77** (dependency org.apache.iceberg:iceberg-parquet): Which crate replaces org.apache.iceberg:iceberg-parquet (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iceberg-iceberg-parquet.md before porting what uses it

**D78** (dependency org.apache.iotdb:iotdb-jdbc): Which crate replaces org.apache.iotdb:iotdb-jdbc (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iotdb-iotdb-jdbc.md before porting what uses it

**D79** (dependency org.apache.iotdb:iotdb-session): Which crate replaces org.apache.iotdb:iotdb-session (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.iotdb-iotdb-session.md before porting what uses it

**D80** (dependency org.apache.kudu:kudu-client): Which crate replaces org.apache.kudu:kudu-client (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.kudu-kudu-client.md before porting what uses it

**D81** (dependency org.apache.orc:orc-core): Which crate replaces org.apache.orc:orc-core (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.orc-orc-core.md before porting what uses it

**D82** (dependency org.apache.paimon:paimon-core): Which crate replaces org.apache.paimon:paimon-core (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.paimon-paimon-core.md before porting what uses it

**D83** (dependency org.apache.paimon:paimon-format): Which crate replaces org.apache.paimon:paimon-format (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.paimon-paimon-format.md before porting what uses it

**D84** (dependency org.apache.parquet:parquet-avro): Which crate replaces org.apache.parquet:parquet-avro (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.parquet-parquet-avro.md before porting what uses it

**D85** (dependency org.apache.parquet:parquet-hadoop-bundle): Which crate replaces org.apache.parquet:parquet-hadoop-bundle (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.parquet-parquet-hadoop-bundle.md before porting what uses it

**D86** (dependency org.apache.phoenix:phoenix-queryserver-client): Which crate replaces org.apache.phoenix:phoenix-queryserver-client (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.phoenix-phoenix-queryserver-client.md before porting what uses it

**D87** (dependency org.apache.poi:poi): Which crate replaces org.apache.poi:poi (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.poi-poi.md before porting what uses it

**D88** (dependency org.apache.poi:poi-ooxml): Which crate replaces org.apache.poi:poi-ooxml (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.poi-poi-ooxml.md before porting what uses it

**D89** (dependency org.apache.thrift:libthrift): Which crate replaces org.apache.thrift:libthrift (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.thrift-libthrift.md before porting what uses it

**D90** (dependency org.apache.zookeeper:zookeeper): Which crate replaces org.apache.zookeeper:zookeeper (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.apache.zookeeper-zookeeper.md before porting what uses it

**D91** (dependency org.codehaus.groovy:groovy): Which crate replaces org.codehaus.groovy:groovy (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.codehaus.groovy-groovy.md before porting what uses it

**D92** (dependency org.codehaus.janino:janino): Which crate replaces org.codehaus.janino:janino (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.codehaus.janino-janino.md before porting what uses it

**D93** (dependency org.duckdb:duckdb_jdbc): Which crate replaces org.duckdb:duckdb_jdbc (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.duckdb-duckdb_jdbc.md before porting what uses it

**D94** (dependency org.fusesource.jansi:jansi): Which crate replaces org.fusesource.jansi:jansi (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.fusesource.jansi-jansi.md before porting what uses it

**D95** (dependency org.locationtech.jts:jts-core): Which crate replaces org.locationtech.jts:jts-core (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.locationtech.jts-jts-core.md before porting what uses it

**D96** (dependency org.mongodb:mongo-java-driver): Which crate replaces org.mongodb:mongo-java-driver (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.mongodb-mongo-java-driver.md before porting what uses it

**D97** (dependency org.tukaani:xz): Which crate replaces org.tukaani:xz (declared, no unit imports it)?

> Research it against primary sources into rust/research/org.tukaani-xz.md before porting what uses it

**D98** (dependency software.amazon.awssdk:s3): Which crate replaces software.amazon.awssdk:s3 (declared, no unit imports it)?

> Research it against primary sources into rust/research/software.amazon.awssdk-s3.md before porting what uses it

**D99** (dependency org.apache.commons:commons-compress): org.apache.commons:commons-compress maps to std, itertools only in part (used by 11 units). Use it?

> Use std, itertools, and record cases for the behavior it does not cover

**D100** (dependency com.google.guava:guava): com.google.guava:guava maps to std, itertools, indexmap only in part (declared, no unit imports it; Guava spans many crates). Use it?

> Use std, itertools, indexmap, and record cases for the behavior it does not cover

**D101** (dependency org.apache.kafka:kafka-clients): org.apache.kafka:kafka-clients maps to rdkafka only in part (declared, no unit imports it; librdkafka bindings; the client API differs). Use it?

> Use rdkafka, and record cases for the behavior it does not cover

**D102** (tangled units): core/src/main/java/com/wgzhao/addax/core/, core/src/main/java/com/wgzhao/addax/core/config/, core/src/main/java/com/wgzhao/addax/core/container/util/, core/src/main/java/com/wgzhao/addax/core/element/, core/src/main/java/com/wgzhao/addax/core/exception/, core/src/main/java/com/wgzhao/addax/core/job/, core/src/main/java/com/wgzhao/addax/core/job/scheduler/, core/src/main/java/com/wgzhao/addax/core/plugin/, core/src/main/java/com/wgzhao/addax/core/spi/, core/src/main/java/com/wgzhao/addax/core/statistics/, core/src/main/java/com/wgzhao/addax/core/statistics/communication/, core/src/main/java/com/wgzhao/addax/core/statistics/container/communicator/, core/src/main/java/com/wgzhao/addax/core/statistics/container/communicator/job/, core/src/main/java/com/wgzhao/addax/core/statistics/container/communicator/taskgroup/, core/src/main/java/com/wgzhao/addax/core/statistics/plugin/, core/src/main/java/com/wgzhao/addax/core/statistics/plugin/task/, core/src/main/java/com/wgzhao/addax/core/statistics/plugin/task/util/, core/src/main/java/com/wgzhao/addax/core/taskgroup/, core/src/main/java/com/wgzhao/addax/core/taskgroup/runner/, core/src/main/java/com/wgzhao/addax/core/transport/channel/, core/src/main/java/com/wgzhao/addax/core/transport/channel/memory/, core/src/main/java/com/wgzhao/addax/core/transport/exchanger/, core/src/main/java/com/wgzhao/addax/core/transport/record/, core/src/main/java/com/wgzhao/addax/core/transport/transformer/, core/src/main/java/com/wgzhao/addax/core/util/, core/src/main/java/com/wgzhao/addax/core/util/container/ import each other (9935 lines). Port them as one piece?

> Yes: one piece in wave 1, no glue between its parts

