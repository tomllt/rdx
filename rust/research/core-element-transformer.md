# Primary-Source Specification: Addax Element Types, Conversion Matrix & Transformers

> **Upstream Reference**: `reference/Addax` (`wgzhao/Addax`)
> **Target Rust Module Scope**: `rdx_core::element`, `rdx_core::transport::record`, `rdx_core::transformer` (per `rust/GLOSSARY.md`)
> **Citation Convention**: All source paths below are relative to `reference/Addax/`; abbreviated class citations (`ClassName.java:L`) refer to their canonical paths listed in the Source Inventory. Every `file:line` citation has been verified directly against upstream source lines.

## Source Inventory Verified

- `core/src/main/java/com/wgzhao/addax/core/element/`
  - `Column.java` (lines 1–109)
  - `Record.java` (lines 1–50)
  - `ColumnEntry.java` (lines 1–91)
  - `BoolColumn.java` (lines 1–156)
  - `BytesColumn.java` (lines 1–127)
  - `LongColumn.java` (lines 1–295)
  - `DoubleColumn.java` (lines 1–281)
  - `StringColumn.java` (lines 1–203)
  - `DateColumn.java` (lines 1–515)
  - `TimestampColumn.java` (lines 1–131)
  - `ColumnCast.java` (lines 1–510; includes package-private `StringCast`, `DateCast`, `BytesCast`)
- `core/src/main/java/com/wgzhao/addax/core/transport/record/`
  - `DefaultRecord.java` (lines 1–164)
  - `TerminateRecord.java` (lines 1–97)
- `core/src/main/java/com/wgzhao/addax/core/transport/exchanger/`
  - `TransformerExchanger.java` (lines 1–151)
  - `BufferedRecordTransformerExchanger.java` (lines 1–219)
  - `BufferedRecordExchanger.java` (lines 1–215)
- `core/src/main/java/com/wgzhao/addax/core/transport/transformer/`
  - `Transformer.java` (lines 1–116)
  - `ComplexTransformer.java` (lines 1–58)
  - `ComplexTransformerProxy.java` (lines 1–48)
  - `TransformerInfo.java` (lines 1–52)
  - `TransformerExecution.java` (lines 1–122)
  - `TransformerExecutionParas.java` (lines 1–88)
  - `TransformerRegistry.java` (lines 1–275)
  - `SubstrTransformer.java` (lines 1–105)
  - `PadTransformer.java` (lines 1–126)
  - `ReplaceTransformer.java` (lines 1–106)
  - `FilterTransformer.java` (lines 1–278)
  - `MapTransformer.java` (lines 1–130)
  - `NullToDefaultTransformer.java` (lines 1–147)
  - `GroovyTransformer.java` (lines 1–134)
  - `GroovyTransformerStaticUtil.java` (lines 1–25)
- Supporting Core & Plugin Files
  - `core/src/main/java/com/wgzhao/addax/core/util/ClassSize.java` (lines 1–66)
  - `core/src/main/java/com/wgzhao/addax/core/util/OverFlowUtil.java` (lines 1–78)
  - `core/src/main/java/com/wgzhao/addax/core/util/MathUtil.java` (lines 1–534)
  - `core/src/main/java/com/wgzhao/addax/core/util/TransformerUtil.java` (lines 1–352)
  - `core/src/main/java/com/wgzhao/addax/core/util/container/CoreConstant.java` (lines 1–149)
  - `core/src/main/java/com/wgzhao/addax/core/spi/ErrorCode.java` (lines 1–92)
  - `core/src/main/java/com/wgzhao/addax/core/exception/AddaxException.java` (lines 1–124)
  - `core/src/main/java/com/wgzhao/addax/core/Engine.java` (lines 48–68)
  - `core/src/main/java/com/wgzhao/addax/core/job/JobContainer.java` (lines 275–296, 480–520)
  - `core/src/main/java/com/wgzhao/addax/core/taskgroup/TaskGroupContainer.java` (lines 460–575)
  - `core/src/main/java/com/wgzhao/addax/core/taskgroup/runner/ReaderRunner.java` (lines 60–115)
  - `core/src/main/conf/core.json` (lines 1–46)
  - `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/StreamReader.java` (lines 1–244)
  - `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/ColumnSpec.java` (lines 1–513)

---

## 1. Column Type Hierarchy & `Record` Representation

### 1.1 `Column` Base Class & `Column.Type` Enum

`Column` (`Column.java:27-109`) is an abstract base class holding three fields:
- `private Type type` (`Column.java:29`)
- `private Object rawData` (`Column.java:31`) — nullable boxed Java payload
- `private int byteSize` (`Column.java:33`) — logical payload byte estimate used for throughput metrics and `Record` memory accounting

It defines 9 abstract conversion methods (`Column.java:73-97`):
`asLong()` (`:73`), `asDouble()` (`:76`), `asString()` (`:79`), `asDate()` (`:82`), `asBytes()` (`:85`), `asBoolean()` (`:88`), `asBigDecimal()` (`:91`), `asBigInteger()` (`:94`), and `asTimestamp()` (`:97`).

`Column.toString()` (`Column.java:100-103`) serializes the column object via Fastjson2 `JSON.toJSONString(this)` (exposing getter-backed properties `byteSize`, `rawData`, `type`, plus subclass getters such as `subType`, `nanos`, `precision` on `DateColumn`). Note that `BytesColumn` and `DateColumn` error messages interpolate `this` (i.e. `JSON.toJSONString(this)`), e.g., `"Bytes[" + this + "] cannot be converted to String ."` (`BytesColumn.java:70`) and `"Date[%s] type cannot be converted to String ."` (`DateColumn.java:374`).

`Column.Type` (`Column.java:105-108`) declares **12** enum variants:

| `Column.Type` | Concrete Subclass in `core/element/` | Actual Usage / Notes |
| --- | --- | --- |
| `BOOL` | `BoolColumn` (`BoolColumn.java:31`) | Active |
| `BYTES` | `BytesColumn` (`BytesColumn.java:32`) | Active |
| `LONG` | `LongColumn` (`LongColumn.java:42`) | Active (also handles `Integer` and `BigInteger` constructors) |
| `DOUBLE` | `DoubleColumn` (`DoubleColumn.java:33`) | Active (also handles `Float`, `BigDecimal`, `Long`, `Integer`, `BigInteger` constructors) |
| `STRING` | `StringColumn` (`StringColumn.java:33`) | Active |
| `DATE` | `DateColumn` (`DateColumn.java:38`) | Active; sub-classified by `DateColumn.DateType { DATE, TIME, DATETIME }` (`DateColumn.java:511-514`) |
| `TIMESTAMP` | `TimestampColumn` (`TimestampColumn.java:28`) | Active (`java.sql.Timestamp`) |
| `BAD` | *(none in `core/element/`)* | Unused placeholder enum variant (`Column.java:107`) |
| `NULL` | *(none in `core/element/`)* | Unused as a standalone class; SQL/data `NULL` cells are represented either as a concrete `Column` subclass whose `rawData == null` (e.g., `new StringColumn()`, `ColumnSpec.java:320`) or a `null` slot in `DefaultRecord` (`DefaultRecord.java:162`) |
| `INT` | *(none in `core/element/`)* | Unused; `Integer` values use `LongColumn(Integer)` (`LongColumn.java:103-106`) |
| `ARRAY` | *(none in `core/element/`)* | No concrete subclass in `core/element/` (only `TimestampColumn(Object, Type, int)` at `TimestampColumn.java:32` exposes a `Type`-accepting constructor) |
| `JAVA_OBJECT` | *(none in `core/element/`)* | No concrete subclass in `core/element/` |

### 1.2 Concrete `Column` Subclasses: Raw Storage & `byteSize` Accounting

Every concrete subclass stores its internal `rawData` and computes `byteSize` differently, with several notable asymmetries:

| Subclass | Constructor Signature | `rawData` Runtime Type | `byteSize` When Non-Null | `byteSize` When `null` | Exact Citation & Quirks |
| --- | --- | --- | --- | --- | --- |
| `BoolColumn` | `BoolColumn(Boolean bool)` | `Boolean` (`null` if input `null`) | `1` | **`1`** (not `0`!) | `BoolColumn.java:36-39`: calls `super(bool, Type.BOOL, 1)` unconditionally |
| `BoolColumn` | `BoolColumn()` | `null` | N/A | **`1`** (not `0`!) | `BoolColumn.java:57-60`: calls `super(null, Type.BOOL, 1)` |
| `BoolColumn` | `BoolColumn(String data)` | `Boolean` (`null` if `data == null`) | `1` | **`0`** | `BoolColumn.java:42-54`: validates `"true"`/`"false"` case-insensitively (`BoolColumn.java:143-155`), sets `byteSize = 0` on `null` |
| `BytesColumn` | `BytesColumn()` / `BytesColumn(byte[] bytes)` | `byte[]` (defensively cloned via `ArrayUtils.clone(bytes)`) | `bytes.length` | `0` | `BytesColumn.java:36-45`. Note: `asBytes()` returns the internal `byte[]` reference without cloning (`BytesColumn.java:54`) |
| `LongColumn` | `LongColumn(String data)` | `Long` if fits 64-bit signed, else `BigInteger` | **`data.length()`** (UTF-16 `char` count!) | `0` | `LongColumn.java:51-86`: fast-path `Long.parseLong(data)`; fallback `NumberUtils.createBigDecimal(data).toBigInteger()` (`bitLength() < 64` -> `Long`, else `BigInteger`) |
| `LongColumn` | `LongColumn(Long)` / `LongColumn(Integer)` | `Long` | `8` | `0` | `LongColumn.java:93-106` |
| `LongColumn` | `LongColumn(BigInteger data)` / `LongColumn()` | `Long` if `data.bitLength() < 64`, else `BigInteger` | **`8`** (even if `BigInteger` > 8 bytes) | `0` | `LongColumn.java:113-133` (`BigInteger.bitLength()` excludes sign bit, so `[Long.MIN_VALUE, Long.MAX_VALUE]` all have `bitLength() <= 63 < 64`) |
| `DoubleColumn` | `DoubleColumn(String data)` / `DoubleColumn()` | `String` (**lazy validation**: NOT parsed in constructor!) | `data.length()` (UTF-16 `char` count) | `0` | `DoubleColumn.java:47-52, 119-134` |
| `DoubleColumn` | `DoubleColumn(Long)` / `DoubleColumn(Integer)` | `String` (`String.valueOf(data)`) | `rawData.length()` | `0` | `DoubleColumn.java:59-72` |
| `DoubleColumn` | `DoubleColumn(Double)` / `DoubleColumn(Float)` | `String` (`new BigDecimal(String.valueOf(data)).toPlainString()`) | `rawData.length()` | `0` | `DoubleColumn.java:80-94`. **Trap**: passing `Double.NaN` or `Double.POSITIVE_INFINITY` throws `NumberFormatException` in constructor (`new BigDecimal("NaN")`), whereas `new DoubleColumn("NaN")` succeeds! |
| `DoubleColumn` | `DoubleColumn(BigDecimal)` | `String` (`data.toPlainString()`) | `rawData.length()` | `0` | `DoubleColumn.java:101-104` (expands scientific notation into plain decimal string) |
| `DoubleColumn` | `DoubleColumn(BigInteger)` | `String` (`data.toString()`) | `rawData.length()` | `0` | `DoubleColumn.java:111-114` |
| `StringColumn` | `StringColumn()` / `StringColumn(String rawData)` | `String` | **`rawData.length()`** (UTF-16 code units, NOT UTF-8 bytes) | `0` | `StringColumn.java:39-48` |
| `DateColumn` | `DateColumn()` / `DateColumn(Long stamp)` / `DateColumn(Date)` / `DateColumn(Timestamp)` | `Long` (epoch milliseconds), `subType = DATETIME`, `nanos = 0` | `8` | `0` | `DateColumn.java:65-88, 174-178`. **Trap**: `DateColumn(java.sql.Timestamp)` calls `ts.getTime()` and **discards sub-millisecond `ts.getNanos()`**! |
| `DateColumn` | `DateColumn(LocalDate)` / `DateColumn(java.sql.Date)` | `java.time.LocalDate`, `subType = DATE`, `nanos = 0` | `8` | `0` | `DateColumn.java:96-100, 151-154` (civil proleptic Gregorian date, no timezone) |
| `DateColumn` | `DateColumn(LocalTime[, int jdbcPrecision])` / `DateColumn(java.sql.Time[, int nanos, int jdbcPrecision])` | `java.time.LocalTime`, `subType = TIME`, `nanos = time.getNano()` | `8` | `0` | `DateColumn.java:108-127, 163-166, 187-213`. Preserves millisecond fraction of `java.sql.Time` via `Math.floorMod(time.getTime(), 1000L) * 1_000_000L` when `nanos <= 0`. `applyJdbcPrecision(10) -> 0`, `12..=17 -> jdbcPrecision - 11`, others keep `precision = -1` |
| `DateColumn` | `DateColumn(LocalDateTime)` | `java.time.LocalDateTime`, `subType = DATETIME`, `nanos = dateTime.getNano()` | `8` | `0` | `DateColumn.java:135-142` (civil date-time, no timezone). Calling `setNanos(nanos)` (`0..999_999_999`) updates both `this.nanos` and `LocalTime`/`LocalDateTime` `rawData` (`DateColumn.java:225-237`) |
| `TimestampColumn` | `TimestampColumn()` / `TimestampColumn(Timestamp ts)` | `java.sql.Timestamp` | `12` | `0` | `TimestampColumn.java:37-44` |
| `TimestampColumn` | `TimestampColumn(Long ts)` / `TimestampColumn(String ts)` / `TimestampColumn(Date ts)` | `java.sql.Timestamp` | `12` | **Throws!** | `TimestampColumn.java:46-59`: `(Long) null` throws `NullPointerException` (unboxing); `(String) null` throws `IllegalArgumentException` (`Timestamp.valueOf`); `(Date) null` throws `NullPointerException` (`ts.toInstant()`) |

### 1.3 `ColumnEntry` Helper Descriptor

`ColumnEntry` (`ColumnEntry.java:27-91`) is the deserialized JSON descriptor for reader column configurations (e.g., `txtfilereader`, `jsonfilereader`):
- Fields: `Integer index`, `String type`, `String value`, `String format`, `DateFormat dateParse`, `DateTimeFormatter isoDateFormatter` (`ColumnEntry.java:29-34`).
- When `setFormat(String format)` is called with a non-blank string (`StringUtils.isNotBlank`), it eagerly compiles **both** `new SimpleDateFormat(this.format)` and `ColumnCast.tryDateTimeFormatter(this.format)` (`ColumnEntry.java:71-77`). Note that an invalid `SimpleDateFormat` pattern throws `IllegalArgumentException` immediately during `setFormat`, whereas an SDF-only pattern unsupported by `DateTimeFormatter` sets `isoDateFormatter = null` (`ColumnCast.java:101-112`).

### 1.4 `Record`, `DefaultRecord`, `TerminateRecord` & `ClassSize` Memory Accounting

#### `ClassSize` Constants (`ClassSize.java:25-65`)
Addax models 64-bit JVM object layout with 8-byte alignment `align(num) = ((num + 7) >> 3) << 3` (`ClassSize.java:37-47`):
- `REFERENCE = 8` (`ClassSize.java:51`)
- `OBJECT = 2 * REFERENCE = 16` (`ClassSize.java:53`)
- `ARRAY = align(3 * REFERENCE) = 24` (`ClassSize.java:55`)
- `ARRAYLIST = align(OBJECT + align(REFERENCE) + align(ARRAY) + 16) = 64` (`ClassSize.java:58-59`)
- `DEFAULT_RECORD_HEAD = align(align(REFERENCE) + ARRAYLIST + 8) = 80` (`ClassSize.java:62`)
- `COLUMN_HEAD = align(2 * REFERENCE + 4) = 24` (`ClassSize.java:64`)

#### `DefaultRecord` (`DefaultRecord.java:40-164`)
Implements `Record` (`Record.java:27-50`):
- Backing list: `new ArrayList<>(16)` (`RECORD_AVERAGE_COLUMN_NUMBER = 16`, `DefaultRecord.java:44, 57`).
- Initial sizes for an empty `DefaultRecord`: `byteSize = 0` (`:48`), `memorySize = ClassSize.DEFAULT_RECORD_HEAD = 80` (`:51`).
- `decrByteSize(Column col)` (`DefaultRecord.java:131-141`) / `incrByteSize(Column col)` (`DefaultRecord.java:143-153`):
  - If `col == null`: **no-op** (`byteSize` and `memorySize` do not change for `null` column references).
  - If `col != null`:
    - `byteSize += col.getByteSize()` (or `-=`)
    - `memorySize += 24 + col.getByteSize()` (or `-=`, where `24 == ClassSize.COLUMN_HEAD`).
  - Therefore, for a record with $K$ non-null `Column` objects (even if some have `col.getRawData() == null` — e.g. `new StringColumn(null)` is a non-null `Column` instance with `byteSize == 0`, so it adds `24` bytes to `memorySize`, and `new BoolColumn((Boolean) null)` adds `24 + 1 = 25` bytes!):
    $$\text{byteSize} = \sum_{c \neq \text{null}} c.\text{byteSize}, \qquad \text{memorySize} = 80 + \sum_{c \neq \text{null}} (24 + c.\text{byteSize})$$
- Indexing semantics:
  - `getColumn(int i)` (`DefaultRecord.java:68-74`): returns `null` if `i < 0 || i >= columns.size()` (never throws `IndexOutOfBoundsException`).
  - `setColumn(int i, Column column)` (`DefaultRecord.java:77-91`):
    - If `i < 0`: throws `AddaxException(ErrorCode.ILLEGAL_VALUE, "Cannot set a value for a column with an index less than 0")` (`:79-82`).
    - If `i >= columns.size()`: calls `expandCapacity(i + 1)` (`DefaultRecord.java:155-163`), padding intermediate slots with `null` `Column` references (`memorySize` does not change for those `null` padding slots).
    - Decrements old `getColumn(i)` size, overwrites slot `i`, increments new `getColumn(i)` size (`:88-90`).
- `meta`: `Map<String, String>` (`DefaultRecord.java:53, 120-129`), untouched by `byteSize`/`memorySize` and excluded from `toString()`.
- `toString()` (`DefaultRecord.java:94-100`): `JSON.toJSONString(Map.of("size", getColumnNumber(), "data", columns))` via `HashMap`.
- **Transport Byte-Capacity Enforcement**: Both `BufferedRecordExchanger.sendToWriter` (`BufferedRecordExchanger.java:118-142`) and `BufferedRecordTransformerExchanger.sendToWriter` (`BufferedRecordTransformerExchanger.java:114-144`) test `record.getMemorySize() > this.byteCapacity` (code fallback `8 * 1024 * 1024` = 8 MiB; shipped `core/src/main/conf/core.json:29` sets `67108864` = 64 MiB). If exceeded, the exchanger records a dirty record (ignoring any `OVER_LIMIT_ERROR` from the collector) and immediately fails the task with `AddaxException(ErrorCode.OVER_LIMIT_ERROR, "A single record requires %d bytes, which exceeds the transport channel byte capacity of %d. Raise core.transport.channel.byteCapacity to accept records of this size.")`, which `TaskGroupContainer.isOverLimitError` (`TaskGroupContainer.java:460-468`) explicitly exempts from failover retries.

#### `TerminateRecord` (`TerminateRecord.java:25-97`)
- Global singleton `TerminateRecord.get()` (`TerminateRecord.java:28, 36-39`) pushed by `recordSender.terminate()` (`BufferedRecordExchanger.java:167-174`, `BufferedRecordTransformerExchanger.java:171-178`) and converted to `null` by `recordReceiver.getFromReader()` (`BufferedRecordExchanger.java:177-191`, `BufferedRecordTransformerExchanger.java:181-195`).
- `getColumnNumber() == 0`, `getByteSize() == 0`, `getMemorySize() == 0`, `getColumn(i) == null`, `addColumn`/`setColumn` are no-ops (`TerminateRecord.java:42-96`).

---

## 2. Complete Conversion Matrix & `ColumnCast` Specification

### 2.1 Overflow & Underflow Thresholds (`OverFlowUtil.java:26-77`)

All checked numeric conversions share two validators that throw `AddaxException(ErrorCode.CONVERT_OVER_FLOW, ...)` (`"3003"`, `ErrorCode.java:40`):
1. **Long range (`OverFlowUtil.validateLongNotOverFlow`, `OverFlowUtil.java:28-29, 35-49`)**:
   - Bounds: `MIN_LONG = -9223372036854775808` (`-2^63`), `MAX_LONG = 9223372036854775807` (`2^63 - 1`).
   - Message: `"An overflow occurred when converting " + integer + " to Long type."`
2. **Double magnitude range (`OverFlowUtil.validateDoubleNotOverFlow`, `OverFlowUtil.java:30-31, 52-76`)**:
   - Bounds:
     - `MIN_DOUBLE_POSITIVE = new BigDecimal(String.valueOf(Double.MIN_VALUE))` = **`4.9E-324`** (smallest positive IEEE 754 subnormal `f64`).
     - `MAX_DOUBLE_POSITIVE = new BigDecimal(String.valueOf(Double.MAX_VALUE))` = **`1.7976931348623157E308`**.
   - Zero (`decimal.signum() == 0`) returns `false` (valid).
   - **Underflow trap**: For any non-zero `BigDecimal`, if `|decimal| < 4.9E-324` (e.g., `1e-325` or `2.4e-324`, which standard IEEE 754 `f64` parsing would round to `0.0` or `4.9e-324`) or `|decimal| > 1.7976931348623157E308`, `isDoubleOverFlow` returns `true` and throws `CONVERT_OVER_FLOW`: `"An overflow occurred when converting " + decimal.toPlainString() + " to Double type."`

### 2.2 Master Conversion Matrix (All 7 Concrete `Column` Types × 9 Target Methods)

> **Crucial Null Rule**: For supported conversions, `rawData == null` generally returns `null` — **EXCEPT** four traps highlighted in bold below (`BytesColumn.asBytes`, `BytesColumn.asLong`, `StringColumn.asBytes`, `LongColumn.asTimestamp`). For unsupported conversions, the method throws `AddaxException(CONVERT_NOT_SUPPORT, ...)` (`"3001"`, `ErrorCode.java:38`) unconditionally **even when `rawData == null`**.

#### A. Target: `asLong()` / `asDouble()` / `asBoolean()`

| Source Column | `asLong()` | `asDouble()` | `asBoolean()` |
| --- | --- | --- | --- |
| `BoolColumn` | `null` if null; `1L` (`true`) or `0L` (`false`) (`BoolColumn.java:73-80`) | `null` if null; `1.0d` (`true`) or `0.0d` (`false`) (`BoolColumn.java:83-90`) | `null` if null; `(Boolean) rawData` (`BoolColumn.java:63-70`) |
| `BytesColumn` | **NEVER `null`!** Iterates `asBytes()` (`byte[0]` when null -> **`0L`**): `value = (value << 8) + (b & 255)` big-endian unsigned byte accumulation; **silently wraps/truncates if `len > 8`!** (`BytesColumn.java:75-83`) | Always throws `CONVERT_NOT_SUPPORT`: `"Bytes type cannot converted to Long."` *(sic: says `Long`!)* (`BytesColumn.java:108-112`) | Always throws `CONVERT_NOT_SUPPORT`: `"Bytes type cannot converted to Boolean."` (`BytesColumn.java:122-126`) |
| `LongColumn` | `null` if null; fast-path `(Long) rawData`; if `BigInteger`, `OverFlowUtil.validateLongNotOverFlow(bi)` then `bi.longValue()` (`LongColumn.java:176-191`) | `null` if null; if `Long`, `(double) l` (lossy for `\|l\| > 2^53`); if `BigInteger`, `new BigDecimal(bi)` + `validateDoubleNotOverFlow` + `doubleValue()` (`LongColumn.java:199-215`) | `null` if null; `l != 0` (or `bi.compareTo(ZERO) != 0`), so **any non-zero integer is `true`** (`LongColumn.java:223-234`) |
| `DoubleColumn` | `null` if null; `asBigDecimal()` -> `validateLongNotOverFlow(bd.toBigInteger())` -> `bd.longValue()` (**truncates fractional part toward zero**; `"NaN"`/`"±Infinity"` fail in `asBigDecimal` with `CONVERT_NOT_SUPPORT`) (`DoubleColumn.java:191-202`) | `null` if null; if exact string `"NaN"`, `"-Infinity"`, or **`"+Infinity"`** (note: bare `"Infinity"` is **rejected**!), `Double.valueOf(s)`; else `asBigDecimal()` + `validateDoubleNotOverFlow` + `doubleValue()` (`DoubleColumn.java:165-183`) | Always throws `CONVERT_NOT_SUPPORT`: `"Double type cannot be converted to Boolean."` (`DoubleColumn.java:239-243`) |
| `StringColumn` | `null` if null; `validateDoubleSpecific` (rejects `"NaN"`, `"Infinity"`, `"-Infinity"`), then `asBigInteger()` (via `BigDecimal.toBigInteger()`, **truncating fractions toward zero**!) + `validateLongNotOverFlow`; wraps any exception (including `CONVERT_OVER_FLOW`!) into **`CONVERT_NOT_SUPPORT`**: `"String type cannot be converted to Long."` (`StringColumn.java:98-115`) | `null` if null; handles `"NaN"`, **`"Infinity"`** (note: `"+Infinity"` is **rejected**!), `"-Infinity"`; else `asBigDecimal()` + `validateDoubleNotOverFlow` (throws `CONVERT_OVER_FLOW` on overflow/underflow!) + `doubleValue()` (`StringColumn.java:136-159`) | `null` if null; `"true"` (case-insensitive) -> `true`; `"false"` (case-insensitive) -> `false`; else `CONVERT_NOT_SUPPORT`: `"String type cannot be converted to Boolean."` (`StringColumn.java:162-178`) |
| `DateColumn` | `null` if null; `Long` -> as-is; `LocalDate` -> `ld.atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli()`; `LocalTime` -> `1970-01-01T<lt>` in `ZoneId.systemDefault()`; `LocalDateTime` -> `ldt.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli()` (`DateColumn.java:338-358`) | Always throws `CONVERT_NOT_SUPPORT`: `"Date type cannot be converted to Double."` (`DateColumn.java:432-436`) | Always throws `CONVERT_NOT_SUPPORT`: `"Date type cannot be converted to Boolean."` (`DateColumn.java:420-424`) |
| `TimestampColumn` | `null` if null; `((Timestamp) rawData).getTime()` (epoch millis) (`TimestampColumn.java:62-69`) | Always throws `CONVERT_NOT_SUPPORT`: `"Timestamp type cannot be converted to Double."` (`TimestampColumn.java:80-85`) | Always throws `CONVERT_NOT_SUPPORT`: `"Timestamp type cannot be converted to Boolean."` (`TimestampColumn.java:114-117`) |

#### B. Target: `asBigDecimal()` / `asBigInteger()` / `asString()`

| Source Column | `asBigDecimal()` | `asBigInteger()` | `asString()` |
| --- | --- | --- | --- |
| `BoolColumn` | `null` if null; `BigDecimal.valueOf(asLong())` (`1` or `0`, scale 0) (`BoolColumn.java:113-120`) | `null` if null; `BigInteger.valueOf(asLong())` (`1` or `0`) (`BoolColumn.java:103-110`) | `null` if null; `"true"` or `"false"` (`BoolColumn.java:93-100`) |
| `BytesColumn` | Always throws `CONVERT_NOT_SUPPORT`: `"Bytes type cannot converted to BigDecimal."` (`BytesColumn.java:87-91`) | Always throws `CONVERT_NOT_SUPPORT`: `"Bytes type cannot converted to BigInteger."` (`BytesColumn.java:94-98`) | `null` if `rawData == null`; else `ColumnCast.bytes2String(this)` -> `new String(bytes, BytesCast.encoding)`; catches `Exception` -> `CONVERT_NOT_SUPPORT`: `"Bytes[" + this + "] cannot be converted to String ."` (`BytesColumn.java:58-72`, `ColumnCast.java:502-509`) |
| `LongColumn` | `null` if null; `BigDecimal.valueOf(l)` or `new BigDecimal(bi)` (`LongColumn.java:242-253`) | `null` if null; `BigInteger.valueOf(l)` or `(BigInteger) rawData` (`LongColumn.java:141-152`) | `null` if null; `rawData.toString()` (base-10 integer string) (`LongColumn.java:261-267`) |
| `DoubleColumn` | `null` if null; `new BigDecimal((String) rawData)`; on `NumberFormatException` throws `CONVERT_NOT_SUPPORT`: `"String[%s] cannot be converted to Double."` (`DoubleColumn.java:142-157`) | `null` if null; `asBigDecimal().toBigInteger()` (**truncates toward zero**) (`DoubleColumn.java:210-217`) | `null` if null; `(String) rawData` verbatim as stored (`DoubleColumn.java:225-231`) |
| `StringColumn` | `null` if null; `validateDoubleSpecific` (`"NaN"`, `"Infinity"`, `"-Infinity"` throw special error), then `new BigDecimal(str)` (note: `BigDecimal` does NOT trim whitespace!); on error throws `CONVERT_NOT_SUPPORT`: `"String type cannot be converted to BigDecimal."` (`StringColumn.java:118-133`) | `null` if null; `validateDoubleSpecific`, then `asBigDecimal().toBigInteger()` (**accepts decimal/exponent strings and truncates toward zero!**); wraps error into `CONVERT_NOT_SUPPORT`: `"'<str>' cannot be converted to BigInteger."` (`StringColumn.java:71-86`) | `null` if null; `(String) rawData` (`StringColumn.java:51-58`) |
| `DateColumn` | Always throws `CONVERT_NOT_SUPPORT`: `"Date type cannot be converted to BigDecimal."` (`DateColumn.java:482-486`) | Always throws `CONVERT_NOT_SUPPORT`: `"Date type cannot be converted to BigInteger."` (`DateColumn.java:444-448`) | `ColumnCast.date2String(this)` (`null` if `rawData == null`); switches on `subType` (`DATE`, `TIME`, `DATETIME`); wraps exception into `CONVERT_NOT_SUPPORT`: `"Date[%s] type cannot be converted to String ."` (`DateColumn.java:366-376`, `ColumnCast.java:423-489`) |
| `TimestampColumn` | Always throws `CONVERT_NOT_SUPPORT`: `"Timestamp type cannot be converted to BigDecimal."` (`TimestampColumn.java:120-123`) | Always throws `CONVERT_NOT_SUPPORT`: `"Timestamp type cannot be converted to BigInteger."` (`TimestampColumn.java:126-129`) | `null` if null; `((Timestamp) rawData).toString()` (`"yyyy-mm-dd hh:mm:ss.fffffffff"` with trailing fractional zeros trimmed to at least `.0`, formatted in JVM default timezone) (`TimestampColumn.java:88-96`) |

#### C. Target: `asDate()` / `asTimestamp()` / `asBytes()`

| Source Column | `asDate()` | `asTimestamp()` | `asBytes()` |
| --- | --- | --- | --- |
| `BoolColumn` | Always throws `CONVERT_NOT_SUPPORT`: `"Bool type cannot be converted to Date."` (`BoolColumn.java:123-127`) | Always throws `CONVERT_NOT_SUPPORT`: `"Bool type cannot be converted to Timestamp."` (`BoolColumn.java:137-141`) | Always throws `CONVERT_NOT_SUPPORT`: `"Bool type cannot be converted to Bytes."` (`BoolColumn.java:130-134`) |
| `BytesColumn` | Always throws `CONVERT_NOT_SUPPORT`: `"Bytes type cannot converted to Date."` (`BytesColumn.java:115-119`) | Always throws `CONVERT_NOT_SUPPORT`: `"Bytes type cannot converted to Timestamp."` (`BytesColumn.java:101-105`) | **NEVER `null`!** Returns **`new byte[0]`** if `rawData == null`; else `(byte[]) rawData` (`BytesColumn.java:48-55`) |
| `LongColumn` | `null` if null; `new Date(this.asLong())` (interprets integer as epoch milliseconds; checks `Long` overflow on `BigInteger`) (`LongColumn.java:275-281`) | **NPE TRAP when `rawData == null`!** Unboxing `(Long) null` throws **`NullPointerException`**! Also for `BigInteger`, calls `new Timestamp(b.longValue())` **without** overflow validation (`LongColumn.java:160-168`) | Always throws `CONVERT_NOT_SUPPORT`: `"Long type cannot be converted to Bytes."` (`LongColumn.java:289-293`) |
| `DoubleColumn` | Always throws `CONVERT_NOT_SUPPORT`: `"Double type cannot be converted to Date."` (`DoubleColumn.java:251-255`) | Always throws `CONVERT_NOT_SUPPORT`: `"Double type cannot be converted to Timestamp."` (`DoubleColumn.java:275-279`) | Always throws `CONVERT_NOT_SUPPORT`: `"Double type cannot be converted to Bytes."` (`DoubleColumn.java:263-267`) |
| `StringColumn` | `ColumnCast.string2Date(this)` (`null` if `rawData == null`); catches `Exception` -> `CONVERT_NOT_SUPPORT`: `"String type cannot be converted to Date."` (`StringColumn.java:181-190`) | `null` if null; **`Timestamp.valueOf((String) rawData)`** — **throws raw `java.lang.IllegalArgumentException`** (NOT `AddaxException`!) if string is not `"yyyy-[m]m-[d]d hh:mm:ss[.f...]"` in JVM default timezone (`StringColumn.java:89-95`) | **NEVER `null`!** Calls `ColumnCast.string2Bytes(this)`: returns **`new byte[0]`** if `rawData == null`; else `str.getBytes(StringCast.encoding)`; catches `Exception` -> `CONVERT_NOT_SUPPORT`: `"String type cannot be converted to Bytes."` (`StringColumn.java:193-202`, `ColumnCast.java:379-386`) |
| `DateColumn` | `null` if null; converts `LocalDate`/`LocalTime` (on `1970-01-01`)/`LocalDateTime` via `ZoneId.systemDefault()` to `Date`, or `new Date((Long) raw)` (`DateColumn.java:384-400`) | `null` if null; converts `LocalDate`/`LocalTime`/`LocalDateTime` via `Timestamp.from(...atZone(ZoneId.systemDefault()).toInstant())` (preserving nanos on `LocalTime`/`LocalDateTime`), or `new Timestamp((Long) raw)` (`DateColumn.java:456-474`) | Always throws `CONVERT_NOT_SUPPORT`: `"Date type cannot be converted to Bytes."` (`DateColumn.java:408-412`) |
| `TimestampColumn` | `null` if null; `new Date(this.asLong())` (truncates sub-millisecond nanos to epoch millis) (`TimestampColumn.java:99-105`) | `null` if null; `(Timestamp) rawData` (`TimestampColumn.java:71-77`) | Always throws `CONVERT_NOT_SUPPORT`: `"Timestamp type cannot be converted to Bytes."` (`TimestampColumn.java:108-111`) |

#### D. Additional Civil Accessors on `DateColumn` (`DateColumn.java:264-331`)
Used directly by JDBC/storage writers to avoid timezone shifts:
- `asLocalDate()` (`DateColumn.java:264-280`): `null` -> `null`; `LocalDate` -> as-is; `LocalDateTime` -> `ldt.toLocalDate()`; `LocalTime` -> `LocalDate.ofEpochDay(0)` (`1970-01-01`); `Long` -> `Instant.ofEpochMilli(raw).atZone(ZoneId.systemDefault()).toLocalDate()`.
- `asLocalTime()` (`DateColumn.java:287-305`): `null` -> `null`; `LocalTime` -> as-is; `LocalDateTime` -> `ldt.toLocalTime()`; `LocalDate` -> `LocalTime.MIDNIGHT` (`00:00:00`); `Long` -> `Instant.ofEpochMilli(millis).atZone(ZoneId.systemDefault()).toLocalTime()`, replacing nano-of-second with `this.nanos` if `this.nanos > 0`.
- `asLocalDateTime()` (`DateColumn.java:312-330`): `null` -> `null`; `LocalDateTime` -> as-is; `LocalDate` -> `ld.atStartOfDay()`; `LocalTime` -> `LocalDate.ofEpochDay(0).atTime(lt)`; `Long` -> `Instant.ofEpochMilli(millis).atZone(ZoneId.systemDefault()).toLocalDateTime()`, replacing nano-of-second with `this.nanos` if `this.nanos > 0`.

### 2.3 Subtle Conversion Traps & Error-Wrapping Asymmetries

1. **`StringColumn.asLong()` swallows `CONVERT_OVER_FLOW` into `CONVERT_NOT_SUPPORT`**:
   In `StringColumn.asLong()` (`StringColumn.java:106-114`), `OverFlowUtil.validateLongNotOverFlow(integer)` is inside `try { ... } catch (Exception e)`, which unconditionally rethrows `ErrorCode.CONVERT_NOT_SUPPORT` (`"String type cannot be converted to Long."`). By contrast, `LongColumn.asLong()` (`LongColumn.java:188`) and `DoubleColumn.asLong()` (`DoubleColumn.java:199`) let `ErrorCode.CONVERT_OVER_FLOW` propagate! Meanwhile, `StringColumn.asDouble()` (`StringColumn.java:156`) has `OverFlowUtil.validateDoubleNotOverFlow(decimal)` **outside** any `try/catch`, so `StringColumn.asDouble()` **does** throw `CONVERT_OVER_FLOW`.
2. **`"+Infinity"` vs `"Infinity"` split**:
   - `DoubleColumn("Infinity").asDouble()` **fails** (`CONVERT_NOT_SUPPORT`), while `DoubleColumn("+Infinity").asDouble()` returns `+inf` (`DoubleColumn.java:173-177`).
   - `StringColumn("+Infinity").asDouble()` **fails** (`CONVERT_NOT_SUPPORT`), while `StringColumn("Infinity").asDouble()` returns `+inf` (`StringColumn.java:146-148`).
   - `StringColumn.validateDoubleSpecific` (`StringColumn.java:60-68`) throws `CONVERT_NOT_SUPPORT` (`"'<data>' belongs to the special Double type and cannot be converted to other type."`) on `"NaN"`, `"Infinity"`, `"-Infinity"` before `asBigInteger`, `asLong`, or `asBigDecimal`.
3. **Decimal strings in `StringColumn.asLong()` & `LongColumn(String)`**:
   Both `new LongColumn("12.99").asLong()` (`LongColumn.java:66`) and `new StringColumn("12.99").asLong()` (`StringColumn.java:80, 107`) **succeed** and return `12L` because both route through `BigDecimal.toBigInteger()`.

### 2.4 `ColumnCast` Global Configuration, Timezone Traps & Parsing Order

`Engine.start` calls `ColumnCast.bind(allConf)` once at startup (`Engine.java:59`, `ColumnCast.java:51-56`), populating package-private static state in `StringCast` (`ColumnCast.java:235-387`), `DateCast` (`ColumnCast.java:390-490`), and `BytesCast` (`ColumnCast.java:492-510`).

#### Configuration Keys: Code Defaults vs Shipped `conf/core.json`

| Config Key | Code Default (`ColumnCast.java`) | Shipped `core/src/main/conf/core.json` | Consumer(s) |
| --- | --- | --- | --- |
| `common.column.datetimeFormat` | `"yyyy-MM-dd HH:mm:ss"` (`ColumnCast.java:258, 408`) | `"yyyy-MM-dd HH:mm:ss"` (`core.json:8`) | `StringCast`, `DateCast` |
| `common.column.timeFormat` | `"HH:mm:ss"` (`ColumnCast.java:260, 409`) | `"HH:mm:ss"` (`core.json:9`) | `StringCast`, `DateCast` |
| `common.column.dateFormat` | `"yyyy-MM-dd"` (`ColumnCast.java:259, 410`) | `"yyyy-MM-dd"` (`core.json:10`) | `StringCast`, `DateCast` |
| `common.column.extraFormats` | `List.of()` (`ColumnCast.java:261`) | `["yyyyMMdd"]` (`core.json:11-13`) | `StringCast`, `ColumnCast.parseDateColumn` |
| `common.column.timeZone` | `"GMT+8"` (`ColumnCast.java:87-91, 262, 411`) | **`"PRC"`** (`core.json:14`) | `StringCast`, `DateCast`, `ColumnCast.getTimeZone()` |
| `common.column.encoding` | `"UTF-8"` (`StringCast:263`) / `"utf-8"` (`BytesCast:499`) | `"utf-8"` (`core.json:15`) | `StringCast.asBytes`, `BytesCast.asString` |

#### Critical Timezone & Calendar Semantics
1. **`"PRC"` vs `"GMT+8"` (Historical LMT & Chinese DST 1986–1991)**:
   `conf/core.json:14` sets `"common.column.timeZone": "PRC"`, which `TimeZone.getTimeZone("PRC").toZoneId()` resolves to IANA zone `PRC` (alias of `Asia/Shanghai`). Unlike fixed-offset `GMT+8`, `PRC` observed Daylight Saving Time (`+09:00` CDT) during 1986–1991 (including `1989-06-04 00:00:00` in `rust/app-inputs/wave0-cli.jsonl:7`!) and pre-1949 Shanghai Local Mean Time (`+08:05:43`).
   - When a date is stored as **civil** `LocalDate` / `LocalTime` / `LocalDateTime` (as `StreamReader` `ColumnSpec.java:325, 507` and `ColumnCast.parseDateColumn` at `ColumnCast.java:209-232` do), `DateCast.asString` (`ColumnCast.java:440-488`) formats it with **zone-free** `localDateFormatter` / `localTimeFormatter` / `localDatetimeFormatter`, preserving the exact wall-clock fields without DST/LMT shifts!
   - When a date is stored as **`Long` epoch millis** (e.g. `new DateColumn(stringColumn.asDate())`), `StringCast.asDate` converts civil fields to an `Instant` using `StringCast.zoneId` (`common.column.timeZone`), and `DateCast.asString` formats that `Instant` back in `DateCast.timeZoner` (`common.column.timeZone`).
   - **Silent GMT fallback**: Java's `TimeZone.getTimeZone(str)` never throws on an unrecognized timezone ID; it silently falls back to `GMT` (`+00:00`).
2. **Split-Brain Timezone Bug (`common.column.timeZone` vs `ZoneId.systemDefault()`)**:
   - `ColumnCast` (`StringCast` and `DateCast`) uses `common.column.timeZone` (`"PRC"` from `core.json` or `"GMT+8"` fallback).
   - **`DateColumn` (`asLocalDate`, `asLocalTime`, `asLocalDateTime`, `asLong`, `asDate`, `asTimestamp` at `DateColumn.java:279, 302, 327, 348-355, 392-398, 463-472`) hardcodes `ZoneId.systemDefault()` (the OS/JVM process timezone)** instead of `ColumnCast.getTimeZone()`! If a job configures `common.column.timeZone` different from the machine's local timezone, `dateCol.asString()` uses `common.column.timeZone` while `dateCol.asLong()` / `dateCol.asDate()` uses the OS timezone.
3. **Two-Pass `String -> Date` Resolution Order (`ColumnCast.java:293-377`)**:
   `StringCast.asDate` (`ColumnCast.java:318-377`) attempts parsing in strict priority order:
   - **Pass 1 (ISO Proleptic Gregorian `java.time.format.DateTimeFormatter`)**:
     1. `isoDatetimeFormatter` (`common.column.datetimeFormat`)
     2. `isoDateFormatter` (`common.column.dateFormat`)
     3. `isoTimeFormatter` (`common.column.timeFormat`)
     4. Each formatter in `isoExtraFormatters` (`common.column.extraFormats`, e.g., `"yyyyMMdd"`)
     - If parsed `TemporalAccessor` supports `ChronoField.INSTANT_SECONDS` (pattern included offset/zone), converts directly via `ZonedDateTime.from(parsed).toInstant()` (`ColumnCast.java:300-302`).
     - Otherwise extracts `LocalDate` (defaulting to `1970-01-01` if absent, e.g. `timeFormat`) and `LocalTime` (defaulting to `00:00:00` if absent, e.g. `dateFormat`), combines into `LocalDateTime`, and attaches `StringCast.zoneId` (`ColumnCast.java:303-311`).
   - **Pass 2 (Lenient Hybrid Julian/Gregorian `org.apache.commons.lang3.time.FastDateFormat` fallback)**:
     Only reached if Pass 1 fails for all formats (e.g., single-digit month/day `"2026-1-5"` under `"yyyy-MM-dd"` or legacy `SimpleDateFormat`-only pattern letters):
     1. `datetimeFormatter`
     2. `dateFormatter`
     3. `timeFormatter`
     4. Each format in `extraFormats` via `FastDateFormat.getInstance(format, timeZoner)`
     - If all fail, throws the last `ParseException` (`ColumnCast.java:376`), which `StringColumn.asDate()` catches and converts to `AddaxException(CONVERT_NOT_SUPPORT, "String type cannot be converted to Date.")` (`StringColumn.java:186-189`).
   - `ColumnCast.parseDateColumn` (`ColumnCast.java:126-190`) follows the same two-pass order (either for an explicit `ColumnEntry` format or the global formats) but wraps zone-less results in `new DateColumn(LocalDateTime)` (converting legacy `Date` via `hybridDateToLocalDateTime` using `GregorianCalendar` era/fields so pre-1582 dates do not shift by the 10-day Julian cutover, `ColumnCast.java:192-207`).

#### Character Encoding Behavior (`StringCast.asBytes` & `BytesCast.asString`)
- `StringCast.asBytes` (`ColumnCast.java:379-386`) calls `String.getBytes(StringCast.encoding)`. In Java, unmappable characters for the target charset are **silently replaced with `'?'` (`0x3F`)** rather than throwing; `UnsupportedEncodingException` (wrapped into `CONVERT_NOT_SUPPORT` by `StringColumn.asBytes`) is thrown **only** when the charset name itself is unrecognized.
- `BytesCast.asString` (`ColumnCast.java:502-509`) calls `new String(bytes, BytesCast.encoding)`. In Java, malformed byte sequences for the charset are **silently replaced with `U+FFFD` (`\uFFFD`)** rather than throwing; `UnsupportedEncodingException` (wrapped into `CONVERT_NOT_SUPPORT` by `BytesColumn.asString`) is thrown **only** when the charset name itself is unrecognized.

### 2.5 UTF-16 Indexing & `byteSize` Traps

Because Java `String` is UTF-16 (`char[]` / code units):
1. **`byteSize` on `StringColumn`, `LongColumn(String)`, and `DoubleColumn(String)` equals `String.length()` (UTF-16 code unit count)** (`StringColumn.java:46-47`, `LongColumn.java:61, 79`, `DoubleColumn.java:49`):
   - ASCII `"addax"`: 5 UTF-8 bytes, `String.length() == 5` -> `byteSize = 5`.
   - BMP CJK `"你好"`: 6 UTF-8 bytes, 2 Unicode scalar values (`char`), `String.length() == 2` -> **`byteSize = 2`**.
   - Supplementary emoji `"🚀"` (`U+1F680`): 4 UTF-8 bytes, 1 Unicode scalar value (`char` in Rust), **2 UTF-16 code units (surrogate pair `0xD83D 0xDE80`)** -> **`byteSize = 2`**.
   - E.g. in `wave0-cli.jsonl:7` (`"stream-to-stream-json"`), `"hello 你好 🚀"` has 6 (`"hello "`) + 2 (`"你好"`) + 1 (`" "`) + 2 (`"🚀"`) = **11** UTF-16 code units (`byteSize = 11`, `memorySize += 35`), whereas its UTF-8 `.len()` is 17 and its Rust `.chars().count()` is 10! Since Addax prints `"Total bytes"` in the job summary (`JobContainer.java:493`) from `READ_SUCCEED_BYTES` (summed from `record.getByteSize()`), **exact telemetry/byte-count parity requires `str.encode_utf16().count()`**, not `str.len()` or `str.chars().count()`!
2. **String slicing in `dx_substr`, `dx_pad`, `dx_replace`**:
   All three transformers index and slice via `String.length()` and `String.substring(begin, end)` (UTF-16 code units). Indexing across a surrogate pair (e.g. `pos = 0, length = 1` on `"🚀"`) produces a lone high surrogate `\uD83D` in Java, which is **not valid UTF-8** in Rust (`String`). See Section 5.4 for the exact Rust handling strategy.

---

## 3. Built-In Transformer Architecture & Specifications

### 3.1 Execution Pipeline, Registry & Parameter Parsing

#### Class Hierarchy & Lifecycle
- `Transformer` (`Transformer.java:26-116`): Base class for row-level transforms without context:
  - `init(Object[] paras)` (`Transformer.java:53-65`): double-checked `synchronized` one-time initializer calling `protected void doInit(Object[] paras)` (`Transformer.java:72-75`).
  - `abstract Record evaluate(Record record, Object... paras)` (`Transformer.java:82`).
  - Parameter helpers (`Transformer.java:84-115`):
    - `intParam(value, paramName)`: trims `String.valueOf(value)`; if null/empty throws `CONFIG_ERROR` (`"<name>: the parameter [<paramName>] is required and must be an integer"`); if `Integer.parseInt` fails throws `CONFIG_ERROR` (`"<name>: the parameter [<paramName>] must be an integer, but was [<value>]"`).
    - `stringParam(value, paramName)`: if `value == null` throws `CONFIG_ERROR` (`"<name>: the parameter [<paramName>] is required"`); else `String.valueOf(value)`.
- `ComplexTransformer` (`ComplexTransformer.java:24-58`): Extended base class receiving `Map<String, Object> tContext` (from `parameter.context`, `CoreConstant.java:128`): `evaluate(Record record, Map<String, Object> tContext, Object... paras)` (`:57`).
- `ComplexTransformerProxy` (`ComplexTransformerProxy.java:29-48`): Adapts any `Transformer` into a `ComplexTransformer` by dropping `tContext` (`:45-47`).
- `TransformerRegistry` (`TransformerRegistry.java:40-275`):
  - Pre-registers the 7 native transformers in `static {}` (`TransformerRegistry.java:262-274`): `dx_filter`, `dx_groovy`, `dx_map`, `dx_null_to_default`, `dx_pad`, `dx_replace`, `dx_substr`.
  - Naming rule (`TransformerRegistry.java:245-260`): Native transformers **must** start with `"dx_"`; external user transformers loaded from `${addax.home}/local_storage/transformer/<name>/transformer.json` (`TransformerRegistry.java:53-154`) **must not** start with `"dx_"`.
  - Factory isolation (`TransformerInfo.java:28-51`, `TransformerExecution.java:36-43`): Each `TransformerExecution` instantiates a fresh `ComplexTransformer` via `Supplier<ComplexTransformer>`, so per-task instances never share mutable state.

#### Job-Startup Validation vs Per-Task Execution (`TransformerUtil.java:55-352`)
1. `JobContainer.validatePlugins()` calls `TransformerUtil.validateTransformers(jobConfig.getTransformers())` (`JobContainer.java:294`, `TransformerUtil.java:90-96`) **before** `Reader.Job.init()` or task splitting, so configuration/syntax errors abort the job immediately with `CONFIG_ERROR` (`"1003"`), `REQUIRED_VALUE` (`"1001"`), or `IO_ERROR` (`"4003"`).
2. Each `TaskExecutor` calls `TransformerUtil.buildTransformerInfo(taskConfig)` (`TaskGroupContainer.java:506`). If the list is non-empty, the reader gets `BufferedRecordTransformerExchanger`; otherwise `BufferedRecordExchanger` (`TaskGroupContainer.java:555-561`).
3. `TransformerUtil.build` (`TransformerUtil.java:98-157`) checks:
   - Missing/empty `"name"` -> `CONFIG_ERROR`: `"The transformer name is missing: config=<json>"` (`TransformerUtil.java:105-109`).
   - More than one `"dx_groovy"` in the job -> `CONFIG_ERROR`: `"dx_groovy can be invoked once only."` (`TransformerUtil.java:113-116`).
   - Unknown transformer name -> `REQUIRED_VALUE`: `"transformer name=<name> (install it under <STORAGE_TRANSFORMER_HOME> or check the configured name)"` (`TransformerUtil.java:127-132`).

#### Dual Parameter Protocol: Named vs Legacy Positional (`TransformerUtil.java:62-72, 159-264`)
For the 5 indexed built-in transformers (`dx_substr`, `dx_pad`, `dx_replace`, `dx_filter`, `dx_map`), Addax accepts **either**:
- **Named style (recommended)** — converted by `parseNamed` (`TransformerUtil.java:212-228`) + `TransformerExecution.genFinalParas()` (`TransformerExecution.java:45-78`) into `Object[] finalParas = { Integer columnIndex, String para1, String para2, ... }`:
  - `dx_substr`: `{"idx": int, "pos": int, "length": int}`
  - `dx_pad`: `{"idx": int, "flag": str, "length": int, "chr": str}`
  - `dx_replace`: `{"idx": int, "pos": int, "length": int, "str": str}`
  - `dx_filter`: `{"idx": int, "operator": str, "expr": any}`
  - `dx_map`: `{"idx": int, "operator": str, "value": any}`
  - Missing any key throws `REQUIRED_VALUE`: `"<fn> requires the parameter [<key>]; example: \"parameter\": {<example>}"` (`TransformerUtil.java:334-338`). Non-integer `idx` throws `CONFIG_ERROR`: `"<fn>: the parameter [idx] must be an integer, but was [<val>]"` (`TransformerUtil.java:328-331`).
- **Positional style (deprecated)** — triggered whenever `parameter.get("columnIndex") != null || parameter.get("paras") != null` (`TransformerUtil.java:172`):
  - Mixing styles (any named key also non-null) throws `CONFIG_ERROR`: `"<fn> mixes the positional (columnIndex/paras) and named parameter styles; use one of them"` (`TransformerUtil.java:189-195`).
  - Logs a once-per-process `WARN` via `LEGACY_WARNED` (`TransformerUtil.java:60, 340-347`).
  - `parsePositional` (`TransformerUtil.java:230-264`):
    - `columnIndex == null` -> `REQUIRED_VALUE`: `"columnIndex must be set by UDF: name=<fn>"`.
    - Non-integer `columnIndex` -> `CONFIG_ERROR`: `"<fn>: the parameter [columnIndex] must be an integer, but was [<raw>]"`.
    - `columnIndex < 0` -> `CONFIG_ERROR`: `"<fn>: the parameter [columnIndex] must not be negative"`.
    - `paras != null && !(paras instanceof List)` -> `CONFIG_ERROR`: `"<fn>: the parameter [paras] must be an array"`.
    - Non-empty `paras` elements are converted via `String::valueOf` into `String[]`.
- **`dx_null_to_default`** (`TransformerUtil.java:174-185`):
  - Rejects `columnIndex`/`paras` with `CONFIG_ERROR`: `"dx_null_to_default does not accept columnIndex/paras; configure its column list in parameter.column"`.
  - Requires `parameter.get("column") != null`, else `CONFIG_ERROR`: `"dx_null_to_default requires parameter.column, for example: \"parameter\": {\"column\": [{\"name\": \"id\", \"type\": \"string\"}]}"`.
  - Passes `finalParas = new String[] { parameter.toJSON() }` (`columnIndex == null`).
- **`dx_groovy`** (`TransformerUtil.java:167-170, 266-308`):
  - Reads `code` (`String`) and `codeFile` (`String`); if both empty -> `REQUIRED_VALUE`: `"groovy code or codeFile must be set by UDF: name=dx_groovy"`.
  - **Upstream bug in `parseGroovy` (`TransformerUtil.java:273-290`)**: The comment on line 273 says `"code and codeFile both setup, prefers to code, ignore codeFile"` and line 275 logs `"Both code and codeFile are set, using code and ignoring codeFile"`, **HOWEVER** line 277 writes `if (StringUtils.isNotEmpty(codeFile))` (without `else`!), which **overwrites `code = Files.readString(file.toPath())` with `codeFile` anyway**!
  - Relative `codeFile` is resolved against `CoreConstant.HOME` (`addax.home` system property) if non-null (`TransformerUtil.java:310-317`); missing/non-file throws `CONFIG_ERROR`: `"the codeFile [<absPath>] does not exist or is unreadable"`; read error throws `IO_ERROR`: `"read codeFile [<absPath>] failure:"`.
  - `extraPackage` (if non-null) must be a JSON array (`List`), else `CONFIG_ERROR`: `"dx_groovy: the parameter [extraPackage] must be an array"`.
  - `genFinalParas()` sets `finalParas = new Object[] { code, extraPackage }` (`columnIndex == null`, `TransformerExecution.java:47-53`).

#### Runtime Execution Semantics: Filter (`null`) vs Dirty Record (`throw`) vs Fatal Bounds Error (`TransformerExchanger.java:63-150`)

For each `Record` passed to `BufferedRecordTransformerExchanger.sendToWriter(record)` (`BufferedRecordTransformerExchanger.java:114-154`):
1. **First-record upper-bound check (FATAL, NOT dirty record!)** (`TransformerExchanger.java:93-103`):
   For each `TransformerExecution` in pipeline order, on its first invocation (`!isChecked`):
   - If `columnIndex != null && columnIndex >= record.getColumnNumber()`, throws `AddaxException(ErrorCode.ILLEGAL_VALUE, String.format("columnIndex[%s] out of bound[%s]. name=%s", columnIndex, record.getColumnNumber(), transformerName))` **outside** the inner `try/catch`!
   - This exception propagates out of `doTransformer` -> `sendToWriter` -> `ReaderRunner.run` (`ReaderRunner.java:99-102`), marking the task `FAILED` immediately without collecting a dirty record.
   - Once checked on the first reaching record, `isChecked` is set to `true` (`TransformerExchanger.java:102`). If a **subsequent** record has fewer columns (or a `null` `Column` slot at `columnIndex`), the transformer's own `record.getColumn(columnIndex) == null` check throws `RuntimeException("columnIndex[%d] out of bound[%d]")` **inside** `evaluate()`, which IS caught as a dirty record!
2. **Return `null` (Filter / Drop Row)** (`TransformerExchanger.java:105-122, 134-137`):
   - If `evaluate(...)` returns `null`, the loop breaks immediately (downstream transformers do not run), `totalFilterRecords++` (`TRANSFORMER_FILTER_RECORDS`), and `doTransformer` returns `null` (`sendToWriter` silently returns without queueing or counting dirty data).
3. **Throw `Exception` (Dirty Record)** (`TransformerExchanger.java:111-118, 129-133`):
   - Any `Exception` thrown by `evaluate(...)` is caught, formatted as:
     ```text
     The transformer(<transformerName>) has encountered an exception(<e.getMessage() != null ? e.getMessage() : e.toString()>)
     ```
   - Stops the pipeline (`break`), increments `totalFailedRecords++` (`TRANSFORMER_FAILED_RECORDS`), calls `this.pluginCollector.collectDirtyRecord(record, errorMsg)` (subject to `errorLimit.record` / `errorLimit.percentage`), and returns `null`.
   - **Partial mutation side-effect**: Because `record` is mutated in place by each transformer in the chain, if transformer #1 mutates column 0 and transformer #2 throws an exception, `collectDirtyRecord(record, errorMsg)` logs `record` **with column 0 already mutated**!
4. **Success** (`TransformerExchanger.java:138-139`):
   - All transformers returned non-null `Record`: increments `totalSuccessRecords++` (`TRANSFORMER_SUCCEED_RECORDS`) and enqueues `result` into `buffer`.
   - Statistics are flushed to `Communication` on every `flush()` (`BufferedRecordTransformerExchanger.java:157-168`). Because `terminate()` always calls `flush()` (`BufferedRecordTransformerExchanger.java:176`), `doStat()` (`TransformerExchanger.java:144-150`) is guaranteed to run even when all records in a task were filtered or dirty.

---

### 3.2 Per-Transformer Behavioral Specifications

#### 1. `dx_substr` (`SubstrTransformer.java:31-105`)
- **Parameters**:
  - Named: `idx` (`int >= 0`), `pos` (`int >= 0`), `length` (`int >= 0`).
  - Positional: `columnIndex` (`int >= 0`), `paras: [pos, length]`.
- **`doInit` Validation (`SubstrTransformer.java:45-62`)**:
  - `paras == null || paras.length != 3` -> `CONFIG_ERROR`: `"dx_substr: requires 3 parameters: idx, pos and length"`.
  - Parses `idx`, `pos`, `length` via `intParam`.
  - Negative checks -> `CONFIG_ERROR`: `"dx_substr: the parameter [idx|pos|length] must not be negative"`.
- **`evaluate` Semantics (`SubstrTransformer.java:72-104`)**:
  - `Column column = record.getColumn(columnIndex)`: if `null`, throws `"columnIndex[%d] out of bound[%d]"` (`RUNTIME_ERROR` -> dirty record).
  - `String oriValue = column.asString()`:
    - If `oriValue == null`: **returns `record` unchanged** (preserves original `Column` subclass, e.g. `LongColumn(null)` stays `LongColumn(null)`).
    - If `startIndex > oriValue.length()` (`SubstrTransformer.java:88`, strictly `>`, so `startIndex == oriValue.length()` is **valid** and yields `""`!): throws `AddaxException(RUNTIME_ERROR, String.format("The dx_substr startIndex(%s) out of range(%s) of (%s)", startIndex, oriValue.length(), oriValue))`.
    - Computes `long endIndex = (long) startIndex + length` (avoids 32-bit `int` overflow when `pos + length > Integer.MAX_VALUE`).
    - `newValue = endIndex >= oriValue.length() ? oriValue.substring(startIndex) : oriValue.substring(startIndex, (int) endIndex)` (UTF-16 code units).
    - Mutates `record.setColumn(columnIndex, new StringColumn(newValue))` (`SubstrTransformer.java:97`, always converts non-null column type to `StringColumn`).

#### 2. `dx_pad` (`PadTransformer.java:31-126`)
- **Parameters**:
  - Named: `idx` (`int >= 0`), `flag` (`"l"` or `"r"`, case-insensitive), `length` (`int >= 0`), `chr` (non-empty `String`).
  - Positional: `columnIndex` (`int >= 0`), `paras: [flag, length, chr]`.
- **`doInit` Validation (`PadTransformer.java:46-70`)**:
  - `paras == null || paras.length != 4` -> `CONFIG_ERROR`: `"dx_pad: requires 4 parameters: idx, flag, length and chr"`.
  - `idx < 0` -> `"dx_pad: the parameter [idx] must not be negative"`.
  - `length < 0` -> `"dx_pad: the parameter [length] must not be negative"`.
  - `!"l".equalsIgnoreCase(padType) && !"r".equalsIgnoreCase(padType)` -> `"dx_pad: the parameter [flag] must be either l or r, but was [" + padType + "]"`.
  - `padString.isEmpty()` -> `"dx_pad: the parameter [chr] must not be empty"` (note: whitespace like `" "` IS valid because `.isEmpty()` is used, not `.isBlank()`).
- **`evaluate` Semantics (`PadTransformer.java:73-125`)**:
  - `column == null` -> throws `"columnIndex[%d] out of bound[%d]"` (`RUNTIME_ERROR` -> dirty record).
  - `String oriValue = column.asString()`:
    - **NULL ASYMMETRY**: If `oriValue == null`, sets `oriValue = ""` (`PadTransformer.java:85-87`) — unlike `dx_substr`/`dx_replace`, `dx_pad` **converts SQL `NULL` into a padded non-null `StringColumn`**!
  - If `length <= oriValue.length()`:
    - **TRUNCATION TRAP**: `newValue = oriValue.substring(0, length)` (`PadTransformer.java:89-91`) — always keeps the **left prefix** of `oriValue` regardless of whether `flag` is `"l"` or `"r"`!
  - Else (`length > oriValue.length()`):
    - `needLength = length - oriValue.length()` (UTF-16 code units).
    - Builds `finalPad` by repeating `padString` (`chr`, which may be multi-character, e.g. `"ab"`) until `needLength == 0`, taking `padString.substring(0, needLength)` for any remainder (`PadTransformer.java:106-121`).
    - If `padLeft` (`"l"`/`"L"`): `finalPad + oriValue`; else (`"r"`/`"R"`): `oriValue + finalPad` (`PadTransformer.java:123`).
  - Mutates `record.setColumn(columnIndex, new StringColumn(newValue))`.

#### 3. `dx_replace` (`ReplaceTransformer.java:31-106`)
- **Parameters**:
  - Named: `idx` (`int >= 0`), `pos` (`int >= 0`), `length` (`int >= 0`), `str` (`String`, may be `""`).
  - Positional: `columnIndex` (`int >= 0`), `paras: [pos, length, str]`.
- **`doInit` Validation (`ReplaceTransformer.java:46-64`)**:
  - `paras == null || paras.length != 4` -> `CONFIG_ERROR`: `"dx_replace: requires 4 parameters: idx, pos, length and str"`.
  - `idx < 0`, `pos < 0`, `length < 0` -> `CONFIG_ERROR`: `"dx_replace: the parameter [idx|pos|length] must not be negative"`.
- **`evaluate` Semantics (`ReplaceTransformer.java:67-105`)**:
  - `column == null` -> throws `"columnIndex[%d] out of bound[%d]"` (`RUNTIME_ERROR` -> dirty record).
  - `String oriValue = column.asString()`:
    - If `oriValue == null`: **returns `record` unchanged**.
  - If `startIndex > oriValue.length()` (`ReplaceTransformer.java:84`, `startIndex == oriValue.length()` is allowed and appends `replaceString`!): throws `AddaxException(RUNTIME_ERROR, String.format("The dx_replace startIndex(%s) out of range(%s)", startIndex, oriValue.length()))` *(note: unlike `dx_substr`, does NOT include `" of (%s)"`)*.
  - `long endIndex = (long) startIndex + length`:
    - If `endIndex >= oriValue.length()`: `newValue = oriValue.substring(0, startIndex) + replaceString`.
    - Else: `newValue = oriValue.substring(0, startIndex) + replaceString + oriValue.substring((int) endIndex)`.
    - Note: `replaceString` does NOT have to equal `length` in character count (`length` is the number of UTF-16 code units deleted starting at `pos`, replaced by the entirety of `str`).
  - Mutates `record.setColumn(columnIndex, new StringColumn(newValue))`.

#### 4. `dx_filter` (`FilterTransformer.java:46-278`)
- **CRITICAL SEMANTIC WARNING — INVERTED PREDICATE ("FILTER OUT WHEN MATCHED")**:
  In Addax, `dx_filter` **drops** (`returns null`) records for which `<column> <operator> <expr>` evaluates to **`true`**, and **keeps** (`returns record`) records for which it evaluates to **`false`**! (Verified in `FilterTransformer.java:139-263` and `rust/app-inputs/wave0-cli.jsonl:10` `"transformer-happy"`, where `col[4] = 3` with `operator: ">", expr: 5` keeps the row because `3 > 5` is `false`.)
- **Parameters**:
  - Named: `idx` (`int >= 0`), `operator` (`String`), `expr` (`String`, non-empty).
  - Positional: `columnIndex` (`int >= 0`), `paras: [operator, expr]`.
- **`doInit` Validation (`FilterTransformer.java:65-109`)**:
  - `paras == null || paras.length != 3` -> `CONFIG_ERROR`: `"dx_filter: requires 3 parameters: idx, operator and expr"`.
  - `operator = stringParam(paras[1], "operator").trim().toLowerCase(Locale.ROOT)`.
  - Supported operators: `["like", "not like", ">", "<", "=", "==", "!=", ">=", "<="]` (`FilterTransformer.java:49-50`). Anything else -> `CONFIG_ERROR`: `"dx_filter: the operator [" + operator + "] is unsupported, supported operators are [like, not like, >, <, =, ==, !=, >=, <=]"`.
  - `idx < 0` -> `"dx_filter: the parameter [idx] must not be negative"`.
  - `value.isEmpty()` -> `"dx_filter: the parameter [expr] must not be empty"` (**note**: cannot filter against empty string `""` via `=`; use `like` with `"^$"` instead).
  - If `operator` is `"like"` or `"not like"`: compiles `java.util.regex.Pattern.compile(value)`; on `PatternSyntaxException` throws `CONFIG_ERROR`: `"dx_filter: the parameter [expr] is not a valid regular expression: " + e.getMessage()`.
  - Otherwise pre-attempts `Long.valueOf(value)` -> `longValue` (nullable) and `Double.valueOf(value)` -> `doubleValue` (nullable), ignoring `NumberFormatException` until runtime (`FilterTransformer.java:96-108`).
- **Type Dispatch & Null Matrix (`FilterTransformer.java:112-277`)**:

| Operator | If `column.getRawData() == null` | `DoubleColumn` | `LongColumn` or `DateColumn` | `StringColumn`, `BytesColumn`, `BoolColumn` | `TimestampColumn` (or other) |
| --- | --- | --- | --- | --- | --- |
| `>` / `>=` (`doGreat`, `:139-165`) | **KEEP** (`return record`) | `ori = col.asDouble()`, `val = requireDoubleValue()`; drop (`null`) if `ori > val` / `ori >= val` | `ori = col.asLong()`, `val = requireLongValue()`; drop (`null`) if `ori > val` / `ori >= val` | `ori = col.asString()`; drop (`null`) if `ori.compareTo(value) > 0` / `>= 0` (UTF-16 lexicographic) | **DIRTY RECORD**: throws `">=,> can't support this columnType:TimestampColumn"` |
| `<` / `<=` (`doLess`, `:167-193`) | **KEEP** (`return record`) | `ori = col.asDouble()`, `val = requireDoubleValue()`; drop (`null`) if `ori < val` / `ori <= val` | `ori = col.asLong()`, `val = requireLongValue()`; drop (`null`) if `ori < val` / `ori <= val` | `ori = col.asString()`; drop (`null`) if `ori.compareTo(value) < 0` / `<= 0` | **DIRTY RECORD**: throws `"<=,< can't support this columnType:TimestampColumn"` |
| `=` / `==` (`doEqual`, `:202-224`) | If `"null".equalsIgnoreCase(expr)` -> **DROP** (`null`); else **KEEP** (`record`) | Drop (`null`) if `Double.compare(col.asDouble(), requireDoubleValue()) == 0` *(note: `-0.0 != +0.0`, `NaN == NaN` in `Double.compare`!)* | Drop (`null`) if `col.asLong() == requireLongValue()` | Drop (`null`) if `col.asString().compareTo(value) == 0` | **DIRTY RECORD**: throws `"== can't support this columnType:TimestampColumn"` |
| `!=` (`doNotEqual`, `:231-252`) | If `"null".equalsIgnoreCase(expr)` -> **KEEP** (`record`); else **DROP** (`null`) | Drop (`null`) if `Double.compare(col.asDouble(), requireDoubleValue()) != 0` | Drop (`null`) if `col.asLong() != requireLongValue()` | Drop (`null`) if `col.asString().compareTo(value) != 0` | **DIRTY RECORD**: throws `"== can't support this columnType:TimestampColumn"` *(sic: says `==`)* |
| `like` (`doLike`, `:254-258`) | **KEEP** (`return record`, since `asString() == null`) | Full-string regex `likePattern.matcher(col.asString()).matches()` -> if match **DROP** (`null`), else **KEEP** (`record`) (works on **all** types supporting `asString()`, including `TimestampColumn`!) | Same (`asString()`) | Same (`asString()`) | Works via `asString()`! |
| `not like` (`doNotLike`, `:260-264`) | **DROP (`return null`)**! (`originalValue != null && matches() ? record : null`) | Full-string regex `matches()` -> if match **KEEP** (`record`), else **DROP** (`null`) | Same (`asString()`) | Same (`asString()`) | Works via `asString()`! |

  - Runtime numeric parse error messages (`FilterTransformer.java:266-277`):
    - `longValue == null` on `LongColumn`/`DateColumn`: `"The dx_filter expr [" + value + "] cannot be parsed as a long value"` (`RUNTIME_ERROR` -> dirty record).
    - `doubleValue == null` on `DoubleColumn`: `"The dx_filter expr [" + value + "] cannot be parsed as a double value"` (`RUNTIME_ERROR` -> dirty record).
  - Regex note: Java `Matcher.matches()` anchors to the **entire** input string (where `.` does not match `\n`/`\r` unless `(?s)` is embedded in `expr`).

#### 5. `dx_map` (`MapTransformer.java:40-130` & `MathUtil.java:25-303`)
- **Parameters**:
  - Named: `idx` (`int >= 0`), `operator` (`+`, `-`, `*`, `/`, `%`, `^`), `value` (numeric string).
  - Positional: `columnIndex` (`int >= 0`), `paras: [operator, value]`.
- **`doInit` Validation (`MapTransformer.java:56-78`)**:
  - `paras == null || paras.length != 3` -> `CONFIG_ERROR`: `"dx_map: requires 3 parameters: idx, operator and value"`.
  - `operator = stringParam(paras[1], "operator").trim()`.
  - `idx < 0` -> `"dx_map: the parameter [idx] must not be negative"`.
  - Operator not in `["+", "-", "*", "/", "%", "^"]` -> `"dx_map: the operator [" + operator + "] is unsupported, supported operators are [+, -, *, /, %, ^]"`.
  - `Double.valueOf(value)` check; on `NumberFormatException` -> `"dx_map: the parameter [value] must be a number, but was [" + value + "]"`. *(Trap: `"NaN"`, `"Infinity"`, or `"1.5"` for `^` pass `Double.valueOf` at init, then fail at `evaluate` as dirty records! Also Java `Double.valueOf` allows trailing `'d'`/`'f'` like `"2.0d"`, which later fails `new BigDecimal("2.0d")` at runtime!)*
- **`evaluate` & `MathUtil` Semantics (`MapTransformer.java:81-129`)**:
  - `column == null` -> throws `"columnIndex[%d] out of bound[%d]"` (`RUNTIME_ERROR` -> dirty record).
  - `column.getRawData() == null` -> **returns `record` unchanged**.
  - Calls `Double.valueOf(column.asString())` (`MapTransformer.java:96`) to reject non-numeric strings (`RUNTIME_ERROR` -> dirty record).
  - Computes division `scale` from `oriValue = column.asString()` (`MapTransformer.java:98-104`):
    - Default `scale = 2` (`DEFAULT_SCALE`).
    - `int dot = oriValue.indexOf('.')`: if `dot >= 0 && dot < oriValue.length() - 1`, `scale = oriValue.length() - dot - 1`. *(Quirk: for `"1.2E5"`, `dot == 1`, `scale = 6 - 1 - 1 = 4`!)*
  - Exact `BigDecimal` arithmetic in `MathUtil` (`b1 = new BigDecimal(oriValue.trim())`, `b2 = new BigDecimal(value.trim())`):
    - `"+"` -> `MathUtil.add(oriValue, value)` (`MathUtil.java:175-186`): `b1.add(b2).toString()` (scale = `max(b1.scale, b2.scale)`).
    - `"-"` -> `MathUtil.subtract(oriValue, value)` (`MathUtil.java:195-206`): `b1.subtract(b2).toString()` (scale = `max(b1.scale, b2.scale)`).
    - `"*"` -> `MathUtil.multiply(oriValue, value)` (`MathUtil.java:215-226`): `b1.multiply(b2).toString()` (**scale = `b1.scale + b2.scale`**, e.g. `"12.5" * "2"` -> `"25.0"`!).
    - `"/"` -> `MathUtil.divide(oriValue, value, scale)` (`MathUtil.java:267-278, 118-138`): if `b2.compareTo(ZERO) == 0`, throws `IllegalArgumentException("The divisor cannot be zero.")` (-> dirty record); else `b1.divide(b2, scale, RoundingMode.HALF_UP).toString()` (always sets output scale to `scale`, e.g., `"10" / "2"` with `scale = 2` -> **`"5.00"`**!).
    - `"%"` -> `MathUtil.mod(oriValue, value)` (`MathUtil.java:287-300`): `b1.divideAndRemainder(b2)[1].toString()` (if `b2 == 0`, `BigDecimal.divideAndRemainder` throws `ArithmeticException("Division by zero")` -> dirty record).
    - `"^"` -> `MathUtil.pow(oriValue, value)` (`MathUtil.java:234-245, 86-93`): `b1.pow(Integer.parseInt(value.trim())).toString()` (if `value` is not a valid 32-bit integer or `< 0` or `> 999_999_999`, throws `NumberFormatException` or `ArithmeticException("Invalid operation")` -> dirty record).
  - **Output Column Type**: Mutates `record.setColumn(columnIndex, new StringColumn(newValue))` (`MapTransformer.java:116`) — **always outputs `StringColumn`** (using Java `BigDecimal.toString()`, which uses scientific notation when adjusted exponent $< -6$ and `scale > 0`, e.g. `0.0000001` -> `"1E-7"`).

#### 6. `dx_null_to_default` (`NullToDefaultTransformer.java:57-147`)
- **Parameters**:
  - `parameter: { "column": [ { "name": "...", "type": "<typeName>" }, ... ] }` (no `columnIndex` or `paras` allowed, `TransformerUtil.java:174-185`).
- **`doInit` Validation (`NullToDefaultTransformer.java:68-98`)**:
  - Parses JSON object and extracts `"column"` `JSONArray`.
  - Missing or empty `"column"` array -> `CONFIG_ERROR`: `"dx_null_to_default: the parameter [column] is required and must not be empty"`.
  - Any element `i` is `null` or `getString("type") == null` -> `CONFIG_ERROR`: `"dx_null_to_default: the parameter [column] entry at index " + i + " must have a [type]"`. (`"name"` is optional and ignored.)
- **`evaluate` Semantics (`NullToDefaultTransformer.java:101-146`)**:
  - If `record == null`, returns `null`.
  - For `i` in `0 .. record.getColumnNumber()`: if `i < columnTypes.length` and (`record.getColumn(i) == null || record.getColumn(i).getRawData() == null`), replaces slot `i` via `createDefaultColumn(columnTypes[i])` (`type.toLowerCase(Locale.ROOT)`):
    - `"string" | "char" | "varchar" | "text"` -> `new StringColumn("")` (`byteSize = 0`)
    - `"int" | "integer" | "tinyint" | "smallint" | "mediumint" | "bigint" | "long"` -> `new LongColumn(0L)` (`byteSize = 8`)
    - `"float" | "double" | "decimal" | "numeric" | "real"` -> `new DoubleColumn(0.0)` (`rawData = "0.0"`, `byteSize = 3`)
    - `"bool" | "boolean"` -> `new BoolColumn(false)` (`byteSize = 1`)
    - `"date" | "datetime" | "timestamp" | "time"` -> **`new StringColumn("")`** *(NOT `DateColumn` or `TimestampColumn`!)*
    - `"bytes" | "binary" | "varbinary" | "blob"` -> `new BytesColumn(new byte[0])` (`byteSize = 0`)
    - `"array" | "json" | "jsonb" | "object" | "objectid" | "java_object"` -> `new StringColumn("")`
    - Any other `type` string (`default`) -> `new StringColumn("")`

#### 7. `dx_groovy` (`GroovyTransformer.java:42-134`) & `ComplexTransformer` / Custom JAR Gap
- **Upstream Java Behavior**:
  - `TransformerUtil.build` enforces at most 1 `dx_groovy` invocation per job (`TransformerUtil.java:113-116`).
  - Wraps user `code` and optional `extraPackage` strings verbatim (note: `extraPackage` entries are concatenated directly with **no** newline or semicolon inserted, so callers must include `"import foo.Bar;\n"` themselves! `GroovyTransformer.java:108-114`) into:
    ```groovy
    <extraPackage...>
    import static com.wgzhao.addax.core.transport.transformer.GroovyTransformerStaticUtil.*;
    import com.wgzhao.addax.core.element.*;
    import com.wgzhao.addax.core.exception.AddaxException;
    import com.wgzhao.addax.core.transport.transformer.Transformer;
    import java.util.*;
    public class RULE extends Transformer {
    public Record evaluate(Record record, Object... paras) {
    <code>}}
    ```
    *(Note: `GroovyTransformerStaticUtil` at `GroovyTransformerStaticUtil.java:21-25` is completely empty — it has zero methods or fields!)*
  - Compiles via `GroovyClassLoader.parseClass` during `doInit` (`GroovyTransformer.java:55-77`, caching `Class<? extends Transformer>` by `RuleKey(code, extraPackage)` in `RULE_CLASSES`); syntax errors throw `CONFIG_ERROR` (`"Failed to compile the Groovy rule: ..."`).
- **Rust Port Gap (`rdx`)**:
  - Under `ADR-001` (standalone pure-Rust CLI, no JVM) and `ADR-003` (compile-time static plugin registry, no `JarLoader`), neither `GroovyClassLoader` (`dx_groovy`) nor dynamic JVM bytecode loading from `local_storage/transformer/*/transformer.json` can execute in pure Rust.
  - **Recommended `rdx` Behavior**:
    1. Keep `"dx_groovy"` registered in the static transformer registry and validate its config schema (`max-once` check, `code`/`codeFile` presence, `extraPackage` list check) up front; if invoked in pure-Rust mode, fail fast during `validateTransformers` with a clear `ErrorCode::ConfigError` explaining that `dx_groovy` requires a JVM and is unsupported in `rdx`.
    2. Likewise, if a job references a non-`dx_` transformer name not present in `rdx`'s static registry (and if `local_storage/transformer/<name>/transformer.json` exists as a Java JAR), emit a clear `ErrorCode::ConfigError` / `RequiredValue` error at validation time.
    3. Preserve the `ComplexTransformer` capability in Rust's `Transformer` trait by passing `context: Option<&BTreeMap<String, serde_json::Value>>` (`parameter.context`) to `evaluate`, so statically compiled Rust custom transformers have full parity with `ComplexTransformer`.

---

## 4. Root Cause Analysis: `StreamReader` + Transformer Cross-Row Mutation Bug

### 4.1 The Symptom
When running `StreamReader` with all-constant columns, `sliceRecordCount > 1`, and a pipeline containing `dx_substr` (`pos: 2, length: 4` on `"0123456789"`) and `dx_map` (`operator: "*", value: 2` on `12.5`):
- Instead of every row outputting `"2345"` and `"25.0"`:
  - `dx_substr` progressively shrinks the column across rows (`"0123456789"` -> `"2345"` -> `"45"` -> **`""`**), causing row 4 (`i = 3`) to see empty string `""` and fail as a dirty record with `The transformer(dx_substr) has encountered an exception(The dx_substr startIndex(2) out of range(0) of ())` (documented in `rust/MAP.md:55`!).
  - `dx_map` compounds `12.5 * 2` on every row (`"12.5"` -> `"25.0"` -> `"50.0"` -> **`"100.0"`** on row 3), **and** rows 1 and 2 emitted to the writer ALSO turn into `"100.0"` and `""`!

### 4.2 Exact Source-Level Root Cause (Two Compounding Defects)

#### Defect 1: `StreamReader.Task` Reuses a Single Mutable `Record` Instance Across All `sliceRecordCount` Rows
1. In `StreamReader.Task.init()` (`StreamReader.java:193`):
   ```java
   this.fixedValue = this.columns.stream().allMatch(column -> column.rule() instanceof ColumnSpec.ConstantValue);
   ```
   Whenever every column uses a constant `value` (`ColumnSpec.ConstantValue`, `ColumnSpec.java:77-80`), `this.fixedValue` is `true` (`StreamReader.java:177`).
2. In `StreamReader.Task.startRead(RecordSender recordSender)` (`StreamReader.java:197-206`):
   ```java
   if (this.fixedValue) {
       Record record = buildOneRecord(recordSender, 0L);
       for (long i = 0; i < this.sliceRecordCount; i++) {
           recordSender.sendToWriter(record);
       }
       return;
   }
   ```
   `buildOneRecord` (`StreamReader.java:227-242`) allocates **one** `DefaultRecord` and passes **that exact same Java object reference** to `recordSender.sendToWriter(record)` `sliceRecordCount` times.
3. When transformers are configured, `recordSender` is `BufferedRecordTransformerExchanger` (`TaskGroupContainer.java:556`), whose `sendToWriter` calls `record = doTransformer(record)` (`BufferedRecordTransformerExchanger.java:122`).
4. Inside `doTransformer` (`TransformerExchanger.java:63-140`), `SubstrTransformer.evaluate` (`SubstrTransformer.java:97`) and `MapTransformer.evaluate` (`MapTransformer.java:116`) **mutate `record` in place** via `record.setColumn(columnIndex, new StringColumn(newValue))` (`DefaultRecord.java:89`) and return the same `record` reference!

#### Defect 2: `BufferedRecordTransformerExchanger` Aliases the Same `Record` Reference Across `this.buffer` Slots
In `BufferedRecordTransformerExchanger` (`BufferedRecordTransformerExchanger.java:68, 151-153`):
```java
this.bufferSize = configuration.getInt(CoreConstant.CORE_TRANSPORT_EXCHANGER_BUFFER_SIZE, 32);
...
this.buffer.add(record);
this.bufferIndex++;
memoryBytes.addAndGet(record.getMemorySize());
```
`this.buffer` holds up to 32 `Record` references before `flush()` pushes them to `channel`. Because `record` is never cloned before `doTransformer` or `this.buffer.add(record)`, **`buffer.get(0)`, `buffer.get(1)`, `buffer.get(2)`, ... all point to the exact same `DefaultRecord` heap object**! Mutating `record` on iteration `i = 2` simultaneously mutates the already-buffered rows `0` and `1` sitting in `this.buffer` (or even inside `MemoryChannel`'s queue if not yet consumed by `WriterRunner`!).

### 4.3 Step-by-Step Execution Trace (`sliceRecordCount = 4`)

Starting from `buildOneRecord(recordSender, 0L)` (`StreamReader.java:200`) on the `"transformer-happy"` columns (`col[2] = StringColumn("0123456789")`, `col[3] = DoubleColumn("12.5")`):

| Loop Iteration | `col[2]` Entering `dx_substr(pos=2, len=4)` | `dx_substr` Check (`SubstrTransformer.java:88-97`) | `col[2]` After `dx_substr` | `col[3]` Entering `dx_map(*, 2)` | `col[3]` After `dx_map` (`MapTransformer.java:106-116`) | State of **All** Entries Currently in `this.buffer` |
| --- | --- | --- | --- | --- | --- | --- |
| `i = 0` (Row 1) | `"0123456789"` (len 10) | `2 > 10` false; `endIndex = 6 < 10` -> `substring(2, 6)` | `"2345"` (len 4) | `"12.5"` (`DoubleColumn`) | `"25.0"` (`StringColumn`) | `buffer = [rec]`; row 0 has `("2345", "25.0")` |
| `i = 1` (Row 2) | `"2345"` (len 4) | `2 > 4` false; `endIndex = 6 >= 4` -> `substring(2)` | `"45"` (len 2) | `"25.0"` (`StringColumn`) | `"50.0"` (`StringColumn`) | `buffer = [rec, rec]`; **both** rows 0 & 1 now have `("45", "50.0")`! |
| `i = 2` (Row 3) | `"45"` (len 2) | `2 > 2` **false** (`>` not `>=`!); `endIndex = 6 >= 2` -> `"45".substring(2)` | **`""`** (len 0) | `"50.0"` (`StringColumn`) | **`"100.0"`** (`StringColumn`) | `buffer = [rec, rec, rec]`; **all 3 rows** 0, 1, 2 now have **`("", "100.0")`**! |
| `i = 3` (Row 4) | **`""`** (len 0) | `2 > 0` **TRUE**! Throws `The dx_substr startIndex(2) out of range(0) of ()` | Unchanged (`""`), `dx_map` skipped (`break` at `TransformerExchanger.java:116`) | *(not reached)* | Remains `"100.0"` | Row 4 collected as dirty record; rows 0, 1, 2 flush at `terminate()` as `("", "100.0")`! |

*(Note: Also observe `memoryBytes` accounting drift in `BufferedRecordTransformerExchanger.java:153` — row 0 added `record.getMemorySize()` when `col[2]` had `byteSize = 4`, then row 2 shrank `record.memorySize` in place without adjusting `memoryBytes`!)*

### 4.4 Implication for the Rust Port (`rdx`)
- In idiomatic Rust, `RecordSender::send_to_writer(&mut self, record: Record)` takes `Record` **by value** (ownership transfer). When `StreamReader` pre-builds a template `Record` for `fixed_value`, the loop **must** pass `template_record.clone()` on each iteration (or build fresh `Column` values from pre-parsed `ColumnSpec` constants). Rust's ownership system makes the Java reference-aliasing bug (`buffer[0..k]` pointing to one mutable `DefaultRecord`) **impossible at compile time** without explicit `Arc<Mutex<Record>>`.
- **Equivalence Checkpoint Note (`ADR-004` / `ADR-007`)**: Upstream's behavior for `StreamReader` (`fixedValue == true` + `sliceRecordCount > 1` + mutating transformers) is an unintended aliasing bug (confirmed by `StreamReader.java:176` Javadoc assuming constant records are read-only, and noted in `rust/MAP.md:55`). Do **not** artificially emulate shared-pointer corruption in Rust unless explicitly instructed by the project owner; keep `app-cases` with `sliceRecordCount > 1` + transformers flagged for owner confirmation if recorded against unpatched upstream Java.

---

## 5. Recommended Rust Types, Crates & Slicing Strategy

### 5.1 Element & Record Data Model (`rdx_core::element`)

```rust
use bigdecimal::BigDecimal;
use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use num_bigint::BigInt;
use std::collections::HashMap;

/// Mirrors `ClassSize` (64-bit JVM layout constants) for exact `memorySize` & `byteCapacity` parity.
pub const DEFAULT_RECORD_HEAD: usize = 80; // ClassSize.java:62
pub const COLUMN_HEAD: usize = 24;         // ClassSize.java:64

#[derive(Debug, Clone, PartialEq)]
pub enum LongValue {
    I64(i64),
    Big(Box<BigInt>), // Only when outside [i64::MIN, i64::MAX], mirroring LongColumn.java:67-72
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DateSubType {
    Date,
    Time,
    DateTime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatePayload {
    EpochMillis(i64),             // DateColumn(Long / Date / Timestamp)
    CivilDate(NaiveDate),         // DateColumn(LocalDate / java.sql.Date)
    CivilTime(NaiveTime),         // DateColumn(LocalTime / java.sql.Time)
    CivilDateTime(NaiveDateTime), // DateColumn(LocalDateTime)
}

/// Typed nullable cell preserving upstream `Column.Type`, raw representation, and exact `byteSize`.
#[derive(Debug, Clone, PartialEq)]
pub enum Column {
    Bool {
        value: Option<bool>,
        /// MUST be stored explicitly: `BoolColumn((Boolean) null)` has `byte_size = 1`,
        /// whereas `BoolColumn((String) null)` has `byte_size = 0` (`BoolColumn.java:38, 48`).
        byte_size: usize,
    },
    Bytes {
        value: Option<Vec<u8>>, // byte_size = value.as_ref().map_or(0, Vec::len)
    },
    Long {
        value: Option<LongValue>,
        /// Explicit because `LongColumn("42")` has `byte_size = 2`, while `LongColumn(42L)` has `byte_size = 8`!
        byte_size: usize,
    },
    Double {
        /// Stored lazily as raw String to preserve exact `asString()` round-trip, `byteSize`,
        /// lazy validation, and `"+Infinity"` vs `"Infinity"` distinction (`DoubleColumn.java:49-51, 173`).
        raw: Option<String>,
        byte_size: usize, // UTF-16 code unit count of `raw`
    },
    String {
        value: Option<String>,
        byte_size: usize, // cached `s.encode_utf16().count()`
    },
    Date {
        value: Option<DatePayload>,
        sub_type: DateSubType,
        nanos: u32,
        precision: i32, // -1 if unset
    },
    Timestamp {
        /// Epoch milliseconds + nanosecond-of-second (0..999_999_999) matching `java.sql.Timestamp`;
        /// `byte_size` = 0 if None else 12 (`TimestampColumn.java:43`).
        epoch_millis_nanos: Option<(i64, u32)>,
    },
}

#[derive(Debug, Clone, Default)]
pub struct Record {
    /// `Option<Column>` is required because `DefaultRecord.setColumn(i, ...)` pads skipped
    /// indices with `null` `Column` references (`DefaultRecord.java:162`), which add 0 to
    /// `memory_size` (unlike `Some(Column::String { value: None, byte_size: 0 })`, which adds 24!).
    columns: Vec<Option<Column>>,
    byte_size: usize,
    memory_size: usize, // initialized to DEFAULT_RECORD_HEAD (80)
    meta: Option<HashMap<String, String>>,
}
```

### 5.2 Recommended Crates & Exact Compatibility Mapping

| Domain | Recommended Crate(s) | Why It Is Required (Verified Against Upstream) |
| --- | --- | --- |
| Arbitrary-precision integers | `num-bigint` + `num-traits` | `LongColumn` (`LongColumn.java:66-72, 118-123`) and `StringColumn.asBigInteger()` (`StringColumn.java:71-86`) accept integers of arbitrary bit length (`BigInteger`), with `i64` fast-path for `[-2^63, 2^63 - 1]`. |
| Arbitrary-precision decimals | `bigdecimal` *(NOT `rust_decimal` alone!)* | **Why `rust_decimal` is insufficient**: `rust_decimal::Decimal` has a 96-bit mantissa (~28 digits) and max scale 28, so it **cannot** represent `OverFlowUtil.MAX_DOUBLE_POSITIVE` (`1.7976931348623157E308`) or `MIN_DOUBLE_POSITIVE` (`4.9E-324`) (`OverFlowUtil.java:30-31`), nor arbitrary-precision `dx_map` `^` (`pow`) results! Use `bigdecimal::BigDecimal` (backed by `num_bigint::BigInt`) with `RoundingMode::HalfUp` (matching `MathUtil.java:103, 137`). *(Because `DoubleColumn` stores `String` lazily on the hot path, `BigDecimal` is only invoked when numeric conversion or `dx_map` arithmetic actually runs.)* |
| Dates, times & historical IANA timezones | `chrono` + `chrono-tz` + `iana-time-zone` | `chrono` provides `NaiveDate`, `NaiveTime`, `NaiveDateTime` matching civil `LocalDate`/`LocalTime`/`LocalDateTime`. `chrono-tz` includes the **`Tz::PRC`** IANA entry (`core.json:14`), accurately reproducing historical LMT and 1986–1991 Chinese DST offsets (e.g. `1989-06-04 00:00:00`), while `iana-time-zone` resolves `ZoneId.systemDefault()` for `DateColumn.asLong()`/`asDate()`. Add a small parser for Java `GMT[+-]H[:MM]` IDs (`"GMT+8"`) with fallback to UTC (`GMT`) on unknown IDs to match `TimeZone.getTimeZone`. |
| Java date pattern translation | Custom translator -> `chrono::format::strftime` | Translate Java `DateTimeFormatter` / `SimpleDateFormat` tokens (`yyyy` -> `%Y`, `MM` -> `%m`, `dd` -> `%d`, `HH` -> `%H`, `hh` -> `%I`, `mm` -> `%M`, `ss` -> `%S`, `SSS` -> `%3f`, `a` -> `%p`, `Z`/`X`/`XXX` -> `%z`/`%:z`) and implement the two-pass strict-ISO-then-lenient-single-digit fallback (`ColumnCast.java:318-377`). |
| Character encodings | `encoding_rs` | Handles `common.column.encoding` (`UTF-8`, `GBK`, `GB18030`, `BIG5`, `ISO-8859-1`, `WINDOWS-1252`, `UTF-16LE`/`BE`). Note behavioral detail: `encoding_rs::Encoding::decode_without_bom_handling` replaces malformed bytes with `U+FFFD` (matching Java `new String(bytes, enc)` in `BytesCast.asString`), whereas `encode` emits HTML numeric character references (`&#...;`) for unmappable chars unless replaced with `'?'` (`0x3F`) via `Encoder::encode_from_utf8_without_replacement` loop to match Java `String.getBytes(enc)` in `StringCast.asBytes`! |
| Regular expressions (`dx_filter`) | `regex` | Compile `\A(?:<expr>)\z` to match Java `Pattern.compile(expr).matcher(s).matches()` full-string anchoring (`FilterTransformer.java:88, 257`). Note: in `regex`, `.` matches everything except `\n` by default (matching Java standard mode aside from `\r`/`\u0085`/`\u2028`/`\u2029`). |

### 5.3 Global `ColumnCast` Context in Rust
Instead of Java's mutable package-private statics (`StringCast`, `DateCast`, `BytesCast`), encapsulate `ColumnCastConfig` in an immutable struct built from `Configuration` during `Engine::start` (defaulting to code defaults `"GMT+8"`, `extra_formats = []`, `"UTF-8"` when unbound, and `"PRC"`, `["yyyyMMdd"]`, `"utf-8"` when merged with `conf/core.json`), stored either in `Arc<ColumnCastConfig>` passed to `Record`/conversion context or in a process-level `RwLock<Arc<ColumnCastConfig>>` so unit tests can rebind `ColumnCast::bind(&conf)` deterministically without data races.

### 5.4 UTF-16 Indexing & Surrogate-Safe Slicing Helper (`dx_substr`, `dx_pad`, `dx_replace`)

To guarantee 100% parity with Java `String.length()` and `String.substring(...)` on CJK, emoji, and arbitrary Unicode:

1. **`utf16_len(s: &str) -> usize`**:
   - Fast path: if `s.is_ascii()`, `s.len()` is $O(1)$ and exact!
   - General path: `s.encode_utf16().count()`.
   - Use `utf16_len` whenever computing `byteSize` for `StringColumn::new`, `LongColumn::from_str`, and `DoubleColumn::from_str`.
2. **UTF-16 Code-Unit Slicing (`dx_substr`, `dx_pad`, `dx_replace`)**:
   - Fast path: if `ori.is_ascii()` (and `pad_chr.is_ascii()` for `dx_pad`), byte indices == UTF-16 code-unit indices (`&ori[start..end]`).
   - Non-ASCII path: materialize `let units: Vec<u16> = ori.encode_utf16().collect();`, perform exact bounds checks (`start > units.len()`), slice/pad/splice `&units[..]`, and decode via `String::from_utf16(&result_units)`.
   - Unpaired surrogate edge case (only possible if a user passes an index splitting a 2-unit emoji surrogate pair): `String::from_utf16_lossy(&result_units)` replaces the broken half-surrogate with `U+FFFD` (`\u{FFFD}`), matching what Java's UTF-8 `CharsetEncoder` outputs when `StreamWriter` / `TxtFileWriter` encodes an unpaired UTF-16 surrogate `char` to UTF-8!
