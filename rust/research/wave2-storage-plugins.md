# Wave 2 Specification: `addax-storage` & Zero-External-Service Plugins

Primary-source behavioral specification derived directly from `reference/Addax` (`6.5.2-SNAPSHOT`, `./pom.xml:25-27`). All paths below are relative to `reference/Addax/`, and every short `.java` filename is globally unique across the upstream repository:

| Short Citation Name | Full Path under `reference/Addax/` |
| --- | --- |
| `FileHelper.java` | `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/util/FileHelper.java` |
| `StorageReaderUtil.java` | `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/reader/StorageReaderUtil.java` |
| `StorageWriterUtil.java` | `lib/addax-storage/src/main/java/com/wgzhao/addax/storage/writer/StorageWriterUtil.java` |
| `ExpandLzopInputStream.java`, `ZipCycleInputStream.java`, `ZipCycleOutputStream.java` | `core/src/main/java/com/wgzhao/addax/core/compress/*.java` |
| `Constant.java`, `Key.java` | `core/src/main/java/com/wgzhao/addax/core/base/{Constant,Key}.java` |
| `ColumnCast.java`, `DateColumn.java`, `TimestampColumn.java`, `LongColumn.java`, `DoubleColumn.java`, `BoolColumn.java` | `core/src/main/java/com/wgzhao/addax/core/element/*.java` |
| `StreamReader.java`, `ColumnSpec.java`, `Generator.java`, `StreamConstant.java`, `*Util.java` | `plugin/reader/streamreader/src/main/java/com/wgzhao/addax/plugin/reader/streamreader/{*,util/*}.java` |
| `StreamWriter.java`, `StreamKey.java` | `plugin/writer/streamwriter/src/main/java/com/wgzhao/addax/plugin/writer/streamwriter/*.java` |
| `TxtFileReader.java` | `plugin/reader/txtfilereader/src/main/java/com/wgzhao/addax/plugin/reader/txtfilereader/TxtFileReader.java` |
| `TxtFileWriter.java` | `plugin/writer/txtfilewriter/src/main/java/com/wgzhao/addax/plugin/writer/txtfilewriter/TxtFileWriter.java` |
| `JsonReader.java`, `JsonKey.java` | `plugin/reader/jsonfilereader/src/main/java/com/wgzhao/addax/plugin/reader/jsonfilereader/*.java` |
| `HttpReader.java`, `HttpKey.java` | `plugin/reader/httpreader/src/main/java/com/wgzhao/addax/plugin/reader/httpreader/*.java` |

---

## 1. `addax-storage` Shared Layer & Compression Codecs

`lib/addax-storage` (`rdx_storage`) contains three utility classes (`FileHelper`, `StorageReaderUtil`, `StorageWriterUtil`) backed by three stream wrappers in `core/compress` (`ExpandLzopInputStream`, `ZipCycleInputStream`, `ZipCycleOutputStream`).

### 1.1 Compression Codecs, Detection, Aliases & Suffix Mapping

Addax combines Apache Commons Compress `1.27.1` (`./pom.xml:47`, `lib/addax-storage/pom.xml:66-69`), `zstd-jni` `1.6.0-3` (`./pom.xml:95`, `lib/addax-storage/pom.xml:46-49`), `org.tukaani:xz` `1.13` (`./pom.xml:93`, `lib/addax-storage/pom.xml:86-89`), `org.anarres.lzo:lzo-core` `1.0.6` (`core/pom.xml:66-69`), and JDK `java.util.zip`.

#### Codec Support Matrix

| Canonical / Config Name | Aliases Normalized in Code | Auto-Detect (Blank `compress`) | Read Support (`StorageReaderUtil` / `FileHelper`) | Write Support (`StorageWriterUtil`) | Writer Output Suffix (`FileHelper.getCompressFileSuffix`) |
| --- | --- | --- | --- | --- | --- |
| `none` / `""` / `null` | Case-insensitive `"none"` or blank (`StorageReaderUtil.java:214`, `StorageWriterUtil.java:400`) | Fallback when magic & `.zip`/`.lzo`/`.lzop` suffix do not match (`FileHelper.java:125-128,178-186`, `StorageReaderUtil.java:179-193`) | Raw `InputStreamReader` (`FileHelper.java:190-191`, `StorageReaderUtil.java:214-216`) | Raw `OutputStreamWriter` (`StorageWriterUtil.java:400-402`) | `""` (`FileHelper.java:139-141`) |
| `gz` | `gzip` → `gz` (`StorageReaderUtil.java:220-221`, `StorageWriterUtil.java:204-205`) | Magic bytes via `CompressorStreamFactory.detect` (`FileHelper.java:121`, `StorageReaderUtil.java:174`) | Commons Compress `gz` with `decompressConcatenated = true` (`FileHelper.java:202-203`, `StorageReaderUtil.java:238-239`) | Commons Compress `gz` (`StorageWriterUtil.java:187-190,411-412`) | `GZIP`/`GZ` → `.gz` (`FileHelper.java:73-74`) |
| `bzip2` | `bz2` → `bzip2` (`StorageReaderUtil.java:222`, `StorageWriterUtil.java:206`) | Magic bytes via `CompressorStreamFactory.detect` (`FileHelper.java:121`) | Commons Compress `bzip2` (`decompressConcatenated = true`, `StorageReaderUtil.java:238-239`) | Commons Compress `bzip2` (`StorageWriterUtil.java:187,411-412`) | `BZIP`/`BZIP2` → `.bz2`; note `BZ2` is **not** in map so fallback yields `.bz2` (`FileHelper.java:69-70,142-143`) |
| `zip` | Case-insensitive `zip` (`StorageReaderUtil.java:220,227`, `StorageWriterUtil.java:204,406`) | Filename suffix `.zip` (case-insensitive `Locale.ROOT`) **only after** `CompressorStreamFactory.detect` throws `CompressorException` (`FileHelper.java:178-182`, `StorageReaderUtil.java:178-184`) | `ZipCycleInputStream` (`core/src/main/java/com/wgzhao/addax/core/compress/ZipCycleInputStream.java:25-73`) | `ZipCycleOutputStream` (`core/src/main/java/com/wgzhao/addax/core/compress/ZipCycleOutputStream.java:25-53`) | `ZIP` → `.zip` (`FileHelper.java:83`) |
| `lzo` | Filename `.lzo` or `.lzop` in auto-detect (`FileHelper.java:183-185`, `StorageReaderUtil.java:185-187`); explicit config accepts `lzo` only (`StorageReaderUtil.java:232`; `compress: "lzop"` is **not** normalized to `"lzo"` and fails in `CompressorStreamFactory`) | Filename suffix `.lzo` or `.lzop` (`Locale.ROOT`) when magic detect fails (`FileHelper.java:183-185`, `StorageReaderUtil.java:185-187`) | **Read-only** via `ExpandLzopInputStream` (`core/src/main/java/com/wgzhao/addax/core/compress/ExpandLzopInputStream.java:52-186`) | **Unsupported**: rejected by `validateCompression` (`NOT_SUPPORT_TYPE`, `StorageWriterUtil.java:187-194`) | `LZO`/`LZOP` → `.lzo` (`FileHelper.java:78-79`) |
| `zstd` | Case-insensitive `zstd` (note: `zstandard` is in `COMPRESS_TYPE_SUFFIX_MAP` at `FileHelper.java:85`, **not** normalized to `zstd` in `StorageReaderUtil`/`StorageWriterUtil`) | Magic bytes via `CompressorStreamFactory.detect` → `"zstd"` (`FileHelper.java:121`) | Commons Compress `zstd` backed by `zstd-jni` (`lib/addax-storage/pom.xml:46-49`, `StorageReaderUtil.java:238-239`) | Commons Compress `zstd` (`StorageWriterUtil.java:187,411-412`) | `ZSTD`/`ZSTANDARD` → `.zstd` (`FileHelper.java:85-86`) |
| `snappy-framed` / `snappy-raw` | Must be spelled `snappy-framed` (or `snappy-raw` on read); bare `"snappy"` is **not** normalized and is rejected by Commons Compress (`StorageReaderUtil.java:220-240`, `StorageWriterUtil.java:187-208`) | `snappy-framed` magic bytes via `CompressorStreamFactory.detect`; `snappy-raw` has no magic header (`FileHelper.java:121`) | Commons Compress `snappy-framed` / `snappy-raw` (`StorageReaderUtil.java:238-239`) | Commons Compress `snappy-framed` only (`snappy-raw` is not in `getOutputStreamCompressorNames()`, `StorageWriterUtil.java:187`) | `SNAPPY` → `.snappy`, whereas `"snappy-framed"` falls through `getOrDefault` to `".snappy-framed"` (`FileHelper.java:80,142-143`) |
| `xz` / `lzma` | Case-insensitive `xz`, `lzma` (`StorageReaderUtil.java:220-224`) | Magic bytes via `CompressorStreamFactory.detect` (`FileHelper.java:121`) | Commons Compress `xz` / `lzma` via `org.tukaani:xz` (`lib/addax-storage/pom.xml:86-89`) | Commons Compress `xz` / `lzma` (`StorageWriterUtil.java:187,411-412`) | `XZ` → `.xz`; `lzma` → `.lzma` via fallback (`FileHelper.java:81,142-143`) |
| `lz4-framed` / `lz4-block` | Must be spelled `lz4-framed` or `lz4-block` (bare `"lz4"` is only in `COMPRESS_TYPE_SUFFIX_MAP`, `FileHelper.java:75`) | `lz4-framed` magic bytes via `CompressorStreamFactory.detect` (`FileHelper.java:121`) | Commons Compress `lz4-framed` / `lz4-block` (`StorageReaderUtil.java:238-239`) | Commons Compress `lz4-framed` / `lz4-block` (`StorageWriterUtil.java:187,411-412`) | `LZ4`/`LZ4-BLOCK`/`LZ4-FRAMED` → `.lz4` (`FileHelper.java:75-77`) |
| `deflate` / `deflate64` / `z` | Case-insensitive (`StorageReaderUtil.java:220-224`) | `deflate` / `z` magic where supported by `CompressorStreamFactory.detect` (`FileHelper.java:121`) | Commons Compress (`deflate`, `deflate64`, `z`; `StorageReaderUtil.java:238-239`) | Only `deflate` (and legacy `pack200`) are in `getOutputStreamCompressorNames()`; `deflate64` and `z` are read-only (`StorageWriterUtil.java:187`) | `DEFLATE`/`DEFLATE64` → `.deflate`, `Z` → `.z`, `ZLIB` → `.zlib` (`FileHelper.java:71-72,82,84`) |
| `br` (Brotli) | Registered in `CompressorStreamFactory` (`"br"`), **but** `org.brotli:dec` is not declared in `lib/addax-storage/pom.xml:33-90` | Fails at stream creation without `org.brotli:dec` | Not usable in default distribution | Not in `getOutputStreamCompressorNames()` | `.br` via fallback (`FileHelper.java:142-143`) |

#### Custom Stream Wrappers (`core/compress`)
1. **`ZipCycleInputStream`** (`core/src/main/java/com/wgzhao/addax/core/compress/ZipCycleInputStream.java:25-74`):
   - Wraps `java.util.zip.ZipInputStream` (`ZipCycleInputStream.java:29-34`) and concatenates **all non-directory entries** sequentially into a single continuous byte stream (`ZipCycleInputStream.java:40-65`).
   - Directory entries (`currentZipEntry.isDirectory()`) are skipped (`ZipCycleInputStream.java:50-53`); nested ZIPs are not recursively unpacked (`ZipCycleInputStream.java:49`).
   - **Trap**: It does **not** insert a newline boundary between adjacent ZIP entries — if entry A lacks a trailing `\n`, its last line merges directly with entry B's first byte (`ZipCycleInputStream.java:56-64`).
2. **`ZipCycleOutputStream`** (`core/src/main/java/com/wgzhao/addax/core/compress/ZipCycleOutputStream.java:25-54`):
   - Wraps `java.util.zip.ZipOutputStream`, creates **one** `ZipEntry(fileName)` immediately in the constructor via `putNextEntry` (`ZipCycleOutputStream.java:31-37`), and closes the entry + stream in `close()` (`ZipCycleOutputStream.java:48-52`).
   - Note that `StorageWriterUtil.writeToStream` passes `this.fileName` (the uncompressed logical filename such as `test.txt` or `test_20261228_...txt`, **without** `.zip` and **without** parent directory path) as the internal `ZipEntry` name (`TxtFileWriter.java:275`, `StorageWriterUtil.java:407`).
3. **`ExpandLzopInputStream`** (`core/src/main/java/com/wgzhao/addax/core/compress/ExpandLzopInputStream.java:52-187`):
   - Subclasses `org.anarres.lzo.LzopInputStream` specifically to raise the accepted `lzoLibraryVersion` ceiling from `0x2050` to `0x2060` (`ExpandLzopInputStream.java:23-29,69,85-90`).
   - Verifies the 9-byte `lzop` magic `{-119 (0x89), 'L', 'Z', 'O', 0, '\r', '\n', 0x1a, '\n'}` (`ExpandLzopInputStream.java:71-76`).
   - Checks `lzopExtractVersion <= LzopConstants.LZOP_VERSION` (`ExpandLzopInputStream.java:91-98`), accepts compression methods `M_LZO1X_1`, `M_LZO1X_1_15`, and `M_LZO1X_999` (`ExpandLzopInputStream.java:99-103`), rejects `F_MULTIPART`, `F_H_FILTER`, and `F_RESERVED` flags (`ExpandLzopInputStream.java:109-117`), skips mode/mtime/gmtdiff/filename (`ExpandLzopInputStream.java:120-127`), and validates either CRC32 (`F_H_CRC32`) or Adler32 header checksum plus optional `F_H_EXTRA_FIELD` checksum (`ExpandLzopInputStream.java:107-108,128-147`).

#### Auto-Detection vs Explicit `compress` Precedence
- **`StorageReaderUtil.readFromStream`** (`lib/addax-storage/src/main/java/com/wgzhao/addax/storage/reader/StorageReaderUtil.java:112-160`):
  - Reads `compress` defaulting to `""` (`StorageReaderUtil.java:116`).
  - Only when `StringUtils.isBlank(compress)` does it wrap `inputStream` in `BufferedInputStream(inputStream, bufferSize)` and call `detectCompress(source, fileName)` (`StorageReaderUtil.java:134-137`).
  - An explicit `compress` (including `"none"`) bypasses magic detection completely (`StorageReaderUtil.java:134,214`).
  - When Commons Compress creates a `CompressorInputStream`, `decompressConcatenated` is set to `true` (`StorageReaderUtil.java:238-239`, `FileHelper.java:202-203`), so multi-member `.gz` / `.bz2` / `.xz` / `.zstd` streams are read to EOF rather than stopping after the first member.
- **`FileHelper.readCompressFile`** (`lib/addax-storage/src/main/java/com/wgzhao/addax/storage/util/FileHelper.java:157-221`):
  - Always auto-detects via `CompressorStreamFactory.detect` followed by `.zip` / `.lzo` / `.lzop` filename suffix fallback (`FileHelper.java:177-186`); never consults a `compress` config key (used by `TxtFileReader` header inspection at `TxtFileReader.java:188` and `JsonReader` when `compress` is blank at `JsonReader.java:547-549`).

---

### 1.2 File Globbing, Directory Walking & Task Splitting (`FileHelper`)

1. **`FileHelper.buildSourceTargets(List<String> directories)`** (`FileHelper.java:229-277`):
   - Returns empty `ArrayList` if `directories` is `null` or empty (`FileHelper.java:231-234`); skips blank path entries (`FileHelper.java:240-243`).
   - Deduplicates discovered files in an unordered `HashSet<String>` of absolute paths (`toAbsolutePath().toString()`), then converts to `ArrayList` (`FileHelper.java:237,264,274`). **Semantic note**: file iteration order is `HashSet` order, not sorted lexicographical order.
   - **Case A — Wildcard path (`eachPath.contains("*") || eachPath.contains("?")`)** (`FileHelper.java:246-251`):
     - Delegates to `listFilesWithWildcard(eachPath)` (`FileHelper.java:287-335`).
     - Splits `Paths.get(wildcardPath)` into `dir = path.toAbsolutePath().getParent()` and `globPattern = path.getFileName().toString()` (`FileHelper.java:297-308`), then runs `Files.newDirectoryStream(dir, globPattern)` (`FileHelper.java:321`) and keeps only `Files.isRegularFile(entry)` (follows symlinks by default in NIO, excludes subdirectories; `FileHelper.java:323-325`).
     - **Trap 1 (Wildcards in parent directory segments)**: Because `dir` is `path.toAbsolutePath().getParent()` checked with `Files.exists(dir)` (`FileHelper.java:301,310`), wildcards are **only** supported in the final filename segment (e.g., `/data/2026/*.csv` works; `/data/*/part.csv` fails `Files.exists(dir)` and returns 0 matches with a `WARN` log, never throwing!).
     - **Trap 2 (Java NIO glob syntax)**: `Files.newDirectoryStream(dir, globPattern)` uses Java NIO glob syntax (`*`, `?`, `[abc]`, `{a,b}`), **not** regex; however `buildSourceTargets` only enters `listFilesWithWildcard` if the path contains `*` or `?` (`FileHelper.java:246`).
   - **Case B — Plain directory (`Files.isDirectory(pathObj)`)** (`FileHelper.java:254-261`):
     - Rewrites directory `dir` to `pathObj.resolve("*.*").toString()` and calls `listFilesWithWildcard` (`FileHelper.java:257-258`).
     - **Trap 3 (`*.*` excludes dotless filenames & is non-recursive)**: Passing a directory path `/tmp/data` **only** matches regular files directly inside `/tmp/data` whose filename contains a literal `.` (`*.*`)! Extensionless files like `/tmp/data/part-00000` and subdirectories `/tmp/data/sub/a.csv` are silently ignored (`FileHelper.java:257,321-325`).
   - **Case C — Single existing file (`Files.exists(pathObj)`)** (`FileHelper.java:262-265`):
     - Adds `pathObj.toAbsolutePath().toString()` directly (even if the filename has no `.`).
   - **Case D — Missing path or exception** (`FileHelper.java:266-272`):
     - Logs `WARN` (`Path does not exist`) or `ERROR` and continues without throwing (`FileHelper.java:267,271`); callers (`TxtFileReader.Job.prepare` at `TxtFileReader.java:130-133`, `JsonReader.Job.split` at `JsonReader.java:260-264`) fail only if the resulting total `sourceFiles` list is empty.

2. **`FileHelper.splitSourceFiles(List<T> sourceList, int adviceNumber)`** (`FileHelper.java:345-376`):
   - Returns empty list if `sourceList` is `null` or empty (`FileHelper.java:349-352`); clamps `adviceNumber <= 0` to `1` (`FileHelper.java:354-357`).
   - Computes `actualSplits = Math.min(adviceNumber, sourceList.size())`, `averageLength = size / actualSplits`, `remainder = size % actualSplits` (`FileHelper.java:362-364`).
   - Contiguous balanced slicing: each of the first `remainder` slices receives `averageLength + 1` elements, and the remaining `actualSplits - remainder` slices receive `averageLength` elements (`FileHelper.java:366-371`).

3. **`FileHelper.generateFileMiddleName()`** (`FileHelper.java:385-394`):
   - Formats `Instant.now()` in `ZoneId.systemDefault()` as `yyyyMMdd_HHmmss_SSS`, appends `_`, and appends 8 random characters drawn uniformly from the 31-character alphabet `"0123456789abcdefghmnpqrstuvwxyz"` (note: lowercase hex+alpha **omitting** `i`, `j`, `k`, `l`, `o`; `FileHelper.java:385-393`).

---

### 1.3 `StorageReaderUtil`: CSV Parsing, Plain-Line Mode, `nullFormat`, `skipHeader`, Encoding & Dirty Records

#### Parameter Validation (`StorageReaderUtil.validateParameter`, `StorageReaderUtil.java:586-677`)
1. **`encoding`** (`StorageReaderUtil.java:599-616`):
   - Default `"UTF-8"` (`Constant.DEFAULT_ENCODING`, `Constant.java:29`); trimmed and written back to `Configuration` (`StorageReaderUtil.java:604-605`).
   - Validated via `Charsets.toCharset(encoding)`; throws `NOT_SUPPORT_TYPE` on `UnsupportedCharsetException` (`StorageReaderUtil.java:606-611`).
   - During `readFromStream`, blank encoding falls back to `"UTF-8"` with a warning (`StorageReaderUtil.java:117-122`), and `bufferSize` defaults to `8192` (`Constant.DEFAULT_BUFFER_SIZE`, `Constant.java:37`, `StorageReaderUtil.java:128`).
2. **`fieldDelimiter`** (`StorageReaderUtil.java:624-636`):
   - Default `","` (`Constant.DEFAULT_FIELD_DELIMITER = ','`, `Constant.java:32`); must be a single UTF-16 `char` (`delimiterInStr.length() == 1`), otherwise throws `ILLEGAL_VALUE` via `AddaxException.illegalConfigValue` (`StorageReaderUtil.java:632-635`).
3. **`column`** (`StorageReaderUtil.java:643-676`):
   - Required and non-empty (`REQUIRED_VALUE` / `missingConfig`, `StorageReaderUtil.java:647-649`).
   - **Wildcard normalization (`normalizeWildcardColumn`)** (`StorageReaderUtil.java:568-579,652-654`): if `columns.size() == 1` and `columns.get(0).toString()` equals `"\"*\""` (JSON) or `"'*'"` (YAML), `configuration.set("column", null)` clears the column config so every parsed field is emitted as an untyped `StringColumn`.
   - Otherwise, every column object must specify `type` (`REQUIRED_VALUE`), **exclusively one** of `index` (`>= 0`, else `ILLEGAL_VALUE`) or `value` (constant string; neither or both throws `CONFIG_ERROR`), and optional `format` for `DATE` (`StorageReaderUtil.java:656-675`).

#### Parsing Modes (`StorageReaderUtil.doReadFromStream`, `StorageReaderUtil.java:253-323`)
- **Mode 1 — Line-Break Delimiter Bypass (`fieldDelimiter == '\n' || fieldDelimiter == '\r'`)** (`StorageReaderUtil.java:274-285,331-348`):
  - Because `commons-csv` forbids `\n`/`\r` as a field delimiter, Addax switches to `readPlainLines`: reads via `BufferedReader.readLine()`, drops the very first line if `skipHeader` is `true` (even if that first line is empty! `StorageReaderUtil.java:337-340`), skips completely empty lines (`line.isEmpty()`, `StorageReaderUtil.java:342-344` — whitespace-only lines are **not** skipped), and emits each non-empty line as a 1-element `String[]{line}` without quote/escape processing (`StorageReaderUtil.java:345`).
- **Mode 2 — Apache Commons CSV (`CSVFormat.DEFAULT.builder()`)** (`StorageReaderUtil.java:288-305`):
  - Built from `CSVFormat.DEFAULT`:
    - `delimiter = fieldDelimiter` (`StorageReaderUtil.java:289`)
    - `quote = '"'` (RFC 4180 double quote; doubled `""` inside quoted fields unescapes to `"`; multi-line quoted fields are supported)
    - `escape = null` (backslash `\` is **not** an escape character; `Key.CSV_READER_CONFIG` exists in `Key.java:118` but is **never** read anywhere in `addax-storage` or `txtfilereader`)
    - `ignoreEmptyLines = true` (completely empty lines produce no record)
    - `ignoreSurroundingSpaces = false` (leading/trailing spaces outside quotes are preserved)
    - `nullString = nullFormat` (`StorageReaderUtil.java:290`): note `readerSliceConfig.getString(Key.NULL_FORMAT)` has **no default** (`null` when omitted, **not** `"\\N"`! `StorageReaderUtil.java:267`). When `nullFormat` is set (e.g., `"\\N"` or `""`), `commons-csv` converts matching fields (quoted or unquoted in `commons-csv` 1.14.1) to `null`.
  - **`skipHeader`** (`StorageReaderUtil.java:293-296`): defaults to `false` (`Constant.DEFAULT_SKIP_HEADER`, `Constant.java:31`). When `true`, calls `csvFormatBuilder.setHeader().setSkipHeaderRecord(true)`, consuming the first parsed CSV record as the header (`DuplicateHeaderMode.ALLOW_ALL` in `CSVFormat.DEFAULT` allows duplicate/empty header cells).
- **Auxiliary Line-Split Entrypoint (`transportOneRecord(..., String line, char fieldDelimiter, ...)`)** (`StorageReaderUtil.java:363-389`):
  - Not called by `TxtFileReader` (which uses `readFromStream`), but exposed publicly for other storage plugins: splits `line` on literal `fieldDelimiter` preserving all leading, interior, and trailing empty tokens without CSV quote handling (`splitPreservingEmptyFields`, `StorageReaderUtil.java:377-389`).

#### Type Conversion & Dirty-Record Semantics (`StorageReaderUtil.java:399-530`)
- **Wildcard / untyped mode (`columnConfigs == null || columnConfigs.isEmpty()`)** (`StorageReaderUtil.java:404-417`):
  - Emits one `StringColumn` per field in `sourceLine`; if `columnValue == null || columnValue.equals(nullFormat)` (exact case-sensitive match), emits `new StringColumn(null)` (`StorageReaderUtil.java:410-412`). Rows with varying field counts are passed straight through.
- **Typed projection mode** (`StorageReaderUtil.java:419-530`):
  - Resolves value from `sourceLine[columnIndex]` or constant `columnConst` (`StorageReaderUtil.java:454-476`). Note: constant `value` columns are **also** checked against `nullFormat` in `createTypedColumn` (`StorageReaderUtil.java:492-494`)!
  - If `columnValue == null || columnValue.equals(nullFormat)`, emits `new StringColumn()` (whose `rawData == null`, representing Addax NULL; `StorageReaderUtil.java:492-494`).
  - Supported `Type` values (`core/src/main/java/com/wgzhao/addax/core/constant/Type.java:24-26`, parsed via `Type.valueOf(columnType.toUpperCase())` at `StorageReaderUtil.java:496`):
    - `STRING` → `new StringColumn(columnValue)` (`StorageReaderUtil.java:500`)
    - `LONG` → `new LongColumn(columnValue)`: tries `Long.parseLong`, falling back to `NumberUtils.createBigDecimal(data).toBigInteger()` (accepts decimal strings like `"12.34"` truncated to `12`, scientific notation, hex `0x...`, and arbitrary-precision `BigInteger`; `LongColumn.java:50-80`)
    - `DOUBLE` → `new DoubleColumn(columnValue)`: **trap** — `DoubleColumn(String)` stores the raw string **lazily without validating** (`DoubleColumn.java:49-54`)! Invalid float text in a `double` column will NOT fail in `TxtFileReader` unless a downstream transformer or typed writer calls `asDouble()`/`asBigDecimal()`!
    - `BOOLEAN` → `new BoolColumn(columnValue)`: accepts `"true"` / `"false"` case-insensitively (`BoolColumn.java:44-55,140-152`), else throws `AddaxException(CONVERT_NOT_SUPPORT)`
    - `DATE` → `createDateColumn` (`StorageReaderUtil.java:504,521-529`): if `columnConfig.getFormat()` is non-blank, calls `ColumnCast.parseDateColumn(val, isoDateFormatter, dateFormat)` (`DateTimeFormatter.ofPattern(format)` on ISO proleptic calendar first, falling back to `SimpleDateFormat(format)`), else tries `common.column.datetimeFormat` (`"yyyy-MM-dd HH:mm:ss"`), `dateFormat` (`"yyyy-MM-dd"`), `timeFormat` (`"HH:mm:ss"`), and `extraFormats` in `common.column.timeZone` (`"GMT+8"` default) (`ColumnCast.java:108-170,213-225`).
  - **Error classification (`StorageReaderUtil.java:430-442`)**:
    - `IndexOutOfBoundsException` (when `columnIndex >= sourceLine.length`, `StorageReaderUtil.java:467-471`) or `IllegalArgumentException` (including **all** type cast failures inside `createTypedColumn` — even `AddaxException` thrown by `LongColumn`/`BoolColumn`/`ColumnCast` is caught by `catch (Exception e)` at `StorageReaderUtil.java:507` and rewrapped as `IllegalArgumentException`! — and unknown `Type.valueOf` names) is caught at `StorageReaderUtil.java:431-434`, logged via `LOG.error`, and recorded via `taskPluginCollector.collectDirtyRecord(record, iae.getMessage())` without aborting the task!
    - Only `AddaxException` thrown *outside* `createTypedColumn` (e.g., missing/conflicting `index` & `value` in `getColumnValue` at `StorageReaderUtil.java:456-464`, or fatal channel/exchanger exceptions from `recordSender.sendToWriter` at `StorageReaderUtil.java:429,436-438`) is rethrown to fail the task.
    - Malformed CSV framing errors thrown by `CSVParser` itself (`UncheckedIOException` / `IOException`) are caught at `StorageReaderUtil.java:315-322` and abort the task with `IO_ERROR` or `RUNTIME_ERROR`.

---

### 1.4 `StorageWriterUtil`: CSV & SQL Output, Formatting, Headers & Splitting

#### Validation (`StorageWriterUtil.java:110-246`)
- `validateParameter` checks:
  1. `writeMode` (` REQUIRED_VALUE`, trimmed, matched **case-insensitively** against `{"truncate", "append", "nonConflict", "overwrite"}` and **rewritten** in `Configuration` to canonical camelCase spelling `"nonConflict"` etc.; `StorageWriterUtil.java:88,124-137`).
  2. `encoding` (defaults to `"UTF-8"` if blank, else trimmed and checked with `Charsets.toCharset`, throwing `NOT_SUPPORT_TYPE` on failure; `StorageWriterUtil.java:144-164`).
  3. `fieldDelimiter` (defaults to `','` if `null`, else must have `length() == 1` or throws `ILLEGAL_VALUE`; `StorageWriterUtil.java:217-230`).
  4. `fileFormat` (defaults to `"text"` in validation, must be in `Constant.SUPPORTED_FILE_FORMAT = Set.of("csv", "text", "sql")` case-sensitively, else throws `ILLEGAL_VALUE`; `Constant.java:30,52`, `StorageWriterUtil.java:238-246`).
- `validateCompression` (`StorageWriterUtil.java:175-209`):
  - Blank `compress` sets `compress = null` (`StorageWriterUtil.java:178-182`).
  - Normalizes `Locale.ROOT` lowercase with `"gzip" -> "gz"` and `"bz2" -> "bzip2"` (`StorageWriterUtil.java:202-209`).
  - Accepts `"none"`, `"zip"`, and `CompressorStreamFactory.getOutputStreamCompressorNames()` (`gz`, `bzip2`, `xz`, `lzma`, `pack200`, `deflate`, `snappy-framed`, `lz4-block`, `lz4-framed`, `zstd`); rejects everything else (including `"lzo"`, `"lzop"`, `"snappy"`) with `NOT_SUPPORT_TYPE` (`StorageWriterUtil.java:186-194`).

#### Writer Task Splitting (`StorageWriterUtil.split`, `StorageWriterUtil.java:256-316`)
- **Crucial branch (`mandatoryNumber == 1`)** (`StorageWriterUtil.java:261-264`):
  - When `mandatoryNumber == 1`, `split` does **not** append any timestamp/random middle name! It returns `[writerSliceConfig]` with `fileName` untouched (e.g., `test` → `test.txt`).
- **Parallel branch (`mandatoryNumber > 1`)** (`StorageWriterUtil.java:266-283`):
  - Splits `fileName` at `lastIndexOf('.')` into `filePrefix` and `suffix` (including the dot, or `""` if no dot; `StorageWriterUtil.java:267-272,293-299`).
  - For each slice `0..mandatoryNumber`, generates `String.format("%s_%s%s", filePrefix, FileHelper.generateFileMiddleName(), suffix)` in a `do..while` loop avoiding collisions with `originAllFileExists` and sibling slices (`StorageWriterUtil.java:274-281,309-316`).

#### Output Formats (`doWriteToStream`, `StorageWriterUtil.java:425-736`)
1. **`csv` and `text` formats (`writeToCSV`)** (`StorageWriterUtil.java:430-523`):
   - **Important**: `"text"` and `"csv"` execute the **exact same** `writeToCSV` code path (`StorageWriterUtil.java:430-437`)! Both use `CSVPrinter` with `CSVFormat.DEFAULT` (RFC 4180 quoting with `"` whenever a field contains `fieldDelimiter`, `"`, `\r`, or `\n`) unless `fieldDelimiter` is `'\n'` or `'\r'`.
   - Record separator is hardcoded to Unix `"\n"` (`IOUtils.LINE_SEPARATOR_UNIX`, `StorageWriterUtil.java:482`) on all platforms.
   - `header` (`List<String>`): when non-null and non-empty, emitted as the first CSV record by `CSVPrinter` (`StorageWriterUtil.java:487-490`). **Trap**: when `fieldDelimiter` is `'\n'` or `'\r'`, `writePlainRecords` is called before `Key.HEADER` is read, so `header` is **ignored** in `\n`/`\r` delimiter mode (`StorageWriterUtil.java:476-479,509-523`).
   - Column serialization (`convertColumnToString`, `StorageWriterUtil.java:566-609`):
     - `column == null || column.getRawData() == null` → returns `nullFormat` (`null` if unconfigured, which `CSVPrinter` prints as empty unquoted field `""`, or the configured `nullFormat` string; in `writePlainRecords`, `String.join` writes literal `"null"` if `nullFormat == null`! `StorageWriterUtil.java:483,519,568-570`).
     - `Column.Type.BYTES` → standard Base64 (`Base64.getEncoder().encodeToString(column.asBytes())`, `StorageWriterUtil.java:576-578`).
     - `DateColumn` / `TimestampColumn`: if `dateFormat` is configured, formats `DateColumn.asLocalDateTime()` via `DateTimeFormatter.ofPattern(dateFormat)` (falling back to `ZoneId.systemDefault()` if the pattern requires a zone, or `SimpleDateFormat` for legacy patterns and `TimestampColumn`; `StorageWriterUtil.java:453-464,588-606`). If `dateFormat` is blank, delegates to `column.asString()` (`DateCast` using `common.column.*` formats in `GMT+8` default for `DateColumn`, or `java.sql.Timestamp.toString()` `yyyy-MM-dd HH:mm:ss.S...` in JVM local zone for `TimestampColumn`; `ColumnCast.java:365-451`, `TimestampColumn.java:96-103`).
     - All other columns → `column.asString()`.
     - Any exception during `recordToList` collects the row via `taskPluginCollector.collectDirtyRecord(record, e.getMessage())` and skips writing it (`StorageWriterUtil.java:549-554`).
2. **`sql` format (`writeToSql`)** (`StorageWriterUtil.java:620-735`):
   - Requires `table` (`REQUIRED_VALUE`), optional `column` (`List<String>` column names: if present, `INSERT INTO table(c1,c2) VALUES ...`, else `INSERT INTO table VALUES ...`, and validates `record.getColumnNumber() == columns.size()` throwing `CONFIG_ERROR` on mismatch; `StorageWriterUtil.java:623-624,677-702`).
   - `extendedInsert` defaults to `true`, `batchSize` defaults to `2048` (`Constant.DEFAULT_BATCH_SIZE`, `Constant.java:36`, `StorageWriterUtil.java:625-626`): groups up to `batchSize` rows per `INSERT ... VALUES (...), (...);\n`, or one `INSERT ... VALUES (...);\n` per row when `extendedInsert == false` (`StorageWriterUtil.java:636-667`).
   - SQL literal formatting (`appendRecordValues`, `StorageWriterUtil.java:709-735`): `null` → `NULL`; `LongColumn` / `BoolColumn` → unquoted `column.asString()` (**note**: `DoubleColumn` is **not** in this branch and is emitted single-quoted `'12.34'`! `StorageWriterUtil.java:719-729`); `BYTES` → `'base64...'`; everything else → single-quoted with `'` escaped as `''` (`replace("'", "''")`, no backslash escaping).

---

## 2. `streamreader` & `streamwriter`

### 2.1 `streamreader` (`com.wgzhao.addax.plugin.reader.streamreader`)

#### Config Schema (`StreamReader.java`, `ColumnSpec.java`, `StreamConstant.java`)
- Top-level `parameter`:
  - `sliceRecordCount` (`long`, **required**): records emitted **per task slice** (total job records = `sliceRecordCount * splitCount`). Missing → `REQUIRED_VALUE`; `< 1` → `ILLEGAL_VALUE` (`StreamReader.java:57-66`). *(Note: there is **no** `recordCount` key in `streamreader` source; only `sliceRecordCount` exists.)*
  - `column` (`List<Object>`, **required**, non-empty or `REQUIRED_VALUE`, `StreamReader.java:78-82`): each element accepts two forms (`ColumnSpec.java:177-180`):
    1. **Rule form (`rule` non-blank)** (`StreamReader.java:101-110`, `ColumnSpec.java:190-213`):
       - `rule`: case/underscore/dash-insensitive (`Generator.normalize` strips `_`, `-`, trims, and lowercases with `Locale.ROOT`; `Generator.java:165-168`).
       - Either one of the **16 built-in `Generator` rules** (+ 2 aliases `lat`, `lng`), where `value`, `random`, and `incr` are dropped with `LOG.warn` (`StreamReader.java:104-109`) and `type` is optional (if specified, must match the generator's fixed output type or throws `ILLEGAL_VALUE`, `ColumnSpec.java:223-232`);
       - Or one of the **3 function rules** `constant`, `random`, `incr` (`ColumnSpec.java:138-141`), where `random` and `incr` keys are dropped (`StreamReader.java:104-105`), `type` defaults to `STRING` (`ColumnSpec.java:359-362`), and `value` (**required**, `REQUIRED_VALUE`, `ColumnSpec.java:207`) carries the rule argument.
    2. **Legacy form (`rule` absent/blank)** (`StreamReader.java:113-118`, `ColumnSpec.java:241-258`):
       - `type`: optional, defaults to `"string"`, case-insensitive in `{STRING, LONG, BOOL, DOUBLE, DATE, BYTES, TIMESTAMP}` (note: `"bool"`, **not** `"boolean"`, else `NOT_SUPPORT_TYPE`! `ColumnSpec.java:73-76,359-370`).
       - `dateFormat`: optional for `DATE`, defaults to `"yyyy-MM-dd HH:mm:ss"` (`Constant.DEFAULT_DATE_FORMAT`, `ColumnSpec.java:266-269`).
       - Precedence during `Job.init` normalization (`StreamReader.java:113-118`, `ColumnSpec.java:241-258`):
         1. Non-blank `value` wins (`random` and `incr` are dropped with `LOG.warn`) → `ConstantValue`.
         2. Else non-blank `random` → `Random`.
         3. Else non-blank `incr` → `Increment` / `DateIncrement`.
         4. Else `column.getNecessaryValue("value", REQUIRED_VALUE)` (accepts empty string `""` if `"value": ""` is present, throws `REQUIRED_VALUE` if `value` is `null`/missing; `ColumnSpec.java:256-257`).

#### `ColumnSpec` Rules & Type Semantics (`ColumnSpec.java:89-495`)
- **`ConstantValue`** (`ColumnSpec.java:260-264,298-312`):
  - Exact case-sensitive literal `"null"` (`NULL_VALUE = "null"`, `ColumnSpec.java:135,300-302`) produces a null `StringColumn()` regardless of declared `type`!
  - Otherwise:
    - `STRING` → `StringColumn(value)`
    - `LONG` → `LongColumn(value)`
    - `DOUBLE` → `DoubleColumn(value)`
    - `BOOL` → `BoolColumn(Boolean.parseBoolean(value))` (**trap**: unlike `BoolColumn(String)`, `Boolean.parseBoolean` silently maps any non-`"true"` string like `"1"` or `"yes"` to `false` instead of throwing! `ColumnSpec.java:307`)
    - `DATE` → parsed at `ColumnSpec.parse` time into civil `LocalDateTime` via `DateTimeFormatter.ofPattern(dateFormat)` (defaulting missing time to `00:00:00`; explicitly rejects 12-hour `hh` without AM/PM marker with `ILLEGAL_VALUE`; `ColumnSpec.java:478-495`), emitted as `new DateColumn(LocalDateTime)` (`DateType.DATETIME`, `ColumnSpec.java:308`, `DateColumn.java:138-145`)
    - `BYTES` → `BytesColumn(value.getBytes(UTF_8))` (`ColumnSpec.java:309`)
    - `TIMESTAMP` → `TimestampColumn(value)` via `java.sql.Timestamp.valueOf(value)` (`yyyy-[m]m-[d]d hh:mm:ss[.f...]`, `ColumnSpec.java:310`, `TimestampColumn.java:53-55`).
- **`Random` (`"min, max[, scale]"`)** (`ColumnSpec.java:314-427`):
  - Comma-split into 2 or 3 parts (`ILLEGAL_VALUE` otherwise). `max == Long.MAX_VALUE` is rejected (`max + 1` exclusive bound overflow guard; `ColumnSpec.java:416-420`).
  - For non-`DATE` types, `min` and `max` must be integers `>= 0` (`ColumnSpec.java:386-393`); for `STRING`, `BYTES`, `BOOL`, ` TIMESTAMP`, `min` and `max` must also be `<= Integer.MAX_VALUE` (`ColumnSpec.java:422-426`); `min > max` is rejected for all types **except `BOOL`** (`ColumnSpec.java:395-399`).
  - Per-type generation (using per-task unseeded `SplittableRandom`, `StreamReader.java:180`):
    - `STRING`: `RandomStringUtils.insecure().nextAlphanumeric(len)` (`[A-Za-z0-9]`) with `len` uniform in `[min, max]` inclusive (`ColumnSpec.java:317,332-335`).
    - `BYTES`: UTF-8 bytes of `nextAlphanumeric(len)` with `len` in `[min, max]` (`ColumnSpec.java:318-319`).
    - `LONG`: uniform integer in `[min, max]` inclusive (`rng.nextLong(min, max + 1)`, `ColumnSpec.java:320`).
    - `DOUBLE`: uniform `double` in `[min, max + 1)` (`rng.nextDouble(min, max + 1)` — **note**: upper bound is `max + 1`, so `"0, 10"` produces values up to `10.999...`!), rounded to `scale` decimal places with `RoundingMode.HALF_UP` when `scale > 0` (`scale == 0` is **not** rounded! `ColumnSpec.java:337-344`).
    - `DATE`: `min` and `max` are parsed with `dateFormat` in `ZoneId.systemDefault()` to epoch millis, `rng.nextLong(min, max + 1)` is drawn, and converted back to civil `LocalDateTime` in `ZoneId.systemDefault()` (`ColumnSpec.java:322-325,382-385`).
    - `BOOL`: `min` and `max` act as the **false : true weight ratio** (`min == 0` → always `true`; `max == 0` → always `false`; else `rng.nextLong(0, min + max) >= min`, i.e., `P(true) = max / (min + max)`; `ColumnSpec.java:346-357`).
    - `TIMESTAMP`: ignores configured `min`/`max` at runtime (after still validating them!) and draws epoch millis uniformly in `[1_100_000_000_000L, 2_100_000_000_000L)` (`2004-11-09T11:33:20Z` .. `2036-07-18T13:20:00Z`, `ColumnSpec.java:145-146,328`).
- **`Increment` & `DateIncrement`** (`ColumnSpec.java:285-290,429-465`):
  - Only `LONG` and `DATE` support `incr`; any other type throws `NOT_SUPPORT_TYPE` (`ColumnSpec.java:453-454`).
  - `LONG`: `"start[, step]"` (default `step = 1`, negative steps allowed); value for global record ordinal `n` is `start + n * step` (`ColumnSpec.java:286,432-439`).
  - `DATE`: `"startDate[, step[, unit]]"` (default `step = 1`, default `unit = DAYS`; blank `step`/`unit` tokens use defaults). Accepted case-sensitive units: `d`/`day`, `M`/`month`, `y`/`year`, `w`/`week`, `h`/`hour`, `m`/`minute` (**note**: lowercase `m` = minutes, uppercase `M` = months!), `s`/`second` (`ColumnSpec.java:150-164,440-452`). Value is `base.plus(n * step, unit)` (`ColumnSpec.java:289`).

#### Built-in `Generator` & `util/` Types (`Generator.java:56-186`, `streamreader/util/*`)

| Rule Name (normalized) | Aliases | Fixed `ColumnSpec.Type` | Backing Utility & Exact Generation Rule |
| --- | --- | --- | --- |
| `address` | — | `STRING` | `AddressUtil.nextAddress`: `"{PROVINCE}{CITY}{市\|县}{DISTRICT}区{STREET}{街\|路}{1..299}号"` (`AddressUtil.java:98-108`) |
| `bank` | — | `STRING` | `BankUtil.nextBank`: uniform pick from 45 Chinese bank names (`BankUtil.java:37-42,75-78`) |
| `company` | — | `STRING` | `CompanyUtil.nextCompany`: `"{PREFIX}{TYPE}{SUFFIX}"` from Chinese company tables (`CompanyUtil.java:31-49`) |
| `creditcard` | `credit_card`, `creditCard` | `STRING` | `BankUtil.nextCreditCard`: 6-digit BIN prefix + 10 random digits = 16 digits (no Luhn check; `BankUtil.java:57-73,90-96`) |
| `debitcard` | `debit_card`, `debitCard` | `STRING` | `BankUtil.nextDebitCard`: 6-digit BIN prefix + 13 random digits = 19 digits (no Luhn check; `BankUtil.java:44-56,81-87`) |
| `email` | — | `STRING` | `EmailUtil.nextEmail`: 3..9 (`nextInt(3, 10)`) alphanumeric chars + `"@"` + one of 11 domains (`EmailUtil.java:31-45`) |
| `idcard` | `id_card`, `idCard` | `STRING` | `IdCardUtil.nextIdCard`: 6-digit GB/T 2260 area code + `yyyyMMdd` birth date (`LocalDate.now() - [18..98] years - [0..364] days`) + 3-digit sequence + ISO 7064 Mod 11-2 checksum (`0-9`/`X`) = 18 chars (`IdCardUtil.java:329-380`) |
| `job` | — | `STRING` | `JobUtil.nextJob`: uniform pick from Chinese occupation list (`JobUtil.java:31-139`) |
| `latitude` | `lat` | `DOUBLE` | `GeoUtil.latitude`: `coordinate(rng).divide(2, CEILING)` → `[-90, 90)` with 7 decimal places (`Generator.java:74,154`, `GeoUtil.java:1000-1011`) |
| `longitude` | `lng` | `DOUBLE` | `GeoUtil.longitude`: `((nextDouble(0, 360_000_000) - 180_000_000) / 1_000_000.0)` rounded `HALF_UP` to scale 7 → `[-180, 180]` (`Generator.java:76,155`, `GeoUtil.java:1000-1017`) |
| `name` | — | `STRING` | `PersonUtil.nextName`: Chinese surname + given name (40% female list, 60% male list; `PersonUtil.java:64-78`) |
| `phone` | — | `STRING` | `PhoneUtil.nextPhoneNumber`: 3-digit Chinese carrier prefix (33 prefixes) + 8 random digits = 11 digits (`PhoneUtil.java:40-48`) |
| `stockaccount` | `stock_account`, `stockAccount` | `STRING` | `StockUtil.nextStockAccount`: 10 random ASCII digits `0-9` (`StockUtil.java:48-51`, `CommonUtil.java:47-63`) |
| `stockcode` | `stock_code`, `stockCode` | `STRING` | `StockUtil.nextStockCode`: 2-digit prefix (44 prefixes) + 4 random digits = 6 digits (`StockUtil.java:35-45`) |
| `uuid` | — | `STRING` | `UUID.randomUUID().toString()` (lowercase hyphenated v4 UUID; `Generator.java:86`) |
| `zipcode` | `zip_code`, `zipCode` | `LONG` | `LongColumn(rng.nextLong(100000, 699000))` (6-digit integer in `[100000, 699000)`; `Generator.java:88,95-96`) |

#### `StreamReader.Job.split` & `Task.startRead` Interleaving (`StreamReader.java:138-213`)
- `Job.init()` normalizes each column, validates via `ColumnSpec.parse`, and serializes normalized columns as JSON strings back into `originalConfig` (`StreamReader.java:84-90`).
- `Job.split(int adviceNumber)` produces `adviceNumber` cloned configs, injecting `sliceIndex = i` (`0..adviceNumber-1`) and `sliceCount = adviceNumber` (`StreamReader.java:138-153`).
- In `Task.startRead`:
  - **Fast-path (`fixedValue`)**: if every column has a `ConstantValue` rule, one `Record` is constructed at ordinal `0` and sent `sliceRecordCount` times (`StreamReader.java:193,199-205`).
  - **General path**: starts at `ordinal = sliceIndex` and increments `ordinal += sliceCount` for `sliceRecordCount` iterations (`StreamReader.java:207-211`). Across all `adviceNumber` tasks combined, `incr` columns emit a disjoint permutation of global ordinals `0, 1, ..., adviceNumber * sliceRecordCount - 1`.

---

### 2.2 `streamwriter` (`com.wgzhao.addax.plugin.writer.streamwriter`)

#### Config Schema (`StreamKey.java:25-39`, `StreamWriter.java:74-166`)
- `print` (`bool`, default `true`): write formatted records to `System.out` when file mode is not active (`StreamWriter.java:152,174-176`).
- `path` (`String`, default `null`) + `fileName` (`String`, default `null`):
  - **File mode activates if and only if BOTH `path` and `fileName` are non-blank** (`StringUtils.isNoneBlank(path, fileName)`, `StreamWriter.java:80,171`). If only one is set, it is silently ignored and `streamwriter` falls back to `print` console mode!
  - In `Job.init()`, when both are non-blank: rejects regular-file `path` (`ILLEGAL_VALUE`), creates `path` directories (`Files.createDirectories`), and deletes any existing target file `path/fileName` (`Files.deleteIfExists`, `StreamWriter.java:86-99`).
  - **Note on `encoding`**: `plugin_job_template.json` includes `"encoding": "utf-8"` (`plugin/writer/streamwriter/src/main/resources/plugin_job_template.json:3`), **but `StreamWriter.java` never reads `Key.ENCODING`** — file output is hardcoded to `StandardCharsets.UTF_8` (`StreamWriter.java:201`) and console output uses `System.out.print` (`StreamWriter.java:185`).
- `fieldDelimiter` (`String`, default `"\t"` — **tab**, multi-character strings ARE allowed unlike `addax-storage`!; `StreamWriter.java:151,230-235`).
- `nullFormat` (`String`, default `"NULL"` via `StreamKey.NULL_FLAG`; `StreamKey.java:37`, `StreamWriter.java:158`).
- `recordNumBeforeSleep` (`long`, default `0`; `< 0` throws `ILLEGAL_VALUE`) & `sleepTime` (`long`, seconds, default `0`; `< 0` throws `ILLEGAL_VALUE`) (`StreamWriter.java:156-165`):
  - **Trap**: Sleep throttling (`TimeUnit.SECONDS.sleep(sleepTime)` every `recordNumBeforeSleep` records when both `> 0`) is **only implemented in `writeToFile`**, NOT in `writeToConsole` (`StreamWriter.java:179-214`)! *(Note: there is **no** `recordCount` key in `streamwriter` source.)*

#### `split` & Multi-Task Race Trap (`StreamWriter.java:110-117`)
- `Job.split(int mandatoryNumber)` returns `mandatoryNumber` references to the **exact same `originalConfig` with the same `fileName`** (`StreamWriter.java:110-116`). When `channel > 1` in file mode, multiple tasks open `Files.newBufferedWriter(Path.of(fileFullPath), UTF_8)` (default `CREATE`, `TRUNCATE_EXISTING`, `WRITE`) concurrently on the same file, truncating/clobbering each other.

#### Exact Cell & Row Formatting (`StreamWriter.java:131-133,221-265`)
- **Row termination**: `System.lineSeparator()` (`\n` on Unix/macOS, `\r\n` on Windows; `StreamWriter.java:131,225,236`). Empty `0`-column records emit just `NEWLINE_FLAG` (`StreamWriter.java:224-226`). No CSV quoting or escaping is performed (`StreamWriter.java:228-236`).
- **Null cell**: `column == null || column.getRawData() == null` → `nullFormat` (default `"NULL"`, `StreamWriter.java:242-244`).
- **`byte[]` (`BytesColumn`) hex preview** (`StreamWriter.java:133,247-262`):
  - Empty `byte[0]` → `"0x"` (`StreamWriter.java:249-251`).
  - `1 <= len <= 64` (`MAX_BINARY_PREVIEW = 64`): `"0x"` followed by uppercase 2-digit hex per byte (`%02X`), e.g., `"0x61206C6F6E672074657874"` (`StreamWriter.java:252-257`).
  - `len > 64`: `"0x"` + first 64 bytes in uppercase hex + `"...(" + len + " bytes)"` (e.g., `"0x4142...(...(100 bytes)"`, `StreamWriter.java:258-261`).
- **Dates & all other types** (`StreamWriter.java:263`): calls `column.asString()`:
  - `DateColumn` formats via `ColumnCast.date2String` using `common.column.datetimeFormat` (`"yyyy-MM-dd HH:mm:ss"`), `dateFormat` (`"yyyy-MM-dd"`), or `timeFormat` (`"HH:mm:ss"`) in `common.column.timeZone` (default `"GMT+8"`; civil `LocalDate`/`LocalTime`/`LocalDateTime` format without timezone shift; `ColumnCast.java:377-451`). `streamwriter` has **no** plugin-level `dateFormat` config key.
  - `TimestampColumn` calls `java.sql.Timestamp.toString()` (`yyyy-MM-dd HH:mm:ss.S...`, `TimestampColumn.java:96-103`).
  - `DoubleColumn` preserves its exact plain decimal string representation (`DoubleColumn.java:83-85,204-210`).
  - `BoolColumn` emits `"true"` or `"false"` (`BoolColumn.java:96-103`).

---

## 3. `txtfilereader` & `txtfilewriter`

### 3.1 `txtfilereader` (`com.wgzhao.addax.plugin.reader.txtfilereader.TxtFileReader`)

#### Config Schema & Lifecycle (`TxtFileReader.java:57-272`)
| Key | Type | Required | Default | Behavior & Citation |
| --- | --- | --- | --- | --- |
| `path` | `String` or `List<String>` | Yes | — | Missing, blank string, or empty list throws `REQUIRED_VALUE` (`TxtFileReader.java:80-98`). Wildcards and directories resolved in `Job.prepare()` via `FileHelper.buildSourceTargets`; 0 matched files throws `CONFIG_ERROR` (`TxtFileReader.java:129-133`). |
| `column` | `List<Object>` or `["*"]` | Yes | — | Either `["*"]` (all fields as `StringColumn`), or objects with `type` (`string`/`long`/`double`/`boolean`/`date`, case-insensitive) plus **exactly one** of `index` (0-based int), `name` (header column name), or `value` (constant string), and optional `format` (date pattern) (`TxtFileReader.java:100-123`, `StorageReaderUtil.java:496,643-676`). |
| `fieldDelimiter` | `String` (`len == 1`) | No | `","` | Validated in `StorageReaderUtil.validateFieldDelimiter`; `"\n"` or `"\r"` activates plain-line single-field mode (`StorageReaderUtil.java:274-276,624-636`). |
| `skipHeader` | `bool` | No | `false` | Skips first record of **every** source file (`StorageReaderUtil.java:276,293-296`). |
| `encoding` | `String` | No | `"UTF-8"` | Trimmed and validated via `Charsets.toCharset` (`StorageReaderUtil.java:599-616`). |
| `compress` | `String` | No | `""` (auto-detect) | Blank triggers per-file magic + `.zip`/`.lzo`/`.lzop` suffix auto-detection; explicit codec overrides auto-detect (`StorageReaderUtil.java:116,134-137,210-241`). |
| `nullFormat` | `String` | No | `null` | Exact string converted to null column; **note** default is `null` (disabled), **not** `"\\N"`, even though `Constant.DEFAULT_NULL_FORMAT = "\\N"` exists (`StorageReaderUtil.java:267,410,492`). |
| `bufferSize` | `int` | No | `8192` | Reader buffer size (`StorageReaderUtil.java:128`). |

#### Named-Column (`column[*].name`) Resolution (`TxtFileReader.java:71-78,100-138,165-230`)
- If any column object defines `name` (combining `name` with `index` or `value` throws `CONFIG_ERROR` in `Job.init()`, `TxtFileReader.java:114-119`), `StorageReaderUtil.validateParameter` is **deferred** from `Job.init()` to `Job.prepare()` (`TxtFileReader.java:75-77,134-137`).
- In `Job.prepare()`, `convertColumnNameToIndex(this.sourceFiles.get(0))` opens the **first** resolved source file via `FileHelper.readCompressFile` (auto-detected compression!), reads the first physical line via `reader.readLine()` (empty file throws `CONFIG_ERROR`! **Trap**: multi-line quoted CSV headers break because `readLine()` grabs only one physical line before calling `CSVParser.parse(headerLine)`), and matches each `name` **case-insensitively** (`equalsIgnoreCase`, first match wins; missing name throws `ILLEGAL_VALUE`) to populate `column[*].index` (`TxtFileReader.java:165-229`).
- **Trap (`name` does NOT auto-enable `skipHeader`)**: Resolving `column[*].name` inspects line 1 during `Job.prepare()`, **not** during `Task.startRead()`. Unless the user *also* configures `"skipHeader": true`, `Task.startRead()` will re-read line 1 as a data row (likely recording a dirty record on non-string columns or emitting the header as data on string columns)!

#### Splitting & Error Handling (`TxtFileReader.java:148-163,255-271`)
- `Job.split(adviceNumber)` splits `sourceFiles` into `Math.min(sourceFiles.size(), Math.max(adviceNumber, 1))` file lists under internal key `sourceFiles` (`TxtFileReader.java:148-162`). Files are never split mid-file.
- In `Task.startRead`, `FileNotFoundException` throws `CONFIG_ERROR`, `IOException` throws `IO_ERROR` (`TxtFileReader.java:260-269`), and row-level column count shortages (`index >= fields.length`) or type parse failures are collected as dirty records via `TaskPluginCollector` (`StorageReaderUtil.java:431-441`).

---

### 3.2 `txtfilewriter` (`com.wgzhao.addax.plugin.writer.txtfilewriter.TxtFileWriter`)

#### Config Schema (`TxtFileWriter.java:78-120,222-240`, `StorageWriterUtil.java:110-246`)
| Key | Type | Required | Default | Behavior & Citation |
| --- | --- | --- | --- | --- |
| `path` | `String` | Yes | — | Target directory (`REQUIRED_VALUE`). If existing regular file → `CONFIG_ERROR`; auto-created via `mkdirs()` (`EXECUTE_FAIL` on failure); non-writable → `PERMISSION_ERROR` (`TxtFileWriter.java:99-119`). |
| `fileName` | `String` | Yes | — | Base filename / prefix (`REQUIRED_VALUE`, `TxtFileWriter.java:97`). |
| `writeMode` | `String` | Yes | — | Case-insensitively validated and canonicalized to `"truncate"`, `"overwrite"`, `"append"`, or `"nonConflict"` (`REQUIRED_VALUE` if missing, `ILLEGAL_VALUE` if unknown; `StorageWriterUtil.java:88,124-137`). |
| `fileFormat` | `String` | No | `"text"` (validate/write) vs `"txt"` (extension!) | **Trap**: `StorageWriterUtil.validateFileFormat` and `doWriteToStream` default `fileFormat` to `"text"` and only allow `{"csv", "text", "sql"}` (`StorageWriterUtil.java:240-244,430`), whereas `TxtFileWriter.Task.init` reads `getString(FILE_FORMAT, "txt")` (`TxtFileWriter.java:227`)! Result: omitting `fileFormat` writes CSV-formatted text to `<fileName>.txt`, while explicitly setting `"fileFormat": "text"` writes to `<fileName>.text` (and setting `"fileFormat": "txt"` fails `validateFileFormat` with `ILLEGAL_VALUE`!). |
| `dateFormat` / `format` | `String` | No | `null` | Legacy `format` is copied into `dateFormat` when `dateFormat == null` with a deprecation warning (`TxtFileWriter.java:82-89`). |
| `compress` | `String` | No | `null` | Validated by `StorageWriterUtil.validateCompression`: `none`, `zip`, `gz`/`gzip`, `bzip2`/`bz2`, `xz`, `lzma`, `deflate`, `pack200`, `snappy-framed`, `lz4-block`, `lz4-framed`, `zstd` (`TxtFileWriter.java:92`, `StorageWriterUtil.java:175-209`). |
| `encoding` | `String` | No | `"UTF-8"` | Validated via `Charsets.toCharset` (`StorageWriterUtil.java:144-164`). |
| `fieldDelimiter` | `String` (`len == 1`) | No | `","` | Single char; `"\n"` / `"\r"` switches to unquoted line-separated fields (`StorageWriterUtil.java:217-230,476-479`). |
| `nullFormat` | `String` | No | `null` | Null column representation (`StorageWriterUtil.java:452,568-570`). |
| `header` | `List<String>` | No | `null` | Header row written at start of each task's output file in `csv`/`text` mode (ignored in `sql` mode and `\n`/`\r` delimiter mode; `StorageWriterUtil.java:432,476,487-490`). **Trap**: in `append` mode on an existing file, `CSVPrinter` still writes `header` again at the appended offset! |
| `table`, `column`, `extendedInsert`, `batchSize` | `String`, `List<String>`, `bool`, `int` | `table` required iff `fileFormat == "sql"` | `extendedInsert=true`, `batchSize=2048` | Used only when `fileFormat == "sql"` (`StorageWriterUtil.java:620-630`). |

#### `writeMode` Semantics (`TxtFileWriter.java:122-181,242-289`)
1. **`truncate` and `overwrite`** (`TxtFileWriter.java:129-149`):
   - Handled identically in `Job.prepare()`: deletes **every** entry in `path` whose filename starts with `fileName` (`new PrefixFileFilter(fileName)`, case-sensitive!) via `FileUtils.forceDelete` (which deletes matching subdirectories too!).
   - **Trap**: Prefix matching means `fileName: "test"` also deletes `"test_backup.csv"` and `"testing.txt"`, not just `"test.txt"`!
2. **`nonConflict`** (`TxtFileWriter.java:154-176`):
   - Checks `PrefixFileFilter(fileName)` in `path`; if **any** entry starts with `fileName`, aborts in `Job.prepare()` with `ILLEGAL_VALUE` (`TxtFileWriter.java:163-175`).
3. **`append`** (`TxtFileWriter.java:150-152,249-269`):
   - `Job.prepare()` leaves existing files untouched.
   - When `mandatoryNumber == 1`, `Task` resolves `path/<fileName>[.<ext>][.<compressSuffix>]`. If that exact file already exists **and** compression suffix is non-empty (`!this.suffix.isEmpty()`), throws `CONFIG_ERROR` (`"Cannot append to the existing compressed file..."`, `TxtFileWriter.java:249-258`). Otherwise opens with `StandardOpenOption.CREATE, StandardOpenOption.APPEND` (`TxtFileWriter.java:263-268`).
   - When `mandatoryNumber > 1`, `StorageWriterUtil.split` generates fresh unique `<prefix>_<yyyyMMdd_HHmmss_SSS_rand8><ext>` names that do not collide with `dir.list()` (`TxtFileWriter.java:190-204`, `StorageWriterUtil.java:266-281`), so `append` creates new timestamped files alongside existing ones rather than appending into old files.
   - For non-`append` modes, `Task.startWrite` requires `newFile.createNewFile() == true` (throwing `IO_ERROR` if a file appeared after `prepare()`, `TxtFileWriter.java:270-274`).

#### Filename Construction Pipeline (`StorageWriterUtil.java:256-283`, `TxtFileWriter.java:225-247`)
1. **Job `split(mandatoryNumber)`**:
   - If `mandatoryNumber == 1`: `fileName` stays as configured (e.g. `"report"` or `"report.csv"`).
   - If `mandatoryNumber > 1`: if `fileName` has `.`, splits at **last** `.` (`"a.b.csv"` → prefix `"a.b"`, suffix `".csv"`), inserting `_<yyyyMMdd_HHmmss_SSS>_<8chars>` before suffix (`"a.b_20261228_210849_123_4f8a9c1b.csv"`); if no `.`, appends `""` suffix (`"report_20261228_210849_123_4f8a9c1b"`) (`StorageWriterUtil.java:267-278,293-315`).
2. **Task `prepare()`** (`TxtFileWriter.java:233-239`):
   - If `!fileName.contains(".")`, appends `"." + fileFormat` (where `fileFormat` defaults to `"txt"` in `Task.init()` if omitted, or `"text"`/`"csv"`/`"sql"` if explicitly configured; `TxtFileWriter.java:227,235-237`).
   - Computes `suffix = FileHelper.getCompressFileSuffix(compress)` (e.g., `".gz"`, `".bz2"`, `".zip"`, `".zstd"`, or `""`; `TxtFileWriter.java:238`).
3. **Task `startWrite()`** (`TxtFileWriter.java:245`, `StorageWriterUtil.java:326-344,407`):
   - Disk path = `<path>/<fileName><suffix>` (e.g., `/tmp/result/test.txt.gz` or `/tmp/result/test.txt.zip`). Inside `.zip`, the `ZipEntry` name is `<fileName>` (e.g., `test.txt`).

---

## 4. `jsonfilereader` (`com.wgzhao.addax.plugin.reader.jsonfilereader`)

### 4.1 Config Schema (`JsonKey.java:25-39`, `JsonReader.java:83-275,305-338`)

| Key | Type | Required | Default | Behavior & Citation |
| --- | --- | --- | --- | --- |
| `path` | `String` or `List<String>` | Yes | — | `REQUIRED_VALUE` if missing or empty list (`JsonReader.java:152-162`). Resolved via `FileHelper.buildSourceTargets` in `Job.prepare()`; **note** empty match check happens in `Job.split()` (`0 == splitNumber` → `CONFIG_ERROR`), not `prepare()` (`JsonReader.java:242-265`). |
| `singleLine` | `bool` | No | `true` | `true` = JSON Lines (one JSON value per non-blank physical line); `false` = single multi-line JSON document where every non-constant `index` must evaluate to a JSON array (`JsonKey.java:37`, `JsonReader.java:311,583-586`). |
| `column` | `List<Object>` | Yes | — | Non-empty list (`REQUIRED_VALUE`); **does NOT support `["*"]` wildcard**! Each item requires `type` (`string`, `long`, `double`, `boolean`, `date`, case-insensitive; else `NOT_SUPPORT_TYPE`) and **exclusively one** of `index` (non-blank Jayway JSONPath expression compiled in `Job.init`, invalid syntax → `CONFIG_ERROR`) or `value` (constant string), plus optional `format` (validated via `new SimpleDateFormat(format)` for `date`, invalid → `CONFIG_ERROR`) (`JsonReader.java:83-98,186-237`). |
| `encoding` | `String` | No | `"UTF-8"` | Trimmed and validated via `Charsets.toCharset` (`NOT_SUPPORT_TYPE` on `UnsupportedCharsetException`, `ENCODING_ERROR` on other exceptions; `JsonReader.java:164-184`). |
| `compress` | `String` | No | `null` (auto-detect) | Blank uses `FileHelper.readCompressFile` (auto-detects magic + `.zip`/`.lzo`/`.lzop`); explicit value uses `StorageReaderUtil.createBufferedReader` (`NOT_SUPPORT_TYPE` on unknown codec; `JsonReader.java:310,545-565`). |

### 4.2 Jayway JSONPath Configuration & Evaluation (`JsonReader.java:312-317,388-531`)

`jsonfilereader` uses **`com.jayway.jsonpath:json-path:3.0.0`** with `net.minidev:json-smart:2.6.1` (`./pom.xml:299-303`, `plugin/reader/jsonfilereader/pom.xml:47-63`), configured with:
```java
Configuration.defaultConfiguration()
    .addOptions(Option.DEFAULT_PATH_LEAF_TO_NULL, Option.SUPPRESS_EXCEPTIONS)
```
(`JsonReader.java:313-317`).

1. **`singleLine = true` (JSON Lines Mode, `parseJsonLines`)** (`JsonReader.java:388-429`):
   - Reads line-by-line with `BufferedReader.readLine()`. Blank/whitespace-only lines (`jsonLine.isBlank()`) are silently skipped (`JsonReader.java:395-399`).
   - Parses each line via `parse.parse(jsonLine)`.
   - With `DEFAULT_PATH_LEAF_TO_NULL` + `SUPPRESS_EXCEPTIONS`:
     - Definite path missing leaf or missing intermediate object (e.g., `$.a.b` on `{}`) returns `null` (logs a one-time `LOG.warn` per column per file, `JsonReader.java:410-414`) and produces a typed null `Column` (`rawData == null`).
     - Indefinite path (`$..x`, `$.arr[*]`, filter `[?(@.k > 1)]`) always returns a `List` in Jayway: an empty match returns `[]` (`List`), which `toColumn` serializes to the JSON string `"[]"` instead of `null` (`JsonReader.java:358-361`)!
   - Any malformed JSON line or column type conversion failure throws inside the `try` block, is caught by `catch (Exception e)`, and is sent to `getTaskPluginCollector().collectDirtyRecord(record, e)` without aborting the task (`JsonReader.java:418-421`). `recordSender.sendToWriter(record)` is intentionally outside the `try` so `OVER_LIMIT_ERROR` / `SHUT_DOWN_TASK` aborts cleanly (`JsonReader.java:426`).

2. **`singleLine = false` (Whole-Document Array Mode, `parseJsonDocument`)** (`JsonReader.java:441-531`):
   - Slurps the entire file into memory (`StringBuilder`); if `content.isBlank()`, returns `0` records (`JsonReader.java:444-453`).
   - Note: if `parse.parse(content)` fails on invalid top-level JSON, it is **not** inside a dirty-record `try/catch` and aborts the task!
   - Evaluates every non-constant column's `JsonPath` against the root document (`JsonReader.java:458-503`):
     - At least one column must be non-constant (not `value`), else throws `CONFIG_ERROR` (`"No column reads a json array..."`, `JsonReader.java:495-499`).
     - Every non-constant column's path **must** return a `java.util.List` (in Jayway, this requires an indefinite path such as `$.data[*].id`, `$[*].id`, or `$..id`; a definite path to a scalar throws `CONFIG_ERROR`, while a definite path to an array value like `$.ids` on `{"ids":[1,2]}` returns a `JSONArray` which implements `List` and works!; `JsonReader.java:467-471`).
     - Empty array `values.isEmpty()`: logs `WARN` and fills `null` for that column across all records (`JsonReader.java:472-477`) — **subtle consequence**: an empty array does **not** set `recordNum`, so if column A matches 3 items and column B matches 0 items, 3 records are emitted with column B = `null`; if *all* array columns match 0 items, `0` records are emitted (`JsonReader.java:481-493,500-503`).
     - Non-empty array length mismatch: all non-empty column lists must have the **exact same `.size()`**, or `CONFIG_ERROR` is thrown (`JsonReader.java:486-491`).
     - **Positional alignment trap (`DEFAULT_PATH_LEAF_TO_NULL`)** (`JsonKey.java:32-36`): with `DEFAULT_PATH_LEAF_TO_NULL`, `$.data[*].a` pads `null` when `.a` is missing on an element of `$.data`, **but** a deeper path `$.data[*].a.v` drops elements where `.a` itself is absent/non-object, shrinking that column's `List` and either triggering the length-mismatch `CONFIG_ERROR` or shifting values across rows if another column happened to shrink equally!
   - Emits `recordNum` rows; per-row `toColumn` conversion errors are collected via `collectDirtyRecord(record, e)` (`JsonReader.java:505-529`).

### 4.3 Constant Columns & Type Conversion (`JsonReader.java:108-126,332-335,353-377`)
- **Constant `value` columns**: parsed **once** during `Task.init()` via `type.parse(value, isoDateFormatter, dateFormat)` (`JsonReader.java:333-334`) — an invalid constant (e.g., `{"type": "long", "value": "abc"}`) fails fast in `Task.init()` with `CONVERT_NOT_SUPPORT`! Note: `jsonfilereader` has **no** `nullFormat` parameter; `"value": "null"` on a `string` column produces the 4-char string `"null"`.
- **Extracted JSON values (`toColumn`)** (`JsonReader.java:353-377`):
  - `value == null` → null column of the declared type (`StringColumn(null)`, `LongColumn((String) null)`, `DoubleColumn((String) null)`, `BoolColumn((String) null)`, `DateColumn()`).
  - `value instanceof Map || value instanceof List` → serialized back to compact JSON text via `jsonProvider.toJson(value)` (`json-smart`) and passed to `type.parse(...)` (succeeds for `STRING`, fails with `CONVERT_NOT_SUPPORT` → dirty record for `LONG`/`BOOLEAN`/`DATE`, and **trap**: stored lazily without failing in `DoubleColumn(String)`!).
  - Scalar fast-paths:
    - `LONG`: `Byte`/`Short`/`Integer`/`Long` → `new LongColumn(longValue)` (`JsonReader.java:365-367`); `BigInteger` → `new LongColumn(bi)` (`JsonReader.java:368-370`); floats/strings → `new LongColumn(String.valueOf(value))` (truncates fractional floats via `BigDecimal.toBigInteger()`, `LongColumn.java:65`).
    - `BOOLEAN`: `Boolean` → `new BoolColumn(b)`; other primitives/strings → `new BoolColumn(String.valueOf(value))` (only `"true"`/`"false"` case-insensitive accepted; `0`/`1` throws `CONVERT_NOT_SUPPORT` → dirty record! `JsonReader.java:373-375`, `BoolColumn.java:140-152`).
    - `DOUBLE`: `new DoubleColumn(String.valueOf(value))` (**lazy validation trap** as in `StorageReaderUtil`).
    - `DATE`: `ColumnCast.parseDateColumn(String.valueOf(value), isoDateFormatter, dateFormat)` (uses column `format` if set, else `common.column.*` formats; numeric epoch timestamps in JSON like `1700000000000` are converted to `"1700000000000"` and **fail** unless `format` or `common.column.extraFormats` matches; `JsonReader.java:116-119`).

---

## 5. `httpreader` (`com.wgzhao.addax.plugin.reader.httpreader`)

### 5.1 Config Schema & Lifecycle (`HttpKey.java:25-92`, `HttpReader.java:128-514`)

- **Important architecture note**: `HttpReader.Job.init()` does **zero validation** and `HttpReader.Job.split(adviceNumber)` **always ignores `adviceNumber` and returns a 1-element list** (`HttpReader.java:134-152`). All config validation and HTTP execution happen in the single `HttpReader.Task` (`HttpReader.java:198-237`).
- **Output column type**: `HttpReader` **always emits `StringColumn`** for every column (`new StringColumn(value == null ? null : value.toString())`, `HttpReader.java:716-718`). There is no `type`, `dateFormat`, `nullFormat`, or `collectDirtyRecord` in `HttpReader`.

| Key | Type | Required | Default | Validation & Semantics (`HttpReader.java`) |
| --- | --- | --- | --- | --- |
| `connection.url` | `String` | Yes | — | `REQUIRED_VALUE`; parsed as `java.net.URI`, must have non-null `host` and `http` or `https` scheme (case-insensitive), else `ILLEGAL_VALUE` (`HttpReader.java:216,274-290`). |
| `connection.proxy.host` | `String` | Only if `connection.proxy` is set | `null` | Rejects `socks*` prefix with `ILLEGAL_VALUE` (`HttpReader.java:381-385`). Prepends `"http://"` if `"://"` is absent; **must include explicit port** (`uri.getPort() >= 0`) and `http`/`https` scheme (`HttpReader.java:386-392`). |
| `connection.proxy.auth` | `String` | No | `null` | Must match `username:password` with non-empty `username` (`split(":", 2)` — password may be empty or contain `:`), else `ILLEGAL_VALUE` (`HttpReader.java:394-404`). |
| `method` | `String` | No | `"GET"` | Case-insensitive `"GET"` or `"POST"` only; any other method (`PUT`, `DELETE`, etc.) throws `ILLEGAL_VALUE` (`HttpReader.java:164,201-205`). |
| `reqParams` | `Map<String, Object>` | No | `{}` | On `GET`: URL query params; on `POST`: JSON object body (or raw body via empty key `""`) (`HttpReader.java:217,863-872,946-987`). |
| `headers` | `Map<String, Object>` | No | `{}` | Values coerced via `v == null ? "" : String.valueOf(v)`. Case-insensitively rejects restricted headers `{"connection", "content-length", "expect", "host", "upgrade"}` with `ILLEGAL_VALUE` (`HttpReader.java:167,218-219,292-307`). |
| `encoding` | `String` | No | `"UTF-8"` | Response body decoding `Charset` (note: ignores `Content-Type` response header charset; invalid charset throws `ILLEGAL_VALUE`; `HttpReader.java:211,263-272,881`). |
| `timeout` | `int` (seconds) | No | `60` | Must be `> 0` (`ILLEGAL_VALUE` if `<= 0`). Applied both as TCP `connectTimeout` and as whole-exchange `CompletableFuture.get(timeoutSec, SECONDS)` deadline (`HttpReader.java:161,206-210,519,899`). |
| `sslVerify` | `bool` | No | `false` | **Default is `false` (insecure)**: disables X.509 trust verification and hostname verification (`endpointIdentificationAlgorithm = ""`) whenever `baseUri` or `authConfig.uri` uses `https` (`HttpReader.java:220,528-540,1049-1075`). |
| `resultKey` | `String` | No | `""` | Fastjson2 JSONPath pointing to the result array or single object in the response JSON. Empty `""` uses root JSON payload (`HttpReader.java:212-215,732`). |
| `column` | `List<String>` | Yes | — | Non-empty list of strings (`REQUIRED_VALUE`; non-string elements throw `ILLEGAL_VALUE`; blank entries throw `ILLEGAL_VALUE`). Either `["*"]` (wildcard mode) or Fastjson2 JSONPath / key expressions evaluated per row object (`HttpReader.java:406-442`). |
| `username` + `password` | `String` | Paired | `null` | Only read when `authConfig` is absent. Configuring one without the other throws `REQUIRED_VALUE` (`HttpReader.java:316-328`). |
| `token` | `String` | No | `null` | Only read when `authConfig` is absent. Sent as `Authorization: Bearer <token>` (`HttpReader.java:315,162-163,856-858`). |
| `authConfig` | `Object` | No | `null` | Dynamic token login endpoint config (see §5.3; `HttpReader.java:314,331-366`). |
| `isPage` | `bool` | No | `false` | Enables offset/page-index pagination (`HttpReader.java:221,253-258`). |
| `pageParams` | `Object` | No | `pageSize=20`, `pageIndex=1` | Customizes pagination parameter names and initial values (see §5.4; `HttpReader.java:444-513`). |
| `maxPages` | `int` | No | `0` (unlimited) | Must be `>= 0` (`ILLEGAL_VALUE` if `< 0`); caps total pages requested when `> 0` (`HttpReader.java:222,224-227,642`). |
| `prefetchPages` | `int` | No | `1` | Must be `>= 1` (`ILLEGAL_VALUE` if `< 1`); number of concurrent in-flight page requests in `PagePipeline` (`HttpReader.java:165,223,228-231,642`). |

### 5.2 HTTP Methods, Query Merging & POST Body Rules (`HttpReader.java:847-882,946-1004`)
- **`GET` requests**:
  - `buildUri` preserves existing query parameters from `connection.url` **except** any parameter whose URL-decoded key also exists in `reqParams` (in which case `reqParams` replaces it and moves it after preserved URL params) and skips empty keys (`HttpReader.java:955-987`).
  - Keys and `String.valueOf(value)` values from `reqParams` are percent-encoded with UTF-8 `URLEncoder` and `+` replaced by `%20` (`HttpReader.java:974,1000-1004`).
- **`POST` requests**:
  - `connection.url`'s existing query string is preserved untouched; `reqParams` are **not** added to the URL (`HttpReader.java:946-949`).
  - **Raw body escape hatch (`reqParams.get("")`)**: if `reqParams` contains the empty-string key `""` with a non-null value, `String.valueOf(rawBody).trim()` is sent verbatim as the UTF-8 request body (allowing JSON arrays like `"[1,2,3]"` or plain strings), ignoring any other keys in `reqParams` (`HttpReader.java:865-867`)! Note: in paged `POST` mode, `startPage` inserts `pageSize` and `pageIndex` into `params`, **but if `reqParams` had `""`, `rawBody != null` still overrides the entire POST body**, so paging params would be ignored!
  - Otherwise, `JSON.toJSONString(requestParams)` (Fastjson2 compact JSON object) is sent as UTF-8 bytes (`HttpReader.java:867,871`).
  - `Content-Type: application/json` is added automatically unless `headers` already specifies `Content-Type` (case-insensitive check; `HttpReader.java:868-870`).

### 5.3 Authentication Modes & Precedence (`HttpReader.java:248-252,309-366,676-691,852-859`)
1. **Mode A — `authConfig` Absent**:
   - **HTTP Basic Auth**: `username` + `password` → `Authorization: Basic <base64(utf8(username:password))>` (`HttpReader.java:323-326,853-855`).
   - **Static Bearer Token**: `token` → `Authorization: Bearer <token>` (`HttpReader.java:315,856-858`).
   - **Collision precedence**: `dispatch` calls `setHeader("Authorization", basicAuthHeader)` first and `setHeader(tokenHeader, tokenPrefix + token)` second (`HttpReader.java:853-858`). Because `tokenHeader` defaults to `"Authorization"`, configuring **both** Basic Auth and `token` causes `token` to overwrite `basicAuthHeader`! Also, auth headers overwrite any custom header of the same name in `headers`.
2. **Mode B — Dynamic Token via `authConfig`** (`HttpReader.java:331-366,676-691`):
   - **Completely ignores** top-level `username`, `password`, and `token` (`HttpReader.java:314-330`).
   - Schema of `authConfig`:
     - `url` (`String`, **required**, valid `http`/`https` URI; `HttpReader.java:331-335,357`)
     - `method` (`String`, default `"POST"` — note opposite default from business `method` `"GET"`!; only `GET`/`POST` allowed; `HttpReader.java:336-340`)
     - `reqParams` (`Map<String, Object>`, default `{}`)
     - `headers` (`Map<String, Object>`, default `{}`, validated against `RESTRICTED_HEADERS`)
     - `resultKey` (`String`, default `"token"`)
     - `tokenHeader` (`String`, default `"Authorization"`, must be non-blank and not in `RESTRICTED_HEADERS`; `HttpReader.java:345-355`)
     - `tokenPrefix` (`String`, default `"Bearer "`; `null` coerced to `""`; `HttpReader.java:363,365`).
   - Executed once at the beginning of `Task.startRead` with `withAuth = false` (and query string redacted as `?<redacted>` in `INFO` logs; `HttpReader.java:248-251,678-679,878-879`).
   - Parses response with Fastjson2 `JSON.parse(body)` and extracts token via `JSONPath.eval(payload, resultPath.startsWith("$") ? resultPath : "$." + resultPath)` (`HttpReader.java:680-690,1018-1021`). Empty body or null/blank token throws `RUNTIME_ERROR`.

### 5.4 Pagination Strategies (`HttpReader.java:444-513,570-674`)
- Only offset/page-number pagination (`pageIndex` + `pageSize`) is implemented (no cursor/next-token/Link-header pagination).
- **`pageParams` structure** (`HttpReader.java:444-513`):
  ```json
  "pageParams": {
    "pageSize":  { "key": "pageSize",  "value": 20 },
    "pageIndex": { "key": "pageIndex", "value": 1 }
  }
  ```
  - Both `pageParams`, `pageParams.pageSize`, and `pageParams.pageIndex` are optional, but if `pageSize` or `pageIndex` is present and **not** a JSON object (`Map`), `ILLEGAL_VALUE` is thrown (`HttpReader.java:477-489`).
  - `pageSize.key` defaults to `"pageSize"` (blank falls back to `"pageSize"`); `pageSize.value` defaults to `20` (must be integer `>= 1`, else `ILLEGAL_VALUE`; `HttpReader.java:455,457-460,491-513`).
  - `pageIndex.key` defaults to `"pageIndex"` (blank falls back to `"pageIndex"`); `pageIndex.value` defaults to `1` (must be integer `>= 0` — `0`-based paging is supported; `< 0` throws `ILLEGAL_VALUE`; `HttpReader.java:456,461-464`).
- **Prefetch Pipeline & Termination Conditions (`processPagedRequest`)** (`HttpReader.java:570-665`):
  - `PagePipeline` keeps up to `prefetchPages` (default `1`) asynchronous HTTP requests in flight sequentially (`nextPageIndex++`), bounded by `maxPages` when `maxPages > 0` (`HttpReader.java:635-646`).
  - Pages are consumed strictly in page order (`inFlight.poll()`, `HttpReader.java:579`). Immediately after awaiting page `k`'s body, `pipeline.fill()` dispatches the next prefetch request before parsing/writing page `k` (`HttpReader.java:589-592`).
  - **Stopping rules** (all `finally` cancel remaining in-flight futures via `cancel(true)`, `HttpReader.java:610-612`):
    1. **Max-page cap**: `maxPages > 0 && requested >= maxPages` and queue drained (logs `WARN`; `HttpReader.java:580-585`).
    2. **Duplicate-payload infinite-loop guard**: `body.equals(previousBody) && previousCount >= pageSize` — if an endpoint ignores paging parameters and returns the exact same full response body string on two consecutive pages, logs `WARN` and stops before re-emitting the duplicate page (`HttpReader.java:596-600`).
    3. **Short / empty page**: `count < pageSize` (where `count` is `jsonArray.size()` from `sendPage`, including `0` for `[]`) terminates paging after emitting those `count` records (`HttpReader.java:602-606`).

### 5.5 Fastjson2 JSONPath Extraction & Wildcard Column Pinning (`HttpReader.java:109-125,699-837`)
- **JSONPath engine difference**: Unlike `jsonfilereader` (Jayway JSONPath), `httpreader` uses **`com.alibaba.fastjson2.JSONPath`** (`fastjson2 2.0.67`, `HttpReader.java:24`).
- **Payload root extraction (`extractArray`)** (`HttpReader.java:724-746`):
  - `JSON.parse(body)` returning `null` (empty/whitespace body) throws `RUNTIME_ERROR` (`HttpReader.java:726-729`).
  - If `resultKey` is non-empty, compiles `resultKey.startsWith("$") ? resultKey : "$." + resultKey` (`HttpReader.java:214,785-793`) and evaluates `resultKeyPath.eval(parsed)` (`HttpReader.java:731`).
  - Target value handling:
    - `JSONArray` → used directly (`[]` returns 0 records without error; `HttpReader.java:701-704,732-734`).
    - `JSONObject` → wrapped into a 1-element `JSONArray` (`HttpReader.java:735-739`).
    - `null` → throws `RUNTIME_ERROR` (`"The result key [...] does not exist in the response"`, `HttpReader.java:740-743`).
    - Scalar/other → throws `RUNTIME_ERROR` (`HttpReader.java:744-745`).
  - Every element of the resulting `JSONArray` **must** be a `JSONObject`, else throws `RUNTIME_ERROR` (`HttpReader.java:708-712`).
- **Column extraction (`sendPage`)** (`HttpReader.java:109-125,421-442,706-721`):
  - **Explicit `column` list**: each string `expr` is compiled via `JSONPath.of(expr)` **without** prepending `$.` (`HttpReader.java:116-119,434`). Notice Fastjson2 `JSONPath.of("DEPT")` or `JSONPath.of("a.b")` or `JSONPath.of("$.a.b")` all work as relative property paths on a `JSONObject`! Missing paths return `null` → `new StringColumn(null)`. Non-null values use `value.toString()` (Fastjson2 serializes nested `JSONObject`/`JSONArray` via `.toString()` as JSON text; numbers/booleans via Java `.toString()`).
  - **Wildcard `column: ["*"]`** (`HttpReader.java:421-425,753-837`):
    - On the **first non-empty page**, computes the ordered union (`LinkedHashSet`) of top-level keys across **all** `JSONObject` rows in that first page (logging `WARN` if rows within page 1 have heterogeneous key sets), and builds **literal key lookups** (`row.get(name)`, NOT JSONPath, so keys containing `.`, `[`, `$`, or spaces work safely!; `HttpReader.java:111-124,801-836`).
    - **Pins** that column list (`resolvedWildcardColumns`) for all subsequent pages: any new keys appearing on page 2+ are ignored with a `LOG.warn` so downstream column arity/positions never shift mid-stream (`HttpReader.java:753-783`).

### 5.6 Retries, Status Codes, Redirects, Timeouts & Proxy (`HttpReader.java:516-543,896-943,1027-1076`)
- **Retries**: **None**. `HttpReader.java` has zero HTTP retry/backoff logic; any network error, timeout, or non-2xx HTTP status fails the task immediately with `AddaxException(RUNTIME_ERROR)` (subject only to task-group-level failover if configured in `core`).
- **HTTP status & redirects**:
  - JDK `HttpClient` is built with default `Redirect.NEVER` (`HttpReader.java:518-542`), and `checkStatus` accepts **only `200 <= status < 300`** (`HttpReader.java:931-943`). Any `3xx` redirect (logging `, Location: <hdr>` if present), `4xx`, or `5xx` throws `RUNTIME_ERROR`.
- **Proxy**:
  - HTTP proxy only (`ProxySelector.of(InetSocketAddress)`); SOCKS proxies are explicitly rejected (`HttpReader.java:381-392,521-526`).
  - `ProxyAuthenticator` checks `getRequestorType() == RequestorType.PROXY` so proxy credentials are **never** leaked on origin `401 WWW-Authenticate` challenges (`HttpReader.java:1027-1047`).

---

## 6. Recommended Rust Crates & Semantic Traps

### 6.1 Recommended Rust Crate Mapping

| Capability | Recommended Crate(s) | Notes for `rdx` Port |
| --- | --- | --- |
| CSV reading & writing | `csv` (`1.3+`) | Configure `ReaderBuilder::new().delimiter(delim as u8).has_headers(false).flexible(true)` (handle `skipHeader` manually so duplicate header names & flexible column counts never error, and preserve raw field strings before `nullFormat` matching). Configure `WriterBuilder::new().delimiter(delim as u8).terminator(csv::Terminator::Any(b'\n'))` for both `"csv"` and `"text"` formats. Bypass `csv` entirely when `fieldDelimiter` is `b'\n'` or `b'\r'`. |
| Character encodings | `encoding_rs` + `encoding_rs_io` (`DecodeReaderBytesBuilder`) | Supports UTF-8, GBK/GB18030, UTF-16LE/BE, ISO-8859-1/Windows-1252, Big5, EUC-JP, Shift_JIS. Map unknown charset labels to `NOT_SUPPORT_TYPE` (or `ILLEGAL_VALUE` in `httpreader`). Note: for writing non-UTF-8 encodings, wrap `Write` with an `encoding_rs` streaming encoder chunk loop. |
| File globbing | `globset` (from `ripgrep`) + `std::fs::read_dir` | Do **not** use `glob::glob` directly on full paths! Replicate `FileHelper`: only glob the final filename component inside `parent_dir` via `globset::GlobBuilder` (`*`, `?`, `[...]`, `{a,b}`), filter `metadata().is_file()` (following symlinks), and expand plain directories as `<dir>/*.*` (single-level only). |
| Gzip / Deflate / Zlib | `flate2` (pure Rust `rust_backend`) | **Use `flate2::bufread::MultiGzDecoder`** on read (NOT `GzDecoder`, which stops after member 1!) to match Commons Compress `decompressConcatenated = true` (`StorageReaderUtil.java:238-239`). Use `GzEncoder` / `ZlibEncoder` on write. |
| Bzip2 | `bzip2-rs` (pure Rust, read) or `bzip2` (`libbz2-rs-sys` pure-Rust C2Rust backend / static C) | Note: `bzip2-rs` is 100% safe pure Rust but decode-only (`ParallelDecoderReader` / `DecoderReader`, supports multi-stream if looped); for **both** read (`MultiBzDecoder`) and write (`BzEncoder` required by `txtfilewriter`), `bzip2` crate (`0.5+` with `libbz2-rs-sys` feature or static `bzip2-sys`) provides complete streaming encode + multi-stream decode. |
| Zstandard | `ruzstd` (pure Rust decode) + `zstd` (`zstd-safe`, encode & multi-frame decode) | Upstream Addax itself bundles native `zstd-jni` (`lib/addax-storage/pom.xml:47-48`). Using `zstd` crate gives full read (multi-frame) + write parity. |
| Snappy | `snap` (`1.1+`, 100% pure Rust) | `snap::read::FrameDecoder` and `snap::write::FrameEncoder` implement the exact Snappy framed stream format (`snappy-framed`, magic `\xff\x06\x00\x00sNaPpY`). |
| LZ4 | `lz4_flex` (`0.11+`, 100% pure Rust) | `lz4_flex::frame::FrameDecoder` / `FrameEncoder` for `lz4-framed`. *(Note: Commons Compress `lz4-block` is raw block stream without frame header; document or support raw block fallback if needed.)* |
| XZ / LZMA | `lzma-rs` (pure Rust) or `xz2` / `liblzma` | `lzma-rs` is pure Rust (`xz_decompress` / `lzma_decompress`, though streaming write support is limited); `liblzma` (`static` feature) supports full streaming `xz` + `lzma` read (concatenated) & write matching `org.tukaani:xz`. |
| ZIP streaming | `zip` (`2.x`) | For `ZipCycleInputStream`, iterate archive entries (or `read_zipfile_from_stream` for non-seekable streams), skip `is_dir()`, and chain entry readers sequentially **without** inserting `\n`. For `ZipCycleOutputStream`, write a single deflated entry named `<fileName>` (basename only). |
| **LZO / LZOP (Weak Pure-Rust Support!)** | Custom `LzopReader` (~200 LOC header parser) + pure-Rust LZO1X block decompressor (`minilzo-rs` is C FFI GPLv2 — **avoid GPL license contamination**; `lzo1x` / `rust-lzo` crates on crates.io are thin/unmaintained) | **Critical ecosystem warning**: Addax's `"lzo"` codec is **NOT raw LZO** — it is the **`lzop` container format** (`\x89LZO\x00\r\n\x1a\n` magic, big-endian header with `lzoLibraryVersion <= 0x2060`, Adler32/CRC32 header & block checksums, followed by `[uncompressed_len: u32][compressed_len: u32][checksums][lzo1x_block]` chunks) and is **read-only** in Addax (`ExpandLzopInputStream.java:67-186`). There is **no** mature, permissively-licensed (Apache-2.0/MIT) pure-Rust `lzop` stream crate on crates.io, and `minilzo` C libraries are GPLv2+ (incompatible with Addax's Apache-2.0 license!). Recommended path: write a self-contained clean-room pure-Rust LZO1X decompressor (~150 LOC state machine from the documented LZO1X format spec) wrapped in an `LzopHeader` reader matching `ExpandLzopInputStream.java:67-186` (`lzoLibraryVersion <= 0x2060`, `M_LZO1X_1`/`1_15`/`999`). |
| JSON & JSONPath | `serde_json` + `serde_json_path` (RFC 9535) / `jsonpath-rust` | See **Trap #1** below regarding Jayway (`jsonfilereader`) vs Fastjson2 (`httpreader`) JSONPath dialects! Ensure floating-point/integer preservation (`serde_json` `arbitrary_precision` feature) so large integers (`BigInteger`) and decimal formatting match Java. |
| HTTP client | `reqwest` (`blocking` or `tokio` async with `rustls-tls`) | Supports custom `redirect::Policy::none()` (mandatory for 3xx → error parity!), `danger_accept_invalid_certs(true)` + `danger_accept_invalid_hostnames(true)` when `sslVerify == false` (**note**: `rustls` requires a custom `ServerCertVerifier` to disable hostname verification, or `native-tls`), HTTP proxy with `Proxy::all(...).basic_auth(...)`, and `prefetchPages` bounded `FuturesOrdered` pipeline. |
| Randomness & UUID | `rand` + `uuid` (`v4`) | Per-task unseeded fast RNG (`SmallRng` / `SplitMix64`) for `streamreader` tasks; `uuid::Uuid::new_v4()` for `rule: "uuid"`. |

---

### 6.2 High-Impact Semantic Traps Checklist (Must Not Regress in Rust Port)

1. **Two Different JSONPath Engines & Prefix Rules (`jsonfilereader` vs `httpreader`)**:
   - `jsonfilereader` uses **Jayway JSONPath 3.0.0** with `DEFAULT_PATH_LEAF_TO_NULL` + `SUPPRESS_EXCEPTIONS` (`JsonReader.java:313-316`): missing definite paths yield `null` (never error), indefinite paths (`[*]`, `..`, `[?(...)]`) always return a `List` (returning `"[]"` string in `singleLine: true` mode, and required for every non-constant column in `singleLine: false` mode).
   - `httpreader` uses **Fastjson2 `JSONPath`** (`HttpReader.java:118,788,1020`): `resultKey` and `authConfig.resultKey` auto-prepend `"$."` when the string does not start with `"$"`, **and** `column` expressions accept bare property names like `"CURR_DATE"` or `"a.b"` without `"$."` (`plugin/reader/httpreader/src/main/resources/plugin_job_template.json:45-50`, `HttpReader.java:118,434`). Standard RFC 9535 `serde_json_path` rejects Paths that don't start with `$`! **Fix**: in `httpreader`, normalize any non-`$` column expression `expr` (e.g. `foo` or `a.b` or `[0]`) to `$...` (`$.foo` / `$[0]`) before passing to an RFC 9535 parser, while keeping `column: ["*"]` as **literal map key lookup** (`row.get(key)`, NOT JSONPath; `HttpReader.java:111-124`).
2. **Magic-Byte Compression Auto-Detection Order (`StorageReaderUtil` & `FileHelper`)**:
   - When `compress` is omitted/blank, Addax peeks magic bytes **first** (`gz`: `1F 8B`, `bzip2`: `42 5A 68`, `xz`: `FD 37 7A 58 5A 00`, `zstd`: `28 B5 2F FD`, `lz4-framed`: `04 22 4D 18`, `snappy-framed`: `FF 06 00 00 73 4E 61 50 70 59`, `deflate`/`z`/etc.) and falls back to filename extension **only** for `.zip`, `.lzo`, and `.lzop` (`FileHelper.java:177-186`, `StorageReaderUtil.java:171-194`). A gzipped file named `data.csv` (no `.gz` suffix) MUST auto-decompress when `compress` is blank; conversely, `"compress": "none"` MUST disable magic detection and read raw bytes (`StorageReaderUtil.java:134,214`).
3. **`nullFormat` Default Asymmetry**:
   - `Constant.DEFAULT_NULL_FORMAT` is `"\\N"` (`Constant.java:33`), **but neither `StorageReaderUtil` nor `StorageWriterUtil` uses it**! Both default `nullFormat` to `null` (`StorageReaderUtil.java:267`, `StorageWriterUtil.java:452`), whereas `StreamWriter` defaults `nullFormat` to `"NULL"` (`StreamWriter.java:158`) and `StreamReader` treats constant `"value": "null"` (lowercase!) as SQL NULL (`ColumnSpec.java:135,300`).
4. **`TxtFileWriter` `fileFormat` Default Split-Brain (`"text"` vs `"txt"`)**:
   - Omitting `fileFormat` validates as `"text"`, formats via CSV (`CSVPrinter`), and names the file `<fileName>.txt` (`StorageWriterUtil.java:240,430`, `TxtFileWriter.java:227,235-237`). Explicitly passing `"fileFormat": "text"` names the file `<fileName>.text`; passing `"fileFormat": "txt"` throws `ILLEGAL_VALUE`!
5. **`TxtFileWriter` Single-Slice vs Multi-Slice Filename Rule**:
   - `mandatoryNumber == 1` writes `<fileName>.<ext>[.<compressSuffix>]` **without** a random middle suffix; `mandatoryNumber > 1` writes `<prefix>_<yyyyMMdd_HHmmss_SSS_rand8>.<ext>[.<compressSuffix>]` (`StorageWriterUtil.java:261-281`).
6. **`TxtFileWriter` Prefix Deletion Hazard**:
   - `truncate`/`overwrite` deletes all files/directories in `path` starting with `fileName` (`PrefixFileFilter(fileName)`), and `nonConflict` fails if any file in `path` starts with `fileName` (`TxtFileWriter.java:134-139,163-174`).
7. **`FileHelper.buildSourceTargets` Directory `*.*` Rule**:
   - Passing a directory `/dir` matches **only** top-level regular files containing a `.` in their filename (`*.*`), non-recursively, deduplicated in a `HashSet` (`FileHelper.java:237,254-261,321-325`).
8. **`StreamWriter` vs `StorageWriterUtil` Binary & Newline Differences**:
   - `StreamWriter` formats `BytesColumn` as `"0x"` + uppercase hex truncated at 64 bytes with `"...(<len> bytes)"`, uses `\t` default delimiter, `System.lineSeparator()`, and requires **both** `path` and `fileName` non-blank to enter file mode (`StreamWriter.java:131-133,151,171,247-262`).
   - `StorageWriterUtil` formats `BytesColumn` as standard **Base64**, uses `,` default delimiter, always uses `\n` record separator, and RFC-4180-quotes fields in both `"csv"` and `"text"` modes (`StorageWriterUtil.java:482,576-578`).
9. **Lazy `DoubleColumn(String)` Validation & SQL Quoting**:
   - `DoubleColumn(String)` does not parse/validate on construction (`DoubleColumn.java:49-54`), preserves exact input text on `asString()`, and in `StorageWriterUtil` `"fileFormat": "sql"`, `DoubleColumn` is emitted **single-quoted** (`'1989.64'`) whereas `LongColumn` and `BoolColumn` are unquoted (`StorageWriterUtil.java:719-729`).
10. **`HttpReader` Insecure-by-Default TLS, No Redirects & Single-Task Split**:
    - `sslVerify` defaults to `false` (`HttpReader.java:220`), `3xx` responses are fatal `RUNTIME_ERROR`s (`HttpReader.java:934-941`), `Job.split` always returns 1 task regardless of `channel` (`HttpReader.java:146-151`), and `POST` `reqParams: {"": "<raw>"}` sends `<raw>` trimmed as the literal body (`HttpReader.java:866-867`).
