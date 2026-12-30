# Addax Core Engine, CLI, Config & `addax-gen` — Primary-Source Specification

> **Upstream Baseline**: `wgzhao/Addax` `6.5.2-SNAPSHOT` (`reference/Addax/pom.xml:24-28`)
> **Key Runtime Libraries**: JDK `17` (`reference/Addax/pom.xml:157-160`), `fastjson2` `2.0.67` (`reference/Addax/pom.xml:75`), `snakeyaml` `2.7` (`reference/Addax/pom.xml:112`), `commons-cli` `1.11.0` (`reference/Addax/pom.xml:63`), `commons-lang3` `3.22.0` (`reference/Addax/pom.xml:66`), `commons-io` `2.22.0` (`reference/Addax/pom.xml:65`), `logback` `1.5.34` (`reference/Addax/pom.xml:90`).
>
> All paths below are relative to `reference/Addax/` unless prefixed with `rust/`. Every behavioral claim cites exact `file:line` in upstream source.

---

## 1. CLI Flags, Subcommands, Entry Points, and Exit Codes

### 1.1 `bin/addax.sh` Top-Level Wrapper Architecture

`core/src/main/bin/addax.sh` has `#!/bin/sh` (`core/src/main/bin/addax.sh:1`), so its runtime behavior depends on `/bin/sh` of the host OS (typically `dash` or `bash` on Linux; BSD POSIX `sh` / `zsh --emulate sh` on macOS).

#### Constants & Default JVM Launch Flags
- `SCRIPT_PATH` resolves `dirname "$0"` via `cd ... && pwd -P`, and `ADDAX_HOME=$(dirname "$SCRIPT_PATH")` (`core/src/main/bin/addax.sh:24-28`).
- `DEBUG_PORT=9999` (`core/src/main/bin/addax.sh:29`).
- `CLASS_PATH=".:/etc/hbase/conf:${ADDAX_HOME}/lib/*"` (`core/src/main/bin/addax.sh:31`).
- `LOGBACK_FILE="${ADDAX_HOME}/conf/logback.xml"` and `CORE_JSON="${ADDAX_HOME}/conf/core.json"` (`core/src/main/bin/addax.sh:32-33`; note `CORE_JSON` is defined in shell but never referenced in `addax.sh` — Java derives `CoreConstant.CONF_PATH` from `-Daddax.home`, `core/src/main/java/com/wgzhao/addax/core/util/container/CoreConstant.java:132-134`).
- `DEFAULT_PROPERTY_CONF` injects:
  `-Djava.security.manager=allow -Dfile.encoding=UTF-8 -Djava.security.egd=file:///dev/urandom -Daddax.home=${ADDAX_HOME} -Dlogback.configurationFile=${LOGBACK_FILE}` (`core/src/main/bin/addax.sh:35`).
- `REMOTE_DEBUG_CONFIG="-Xdebug -Xrunjdwp:transport=dt_socket,server=y,address=0.0.0.0:${DEBUG_PORT}"` (`core/src/main/bin/addax.sh:36`).
- `JAVA_OPTS="$JAVA_OPTS -XX:+UseZGC -XX:MaxGCPauseMillis=200 -XX:InitiatingHeapOccupancyPercent=75"` (`core/src/main/bin/addax.sh:37`). Note `${DEFAULT_JVM}` is also referenced in the `java` command (`core/src/main/bin/addax.sh:300,384`) without being initialized in `addax.sh` (inherits ambient environment variable `DEFAULT_JVM` if set, otherwise expands to empty; `core.json`'s `entry.jvm` at `core/src/main/conf/core.json:3` is **not** read by `addax.sh`).
- Global defaults: `CUST_JVM=""`, `LOG_DIR="${ADDAX_HOME}/log"`, `DEBUG=0`, `LOG_LEVEL="info"`, `JOB_FILE=""`, `LOG_FILE=""`, `TMPDIR=""` (`core/src/main/bin/addax.sh:40-46`).

#### Zero-Argument Check & Subcommand Dispatch Ordering
1. If `$# -eq 0`, `usage` is called immediately, printing help text to **stdout** and exiting with code **`1`** (`core/src/main/bin/addax.sh:52-74,272`).
2. Next, `if [ "$1" = "gen" ]` is checked **before** any top-level option parsing (`core/src/main/bin/addax.sh:274`). Thus `addax.sh gen ...` enters subcommand dispatch, whereas `addax.sh -L debug gen ...` does **not** trigger `gen` (it treats `gen` as `JOB_FILE`).

#### Linux GNU `getopt` vs macOS/BSD `getopts` Divergence
`OS=$(uname -s)` branches option parsing strictly on `[ "$OS" = "Linux" ]` (`core/src/main/bin/addax.sh:307-368`):

| Aspect | Linux (`[ "$OS" = "Linux" ]`) | macOS / BSD / Other (`else` branch) | Source Citation |
| --- | --- | --- | --- |
| Parser invoked | `getopt -a -n 'addax' -o hj:p:l:vL:d -l help,jvm:,params:,logdir:,version,loglevel:,debug -- "$@"` | `while getopts 'hj:p:l:vdL:' option` | `core/src/main/bin/addax.sh:309,354` |
| Long options (`--help`, `--version`, `--jvm`, `--params`, `--logdir`, `--loglevel`, `--debug`) | Supported; `-a` (`--alternative`) in GNU `getopt` also accepts **single-dash** long options (e.g., `-version`, `-help`, `-loglevel`) and unambiguous prefixes | **Rejected**: `-` after `-` parses `-` as unknown option `?` in `getopts`, printing `getopts` diagnostic to stderr and invoking `usage` (`exit 1`) | `core/src/main/bin/addax.sh:309,363` |
| Options placed **after** positional `<job-file>` (e.g., `addax.sh job.json -L debug`) | Reordered by GNU `getopt` before `--`, so `-L debug` is parsed as a flag and `job.json` remains `$1` | POSIX `getopts` stops at first non-option token (`job.json`); trailing `-L debug` stays in `$@` and is silently ignored because `JOB_FILE="${1}"` only reads `$1` | `core/src/main/bin/addax.sh:309-352,354-366,375` |
| Unknown option / missing option argument exit code | Prints `getopt` error to stderr, prints `"Error: Failed to parse arguments"` to stdout, and exits **`65`** (`EX_DATAERR`) | `getopts` prints illegal option / missing argument diagnostic to stderr, matches `?) usage ;;`, prints usage to stdout, and exits **`1`** | `core/src/main/bin/addax.sh:310-313,363` |
| Attached short option args (`-p"-Da=1"`, `-Ldebug`) | Supported by GNU `getopt` | Supported by POSIX `getopts` | `core/src/main/bin/addax.sh:60,309,354` |

#### Top-Level CLI Flags Reference

| Short | Long (Linux only) | Arg | Variable / Action | Detailed Behavior & Quirks | Source Citation |
| --- | --- | --- | --- | --- | --- |
| `-h` | `--help` | none | `usage` | Prints usage block to **stdout** (using `$(basename "$0")` in program name) and exits **`1`** (non-zero!). Note usage documents `gen -l [r\|w]`, although `gen -l` accepts no `[r\|w]` argument. | `core/src/main/bin/addax.sh:52-74` |
| `-v` | `--version` | none | `print_version` | Calls `echo -n "Addax version: "`, resolves `ls -w1 "${ADDAX_HOME}"/lib/addax-core-*.jar 2>/dev/null`; if empty prints `"Unknown"`, else strips `.jar` suffix and `basename` first 11 chars (`addax-core-`) via `cut -c12-`; exits **`0`**. *(See macOS `echo -n` quirk below.)* | `core/src/main/bin/addax.sh:77-86` |
| `-j` | `--jvm` | `<jvm parameters>` | `CUST_JVM` | Overwrites (does not append if repeated) `CUST_JVM`; interpolated unquoted after `$JAVA_OPTS` in `cmd`. | `core/src/main/bin/addax.sh:321-323,357,384` |
| `-p` | `--params` | `<parameter>` | `PARAMS` | Overwrites (does not append if repeated) `PARAMS`; prepended with `${DEFAULT_PROPERTY_CONF} -Dloglevel=${LOG_LEVEL} -Daddax.log=${LOG_DIR} ${JVM_LOG_FILE_OPT}` and evaluated via `sh -c`. | `core/src/main/bin/addax.sh:325-327,358,383-388` |
| `-l` | `--logdir` | `<log directory>` | `LOG_DIR` | Overrides default `${ADDAX_HOME}/log`; `mkdir -p` creates it if absent (`exit 1` on failure or if `! -w`). | `core/src/main/bin/addax.sh:41,126-138,329-331,359` |
| `-d` | `--debug` | none | `DEBUG=1` | Appends `${REMOTE_DEBUG_CONFIG}` (`-Xdebug -Xrunjdwp:transport=dt_socket,server=y,address=0.0.0.0:9999`) to `cmd` right before main class. | `core/src/main/bin/addax.sh:29,36,333-335,361,385` |
| `-L` | `--loglevel` | `<log level>` | `LOG_LEVEL` | Defaults to `"info"`; passed as `-Dloglevel=${LOG_LEVEL}`. *(See `logback.xml` case sensitivity below.)* | `core/src/main/bin/addax.sh:43,340-342,362,383` |

##### Quirk A: `-v` macOS `/bin/sh` `echo -n` Output
In `print_version()` (`core/src/main/bin/addax.sh:78`), `echo -n "Addax version: "` runs under `#!/bin/sh`. On macOS, `/bin/sh`'s POSIX `echo` builtin treats `-n` as a literal string rather than a flag, emitting two lines (`rust/app-cases/version.stdout:1-2`):
```text
-n Addax version: 
6.5.2-SNAPSHOT
```
On Linux (`dash` / `bash`), `echo -n` suppresses the newline and outputs a single line:
```text
Addax version: 6.5.2-SNAPSHOT
```
Also note: if multiple `addax-core-*.jar` files exist in `lib/`, `core_jar=$(ls -w1 ...)` contains a newline-separated string; `[ -z "$core_jar" ]` is false, `"${core_jar%%\.jar}"` strips `.jar`, and `basename` + `cut -c12-` operates on the resulting multi-line argument (`core/src/main/bin/addax.sh:79-84`).

##### Quirk B: `-L` / `-Dloglevel` vs `conf/logback.xml` Root Level
`addax.sh` passes `-Dloglevel=${LOG_LEVEL}` (all lowercase, `core/src/main/bin/addax.sh:383`). In `core/src/main/conf/logback.xml`:
- Line 41 (inside `<if condition='!isDefined("console.enabled") || "${console.enabled}" == "true"'>`) declares `<root level="${logLevel:-INFO}">` (camelCase `logLevel`, attaching `STDOUT`, `core/src/main/conf/logback.xml:26,41-43`).
- Line 64 (unconditional bottom block) declares a second `<root level="${loglevel:-INFO}">` (lowercase `loglevel`, attaching `FILE`, `core/src/main/conf/logback.xml:64-66`).
Because Logback applies `<root>` elements sequentially to the singleton root logger, line 64 overwrites the root logger's level with `${loglevel:-INFO}` while adding `FILE` alongside `STDOUT`. Consequently, `-L debug` (`-Dloglevel=debug`) controls **both** console and file logging; however, a user passing `-DlogLevel=debug` without `-L` has it clobbered back to `info` by `-Dloglevel=info` at line 64 (`core/src/main/bin/addax.sh:43,383`, `core/src/main/conf/logback.xml:41,64`).

#### Post-Flag Checks: Missing Job File, JDK Version, Remote HTTP Job URLs, and Log File Naming
After flag parsing:
1. **Missing positional job argument**: If `$# -eq 0`, prints `"Error: Job file is required"` to stdout, then calls `usage` (which prints usage to stdout and exits **`1`**) (`core/src/main/bin/addax.sh:370-373`). Extra positional arguments `$2, $3, ...` are silently ignored (`JOB_FILE="${1}"`, `core/src/main/bin/addax.sh:375`).
2. **JDK version gate (`check_jdk_version`)**: Parses `java -version 2>&1 | head -n 1`, extracts first quoted version string, strips leading `1.` if matching `^1\.`, takes first dot-separated integer, and exits **`1`** with `"Error: JDK version $jdk_version is not supported. Please use JDK 17 or higher."` (stdout) if `< 17` (`core/src/main/bin/addax.sh:155-173,376`).
3. **Remote HTTP(S) & local job resolution (`parse_job_file`)** (`core/src/main/bin/addax.sh:97-123,377`):
   - Matches `[hH][tT][tT][pP]://*` or `[hH][tT][tT][pP][sS]://*` (ASCII case-insensitive `http://` or `https://`).
   - Checks `command -v curl >/dev/null 2>&1`; if missing, prints `"Error: curl command not found, cannot download job file"` to stdout and exits **`1`** (`core/src/main/bin/addax.sh:100-103`).
   - Creates `TMPDIR=$(mktemp -d /tmp/addax.XXXXXX)` (registered with `trap cleanup EXIT` to `rm -rf "$TMPDIR"` on shell exit, `core/src/main/bin/addax.sh:89-94,104`).
   - Computes `JOB_NAME=$(basename "${JOB_FILE}")` and runs `curl -sS -f -o "$TMPDIR/$JOB_NAME" "${JOB_FILE}" 2>/dev/null` (`core/src/main/bin/addax.sh:105-106`).
     - `-f` fails on HTTP `>= 400`; `2>/dev/null` suppresses curl stderr; note `-L` (follow redirects) is **not** passed to `curl`!
     - **Query-string YAML trap**: Because `JOB_NAME` comes from `basename "${JOB_FILE}"`, a URL like `https://host/job.yaml?token=1` downloads to `$TMPDIR/job.yaml?token=1`, whose path no longer ends with `.yaml`/`.yml`, causing `ConfigParser.isYamlPath` (`core/src/main/java/com/wgzhao/addax/core/util/ConfigParser.java:179-182`) to parse it as JSON instead of YAML! And a URL ending in trailing slash `https://host/` sets `JOB_NAME` to host name or empty/directory collision.
     - On `curl` failure, prints `"Error: Failed to download job file from ${JOB_FILE}"` to stdout and exits **`1`** (`core/src/main/bin/addax.sh:107-109`).
     - Reassigns `JOB_FILE=$(ls -w1 "${TMPDIR}/"*)` (`core/src/main/bin/addax.sh:110`).
   - Local file checks (run for both local paths and downloaded files):
     - `if [ ! -f "${JOB_FILE}" ]` (missing or not a regular file / symlink-to-regular-file, e.g., directory or FIFO): prints `"Error: The job file '${JOB_FILE}' does not exist"` to stdout and exits **`2`** (`core/src/main/bin/addax.sh:114-117`).
     - `if [ ! -r "${JOB_FILE}" ]`: prints `"Error: The job file '${JOB_FILE}' is not readable"` to stdout and exits **`3`** (`core/src/main/bin/addax.sh:119-122`).
4. **Log directory & file naming (`gen_log_file`)** (`core/src/main/bin/addax.sh:126-152,378-382`):
   - Creates `LOG_DIR` via `mkdir -p` if `! -d` (exits **`1`** with `"Error: Failed to create log directory ${LOG_DIR}"` on failure) and checks `[ ! -w "${LOG_DIR}" ]` (exits **`1`** with `"Error: Log directory ${LOG_DIR} is not writable"`).
   - If `${PARAMS:-}` matches `*-Dlog.file.name=*`, sets `LOG_FILE_FROM_USER=1` and omits `-Dlog.file.name` from wrapper defaults; otherwise sets `job_name=$(basename "$JOB_FILE")`, strips last extension `${job_name%\.*}`, replaces remaining `.` with `_`, formats `curr_time=$(date +"%Y%m%d_%H%M%S")` and `pid=$$`, and passes `-Dlog.file.name=addax_${job_escaped_name}_${curr_time}_${pid}.log`.
5. **Engine launch**:
   - Executes `sh -c "${cmd} com.wgzhao.addax.core.Engine -job ${JOB_FILE}"` and propagates its exit status via `exit $?` (`core/src/main/bin/addax.sh:388-389`).

---

### 1.2 `gen` Subcommand: Template-Stitching Mode vs URI Mode

When `$1 = "gen"`, `addax.sh` shifts `$1` and inspects the concatenated remaining arguments `"$*"` against glob `*://*` (`core/src/main/bin/addax.sh:274-305`):
- **If `"$*"` contains `://` anywhere**: enters **URI mode** (`com.wgzhao.addax.gen.AddaxGen`).
- **Otherwise**: enters **legacy template-stitching mode** (`generate_json` shell function) and exits **`0`** (`core/src/main/bin/addax.sh:303-304`).

#### Mode 1: Legacy Template-Stitching Mode (`generate_json` in `addax.sh`)
Parsed in shell via `while getopts 'r:w:lh' option` (`core/src/main/bin/addax.sh:176-268`):
- `-r <reader>`: sets `READER="${OPTARG}"` (`core/src/main/bin/addax.sh:183`).
- `-w <writer>`: sets `WRITER="${OPTARG}"` (`core/src/main/bin/addax.sh:184`).
- `-l`: sets `LIST_PLUGINS=1` (`core/src/main/bin/addax.sh:185`). Note `-l` takes **no argument** in `getopts 'r:w:lh'` despite top-level `usage()` claiming `-l [r|w]` (`core/src/main/bin/addax.sh:71,181`). If `LIST_PLUGINS -eq 1`, calls `list_all_plugin_names` — iterating `${ADDAX_HOME}/plugin/reader/*` and `${ADDAX_HOME}/plugin/writer/*` (`[ -d "$i" ]`, shell glob alphabetical order, 2-space indent `"  name"`, blank line between `Reader Plugins:` and `Writer Plugins:`) — and exits **`0`** (`core/src/main/bin/addax.sh:198-201,252-268`).
- `-h` or **any unknown/invalid option `*`** (`?`): prints `gen` usage to stdout (using `echo -e "\t ..."`, which on macOS `/bin/sh` prints literal `-e \t ...`!) and **exits `0`** (`core/src/main/bin/addax.sh:186-194`) — note: unknown flag in `addax.sh gen -x` exits **`0`**!
- Missing `-r` or `-w` (`[ -z "${READER}" ] || [ -z "${WRITER}" ]`, including `addax.sh gen` with no flags): prints `"Error: Both -r (reader) and -w (writer) are required arguments"` to stdout and exits **`2`** (`core/src/main/bin/addax.sh:203-206`).
- Missing reader template (`! -f "${ADDAX_HOME}/plugin/reader/${READER}/plugin_job_template.json"`): prints `"Error: Reader plugin ${READER} does not exist or has not been installed yet"`, `"Available reader plugins:"`, lists installed reader directories indented by 2 spaces, and exits **`3`** (`core/src/main/bin/addax.sh:208-218`).
- Missing writer template (`! -f "${ADDAX_HOME}/plugin/writer/${WRITER}/plugin_job_template.json"`): symmetric error message for writer, lists installed writer directories, and exits **`3`** (`core/src/main/bin/addax.sh:220-230`).
- Stitching output (`core/src/main/bin/addax.sh:232-249`):
  - Runs `sed 's/^/      /'` (prepends 6 spaces to every line, **including line 1**!) on both `plugin_job_template.json` files.
  - Emits via `printf` (which yields `"reader":       {` with 7 spaces after `:` on the opening brace line because `%s` already follows a space!):
    ```json
    {
          "job": {
            "setting": {
              "speed": {
                "byte": -1,
                "channel": 1
              }
            },
            "content": {
              "reader":       <reader_template_indented_6_spaces>,
              "writer":       <writer_template_indented_6_spaces>
            }
          }
        }
    ```
  - Exits **`0`** (`core/src/main/bin/addax.sh:304`).

#### Mode 2: Connection-String URI Mode (`addax.sh` + `AddaxGen.main` + `ConnectionString.parse`)
1. **Shell classpath assembly** (`core/src/main/bin/addax.sh:279-301`):
   - Runs `check_jdk_version` (`exit 1` if JDK `< 17`).
   - Starts with `GEN_CP="${CLASS_PATH}"`. For each argument matching `--to=*://*` or `*://*`, extracts `scheme=${conn%%://*}`; skips `hdfs`; otherwise appends all existing jars matching `${ADDAX_HOME}/plugin/reader/${scheme}reader/*.jar`, `.../libs/*.jar`, `${ADDAX_HOME}/plugin/writer/${scheme}writer/*.jar`, and `.../libs/*.jar`.
   - **Important wrapper mismatch**: If the user passes `--to` and `mysql://...` as **two separate arguments** (`--to mysql://...`, which is what `AddaxGen.USAGE` documents at `lib/addax-gen/src/main/java/com/wgzhao/addax/gen/AddaxGen.java:64-65`), `$arg` for `mysql://...` still matches `*://*` in the shell loop so its jars ARE added; conversely, `AddaxGen.run` (`lib/addax-gen/src/main/java/com/wgzhao/addax/gen/AddaxGen.java:122-156`) **rejects** `--to=mysql://...` as `"Unknown option: --to=..."` (exit `2`) because its `switch (arg)` only matches exact `"--to"`!
   - Executes `exec java -server ${DEFAULT_JVM} -classpath "${GEN_CP}" ${DEFAULT_PROPERTY_CONF} com.wgzhao.addax.gen.AddaxGen "$@"` (`core/src/main/bin/addax.sh:300`).
2. **`AddaxGen` CLI Parser (`AddaxGen.main` / `AddaxGen.run`)** (`lib/addax-gen/src/main/java/com/wgzhao/addax/gen/AddaxGen.java:111-198`):
   - Hand-rolled `for` loop + `switch (arg)`: options require space-separated values (`--opt val`), validated by `requireValue(args, ++i, arg)` which throws `IllegalArgumentException("Missing value for " + option)` if `index >= args.length || args[index].startsWith("-")` (`lib/addax-gen/src/main/java/com/wgzhao/addax/gen/AddaxGen.java:608-614`; note: this rejects negative numbers like `--channel -1` or values starting with `-`, such as `--field-delimiter -`, as `"Missing value"` -> exit **`2`**!).
   - Note on `IllegalArgumentException` catch placement: `requireValue` and `parseInt` are called **outside** the `try` block (`lib/addax-gen/src/main/java/com/wgzhao/addax/gen/AddaxGen.java:121-158` vs `try` at line `183`)! Wait: an `IllegalArgumentException` thrown during argument parsing at lines `123-141` is **uncaught** by `run()`, causing Java to print an uncaught exception stack trace to stderr and terminate with JVM exit code **`1`** (not `2`!), whereas `IllegalArgumentException` thrown inside `generate(...)` is caught at line `194` and returns **`2`**!
   - Supported flags (`lib/addax-gen/src/main/java/com/wgzhao/addax/gen/AddaxGen.java:122-157`):
     - `--to <conn>`: target JDBC URI or `hdfs://host:port/path` (required; stored internally into `positional` as `"--to=" + val`; first `--to` wins if repeated, lines `123,167-174`).
     - `--table <table>`: repeatable; 1st occurrence = `sourceTable`, 2nd occurrence = `targetTable` (defaults to `sourceTable` if given once; required even with `--no-probe`, lines `124,175-181`).
     - `--columns a,b,c`: comma-split (`split(",")`) explicit column list (line `125`).
     - `--channel N`: `Integer.parseInt`, default `1` (lines `93,126,616-623`).
     - `--password-env VAR`: reads **source** DB password from OS env `System.getenv(VAR)` when probing (ignored if `--no-probe`; throws `AddaxException(CONFIG_ERROR)` -> exit `1` if env var is unset; note target DB password has no env flag, lines `127,228-231,586-597`).
     - `--output <file>`: writes pretty JSON to file instead of stdout and sets POSIX `0600` (`OWNER_READ`, `OWNER_WRITE`) permissions if supported (lines `128,476-505`).
     - `--overwrite`: allows overwriting existing `--output` file (lines `129,488-491`).
     - `--no-probe`: emits raw `readerTemplate` and `writerTemplate` wrapped in `job` JSON (`byte: -1, channel: N`) **without** filling `jdbcUrl`, `username`, `password`, `table`, `column`, or HDFS parameters! (lines `130,223-226`).
     - HDFS options (`--to hdfs://...` only): `--file-type`, `--write-mode`, `--compress`, `--field-delimiter`, `--encoding`, `--file-name` (defaults to `sourceTable`), `--have-kerberos` (`Boolean.parseBoolean`), `--kerberos-principal`, `--kerberos-keytab`, `--hadoop-config k=v` (repeatable; throws `CONFIG_ERROR` if `=` missing or at index 0), `--hdfs-site-path` (lines `131-141,294-376`). Always removes template sample keys `bloomColumns` and `bloomFpp`, and removes `kerberosPrincipal`/`kerberosKeytabFilePath` (when `!haveKerberos`) and `hadoopConfig` (when empty) (`lib/addax-gen/src/main/java/com/wgzhao/addax/gen/AddaxGen.java:342-375`).
     - `-l`: lists sorted directory names under `${addax.home}/plugin/reader` and `plugin/writer` and returns **`0`** (lines `142-145,564-584`).
     - `-h`, `--help`: prints `USAGE` to stdout and returns **`0`** (lines `146-149`).
     - Unknown `-*` option, missing source positional arg, missing `--to`, or missing `--table`: prints error + `USAGE` to **stderr** and exits **`2`** (lines `151-181`).
3. **`ConnectionString.parse` Supported Schemes & Rules** (`lib/addax-gen/src/main/java/com/wgzhao/addax/gen/ConnectionString.java:63-186`):
   - Syntax: `scheme://[user[:password]@]host[:port]/database` (for `sqlite` and `duckdb`, the entire part after `[user[:password]@]` is `database` file path with `host="localhost", port=0`, lines `157-162`).
   - Uses `rest.lastIndexOf('@')` for `userInfo` and `userInfo.indexOf(':')` for `username`/`password` (lines `141-152`). Missing `://`, unsupported scheme, empty `database` (non-sqlite/duckdb), or empty `host` throws `AddaxException(ILLEGAL_VALUE, ...)` -> caught by `AddaxGen.run` -> exits **`1`** (`ConnectionString.java:126-184`, `AddaxGen.java:187-193`; note unparseable `:port` throws `NumberFormatException extends IllegalArgumentException` -> caught at `AddaxGen.java:194` -> exits **`2`**!).
   - All 11 registered schemes (`ConnectionString.java:63-97`):
     - `mysql` (3306) -> `jdbc:mysql://{host}:{port}/{db}?useUnicode=true&characterEncoding=utf-8` (`mysqlreader`/`mysqlwriter`)
     - `postgresql` (5432) -> `jdbc:postgresql://{host}:{port}/{db}` (`postgresqlreader`/`postgresqlwriter`)
     - `oracle` (1521) -> `jdbc:oracle:thin:@//{host}:{port}/{db}` (`oraclereader`/`oraclewriter`)
     - `clickhouse` (8123) -> `jdbc:clickhouse://{host}:{port}/{db}` (`clickhousereader`/`clickhousewriter`)
     - `sqlserver` (1433) -> `jdbc:sqlserver://{host}:{port};DatabaseName={db}` (`sqlserverreader`/`sqlserverwriter`)
     - `sybase` (5000) -> `jdbc:sybase:Tds:{host}:{port}/{db}` (`sybasereader`/`sybasewriter`)
     - `hana` (30015) -> `jdbc:sap://{host}:{port}/?databaseName={db}` (`hanareader`/`hanawriter`)
     - `sqlite` (0) -> `jdbc:sqlite:{db}` (`sqlitereader`/`sqlitewriter`)
     - `duckdb` (0) -> `jdbc:duckdb:{db}` (`duckdbreader`/`duckdbwriter`)
     - `tdengine` (6030) -> `jdbc:TAOS-RS://{host}:{port}/{db}` (`tdenginereader`/`tdenginewriter`)
     - `databend` (8000) -> `jdbc:databend://{host}:{port}/{db}` (`databendreader`/`databendwriter`)
   - Passwords written into templates are encrypted as `${enc:<base64>}` when non-empty (empty `""` stays `""`, `AddaxGen.java:398,600-606`).
   - When `channel > 1` on RDBMS-to-RDBMS, probes primary keys on source table and sets `parameter.splitPk` to `pk.get(0)` if the reader template already contains `"splitPk"` (`AddaxGen.java:267-274,400-402`).
   - **Silent exit-code `0` traps in `AddaxGen`**: Five error paths print `"Error: ..."` to `System.err` and `return` normally instead of throwing, causing `AddaxGen` to exit with **`0`**:
     1. `sourceConnString` lacks `://` (`AddaxGen.java:203-207`)
     2. `targetConnString` lacks `://` (`AddaxGen.java:209-213`)
     3. Source table not found or has 0 columns (`AddaxGen.java:237-240`)
     4. Target table does not exist (`AddaxGen.java:254-258`)
     5. `--output` file already exists without `--overwrite` (`AddaxGen.java:488-491`)

---

### 1.3 Java Entry Points (`Engine.main`, `Engine.entry`, `EncryptUtil.main`)

#### `Engine.main(String[] args)` & `Engine.entry(String[] args)`
- `Engine.main` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:162-186`):
  1. Logs the 7-line ASCII banner + `:: Addax version ::    (v{})` at `INFO` using `Engine.getVersion()`, which loads classpath `project.properties` (`version` property, returning `null` on `IOException` and throwing `NullPointerException` if `project.properties` resource is absent) (`core/src/main/java/com/wgzhao/addax/core/Engine.java:145-155,164-170`, `core/src/main/resources/project.properties:19`).
  2. Checks `if (args.length < 2)`: logs `"need a job file"` at `ERROR` and calls `System.exit(1)` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:171-174`).
  3. Invokes `Engine.entry(args)` inside `try { ... } catch (Throwable e)` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:175-184`):
     - On **any `Throwable`** (including `UnrecognizedOptionException`, `MissingArgumentException`, `AddaxException`, `RuntimeException`, `OutOfMemoryError`), formats `e.printStackTrace(pw)` via `LOG.error(sw.toString())` and calls `System.exit(2)` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:178-183`).
     - On success, calls `System.exit(0)` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:185`).
- `Engine.entry(String[] args)` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:113-138`):
  1. Registers a single Apache Commons CLI option: `options.addOption("job", true, "Job config.")` and parses `args` with `new DefaultParser().parse(options, args)` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:116-120`). Note: if `args` is `["foo", "bar"]` (length >= 2 without `-job`), `cl.getOptionValue("job")` returns `null`, causing `Path.of(null)` in `ConfigParser.getJobContent` to throw `NullPointerException` -> exit **`2`** (`core/src/main/java/com/wgzhao/addax/core/Engine.java:122`, `core/src/main/java/com/wgzhao/addax/core/util/ConfigParser.java:219`).
  2. Parses and merges configuration: `Configuration configuration = ConfigParser.parse(jobPath)` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:123`).
  3. Logs `VMInfo.getVmInfo()` at `DEBUG` if non-null (`core/src/main/java/com/wgzhao/addax/core/Engine.java:126-129`).
  4. Logs masked `job` configuration at `INFO`: `LOG.info("\n{}\n", Engine.filterJobConfiguration(configuration))` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:131`).
  5. Logs **unmasked** full merged configuration JSON at `DEBUG`: `LOG.debug(configuration.toJSON())` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:133`).
  6. Calls `ConfigurationValidate.doValidate(configuration)` (no-op when non-null) and `new Engine().start(configuration)` (`ColumnCast.bind`, `LoadUtil.bind`, `new JobContainer(allConf).start()`) (`core/src/main/java/com/wgzhao/addax/core/Engine.java:55-67,135-137`).

#### `EncryptUtil` & `bin/encrypt_password.sh`
- `EncryptUtil` (`core/src/main/java/com/wgzhao/addax/core/util/EncryptUtil.java:70-143`):
  - Hardcoded constants:
    - `SECRET_KEY = "F3M0PxSWod6cyCejYUkpccU9gMsWwgrM"` (32 ASCII bytes, line `72`)
    - `SALT = "G2PuhRinJqKKFcBUT4eMaK3FKMx9iGmx".getBytes()` (32 ASCII bytes in platform UTF-8, line `73`)
    - `TRANSFORMATION = "AES/GCM/NoPadding"`, `ALGORITHM = "AES"` (lines `75-76`)
  - Key derivation (`getSecSpec()`, lines `120-131`):
    - Allocates `byte[] iv = new byte[16]; new SecureRandom().nextBytes(iv);` and **discards `iv` completely** (dead variable!).
    - Derives a **128-bit (16-byte)** AES key using `PBKDF2WithHmacSHA512` over `(SECRET_KEY.toCharArray(), SALT, iterationCount = 40000, keyLength = 128)`.
  - Encryption / Decryption (`encrypt` lines `80-93`, `decrypt` lines `100-113`):
    - Uses `new GCMParameterSpec(128, SECRET_KEY.getBytes(), 0, 12)` — i.e., a **deterministic, fixed 12-byte GCM IV/nonce** equal to `"F3M0PxSWod6c"` (first 12 ASCII bytes of `SECRET_KEY`) and a **128-bit (16-byte)** authentication tag, with empty AAD.
    - `encrypt(password)` encrypts `password.getBytes()` (UTF-8 under `-Dfile.encoding=UTF-8`) and encodes `ciphertext || 16-byte_tag` with standard RFC 4648 `Base64.getEncoder().encodeToString(...)` (no line breaks, `=` padding preserved). Because both key and 12-byte nonce are static constants, **`EncryptUtil.encrypt` is completely deterministic**.
    - Any crypto/base64 failure throws `RuntimeException(e)` (note `IllegalArgumentException` from invalid Base64 in `decrypt` propagates un-wrapped because `decrypt` only catches JCE checked exceptions at lines `109-110`).
  - `EncryptUtil.main(String[] args)` (lines `134-142`):
    - If `args.length != 1`, prints `"Usage: java -jar addax-common.jar <password>\n"` to stdout and exits **`1`**.
    - Otherwise prints `"The encrypt string is: '${enc:<base64>}', you can paste it into json file."` (via `System.out.printf`, **no trailing newline**) using `Constant.ENC_PASSWORD_PREFIX = "${enc:"` (`core/src/main/java/com/wgzhao/addax/core/base/Constant.java:47`), and exits **`0`**.
  - **Broken shell script `bin/encrypt_password.sh`**: `core/src/main/bin/encrypt_password.sh:52-58` searches for `lib/addax-common-*.jar` (an obsolete artifact name) and invokes `com.wgzhao.addax.common.util.EncryptUtil` (an obsolete package name; line `59` has a commented-out reference to `com.wgzhao.addax.core.util.EncryptUtil`).
  - **Decryption scope**: Neither `Configuration` nor `ConfigParser` decrypts `${enc:...}` automatically! Decryption is performed explicitly inside individual plugins (`lib/addax-rdbms/.../reader/util/OriginalConfPretreatmentUtil.java:78-83`, `lib/addax-rdbms/.../writer/util/OriginalConfPretreatmentUtil.java:69-74`, `MongoDBReader.java:118-123`, `MongoDBWriter.java:144-147,266-268`).

#### Summary of All Exit Codes

| Exit Code | Source Component | Trigger Conditions | Citation |
| --- | --- | --- | --- |
| `0` | `addax.sh` / `Engine` / `AddaxGen` / `EncryptUtil` | `-v`/`--version`; `gen -l`; `gen -h` (or unknown flag in `gen` stitching mode); successful `gen` output; successful `Engine.entry` execution; `AddaxGen` success (or the 5 non-throwing `System.err` early returns in `AddaxGen.generate`/`writeFile`); `EncryptUtil.main` with 1 arg | `addax.sh:85,193,200,304`, `Engine.java:185`, `AddaxGen.java:144,148,185,206,212,239,257,490` |
| `1` | `addax.sh` / `Engine` / `AddaxGen` / `EncryptUtil` | Zero args; `-h`/`--help`; unknown flag on macOS/BSD; missing `<job-file>`; JDK `< 17`; missing `curl` or HTTP download failure; `mkdir -p` failure or unwritable `LOG_DIR`; `Engine.main` with `args.length < 2`; `AddaxGen` catching `AddaxException` (or uncaught `IllegalArgumentException` in `requireValue`/`parseInt`); `EncryptUtil.main` with `args.length != 1` | `addax.sh:73,102,108,130,136,171,363,372`, `Engine.java:173`, `AddaxGen.java:192,610,622`, `EncryptUtil.java:138` |
| `2` | `addax.sh` / `Engine` / `AddaxGen` | Job file `! -f` (does not exist / is directory); **any** `Throwable` caught in `Engine.main` from `Engine.entry` (invalid JSON/YAML, missing required config key, uninstalled plugin, dirty-data limit exceeded, runtime task failure); `gen` stitching mode missing `-r` or `-w`; `AddaxGen` usage error (unknown flag, missing source/`--to`/`--table`, or `IllegalArgumentException` inside `generate()`) | `addax.sh:116,205`, `Engine.java:183`, `AddaxGen.java:154,164,169,180,196` |
| `3` | `addax.sh` | Job file `! -r` (unreadable permissions); `gen` stitching mode reader or writer `plugin_job_template.json` missing | `addax.sh:121,217,229` |
| `65` | `addax.sh` (Linux only) | GNU `getopt` returns non-zero (unknown flag or missing required flag argument on Linux) | `addax.sh:310-313` |

---

## 2. JSON & YAML Parsing Rules

### 2.1 Format Detection & Dispatch
- `ConfigParser.parseJobConfig(String path)` (`core/src/main/java/com/wgzhao/addax/core/util/ConfigParser.java:170-182`) reads the entire file as UTF-8 via `Files.readString(Path.of(jobResource))` (`ConfigParser.java:219`, throwing `AddaxException(CONFIG_ERROR, "Failed to obtain job configuration:" + jobResource, e)` on `IOException`).
- `isYamlPath(path)` checks `Strings.CI.endsWith(path, ".yaml") || Strings.CI.endsWith(path, ".yml")` (ASCII case-insensitive suffix check, `ConfigParser.java:179-182`).
- Any other filename extension (including `.json`, `.txt`, no extension, or `.yaml?query=1`) routes to `Configuration.from(jobContent)` (JSON parser). `conf/core.json` and `plugin.json` always route directly through `Configuration.from(File)` (JSON only, `ConfigParser.java:161,254`).

### 2.2 JSON Parsing Rules (`fastjson2` `2.0.67`)
`Configuration.from(String json)` runs `StrUtil.replaceVariable(json)`, checks `StringUtils.isBlank(json)` (throwing `AddaxException(CONFIG_ERROR, "The configure file is empty.")`), and calls `JSON.parse(json)` with default `fastjson2` reader features (`core/src/main/java/com/wgzhao/addax/core/util/Configuration.java:73-81,88-99,141-146`). On parse failure, the constructor throws `AddaxException(CONFIG_ERROR, "The configuration is incorrect. The configuration you provided is not in valid JSON format: " + e.getMessage() + ".")` (`Configuration.java:79`), which `Configuration.from` re-throws unchanged via `AddaxException.asAddaxException(CONFIG_ERROR, e)` (`Configuration.java:97`, `AddaxException.java:67-69`).

Verified `fastjson2` `2.0.67` `JSON.parse(String)` behaviors:
1. **Comments**:
   - **Single-line `// ...` comments**: **Accepted** by default (stripped to end-of-line).
   - **Block `/* ... */` comments**: **Rejected** by default (`JSONException: FASTJSON2.0.67input not support *`).
2. **Trailing commas**:
   - **Accepted** in both JSON objects (`{"a": 1,}`) and JSON arrays (`[1, 2,]`).
3. **Quotes & field names**:
   - **Single-quoted strings and keys** (`{'a': 'b'}`): **Accepted** by default.
   - **Unquoted field names** (`{a: 1}`): **Rejected** (`JSONException: not allow unquoted fieldName`).
   - **Non-finite literals** (`NaN`, `Infinity`, `-Infinity`): **Rejected**.
4. **Duplicate object keys**:
   - **Accepted silently; last occurrence wins** (`{"a": 1, "a": 2}` -> `{"a": 2}`). `JSON.parse` produces `com.alibaba.fastjson2.JSONObject` (which `extends LinkedHashMap<String, Object>`), preserving first-seen key insertion order when overwriting an existing key.
5. **In-memory number & container types**:
   - Object -> `JSONObject` (`Map<String, Object>`, insertion-ordered `LinkedHashMap`).
   - Array -> `JSONArray` (`List<Object>`, `ArrayList`).
   - Integer in `[-2147483648, 2147483647]` -> `java.lang.Integer`.
   - Integer in `[-9223372036854775808, 9223372036854775807]` outside `i32` -> `java.lang.Long`.
   - Integer outside `i64` -> `java.math.BigInteger`.
   - Decimal literal **without** exponent (`3.125`, `-0.0`, `1.00`) -> `java.math.BigDecimal` (exact decimal scale preserved; `-0.0` normalizes sign to `BigDecimal("0.0")`).
   - Floating-point literal **with** exponent (`1.5e2`, `1e-5`) -> `java.lang.Double` (`150.0`).
6. **JSON serialization (`toJSON()` vs `beautify()`)**:
   - `toJSON()` calls `JSON.toJSONString(this.getInternal())` (`Configuration.java:148-151,719-722`): compact JSON, **omits `Map` entries whose value is `null`** (`WriteMapNullValue` is off by default in `fastjson2`), while keeping `null` elements inside `List`s (`[null, "x"]`).
   - `beautify()` calls `JSON.toJSONString(this.getInternal(), JSONWriter.Feature.PrettyFormat)` (`Configuration.java:625-628`): indents with **hard tabs (`\t`)** and puts **no space after colons** (`\t"setting":{`, verified in `rust/app-cases/stream-to-stream-json.stdout:11-57`).

### 2.3 YAML Parsing Rules (`SnakeYAML` `2.7` -> `fastjson2` Round-Trip)
`ConfigParser.parseYamlJobConfig(String jobContent, String path)` (`core/src/main/java/com/wgzhao/addax/core/util/ConfigParser.java:184-212`) uses a **two-stage YAML -> Java Object -> JSON String -> `Configuration` round-trip**:
1. Blank check: `if (StringUtils.isBlank(jobContent))` throws `AddaxException(CONFIG_ERROR, "The configure file is empty.")` (`ConfigParser.java:186-188`).
2. `Yaml yaml = new Yaml(new SafeConstructor(new LoaderOptions())); Object yamlObject = yaml.load(jobContent);` (`ConfigParser.java:190-191`).
   - If `yamlObject == null` (e.g. a YAML file containing only `# comments` or `---`), throws `AddaxException(CONFIG_ERROR, "The configure file is empty.")` (`ConfigParser.java:192-194`).
   - Top-level node must be `Map` or `List`; scalar top-level YAML (e.g. `"hello"` or `42`) throws `AddaxException(CONFIG_ERROR, "The configuration is incorrect. The configuration you provided is not in valid YAML format: top-level node must be a map or list.")` (`ConfigParser.java:195-206`).
   - `YAMLException` (including multi-document YAML streams separated by `---`, syntax errors, or alias limit `> 50`) throws `AddaxException(CONFIG_ERROR, "The configuration is incorrect. The configuration you provided is not in valid YAML format: " + e.getMessage() + ".")` (`ConfigParser.java:208-211`).
3. Calls `Configuration.from(typedMap)` or `Configuration.from(typedList)` (`ConfigParser.java:198,203`), which serializes the SnakeYAML Java graph via `fastjson2` `JSON.toJSONString(object)`, runs `StrUtil.replaceVariable(json)`, and re-parses via `JSON.parse(json)` (`Configuration.java:88-95,131-139,148-151`).

#### Why Unquoted `1989-06-04 00:00:00` (and `1989-06-04`) in YAML Shifts by Local Timezone
This shift is caused by the exact mismatch between **SnakeYAML's UTC timestamp construction** and **`fastjson2`'s JVM-local-timezone `java.util.Date` serialization**:
1. **SnakeYAML constructs unquoted dates/timestamps in UTC**: `SafeConstructor` implements the **YAML 1.1** `tag:yaml.org,2002:timestamp` implicit resolver (`Resolver.TIMESTAMP`). When a scalar matches ISO-8601 date or datetime without quotes — e.g., `1989-06-04 00:00:00` or date-only `1989-06-04` — and carries no explicit timezone offset, `SafeConstructor.ConstructYamlTimestamp` interprets the civil fields in **`UTC`** (`TimeZone.getTimeZone("UTC")`) and constructs a `java.util.Date` representing instant `1989-06-04T00:00:00Z` (`epochMillis = 612921600000L`).
2. **`fastjson2` formats `java.util.Date` in the JVM's local timezone**: `Configuration.from(typedMap)` immediately passes that `Map` to `com.alibaba.fastjson2.JSON.toJSONString(object)` (`ConfigParser.java:198`, `Configuration.java:133,150`). `fastjson2` does **not** know `core.json`'s `common.column.timeZone` (`"PRC"`, which is not even bound until `ColumnCast.bind` in `Engine.start` at `Engine.java:58`); instead, `fastjson2`'s default `Date` writer formats `java.util.Date` as `"yyyy-MM-dd HH:mm:ss"` using `ZoneId.systemDefault()` (the host OS / `-Duser.timezone` JVM local timezone)!
3. **Resulting timezone shift**:
   - Under `UTC`: `"1989-06-04 00:00:00"` (and date-only `1989-06-04` gains `" 00:00:00"`!).
   - Under `America/Los_Angeles` (`UTC-7` PDT on 1989-06-04): shifts `-7h` to `"1989-06-03 17:00:00"`.
   - Under `America/New_York` (`UTC-4` EDT on 1989-06-04): shifts `-4h` to `"1989-06-03 20:00:00"`.
   - Under `Asia/Shanghai` (`UTC+9` China Daylight Time CDT was in effect on 1989-06-04!): shifts **`+9h`** to `"1989-06-04 09:00:00"` (or `+8h` for non-DST dates!).
   - Under explicit offset `1989-06-04T00:00:00+08:00`: SnakeYAML parses instant `1989-06-03T16:00:00Z` (`612892800000L`), which `fastjson2` then re-projects into `ZoneId.systemDefault()`.
   - **Quoted** `"1989-06-04 00:00:00"` or `'1989-06-04 00:00:00'`: SnakeYAML constructs `java.lang.String`, bypassing `java.util.Date` completely and preserving `"1989-06-04 00:00:00"` verbatim across all timezones.

#### Additional SnakeYAML `2.7` (`SafeConstructor`) Rules
- **Comments**: `# ...` comments are stripped by SnakeYAML.
- **Duplicate keys**: `new LoaderOptions()` defaults `allowDuplicateKeys = true`; **last key wins** (preserving `LinkedHashMap` insertion order of first appearance) while logging `WARNING: duplicate keys found : <key>` via JUL to stderr.
- **YAML 1.1 booleans**: Unquoted `true`/`false`, `yes`/`no`, `on`/`off` (case-insensitive variants `Yes`/`YES`, `On`/`OFF`) become `java.lang.Boolean` (`true`/`false`), whereas single-letter `y` and `n` remain `java.lang.String` (`"y"`, `"n"`) in SnakeYAML 2.7.
- **YAML 1.1 integers & floats**:
  - Leading-zero octal `010` -> `Integer(8)`; hex `0x10` -> `Integer(16)`; sexagesimal `12:34` -> `Integer(754)`.
  - Decimal integers scale `Integer` -> `Long` -> `BigInteger`.
  - Floats (`3.125`) parse as `Double(3.125)` in SnakeYAML, serialize to `3.125` in `JSON.toJSONString`, and re-parse in `fastjson2` as `BigDecimal("3.125")`.
  - `.nan`, `.inf`, `-.inf` parse as `Double.NaN` / `Infinity` in SnakeYAML and serialize to JSON `null` in `fastjson2` `JSON.toJSONString`.
- **Anchors, aliases, and merge keys**: `&anchor`, `*alias`, and `<<: *anchor` map merges are resolved by `SafeConstructor` (default `maxAliasesForCollections = 50`).
- **Non-string YAML map keys** (e.g. `{1: "a", true: "b"}`): `fastjson2` `JSON.toJSONString` stringifies keys to `"1"`, `"true"`, so after round-trip all map keys are `String`.

---

## 3. Config Merge Precedence, Path Syntax, and Validation

### 3.1 Full `ConfigParser.parse(jobPath)` Pipeline & Precedence (`job > conf/core.json > plugin.json`)

`ConfigParser.parse(String jobPath)` (`core/src/main/java/com/wgzhao/addax/core/util/ConfigParser.java:75-105`) executes in strict order:

1. **Load job config**: `Configuration configuration = ConfigParser.parseJobConfig(jobPath)` (`ConfigParser.java:77`).
2. **Legacy array-to-dict normalization (`upgradeJobConfig`)** (`ConfigParser.java:80,115-156`):
   - Calls `configuration.getNecessaryValue("job.content")` (throws `AddaxException(REQUIRED_VALUE, "The required item job.content is not found")` if missing or blank string, `ConfigParser.java:117`, `Configuration.java:162-169`).
   - If `job.content` is a `List`: throws `AddaxException(CONFIG_ERROR, "The configuration item 'job.content' cannot be an empty list.")` when empty; logs `WARN` `"The legacy array form of 'job.content' has N elements; only the first one is used, the rest are ignored."` when `size > 1`; replaces `job.content` with `contentList.get(0)` (`ConfigParser.java:118-129`).
   - If `job.content.reader.parameter` exists:
     - If `connection` is a `List`: throws `CONFIG_ERROR` (`"The configuration item 'job.content.reader.parameter.connection' cannot be an empty list."`) when empty, else replaces `connection` with `connectionList.get(0)` (`ConfigParser.java:133-139`).
     - If `connection.jdbcUrl` is a `List`: replaces with `jdbcUrlList.get(0)` (`ConfigParser.java:140-142`; **trap**: does not check `isEmpty()`, so `"jdbcUrl": []` throws `IndexOutOfBoundsException`!).
     - Writes `configuration.set("job.content.reader.parameter", reader)` (`ConfigParser.java:143`).
   - If `job.content.writer.parameter` exists:
     - If `connection` is a `List`: throws `CONFIG_ERROR` (`"The configuration item 'job.content.writer.parameter.connection' cannot be an empty list."`) when empty, else replaces `connection` with `connectionList.get(0)` (`ConfigParser.java:148-153`; note writer `connection.jdbcUrl` is **not** unwrapped from a `List` here — writer `jdbcUrl` is normally a plain `String` in Addax templates).
3. **Structural job validation (`validateJob`)** (`ConfigParser.java:82,271-288`):
   - Calls `conf.getMap("job.content")` (note: if `job.content` was a primitive or `contentList.get(0)` was not a `Map`, `ClassCastException` is thrown at `Configuration.java:622`!).
   - If `content == null || content.isEmpty()`, throws `AddaxException(REQUIRED_VALUE, "The configuration item 'job.content' is required")`.
   - Checks in exact order that `conf.get(path) != null` for:
     1. `job.content.reader`
     2. `job.content.writer`
     3. `job.content.reader.name`
     4. `job.content.reader.parameter`
     5. `job.content.writer.name`
     6. `job.content.writer.parameter`
     If any is `null` (note: an empty `{}` map or `""` string is non-null and passes `validateJob`!), throws `AddaxException(REQUIRED_VALUE, "The configuration item '<path>' is required")` (`ConfigParser.java:274-287`).
4. **Load & non-overwriting merge of `conf/core.json` (`parseCoreConfig`)** (`ConfigParser.java:84,158-168`):
   - Reads `${addax.home}/conf/core.json` (`CoreConstant.CONF_PATH`, `CoreConstant.java:132-134`).
   - Reads `coreConfig.getMap("entry.environment")`; if non-null, exports every `(k, v)` into JVM system properties via `System.setProperty(k, v.toString())` (`ConfigParser.java:163-166`).
   - Calls `configuration.merge(coreConfig, false)` (`updateWhenConflict = false`), so any key already present (and non-null) in the user's job file overrides `conf/core.json` (`ConfigParser.java:84`, `Configuration.java:694-711`).
5. **Load & non-overwriting merge of `plugin.json` (`parsePluginConfig`)** (`ConfigParser.java:85-103,231-269`):
   - Collects unique plugin names in a `HashSet`: `job.content.reader.name`, `job.content.writer.name`, plus `job.preHandler.pluginName` and `job.postHandler.pluginName` if `StringUtils.isNotEmpty(...)` (`ConfigParser.java:85-101`).
   - For each `plugin` name (`ConfigParser.java:238-262`):
     - Classification rule: `if (plugin.endsWith("reader"))` -> `pluginType = "reader"`, `pluginPath = "${addax.home}/plugin/reader/" + plugin`; `else` -> `pluginType = "writer"`, `pluginPath = "${addax.home}/plugin/writer/" + plugin` (`ConfigParser.java:239-246`). *(Trap: classification uses name suffix `"reader"`, NOT whether the name came from `job.content.reader.name` or `preHandler.pluginType`!)*
     - Checks `new File(pluginPath + "/plugin.json").exists()`; if missing, throws `AddaxException(PLUGIN_INIT_ERROR, "The plugin '" + plugin + "' has not installed yet")` (`ConfigParser.java:248-253`).
     - Loads `pluginConf = Configuration.from(file)`; if `StringUtils.isBlank(pluginConf.getString("path"))`, sets `pluginConf.set("path", pluginPath)` (`ConfigParser.java:254-257`).
     - Wraps `pluginConf` under `"plugin." + pluginType + "." + plugin` and merges into the accumulated plugin `Configuration` with `updateWhenConflict = true` (`ConfigParser.java:258-260`).
   - Finally merges accumulated plugin configs into the main `configuration` with `configuration.merge(..., false)` (`updateWhenConflict = false`, `ConfigParser.java:102`), establishing strict leaf-level precedence:
     **`job file > conf/core.json > plugin/{reader,writer}/<name>/plugin.json`**.

#### `conf/core.json` Default Keys vs `JobConfig` Code Fallbacks

| Key Path | `conf/core.json` Value (`core.json:1-44`) | `JobConfig` / `ColumnCast` Fallback if Absent | Citation |
| --- | --- | --- | --- |
| `entry.jvm` | `"-Xms32M -Xmx1G"` | *(unused by Java engine & `addax.sh`)* | `core.json:3` |
| `entry.environment` | `{}` | `null` (no-op) | `core.json:4`, `ConfigParser.java:163-166` |
| `common.column.datetimeFormat` | `"yyyy-MM-dd HH:mm:ss"` | `"yyyy-MM-dd HH:mm:ss"` | `core.json:8`, `ColumnCast.java:249,375` |
| `common.column.timeFormat` | `"HH:mm:ss"` | `"HH:mm:ss"` | `core.json:9`, `ColumnCast.java:251,376` |
| `common.column.dateFormat` | `"yyyy-MM-dd"` | `"yyyy-MM-dd"` | `core.json:10`, `ColumnCast.java:250,377` |
| `common.column.extraFormats` | `["yyyyMMdd"]` | `[]` | `core.json:11-13`, `ColumnCast.java:252` |
| `common.column.timeZone` | `"PRC"` (`Asia/Shanghai`, `UTC+8`) | `"GMT+8"` | `core.json:14`, `ColumnCast.java:83-88,253,378` |
| `common.column.encoding` | `"utf-8"` | `"UTF-8"` / `"utf-8"` | `core.json:15`, `ColumnCast.java:254,458` |
| `core.server.address` | `""` | `null` (reporting disabled when blank) | `core.json:20`, `JobConfig.java:260-263`, `JobContainer.java:436` |
| `core.server.timeout` | `5` (seconds) | `2` (seconds) | `core.json:21`, `JobConfig.java:266-269` |
| `core.transport.channel.speed.byte` | `-1` | `null` (`<= 0` = unlimited) | `core.json:26`, `JobConfig.java:239-242` |
| `core.transport.channel.speed.record` | `-1` | `null` (`<= 0` = unlimited) | `core.json:27`, `JobConfig.java:245-248` |
| `core.transport.channel.flowControlInterval` | `20` (ms) | `20` (in `Channel.java`) | `core.json:29` |
| `core.transport.channel.capacity` | `512` (records) | `512` (in `MemoryChannel.java`) | `core.json:30` |
| `core.transport.channel.byteCapacity` | `67108864` (64 MiB) | `67108864` | `core.json:31` |
| `core.container.job.reportInterval` | `10000` (ms) | `30000` (ms) | `core.json:36`, `JobConfig.java:203-206` |
| `core.container.job.sleepInterval` | `3000` (ms) | `10000` (ms) | `core.json:37`, `JobConfig.java:208-211` |
| `core.container.taskGroup.channel` | `5` | `5` (in `JobContainer.schedule`) | `core.json:40`, `JobConfig.java:182-185`, `JobContainer.java:369` |

---

### 3.2 `Configuration` Path Syntax & Tree Semantics

#### Path Validation (`checkPath`) & Tokenization (`split` / `split2List`)
1. `checkPath(String path)` (`core/src/main/java/com/wgzhao/addax/core/util/Configuration.java:1007-1018`):
   - If `path == null`, throws `IllegalArgumentException("System internal error.")`.
   - Iterates `StringUtils.split(path, ".")`; if any segment satisfies `StringUtils.isBlank(each)` (e.g. `"a. .b"`), throws `IllegalArgumentException("The item '" + path + "' is invalid, Blank characters should not  appear here.")` (note two spaces between `not` and `appear`).
   - **Important nuance**: Apache Commons `StringUtils.split(str, ".")` treats `.` as delimiter characters and **skips empty tokens**, so `""`, `".a"`, `"a."`, and `"a..b"` produce no blank segments and **pass** `checkPath` (`""` queries root; `".a"` queries `"a"`; `"a..b"` queries `"a.b"`). Furthermore, in `get(path)` (`Configuration.java:207`), `this.checkPath(path)` runs **outside** the `try` block, so a `checkPath` failure throws raw `IllegalArgumentException` rather than `AddaxException(CONFIG_ERROR)`!
2. Tokenization (`Configuration.java:977-1005`):
   - `split(path)` replaces every `"["` with `".["` (`Strings.CS.replace(path, "[", ".[")`).
   - `split2List(path)` splits the result on `"."` via `StringUtils.split(..., ".")`.
   - Examples:
     - `""` or `"   "` -> handled early in `findObject` (`StringUtils.isBlank(path)` returns `this.root`, `Configuration.java:913-916`).
     - `"a.b.c[0][2].d"` -> `split` produces `"a.b.c.[0].[2].d"` -> `split2List` produces `["a", "b", "c", "[0]", "[2]", "d"]`.
     - `"[0].a"` (root is a `List`) -> `".[0].a"` -> `["[0]", "a"]`.
   - Segment classification:
     - `isPathList(seg)`: `seg.contains("[") && seg.contains("]")` (`Configuration.java:977-980`).
     - `isPathMap(seg)`: `StringUtils.isNotBlank(seg) && !isPathList(seg)` (`Configuration.java:982-985`).
   - Note: Map keys containing `.`, `[`, or `]` cannot be escaped in path queries because there is no escape syntax in `split`/`split2List`.

#### Navigation (`get`, `findObject`) & Error Distinction
- `findObjectInMap(target, key)` (`Configuration.java:932-945`):
  - If `!(target instanceof Map)`, throws `IllegalArgumentException` -> caught by `get(path)` and converted to `AddaxException(CONFIG_ERROR, "Invalid configuration path [" + path + "], reason: The item [" + key + "] requires a Map object in json format, but the actual type is [" + target.getClass() + "].")` (`Configuration.java:216-220,934-937`).
  - If `map.get(key) == null` (either key is absent OR key's value is `null`), throws internal `MissingConfigException` -> caught by `get(path)` and returns **`null`** (`Configuration.java:211-215,939-942`).
- `findObjectInList(target, seg)` (`Configuration.java:947-966`):
  - If `!(target instanceof List)`, throws `IllegalArgumentException` (note upstream copy-paste message still says `"requires a Map object in json format"`, line `951`!) -> wrapped in `AddaxException(CONFIG_ERROR, ...)`.
  - Strips `[` and `]` via `seg.replace("[", "").replace("]", "")` and checks `StringUtils.isNumeric(index)` (Unicode digits only, non-empty; rejects negative indices like `[-1]`, empty `[]`, or `[abc]`) -> throws `IllegalArgumentException` -> `AddaxException(CONFIG_ERROR, "Invalid configuration path [...], reason: The list subscript must be a numeric type, but the actual type is [...].")` (`Configuration.java:954-957`).
  - Parses `int i = Integer.parseInt(index)`; if `i >= list.size()`, throws `MissingConfigException` -> caught by `get(path)` and returns **`null`** (`Configuration.java:959-963`).

#### Typed Getters & Required Value Helpers
All scalar getters convert through `getString(path)` (`String.valueOf(object)` when non-null, `Configuration.java:258-265`), meaning **numbers, booleans, and strings are mutually coercible if their string representations parse**:
- `getChar(path)` (`Configuration.java:291-304`): `CharUtils.toChar(result)` (returns first char of non-empty string! Wait: in Apache Commons `CharUtils.toChar(String)`, empty string `""` throws `IllegalArgumentException`, while multi-char `"abc"` returns `'a'` without error!).
- `getBool(path)` (`Configuration.java:328-344`): case-insensitively maps `"true"` or `"yes"` -> `true`, `"false"` or `"no"` -> `false`; anything else (including `""`, `"1"`, `"0"`, `"on"`, `"off"`) throws `AddaxException(CONFIG_ERROR, String.format("Illegal configuration, the value [%s] of [%s] cannot be converted to bool type.", path, result))` (note swapped `[path]` and `[result]` format slots!).
- `getInt(path)` (`Configuration.java:368-381`): `if (result == null) return null;` else `Integer.valueOf(result)`. Rejects blank `"   "` and float strings `"1.0"` with `AddaxException(CONFIG_ERROR, ...)`.
- `getLong(path)` (`Configuration.java:405-418`) & `getDouble(path)` (`Configuration.java:442-455`): unlike `getInt`, both check `if (StringUtils.isBlank(result)) return null;` (so `""` or `"   "` returns `null` / `defaultValue` instead of throwing!), then call `Long.valueOf(result)` / `Double.valueOf(result)`.
- `getList(path)` vs `getList(path, Class<T>)` (`Configuration.java:479-515`): `getList(path)` returns `null` when missing; `getList(path, clazz)` returns **empty `new ArrayList<>()`** (never `null`!) when missing (`Configuration.java:495-497`) and uses `clazz.cast(each)` (no string-to-number coercion on elements; throws `ClassCastException` on element type mismatch).
- `getListConfiguration(path)` (`Configuration.java:557-568`): returns **empty `new ArrayList<>()`** when missing; round-trips each element through `Configuration.from(Configuration.toJSONString(object))` (deep copy + re-runs `StrUtil.replaceVariable`!).
- `getConfiguration(path)` (`Configuration.java:242-250`): returns `null` when missing; otherwise round-trips through `Configuration.from(Configuration.toJSONString(object))` (detached deep copy + re-runs `StrUtil.replaceVariable`!).
- Required / optional string helpers (`Configuration.java:153-187`):
  - `getNecessaryValue(String key, ErrorCode errorCode)`: throws `AddaxException(errorCode, "The required item '" + key + "' is not found")` (with single quotes around `key`!) if `StringUtils.isBlank(value)`.
  - `getNecessaryValue(String key)` & `getNecessaryValues(String... keys)`: throws `AddaxException(REQUIRED_VALUE, "The required item " + key + " is not found")` (**without** single quotes around `key`!) if `StringUtils.isBlank(value)`.
  - `getUnnecessaryValue(String key, String defaultValue)`: returns `defaultValue` when value is `null` **or** blank (`StringUtils.isBlank(value)`), unlike `getString(key, defaultValue)` which returns `""` if the configured value is `""` (`Configuration.java:180-187` vs `274-282`).

#### Mutation (`set`, `remove`, `getKeys`, `merge`)
- `set(String path, Object object)` (`Configuration.java:643-652,762-909`):
  - Fetches previous value via `Object result = this.get(path)` (note: if an intermediate segment of `path` currently holds a scalar—e.g. `"a"` is `1` and we call `set("a.b", 2)`—`this.get("a.b")` at line `647` throws `AddaxException(CONFIG_ERROR, "Invalid configuration path [a.b]...")` **before** `setObjectRecursive`'s scalar-overwrite code at lines `858-862` can even be reached!).
  - Unwraps `Configuration` values (and 1 level deep inside `List` or `Map`, `Configuration.java:774-807`).
  - If `path` is `""` (root replacement), `newRoot` must be `Map` or `List` (`isSuitForRoot`, lines `766-771,992-995`), else throws `AddaxException(RUNTIME_ERROR, ...)`.
  - Auto-creates missing intermediate `HashMap`s and `ArrayList`s; setting `list[i]` when `i >= list.size()` pads intermediate slots `[size..i-1]` with `null` via `expand()` (`Configuration.java:810-843,882-906,968-975`).
  - Trims leading/trailing whitespace on map key segments (`String path = paths.get(index).trim()`, `Configuration.java:853`).
- `remove(String path)` (`Configuration.java:677-686`):
  - If `this.get(path) == null`, throws `AddaxException(RUNTIME_ERROR, "Illegal configuration, the key '" + path + "' does not exists.")`.
  - Calls **`this.set(path, null)`** instead of removing the key from its parent `Map` or shifting `List` indices! As a result:
    1. `this.get(path)` returns `null`.
    2. `this.toJSON()` omits the `null` map key (`fastjson2` default), while `List` elements remain `[..., null, ...]`.
    3. `this.getKeys()` **still includes `path`** because `parentMap.containsKey(leaf)` remains `true` with value `null` (`Configuration.java:732-749`)!
- `getKeys()` & `merge(Configuration another, boolean updateWhenConflict)` (`Configuration.java:664-669,694-711,730-755`):
  - `getKeysRecursive` traverses `Map` and `List` nodes down to non-`Map`/non-`List` leaves (primitives and `null`), trimming map keys (`key.trim()`). **Empty `Map` `{}` and empty `List` `[]` produce zero keys in `getKeys()`**, so merging `{"env": {}}` from `core.json` is a complete no-op!
  - `merge` iterates `another.getKeys()`:
    - When `updateWhenConflict == true`: calls `this.set(key, another.get(key))` for every leaf key.
    - When `updateWhenConflict == false`: checks `if (this.get(key) != null) return;`, otherwise calls `this.set(key, another.get(key))`.
    - **List merge nuance**: Lists are merged **element-by-element by index** (`a[0]`, `a[1]`, ...), NOT replaced as whole arrays! For example, if `job` sets `common.column.extraFormats: ["dd/MM/yyyy"]` (length 1) and `core.json` has `["yyyyMMdd"]` (length 1), `job`'s `[0]` wins; if `core.json` had 2 elements `["yyyyMMdd", "yyyy/MM/dd"]`, `core.json`'s `[1]` would be appended into `job`'s list because `job.get("...extraFormats[1]") == null`!

### 3.3 `ConfigurationValidate` Checks
`ConfigurationValidate.doValidate(Configuration allConfig)` (`core/src/main/java/com/wgzhao/addax/core/util/ConfigurationValidate.java:29-50`) executes:
1. `Validate.isTrue(allConfig != null, "")` (throws `IllegalArgumentException("")` if `null`).
2. Calls `coreValidate(allConfig)`, `pluginValidate(allConfig)`, and `jobValidate(allConfig)` — **all three methods have empty bodies `{}`** (`ConfigurationValidate.java:40-50`).
All real validation occurs in `ConfigParser.upgradeJobConfig` (`ConfigParser.java:115-156`), `ConfigParser.validateJob` (`ConfigParser.java:271-288`), `ConfigParser.parsePluginConfig` (`ConfigParser.java:231-269`), and `JobContainer.validatePlugins` / `adjustChannelNumber` (`core/src/main/java/com/wgzhao/addax/core/job/JobContainer.java:243-262,331-365`).

---

## 4. `${var}` Placeholder Substitution Rules

### 4.1 `StrUtil.replaceVariable` Exact Algorithm & Regex
Defined in `core/src/main/java/com/wgzhao/addax/core/util/StrUtil.java:44,71-90`:
```java
private static final Pattern VARIABLE_PATTERN = Pattern.compile("(\\$)\\{?(\\w+)\\}?");
```
1. **Regex grammar**:
   - Group 1: `\$` (literal `$`).
   - Optional `\{?` (0 or 1 opening brace `{`).
   - Group 2 (`variable`): `\w+` — in Java `Pattern` without `UNICODE_CHARACTER_CLASS`, `\w` is strictly ASCII **`[a-zA-Z_0-9]`** (letters, digits, underscore). **Dots (`.`), hyphens (`-`), colons (`:`), and slashes (`/`) are NOT matched!**
   - Optional `\}?` (0 or 1 closing brace `}`).
   - Consequently, all four surface forms match the same variable `foo`: `${foo}`, `$foo`, `${foo` (unclosed `{`), and `$foo}` (unmatched `}`).
2. **Lookup source — JVM System Properties ONLY**:
   - Calls `String value = System.getProperty(variable)` (`StrUtil.java:77`).
   - **OS environment variables (`System.getenv`) are NEVER queried** by `StrUtil.replaceVariable`. Only JVM `-D<key>=<val>` properties (from `addax.sh`'s `DEFAULT_PROPERTY_CONF`, `-L`, `-l`, `-j`, `-p`, plus `core.json`'s `entry.environment` *after* `parseCoreConfig()` runs) are visible.
   - Standard built-in JVM properties (e.g. `user.name` cannot match due to `.`, while single-word properties if set via `-D` match; built-in `addax.home` and `log.file.name` cannot be referenced as `${addax.home}` in job configs because `.` terminates `\w+` at `addax`!).
3. **Unknown or blank placeholders**:
   - `if (StringUtils.isBlank(value)) { value = matcher.group(); }` (`StrUtil.java:78-80`).
   - If `System.getProperty(variable)` is `null`, `""`, or whitespace-only `"   "`, the placeholder is **preserved verbatim** (no error or warning is raised).
4. **Escaping (None!) & Replacement Mechanics**:
   - Builds `Map<String, String> mapping = new HashMap<>()` mapping each distinct matched substring `matcher.group()` to `value`, then runs `retString = retString.replace(entry.getKey(), entry.getValue())` (`StrUtil.java:73-87`).
   - **Zero escape syntax**: Neither `\$foo` nor `\\${foo}` prevents substitution (`matcher.find()` ignores preceding backslashes). On `$${foo}` with `-Dfoo=bar`, the second `$` starts match `${foo}`, producing `"$bar"`.
   - **`HashMap` prefix-collision hazard**: Because `String.replace` performs global literal replacement in `HashMap` iteration order, if both `$foo` and `$foobar` appear in the same config and `-Dfoo=X`, iterating `"$foo" -> "X"` before `"$foobar"` rewrites `$foobar` into `"Xbar"`!
   - **Interaction with `${enc:<base64>}`**: On `"${enc:AbCd...}"`, `VARIABLE_PATTERN` matches `"${enc"` with `variable = "enc"`. As long as `-Denc=...` is unset/blank, `"${enc"` maps to itself and encrypted passwords survive intact; if `-Denc=X` is set, `"${enc:AbCd}"` is corrupted into `"X:AbCd}"`!

### 4.2 Re-evaluation & JSON vs YAML Timing Asymmetry
- **JSON job files**: `Configuration.from(String json)` runs `StrUtil.replaceVariable(json)` **before** `JSON.parse(json)` (`Configuration.java:88-95`). Therefore unquoted placeholders can inject typed JSON literals or expressions, e.g. `"sliceRecordCount": ${rowCount}` with `-DrowCount=3` parses as integer `3` (`rust/app-inputs/wave0-cli.jsonl:9`). Conversely, if a substituted string value contains unescaped `"` or `\`, e.g. `-Dtag=a"b` into `"${tag}"`, it breaks JSON syntax unless pre-escaped.
- **YAML job files**: `ConfigParser.parseYamlJobConfig` runs `yaml.load(jobContent)` **before** `Configuration.from(typedMap)` (`ConfigParser.java:190-204`). Thus in YAML, unquoted `sliceRecordCount: ${rowCount}` is parsed by SnakeYAML first as a YAML `String` `"${rowCount}"`, serialized to JSON `"\"${rowCount}\""`, and substituted into JSON `String` `"\"3\""` (rather than JSON number `3`; `getInt`/`getLong` still succeed via string parsing, while `get()` returns `String` `"3"`).
- **Repeated substitution**: Every call to `getConfiguration(path)`, `getListConfiguration(path)`, `clone()`, `Configuration.from(Map)`, or `Configuration.from(List)` re-serializes to JSON and calls `Configuration.from(String)`, re-running `StrUtil.replaceVariable` (`Configuration.java:133,138,249,566,727`). If `core.json` defines `entry.environment: {"FOO": "bar"}` (loaded in `parseCoreConfig()` *after* `parseJobConfig()`), an unresolved `${FOO}` inside a string in `job.json` stays `"${FOO}"` during initial `parseJobConfig()`, and then gets substituted later when `Engine.filterJobConfiguration` or `JobConfig.getReaderParameter()` calls `getConfiguration` / `clone()`!

### 4.3 `-p` / `--params` Shell Splitting in `addax.sh`
In `core/src/main/bin/addax.sh:383-388`:
```sh
PARAMS=" ${DEFAULT_PROPERTY_CONF} -Dloglevel=${LOG_LEVEL} -Daddax.log=${LOG_DIR} ${JVM_LOG_FILE_OPT} ${PARAMS}"
cmd="java -server ${DEFAULT_JVM} -classpath ${CLASS_PATH} $JAVA_OPTS ${CUST_JVM} ${PARAMS}"
[ ${DEBUG} -eq 1 ] && cmd="${cmd} ${REMOTE_DEBUG_CONFIG}"

sh -c "${cmd} com.wgzhao.addax.core.Engine -job ${JOB_FILE}"
```
1. `-p` takes a **single** CLI option argument (if `-p` is passed multiple times, later `-p` overwrites `PARAMS`; multiple `-D` properties must be bundled in one `-p` string, e.g., `-p "-DrowCount=3 -Dtag=wave0"`, `core/src/main/bin/addax.sh:60,326,358`, `rust/app-inputs/wave0-cli.jsonl:9`).
2. Because `${PARAMS}` is concatenated into `cmd` and passed to `sh -c "..."`, **POSIX shell word-splitting, quote removal, backslash escaping, pathname globbing (`*`, `?`), environment variable expansion (`$VAR`), and command substitution** are executed by the inner `/bin/sh`:
   - `-p "-Da=1 -Db=2"` splits on whitespace into two JVM arguments `-Da=1` and `-Db=2`.
   - Values containing spaces require nested shell quoting inside `-p`, e.g. `-p "-Dmsg='hello world'"` or `-p '-Dmsg="hello world"'`; passing `-p "-Dmsg=hello world"` without inner quotes splits `world` as a separate positional argument before `com.wgzhao.addax.core.Engine`, causing `java` to fail with `Error: Could not find or load main class world` (exit `1`).
   - Because user `${PARAMS}` is appended **after** `${DEFAULT_PROPERTY_CONF} -Dloglevel=${LOG_LEVEL} -Daddax.log=${LOG_DIR} ${JVM_LOG_FILE_OPT}`, a `-Dloglevel=...` or `-Daddax.log=...` inside `-p` overrides the earlier JVM flags (`core/src/main/bin/addax.sh:383`).

---

## 5. Sensitive Key Masking

### 5.1 Scope: `Engine.filterJobConfiguration`
`Engine.filterJobConfiguration(final Configuration configuration)` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:76-87`):
1. Clones **only** the `"job"` subtree: `Configuration jobConfWithSetting = configuration.getConfiguration("job").clone()` (top-level `"core"`, `"common"`, `"entry"`, and `"plugin"` trees are excluded from the `INFO` log printout).
2. Extracts `Configuration jobContent = jobConfWithSetting.getConfiguration("content")`.
3. Calls `filterSensitiveConfiguration(jobContent)` — **only `job.content` is masked** (`job.setting`, `job.preHandler`, and `job.postHandler` are **not** passed to `filterSensitiveConfiguration`!).
4. Writes `jobConfWithSetting.set("content", jobContent)` and returns `jobConfWithSetting.beautify()` (logged at `INFO` in `Engine.entry` at `Engine.java:131` and again after `preHandler` in `JobContainer.java:295`).
5. **Debug log bypass**: Two lines later in `Engine.entry` (`Engine.java:133`), `LOG.debug(configuration.toJSON())` logs the **entire unmasked configuration** when log level is `DEBUG` or `ALL`.

### 5.2 Exact Matching Rules: `Engine.filterSensitiveConfiguration`
`Engine.filterSensitiveConfiguration(Configuration configuration)` (`core/src/main/java/com/wgzhao/addax/core/Engine.java:94-105`):
```java
Set<String> keys = configuration.getKeys();
for (String key : keys) {
    boolean isSensitive = Strings.CI.endsWith(key, "password")
            || Strings.CI.endsWith(key, "accessKey")
            || Strings.CI.endsWith(key, "token");
    if (isSensitive && configuration.get(key) instanceof String) {
        configuration.set(key, "*****");
    }
}
```
Exact rules verified against `Configuration.getKeys()` (`Configuration.java:664-669,730-755`):
1. **Flattened leaf-path suffix match**: `key` is the full dot/bracket leaf path produced by `getKeys()` relative to `job.content` (e.g., `reader.parameter.password`, `writer.parameter.connection.accessKey`, `reader.parameter.items[0].apiToken`).
2. **Case-insensitive suffix check (`Strings.CI.endsWith`)**: Matches any leaf path ending case-insensitively with `"password"`, `"accesskey"`, or `"token"`.
   - Matches exact keys (`password`, `PASSWORD`, `accessKey`, `AccessKey`, `token`, `TOKEN`) **and** compound suffixes (`jdbcPassword`, `secretAccessKey`, `auth_token`, `bearerToken`, `maxToken`).
   - Does **not** match keys where the sensitive word is a prefix/infix rather than a suffix (e.g., `passwordFile`, `accessKeyId`, `accessKeySecret`, `tokenUrl` are **not** masked!).
3. **Nesting & array-element behavior**:
   - Arbitrarily deep nested maps and maps-inside-lists are masked when the leaf segment is a map key ending with one of the three suffixes (e.g., `reader.parameter.servers[0].auth.userPassword` ends with `userPassword` -> **masked**).
   - **List-of-strings trap**: A list of strings under a sensitive key name, such as `"tokens": ["abc"]` or `"password": ["p1"]`, produces flattened leaf key `"reader.parameter.tokens[0]"`, which ends with `"[0]"` rather than `"token"`/`"password"` -> **NOT masked**!
4. **Value type guard (`instanceof String`)**:
   - Only `String` values (including empty string `""` and encrypted `"${enc:...}"`) are replaced with `"*****"` (exactly 5 asterisks).
   - Numeric, boolean, or `null` values under sensitive keys (e.g. `"password": 123456`) are **NOT masked**!

---

## 6. Recommended Rust Crates & Semantic Traps

### 6.1 Recommended Rust Crates for `rdx`

| Subsystem | Recommended Crate(s) | Configuration & Rationale |
| --- | --- | --- |
| CLI & OS flag compatibility | `lexopt` (or custom `Vec<OsString>` state machine) + `clap` (for help/derived sub-structs if desired) + `shlex` | Standard `clap` alone disagrees with `addax.sh` in several places: `-h` must exit **`1`** at top level (`addax.sh:73`) vs **`0`** in `gen -h` (`addax.sh:193`, `AddaxGen.java:148`); Linux invalid flags exit **`65`** (`addax.sh:312`) vs **`1`** on macOS (`addax.sh:363`); `gen` switches between `-r/-w/-l` stitching and `AddaxGen` URI mode solely on whether any arg contains `"://"` (`addax.sh:278`); and `-p` requires POSIX shell tokenization via `shlex::split` (`addax.sh:383-388`). A thin 80-line `lexopt`/hand-rolled front-door parser guarantees 100% exit-code and stdout/stderr parity. |
| JSON DOM & pretty printer | `serde_json` (with `features = ["preserve_order", "arbitrary_precision"]`) + pre-lexer for `//` comments, trailing commas, & `'...'` strings | `preserve_order` backs `serde_json::Map` with `IndexMap`, matching `fastjson2` `JSONObject` (`LinkedHashMap`) key order and duplicate-key last-wins behavior (`serde_json` default for `Value`). `arbitrary_precision` preserves exact `BigDecimal`/`BigInteger` text representation (`3.1250`, integers `> i64`). Add a lightweight pre-normalizer (or `jsonc-parser`) accepting `//` line comments, trailing commas, and single quotes while **rejecting** `/* ... */` block comments and unquoted keys (`Configuration.java:76`). Use `serde_json::ser::PrettyFormatter::with_indent(b"\t")` (plus custom compact `:` without space) to match `fastjson2` `beautify()` (`Configuration.java:627`). |
| YAML 1.1 loader | `saphyr` (or `serde_yaml_ng` with explicit scalar post-processor) | `serde_yaml` is deprecated; `serde_yaml_ng` (YAML 1.2 / `unsafe-libyaml`) parses `yes`/`no`/`on`/`off` as strings unless using YAML 1.1 tag rules and parses unquoted `1989-06-04 00:00:00` as `String` (which actually avoids the Java timezone bug, **unless** strict bug-for-bug YAML 1.1 timestamp compatibility is tested!). If full upstream parity is required, detect unquoted YAML 1.1 timestamps (`YYYY-MM-DD[ T]HH:MM:SS...`), parse as UTC instant, and format via `chrono::Local` `"%Y-%m-%d %H:%M:%S"` (`ConfigParser.java:190-198`). |
| Insertion-ordered maps | `indexmap` (`2.x`) | Preserves `JSONObject` / `LinkedHashMap` insertion order during `Configuration` tree operations and `filterJobConfiguration` serialization. |
| Placeholder regex | `regex` (`1.x`) | Compile `r"(?-u)(\$)\{?(\w+)\}?"` (ASCII mode `(?-u)` MUST be enabled so `\w` matches strictly `[a-zA-Z0-9_]`, matching Java `Pattern.compile("(\\$)\\{?(\\w+)\\}?")` without `UNICODE_CHARACTER_CLASS`, `StrUtil.java:44`). |
| Password crypto (`EncryptUtil`) | `aes-gcm` (`0.10`), `pbkdf2` (`0.12`), `sha2` (`0.10`), `base64` (`0.22`) | `pbkdf2_hmac::<Sha512>(SECRET_KEY.as_bytes(), SALT, 40_000, &mut key_16_bytes)` + `Aes128Gcm::new(&key)` + `Nonce::from_slice(&SECRET_KEY.as_bytes()[0..12])` + `base64::engine::general_purpose::STANDARD` (`EncryptUtil.java:80-131`). |
| Remote HTTP job fetch | `ureq` (blocking) or `reqwest::blocking` | Implements `parse_job_file()` (`http://` / `https://` case-insensitive check, fail on HTTP `>= 400` without auto-redirect if matching `curl -sS -f`, `addax.sh:98-112`). |
| Error modeling | `thiserror` | Models `AddaxError { code: ErrorCode, message: String, cause: Option<...> }` matching `ErrorCode` (`1001`–`6003`, `ErrorCode.java:24-55`) and `AddaxException` (`AddaxException.java:28-111`). |

### 6.2 Upstream `ErrorCode` Registry (`core/src/main/java/com/wgzhao/addax/core/spi/ErrorCode.java:24-55`)

| Enum Constant | Code | Description |
| --- | --- | --- |
| `REQUIRED_VALUE` | `"1001"` | `"Missing required parameters"` |
| `ILLEGAL_VALUE` | `"1002"` | `"Illegal parameter value"` |
| `CONFIG_ERROR` | `"1003"` | `"Configuration error"` |
| `PERMISSION_ERROR` | `"2001"` | `"Permission denied"` |
| `CONNECT_ERROR` | `"2002"` | `"Connection error"` |
| `LOGIN_ERROR` | `"2003"` | `"Login error"` |
| `CONVERT_NOT_SUPPORT` | `"3001"` | `"Unsupported data type conversion"` |
| `NOT_SUPPORT_TYPE` | `"3002"` | `"Unsupported data type"` |
| `CONVERT_OVER_FLOW` | `"3003"` | `"Data type conversion overflow"` |
| `ENCODING_ERROR` | `"3004"` | `"Encoding error"` |
| `EXECUTE_FAIL` | `"4002"` | `"Execution failed"` |
| `IO_ERROR` | `"4003"` | `"IO error"` |
| `RUNTIME_ERROR` | `"5001"` | `"Runtime error"` |
| `SHUT_DOWN_TASK` | `"5003"` | `"Task shutdown"` |
| `WAIT_TIME_EXCEED` | `"5004"` | `"Wait time exceeded"` |
| `TASK_HUNG_EXPIRED` | `"5005"` | `"Task hung expired"` |
| `PLUGIN_INSTALL_ERROR` | `"6001"` | `"Plugins installation error"` |
| `PLUGIN_INIT_ERROR` | `"6002"` | `"Plugins initialization error"` |
| `OVER_LIMIT_ERROR` | `"6003"` | `"Over limit error"` |

*(Note: `AddaxException.getMessage()` returns **only** `errorMessage` — it does **not** automatically prepend `errorCode.toString()` unless the caller formats it; when `Engine.main` logs an uncaught `AddaxException`, `e.printStackTrace()` prints `com.wgzhao.addax.core.exception.AddaxException: <errorMessage>`, `AddaxException.java:36-40`, `Engine.java:178-183`, verified in `rust/app-cases/err-unknown-plugin.stdout:9`.)*

### 6.3 Top Semantic Traps Checklist for the Rust Port

1. **Unicode `\w` in Rust `regex` vs ASCII `\w` in Java `Pattern` (`StrUtil.java:44`)**:
   - Rust's `regex` crate makes `\w` Unicode-aware by default (`\p{Alphabetic}` etc.), whereas Java's `Pattern.compile("(\\$)\\{?(\\w+)\\}?")` matches ASCII `[a-zA-Z_0-9]` only. Always prefix `( ?-u )` in Rust! Also remember `.` and `-` are **not** matched, so `${foo.bar}` only probes `foo`, and `${enc:...}` probes `enc`.
2. **Static Plugin Registry vs Filesystem `plugin.json` Check (`ConfigParser.java:248-254`, `ADR-003`)**:
   - In pure-Rust `rdx` (where Wave 2 plugins are compiled in rather than sitting in `${ADDAX_HOME}/plugin/{reader,writer}/<name>/plugin.json`), `ConfigParser.parsePluginConfig` and `addax gen` (`-l`, `-r/-w` template stitching, `AddaxGen.readTemplate`) must still enforce the exact error message `"The plugin '<name>' has not installed yet"` (`PLUGIN_INIT_ERROR`, exit `2`) for unregistered plugins (`rust/app-cases/err-unknown-plugin.stdout:9`), and embed each built-in plugin's `plugin.json` and `plugin_job_template.json` metadata in the static registry (`addax.sh:208-249`, `ConfigParser.java:238-262`).
3. **Top-Level `-h` Exit Code `1` vs `gen -h` Exit Code `0` (`addax.sh:73,193`, `AddaxGen.java:148`)**:
   - `rdx -h` (and `rdx` with 0 args) prints help to **stdout** and exits **`1`** (`rust/app-cases/help.toml:3`), whereas `rdx gen -h` exits **`0`**. Using default `clap` `--help` behavior without override will return `0` on `rdx -h` and fail Wave 0 replay tests!
4. **macOS `/bin/sh` `-n Addax version: ` Quirk (`addax.sh:78`, `rust/app-cases/version.stdout:1-2`)**:
   - Recorded Wave 0 ground-truth on macOS captured `-n Addax version: \n6.5.2-SNAPSHOT\n` due to BSD `/bin/sh` `echo -n`. Check whether `rust-anything` test cases assert verbatim macOS wrapper stdout or whether an ADR normalizes `-v` output before `app lift`.
5. **Unquoted YAML Dates Shifting by Host Timezone (`ConfigParser.java:190-198`, `Configuration.java:133,150`)**:
   - Unquoted `1989-06-04 00:00:00` or `1989-06-04` in `.yaml`/`.yml` shifts from UTC to JVM local timezone via `SnakeYAML -> java.util.Date -> fastjson2`. In Rust, `serde_yaml_ng` keeps unquoted timestamps as raw strings by default (preventing silent data corruption, though differing from Java if a YAML test leaves a timestamp unquoted on a non-UTC host).
6. **`Configuration.remove(path)` Leaves a `null` Tombstone (`Configuration.java:677-686`)**:
   - `remove(path)` sets the slot to `null` rather than deleting the key or shifting list elements; `toJSON()` hides null map keys, while `getKeys()` still reports `path`.
7. **`getInt` vs `getLong`/`getDouble` Blank-String Asymmetry & Swapped Error Format Args (`Configuration.java:342,373-380,408-417,445-454`)**:
   - `getLong` and `getDouble` return `null` (or default) for blank strings `""` / `"   "`, whereas `getInt` throws `CONFIG_ERROR`. Error messages in `getBool`/`getInt`/`getLong`/`getDouble` place `path` in the first `[%s]` and value/exception message in the second `[%s]`.
8. **List-Level `merge(..., false)` Merges by Index, Not Whole-Array Replacement (`Configuration.java:694-711,752-754`)**:
   - Merging a 1-element user list over a 2-element default list retains element `[1]` from the default list.
9. **`filterSensitiveConfiguration` Misses String Arrays & Non-Strings (`Engine.java:94-105`)**:
   - Masking checks `Strings.CI.endsWith(flattenedPath, "password"|"accessKey"|"token")` + `instanceof String` on `job.content` only, using `"*****"` (5 asterisks) and `\t`-indented `beautify()` JSON with no space after `:`.
10. **Deterministic AES-128-GCM Nonce in `EncryptUtil` (`EncryptUtil.java:84,104,120-131`)**:
    - Never replace the fixed 12-byte nonce `b"F3M0PxSWod6c"` with a random nonce in `EncryptUtil::encrypt`, because `EncryptUtil::decrypt` hardcodes `b"F3M0PxSWod6c"` (`SECRET_KEY[0..12]`) and has no random IV prefix in the Base64 payload!
