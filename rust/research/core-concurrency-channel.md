# Primary-Source Specification: Addax Concurrency, Channel, Scheduler & ErrorLimit

> **Scope & Primary Source Tree**: Upstream Addax (`reference/Addax/core/src/main/{java/com/wgzhao/addax/core,conf,bin}`).  
> **Target Crate**: `rdx_core` (Wave 1 engine runtime: `engine`, `job`, `taskgroup`, `transport`, `statistics`, `error_limit`).  
> **Citation Convention**: All source paths below are relative to `reference/Addax/core/src/main/java/com/wgzhao/addax/core/` unless prefixed with `core/src/main/`. Every behavioral claim cites exact `file:line`.

---

## 1. Job Lifecycle & 1:1 Split Invariant

### 1.1 CLI Bootstrap & Configuration Merge Precedence (`Engine` & `ConfigParser`)

1. **Process Entry (`Engine.main`)**:
   - Emits the 6-line ASCII banner plus `:: Addax version ::    (v{})` (`Engine.java:164-170`), reading `version` from classpath `project.properties` (`Engine.java:145-155`).
   - Requires `args.length >= 2` (expects `-job <path>`); if `args.length < 2`, logs `need a job file` and calls `System.exit(1)` (`Engine.java:171-174`).
   - Invokes `Engine.entry(args)`; on normal return calls `System.exit(0)` (`Engine.java:185`), and on **any** `Throwable` formats the stack trace to `LOG.error` and calls `System.exit(2)` (`Engine.java:178-184`).
2. **Configuration Loading & Defaults Merge (`Engine.entry` → `ConfigParser.parse`)**:
   - Parses `-job <jobPath>` via Commons CLI (`Engine.java:116-123`) and calls `ConfigParser.parse(jobPath)` (`ConfigParser.java:75-103`).
   - `ConfigParser.parse` loads the job JSON or YAML (`.yaml`/`.yml` case-insensitive, `ConfigParser.java:170-212`), normalizes legacy array forms of `job.content` (taking index `0` and warning if `size() > 1`) and `connection`/`connection.jdbcUrl` (`ConfigParser.java:78, 115-156`), and validates required keys `job.content.{reader,writer}` and `job.content.{reader,writer}.{name,parameter}` (throwing `REQUIRED_VALUE` `"1001"` if missing, `ConfigParser.java:80, 269-287`).
   - Merges `${addax.home}/conf/core.json` with **`overwrite = false`** (`configuration.merge(ConfigParser.parseCoreConfig(), false)`, `ConfigParser.java:82, 158-168`, `util/container/CoreConstant.java:140`), so user keys in the job file take precedence over `core.json`, while `core.json` overrides hardcoded Java fallback literals in `JobConfig` and `Channel`.
   - Applies `entry.environment` map entries from `core.json` as JVM system properties (`ConfigParser.java:162-165`), then merges `plugin.json` descriptors for reader, writer, preHandler, and postHandler (`ConfigParser.java:83-101, 231-267`).
3. **Sensitive Configuration Masking & Validation**:
   - Logs `VMInfo.getVmInfo().toString()` at `DEBUG` (`Engine.java:126-129`), then logs `Engine.filterJobConfiguration(configuration)` at `INFO` (`Engine.java:76-105, 131`): clones `job`, walks all keys under `job.content`, and replaces any `String` value whose key ends case-insensitively with `"password"`, `"accessKey"`, or `"token"` with `"*****"`.
   - Calls `ConfigurationValidate.doValidate(configuration)` (currently an empty stub after `Validate.isTrue(allConfig != null, "")`, `util/ConfigurationValidate.java:29-51`), binds `ColumnCast.bind(allConf)` and `LoadUtil.bind(allConf)`, and runs `new JobContainer(allConf).start()` (`Engine.java:55-68, 135-137`).

### 1.2 Full `JobContainer.start()` Lifecycle Ordering

`JobContainer` (`job/JobContainer.java:75-202`) constructs `JobConfig` and a job-level `ErrorRecordChecker(jobConfig.getErrorLimitRecord(), jobConfig.getErrorLimitPercentage())` (`job/JobContainer.java:97-103`).

```text
Normal Run (job.setting.dryRun == false, default):
  validatePlugins()
    -> preHandle()
    -> init()          [Reader.Job.init()    -> Writer.Job.init()]
    -> prepare()       [Reader.Job.prepare() -> Writer.Job.prepare()]
    -> split()         [adjustChannelNumber() -> Reader.Job.split(advice) -> Writer.Job.split(readerCount) -> 1:1 merge]
    -> schedule()      [min(needChannel, tasks) -> JobAssignUtil.assignFairly -> StandAloneScheduler.schedule -> checkLimit()]
    -> post()          [Writer.Job.post()    -> Reader.Job.post()]      <-- REVERSE ORDER
    -> postHandle()
    -> finally:
         destroy()     [Writer.Job.destroy() -> Reader.Job.destroy()]   <-- REVERSE ORDER
         if (!isDryRun && !hasException): VMInfo.getDelta(false) + logStatistics()

Dry-Run Mode (job.setting.dryRun == true):
  validatePlugins()
    -> jobConfig.markDryRun()  [sets job.content.{reader,writer}.parameter.dryRun = true]
    -> ensure StandAloneJobContainerCommunicator
    -> init()          [Reader.Job.init()    -> Writer.Job.init()]
    -> preCheck()      [preCheckInit() -> adjustChannelNumber() -> clamp <=0 to 1 -> Reader.Job.preCheck() -> Writer.Job.preCheck()]
    -> finally:
         destroy()     [Writer.Job.destroy() -> Reader.Job.destroy()]
         (logStatistics() is skipped because isDryRun == true)
```

Exact stage semantics and ordering invariants:

| Phase | Method & Lines | Exact Ordering & Behavioral Invariants |
| --- | --- | --- |
| **0. Validate** | `validatePlugins()` (`job/JobContainer.java:120, 277-295`) | Runs before `dryRun` branching. Validates entry classes for `Reader`, `Writer`, optional `preHandler`, optional `postHandler` (converting `pluginType.toUpperCase()` to `PluginType`; invalid enum throws `CONFIG_ERROR` `"1003"` at `job/JobContainer.java:301-311`), plus `TransformerUtil.validateTransformers(jobConfig.getTransformers())` (`job/JobContainer.java:294`). |
| **Dry-Run** | `preCheck()` (`job/JobContainer.java:121-131, 204-250`) | Checked via `job.setting.dryRun` (default `false`, `config/JobConfig.java:76-79`). Calls `markDryRun()` before `init()` (`config/JobConfig.java:85-89`), ensures communicator is non-null, runs `init()`, renames thread `"job-0"`, re-attaches `DefaultJobPluginCollector`, runs `adjustChannelNumber()` (clamping `<= 0` to `1`), then `jobReader.preCheck()` → `jobWriter.preCheck()`, and logs `"Pre-check passed"`. |
| **1. `preHandle`** | `preHandle()` (`job/JobContainer.java:133-136, 313-338`) | Before running, snapshots `userConf = configuration.clone()` (`job/JobContainer.java:133`). No-op if `job.preHandler.pluginType` is empty. Otherwise loads `AbstractJobPlugin`, attaches `DefaultJobPluginCollector(this.getContainerCommunicator())`, invokes `handler.preHandler(configuration)` (mutating live `configuration` in-place), and logs `"After PreHandler: \n{}\n"`. **Subtlety**: `containerCommunicator` is still `null` until `schedule()` (`job/JobContainer.java:497`), so calling `jobPluginCollector.getMessage()` during `preHandle`, `init`, `prepare`, or `split` would NPE (`statistics/plugin/DefaultJobPluginCollector.java:38-51`). |
| **2. `init`** | `init()` (`job/JobContainer.java:138, 255-263, 630-678`) | Renames current thread `"job-0"`. **Reader MUST initialize before Writer**: `initJobReader` sets `pluginJobConf = reader.parameter`, `peerPluginJobConf = writer.parameter`, `jobPluginCollector`, and calls `jobReader.init()`. `initJobWriter` sets `pluginJobConf = writer.parameter`, `peerPluginJobConf = reader.parameter`, **`peerPluginName = readerPluginName`** (only Writer receives `peerPluginName`, `job/JobContainer.java:671`), `jobPluginCollector`, and calls `jobWriter.init()`. |
| **3. `prepare`** | `prepare()` (`job/JobContainer.java:140, 265-269, 680-702`) | **Reader before Writer**: `jobReader.prepare()` → `jobWriter.prepare()`. |
| **4. `split`** | `split()` (`job/JobContainer.java:142, 371-397`) | Calls `adjustChannelNumber()`, clamps `needChannelNumber <= 0` to `1`, splits Reader with `adviceNumber = needChannelNumber`, splits Writer with `mandatoryNumber = readerTaskConfigs.size()`, merges 1:1 into `core.container.taskConfigs`, and stores `this.totalStage = contentConfig.size()`. |
| **5. `schedule`** | `schedule()` (`job/JobContainer.java:144, 455-493`) | Clamps `needChannelNumber = Math.min(needChannelNumber, taskNumber)`, assigns tasks via `JobAssignUtil.assignFairly`, initializes `StandAloneJobContainerCommunicator` + `StandAloneScheduler`, executes `scheduler.schedule(taskGroupConfigs)` bracketed by `startTransferTimeStamp` and `endTransferTimeStamp`, and runs `checkLimit()` (`job/JobContainer.java:492`). |
| **6. `post`** | `post()` (`job/JobContainer.java:146, 503-507, 766-788`) | **Writer before Reader (reverse of `init`/`prepare`)**: `jobWriter.post()` → `jobReader.post()`. At this point `containerCommunicator` is live, so plugins can read task messages via `getJobPluginCollector().getMessage()`. |
| **7. `postHandle`** | `postHandle()` (`job/JobContainer.java:149, 340-363`) | No-op if `job.postHandler.pluginType` is empty. Otherwise loads handler plugin, attaches `DefaultJobPluginCollector`, and invokes `handler.postHandler(configuration)`. |
| **8. `destroy`** | `destroy()` (`job/JobContainer.java:157-161, 193, 509-519`) | Always runs in `finally` (and explicitly in `catch (OutOfMemoryError)` before rethrowing; idempotent because references are nulled at lines `513` and `517`). **Writer destroyed before Reader**: `jobWriter.destroy()` → `jobReader.destroy()`. Note: unlike `init`/`prepare`/`split`/`post`, `destroy()` does **not** swap the thread's context `ClassLoader`. |

**Exception Handling in `JobContainer.start()`**:
- `catch (OutOfMemoryError e)` (`job/JobContainer.java:157-162`): sets `hasException = true`, runs `this.destroy()`, and rethrows `e` without reporting statistics.
- `catch (RuntimeException e)` (`job/JobContainer.java:163-190`): sets `hasException = true`, lazily initializes `StandAloneJobContainerCommunicator` if failure occurred before `schedule()`, collects `Communication`, calls `communication.recordFailure(e)` and `communication.setTimestamp(this.endTimeStamp)` (note: `this.endTimeStamp` is still `0L` here because `this.endTimeStamp = System.currentTimeMillis()` runs in `finally` at line `194`!), builds a delta report against `startTransferTimeStamp`, logs the snapshot via `report(reportCommunication)`, and throws `AddaxException.asAddaxException(RUNTIME_ERROR, e)`. Because `AddaxException.asAddaxException(ErrorCode, Throwable)` returns `cause` untouched if `cause instanceof AddaxException` (`exception/AddaxException.java:65-70`), the original `ErrorCode` is preserved.

### 1.3 The 1:1 Reader/Writer Split Invariant & Exact Error Codes

Addax enforces a strict 1:1 pairing between reader task slices and writer task slices (`job/JobContainer.java:378-396, 704-764`):

1. **Reader Split (`doReaderSplit(int adviceNumber)`)** (`job/JobContainer.java:704-719`):
   - Calls `jobReader.split(this.needChannelNumber)`. (`adviceNumber` is advisory; the reader plugin decides actual slice count `T_r`, `spi/Reader.java:35-53`.)
   - If `readerSlicesConfigs == null || readerSlicesConfigs.isEmpty()`, throws:
     - ErrorCode: **`ErrorCode.EXECUTE_FAIL` (`"4002"`)** (`spi/ErrorCode.java:43`)
     - Message: `"The number of tasks divided by the reader's job cannot be less than or equal to zero"` (`job/JobContainer.java:709-711`).
2. **Writer Split (`doWriterSplit(int readerTaskNumber)`)** (`job/JobContainer.java:721-736`):
   - Calls `jobWriter.split(taskNumber)` passing **`taskNumber = readerTaskConfigs.size()`** (NOT `needChannelNumber`!, `job/JobContainer.java:379-380`, `spi/Writer.java:35-41`).
   - If `writerSlicesConfigs == null || writerSlicesConfigs.isEmpty()`, throws:
     - ErrorCode: **`ErrorCode.EXECUTE_FAIL` (`"4002"`)**
     - Message: `"The number of tasks divided by the writer's job cannot be less than or equal to zero"` (`job/JobContainer.java:726-728`).
3. **1:1 Count Match Check (`mergeReaderAndWriterTaskConfigs`)** (`job/JobContainer.java:741-764`):
   - Checks `if (readerTasksConfigs.size() != writerTasksConfigs.size())` (`job/JobContainer.java:746`):
     - ErrorCode: **`ErrorCode.CONFIG_ERROR` (`"1003"`)** (`spi/ErrorCode.java:29`)
     - Exact formatted message (`job/JobContainer.java:747-751`):
       ```text
       Number of reader tasks (%d) does not match writer tasks (%d)
       ```
   - Pairs slices strictly by index `i = 0 .. N - 1` via `TaskConfig.create(i, readerPluginName, readerTasksConfigs.get(i), writerPluginName, writerTasksConfigs.get(i), transformerConfigs)` (`job/JobContainer.java:755-760`, `config/TaskConfig.java:63-78`), assigning sequential **`taskId = i`** (`0..N-1`) and storing under internal key `core.container.taskConfigs` (`config/JobConfig.java:176-180`, `util/container/CoreConstant.java:50`).
   - Note: Although the comment on `split()` mentions *"optionally shuffle to avoid long-tail effects"* (`job/JobContainer.java:369`), `split()` itself performs **no** shuffling; shuffling occurs in `JobAssignUtil.assignFairly()` (`container/util/JobAssignUtil.java:76`).

---

## 2. Concurrency & Channel Calculation

### 2.1 Initial `needChannelNumber` Calculation (`JobContainer.adjustChannelNumber`)

`adjustChannelNumber()` (`job/JobContainer.java:399-450`) computes desired concurrency `needChannelNumber` using strict three-tier priority: **(Byte Limit ⊓ Record Limit) → fallback to Channel Count**.

1. **Tier 1A — Global Byte Speed (`job.setting.speed.byte`)** (`job/JobContainer.java:404-420`, `config/JobConfig.java:92-95`):
   - Active iff `byteSpeedLimit != null && byteSpeedLimit > 0`.
   - Reads per-channel byte limit `core.transport.channel.speed.byte` (`config/JobConfig.java:257-260`).
   - If `channelLimitedByteSpeed == null || channelLimitedByteSpeed <= 0`, throws **`ErrorCode.CONFIG_ERROR` (`"1003"`)**:
     `"Under the condition of total bps limit, the bps value of a single channel cannot be empty or non-positive"` (`job/JobContainer.java:410-415`).
   - Formula:
     $$\text{needChannelNumberByByte} = \max\!\left(1,\; \left\lfloor \frac{\text{job.setting.speed.byte}}{\text{core.transport.channel.speed.byte}} \right\rfloor\right)$$
     (implemented via Java `(int) (globalLimitedByteSpeed / channelLimitedByteSpeed)`, clamped to `1` if `<= 0`, `job/JobContainer.java:417-418`).
2. **Tier 1B — Global Record Speed (`job.setting.speed.record`)** (`job/JobContainer.java:422-435`, `config/JobConfig.java:98-101`):
   - Active iff `recordSpeedLimit != null && recordSpeedLimit > 0`.
   - Reads per-channel record limit `core.transport.channel.speed.record` (`config/JobConfig.java:263-266`).
   - If `channelLimitedRecordSpeed == null || channelLimitedRecordSpeed <= 0`, throws **`ErrorCode.CONFIG_ERROR` (`"1003"`)**:
     `"Under the condition of total tps limit, the tps value of a single channel cannot be empty or non-positive"` (`job/JobContainer.java:426-430`).
   - Formula:
     $$\text{needChannelNumberByRecord} = \max\!\left(1,\; \left\lfloor \frac{\text{job.setting.speed.record}}{\text{core.transport.channel.speed.record}} \right\rfloor\right)$$
     (`job/JobContainer.java:432-433`).
3. **Minimum of Active Rate Limits** (`job/JobContainer.java:401-402, 437-442`):
   - Both `needChannelNumberByByte` and `needChannelNumberByRecord` start at `Integer.MAX_VALUE`.
   - `this.needChannelNumber = Math.min(needChannelNumberByByte, needChannelNumberByRecord)`.
   - If `this.needChannelNumber < Integer.MAX_VALUE` (i.e., either byte or record limit was positive), **`adjustChannelNumber()` returns immediately** (`job/JobContainer.java:440-442`), completely ignoring `job.setting.speed.channel`.
4. **Tier 2 — Explicit Channel Count Fallback (`job.setting.speed.channel`)** (`job/JobContainer.java:444-449`, `config/JobConfig.java:104-107`):
   - Reached only when neither `speed.byte > 0` nor `speed.record > 0`.
   - Reads `job.setting.speed.channel` (default `1` in `JobConfig.getSpeedChannel()`); if `<= 0`, clamps to `1` (`job/JobContainer.java:445-447`).

> **Critical `conf/core.json` Trap & Per-Channel Throttling Behavior**:
> 1. In `core/src/main/conf/core.json:25-28`, `core.transport.channel.speed.byte` and `core.transport.channel.speed.record` are both set to **`-1`** (unlike `Channel.java:71-72`'s raw fallback of `1048576` B/s and `10000` rec/s when `core.json` is absent). Consequently, in normal CLI execution (where `ConfigParser.parse` merges `core.json`), setting `job.setting.speed.byte > 0` (or `speed.record > 0`) **without** also specifying `core.transport.channel.speed.byte > 0` (or `speed.record > 0`) immediately fails with `CONFIG_ERROR` (`"1003"`).
> 2. `adjustChannelNumber()` **never mutates** `core.transport.channel.speed.{byte,record}`. Each `Channel` enforces only its configured per-channel `core.transport.channel.speed.{byte,record}` (`transport/channel/Channel.java:71-72`). If `job.setting.speed.byte = 5_000_000` and `core.transport.channel.speed.byte = 2_000_000`, Addax spawns `5 / 2 = 2` channels (capping aggregate throughput at `4_000_000` B/s); if `job.setting.speed.byte = 1_000_000` and `core.transport.channel.speed.byte = 2_000_000`, Addax spawns `max(1, 0) = 1` channel running at `2_000_000` B/s.

### 2.2 Post-Split Truncation & `TaskGroup` Count Formula (`JobContainer.schedule`)

In `JobContainer.schedule()` (`job/JobContainer.java:455-473`):
1. `channelsPerTaskGroup`: reads `core.container.taskGroup.channel` (`config/JobConfig.java:204-207`), defaulting to **`5`** if `null` (`job/JobContainer.java:461-462`, also `5` in `core/src/main/conf/core.json:40`).
2. **Truncation to actual task count**:
   $$\text{effectiveChannels} = \min(\text{needChannelNumber},\; \text{taskNumber})$$
   where `taskNumber = jobConfig.getTaskConfigs().size()` (`job/JobContainer.java:463-465`). Also updates `PerfTrace.getInstance().setChannelNumber(needChannelNumber)` (`job/JobContainer.java:466`).
3. **`TaskGroup` Count Formula** (`container/util/JobAssignUtil.java:57-61`):
   - Validates `channelNumber > 0 && channelsPerTaskGroup > 0` (throwing `IllegalArgumentException` via `Validate.isTrue` if non-positive).
   - Computes:
     $$\text{taskGroupNumber} = \left\lceil \frac{\text{effectiveChannels}}{\text{channelsPerTaskGroup}} \right\rceil = \frac{\text{effectiveChannels} + \text{channelsPerTaskGroup} - 1}{\text{channelsPerTaskGroup}}$$
     (`(int) Math.ceil(1.0 * channelNumber / channelsPerTaskGroup)` at `container/util/JobAssignUtil.java:61`).

### 2.3 `JobAssignUtil.assignFairly` Load-Balanced Assignment & Channel Quota Distribution

`JobAssignUtil.assignFairly(jobConfig, channelNumber, channelsPerTaskGroup)` (`container/util/JobAssignUtil.java:50-86`) distributes `taskNumber` tasks and `channelNumber` channels across `taskGroupNumber` groups in four steps:

1. **Resource-Mark Detection & Unmarked Random Shuffle** (`container/util/JobAssignUtil.java:63-77`):
   - Inspects **only task index `0`** (`contentConfig.get(0)`) for `reader.parameter.loadBalanceResourceMark` or `writer.parameter.loadBalanceResourceMark` (`config/TaskConfig.java:151-159`).
   - If **both** are blank/null on task `0`:
     - Plants `"aFakeResourceMarkForLoadBalance"` into `reader.parameter.loadBalanceResourceMark` on every element of its local `contentConfig` view (`container/util/JobAssignUtil.java:72-74`).
     - Shuffles `contentConfig` in-place via `Collections.shuffle(contentConfig, new SecureRandom())` (`container/util/JobAssignUtil.java:76`).
   - **Subtle Clone Invariant**: `JobConfig.getTaskConfigs()` returns cloned `TaskConfig` wrappers on each call (`config/JobConfig.java:164-173`). Therefore, `doAssign()`'s fresh call `jobConfiguration.getTaskConfigs()` (`container/util/JobAssignUtil.java:170`) remains ordered `0 .. N-1` by `taskId` (and does not carry `"aFakeResourceMarkForLoadBalance"`), while `resourceMarkAndTaskIdMap` holds the shuffled `taskId` sequence — so `contentConfig.get(taskId)` (`container/util/JobAssignUtil.java:198`) indexes cleanly by `taskId` without double-permuting. (Invariant: `doAssign` assumes `taskId` equals the task's position in `jobConfiguration.getTaskConfigs()`, which is guaranteed by `JobContainer.java:755-760`.)
2. **Reader vs. Writer Resource-Mark Selection (`parseAndGetResourceMarkAndTaskIdMap`)** (`container/util/JobAssignUtil.java:119-145`):
   - Iterates `contentConfig` in order, grouping `taskId`s into two `LinkedHashMap<String, ArrayDeque<Integer>>` maps: one keyed by `readerResourceMark` and one keyed by `writerResourceMark` (`LinkedHashMap` preserves first-seen bucket order and allows a `null` key if one side is unmarked).
   - Selects the side with **more distinct resource buckets**, breaking ties in favor of **Reader**:
     `if (readerMap.size() >= writerMap.size()) return readerMap; else return writerMap;` (`container/util/JobAssignUtil.java:138-144`).
3. **Column-Major Round-Robin Task Striping (`doAssign`)** (`container/util/JobAssignUtil.java:168-212`):
   - Let $R = [r_0, r_1, \dots, r_{m-1}]$ be the resource keys in `LinkedHashMap` insertion order, and $L_{\max} = \max_k |Q(r_k)|$.
   - Maintains a single monotonic `taskGroupIndex = 0`:
     ```text
     for round i in 0 .. L_max:
       for resourceMark in R:
         if !Q(resourceMark).isEmpty():
           taskId = Q(resourceMark).pollFirst()
           taskGroup[taskGroupIndex % taskGroupNumber].push(originalTasks[taskId])
           taskGroupIndex += 1
     ```
   - Properties:
     - Tasks belonging to the same database/host (`resourceMark`) are striped across consecutive `taskGroup`s rather than concentrated in one group.
     - Total tasks assigned per `taskGroup` differ by at most `1` ($\lfloor T / G \rfloor$ or $\lceil T / G \rceil$).
     - Deep-copies `jobConfiguration` once into a template without `core.container.taskConfigs`, then clones per group `i = 0 .. G - 1`, setting `core.container.taskConfigs` and `core.container.taskGroup.id = i` (`container/util/JobAssignUtil.java:172-173, 203-210`).
4. **Fair Channel Quota Distribution (`adjustChannelNumPerTaskGroup`)** (`container/util/JobAssignUtil.java:94-110`):
   - Given `avg = channelNumber / taskGroupNumber` and `rem = channelNumber % taskGroupNumber`:
     - TaskGroups `0 .. rem - 1` receive `core.container.taskGroup.channel = avg + 1`.
     - TaskGroups `rem .. taskGroupNumber - 1` receive `core.container.taskGroup.channel = avg`.
   - Invariant: $\sum_{g=0}^{G-1} \text{channel}(g) = \text{effectiveChannels}$, and because `effectiveChannels <= taskNumber` and tasks are round-robin assigned (`taskGroup 0 .. T%G - 1` get $\lceil T/G \rceil$ tasks), no `TaskGroup` receives more channels than assigned tasks.

---

## 3. Task Execution, Writer-Starts-First, Retries & Failover

### 3.1 Three-Tier Threading Model & Event-Driven Wakeups

Addax executes a standalone job across three thread tiers:

1. **Scheduler Thread (`"job-0"`) + TaskGroup Pool (`StandAloneScheduler`)** (`job/scheduler/StandAloneScheduler.java:48-186`):
   - Registers one `Communication` per `taskGroupId` in `StandAloneJobContainerCommunicator` (`StandAloneScheduler.java:78-80`), then creates `Executors.newFixedThreadPool(configurations.size())` and a job-wide `AtomicLong jobErrorRecordCounter = new AtomicLong(0L)` shared across all `TaskGroupContainer`s (`StandAloneScheduler.java:151-169`).
   - Wraps each `TaskGroupContainer` in `TaskGroupContainerRunner` (`Thread.currentThread().setName("taskGroup-%d")`, `taskgroup/runner/TaskGroupContainerRunner.java:41`), releasing `taskGroupSignal` (`Semaphore(0)`) in `finally` whenever any `TaskGroupContainer` exits (`StandAloneScheduler.java:159-167`), then calls `executorService.shutdown()` (`line 169`).
   - Monitoring loop polls `containerCommunicator.collect()`, emits periodic reports when `now - lastReportTimeStamp > jobReportIntervalInMillSec` (`core.container.job.reportInterval`: **`10000` ms in `core.json:36`**, fallback `30000` ms in `config/JobConfig.java:224-227`), checks `errorLimit`, exits on `State.SUCCEEDED`, calls `dealFailedStat` on `State.FAILED`, and waits via `taskGroupSignal.tryAcquire(jobSleepIntervalInMillSec, MILLISECONDS)` (`core.container.job.sleepInterval`: **`3000` ms in `core.json:37`**, fallback `10000` ms in `config/JobConfig.java:229-232`; `StandAloneScheduler.java:86-147`).
2. **TaskGroup Scheduling Loop (`"taskGroup-<tgId>"`, `TaskGroupContainer.start`)** (`taskgroup/TaskGroupContainer.java:148-360`):
   - Registers per-task `Communication` objects in `StandaloneTGContainerCommunicator` (`TaskGroupContainer.java:180`), maintains pending `taskQueue` (`ArrayList<TaskConfig>`), active `runTasks` (`ArrayList<TaskExecutor>`, capacity `channelNumber`, default fallback `1` if unset at `line 161`), `taskFailedExecutorMap`, and `taskStartTimeMap`.
   - Event loop cadence: woken immediately when a worker finishes via `taskCompletionSignal` (`Semaphore(0)`, `TaskGroupContainer.java:85, 333, 546`) or every `core.container.taskGroup.sleepInterval` (default **`100` ms**, `config/JobConfig.java:214-217`, absent from `core.json`).
   - Publishes aggregated group `Communication` to `LocalTGCommunicationManager` whenever `now - lastReportTimeStamp > reportIntervalInMillSec` (`core.container.taskGroup.reportInterval`, default **`10000` ms**, `config/JobConfig.java:219-222`; note `lastReportTimeStamp` starts at `0`, so the first tick always reports immediately, `TaskGroupContainer.java:190, 317-327`), and also checks `TaskMonitor.report(...)` for hung tasks (`48 hours` = `172_800_000` ms without `totalReadRecords` increasing → `ErrorCode.TASK_HUNG_EXPIRED` `"5005"`, `taskgroup/TaskMonitor.java:84-103`).
3. **Attempt Worker Pool (`TaskExecutor`)** (`taskgroup/TaskGroupContainer.java:458-684`):
   - Instantiates one `Channel` (`core.transport.channel.class`, default `MemoryChannel`, `config/JobConfig.java:251-254`), binds `taskCommunication`, builds `List<TransformerExecution>`, creates `WriterRunner` and `ReaderRunner` (attaching shared `errorRecordChecker` and `errorRecordCounter` to both `AbstractTaskPluginCollector` instances, `TaskGroupContainer.java:563-564, 583-584`), and allocates a dedicated 2-thread `Executors.newFixedThreadPool(2)` (`workerExecutor`, `TaskGroupContainer.java:517`).
   - Uses `BufferedRecordTransformerExchanger` as the reader's `RecordSender` iff `transformerInfoExecs` is non-empty, else `BufferedRecordExchanger`; the writer's `RecordReceiver` is always `BufferedRecordExchanger` (`TaskGroupContainer.java:566-573, 585`).

### 3.2 Writer-Starts-First & Asymmetric Completion Semantics

In `TaskExecutor.doStart()` (`taskgroup/TaskGroupContainer.java:520-528`):
```java
this.workerExecutor.execute(newWorker(this.writerRunner, "writer", this.writerClassLoader));
this.workerExecutor.execute(newWorker(this.readerRunner, "reader", this.readerClassLoader));
this.workerExecutor.shutdown();
```
- **Thread Naming**: `"writer-<taskGroupId>-<taskId>"` and `"reader-<taskGroupId>-<taskId>"` (`taskgroup/TaskGroupContainer.java:537`).
- **Writer-Starts-First**: The writer is submitted to the 2-thread pool first so its consumer loop can initialize and prepare to drain `Channel` before the reader begins pushing batches (`taskgroup/TaskGroupContainer.java:522-524`).
- **Runner Internal Lifecycles**:
  - `ReaderRunner.run()` (`taskgroup/runner/ReaderRunner.java:63-122`):
    `taskReader.init()` → `taskReader.prepare()` → `taskReader.startRead(recordSender)` → **`recordSender.terminate()`** → `taskReader.post()` → `finally { super.destroy(); }` (catching `Throwable e` → `super.markFail(e)`).
  - `WriterRunner.run()` (`taskgroup/runner/WriterRunner.java:52-100`):
    `taskWriter.init()` → `taskWriter.prepare()` → `taskWriter.startWrite(recordReceiver)` → `taskWriter.post()` → **`super.markSuccess()`** (`line 88`) → `finally { super.destroy(); }` (catching `Throwable e` → `super.markFail(e)`).

> **Asymmetric `markSuccess()` Invariant & Upstream Teardown Race (Important for Rust Port)**:
> 1. **`ReaderRunner` never calls `markSuccess()`**; only `WriterRunner` calls `super.markSuccess()` after `startWrite` (which normally blocks until `TerminateRecord` arrives from `recordSender.terminate()`) and `taskWriter.post()` complete (`WriterRunner.java:83-88`).
> 2. If `ReaderRunner` fails before `recordSender.terminate()`, `ReaderRunner` calls `markFail(e)` (`Communication` transitions to `FAILED`, so `isFinished() == true`) and exits, releasing `taskCompletionSignal` (`TaskGroupContainer.java:545-547`). `TaskGroupContainer` immediately detects `State.FAILED` without waiting for the still-blocked `WriterRunner`, and interrupts/clears the channel via `shutdown()` (`TaskGroupContainer.java:220, 352`).
> 3. **Subtle Upstream Race**: `WriterRunner` calls `super.markSuccess()` at `WriterRunner.java:88` *before* `WriterRunner`'s `finally { destroy(); }` finishes and potentially *while* `ReaderRunner.post()` / `ReaderRunner.destroy()` is still running (since `recordSender.terminate()` happens *before* `taskReader.post()` at `ReaderRunner.java:91-99`!). Because `TaskGroupContainer` removes `taskExecutor` from `runTasks` as soon as `taskCommunication.isFinished()` is true (`TaskGroupContainer.java:202-205`), `runTasks` becomes empty before `workerExecutor.isTerminated()` is true, allowing `isAllTaskDone(runTasks)` (`line 309`) to vacuously pass on an empty `runTasks` list! In Rust, a task attempt MUST join **both** reader and writer threads (waiting for `ReaderTask::post`/`destroy` and `WriterTask::destroy` to complete) before treating a succeeded attempt as retired.

### 3.3 Failover Eligibility, `maxRetryTimes`, Cooling Interval & Termination Wait Budget

Configuration keys and defaults (`config/JobConfig.java:234-247`; none of these three keys appear in `conf/core.json`):
- `core.container.task.failOver.maxRetryTimes`: default **`1`** (`int`).
- `core.container.task.failOver.retryIntervalInMsec`: default **`10000`** ms (`long`, 10s).
- `core.container.task.failOver.maxWaitInMsec`: default **`60000`** ms (`long`, 60s).

1. **Eligibility Predicate** (`taskgroup/TaskGroupContainer.java:211-230`):
   When `taskCommunication.getState() == State.FAILED`, `TaskGroupContainer` stores `taskExecutor` in `taskFailedExecutorMap` and retries **iff all three conditions hold**:
   - **`!isOverLimitError(taskCommunication.getThrowable())`** (`taskgroup/TaskGroupContainer.java:217, 444-452`): traverses the entire `Throwable.getCause()` chain; any `AddaxException` with `ErrorCode.OVER_LIMIT_ERROR` (`"6003"` — dirty-record limit breach or single record exceeding `byteCapacity`) is deterministic and **never retried**.
   - **`taskExecutor.supportFailOver()`** (`taskgroup/TaskGroupContainer.java:218, 630-633`): delegates to `Writer.Task.supportFailOver()`, whose base implementation returns **`false`** (`spi/Writer.java:50`). `Reader.Task` is not consulted.
   - **`taskExecutor.getAttemptCount() < taskMaxRetryTimes`** (`taskgroup/TaskGroupContainer.java:219`): **`attemptCount` is 1-based** (`int attemptCount = 1` on initial run, `lastExecutor.getAttemptCount() + 1` on retry, `TaskGroupContainer.java:263, 266`). Therefore:
     - `maxRetryTimes = 1` (default) → **1 total attempt, 0 retries**.
     - `maxRetryTimes = K` ($K \ge 1$) → **at most $K$ total attempts ($K - 1$ retries)**.
2. **State Reset & Discarded Dirty-Count Rollback**:
   - On retry scheduling (`taskgroup/TaskGroupContainer.java:220-225`): calls `taskExecutor.shutdown()`, replaces `taskCommunicationMap[taskId]` with a brand-new `Communication()` via `taskGroupCommunicator.resetCommunication(taskId)` (`StandaloneTGContainerCommunicator.java:98-101`, wiping all read/write/error counters of the failed attempt), and appends `taskConfig` to the tail of `taskQueue`.
   - Once the failed attempt's `workerExecutor.isTerminated()` becomes `true`, `releaseDiscardedErrorCountIfShutdown()` (`taskgroup/TaskGroupContainer.java:253-257, 292, 671-683`) subtracts that failed attempt's `getTotalErrorRecords(taskCommunication)` from the shared job-wide `AtomicLong errorRecordCounter` (clamped at `0` via `Math.max(0L, current - discardedErrors)`), guarded by `errorCountReleased` so it executes at most once per failed attempt.
3. **Cooling Sleep & Bounded Termination Wait Budget** (`taskgroup/TaskGroupContainer.java:264-306`):
   - Anchored at `failedTime = lastExecutor.getFailureTime()`, which reads `taskCommunication.getTaskState().getChangedAt()` (`TaskGroupContainer.java:620-623`).
   - **Phase A — Retry Interval (`now - failedTime < taskRetryIntervalInMs`)** (`lines 269-271`): `continue`s past this task in `taskQueue` without blocking the loop, allowing other pending tasks to occupy available channels while this task cools down.
   - **Phase B — Old Attempt Still Alive (`!lastExecutor.isShutdown()`)** (`lines 272-288`):
     - A retry **must never start** while the previous attempt's threads are still alive (to prevent a non-interruptible writer plugin from writing concurrently with its own retry and duplicating rows).
     - If `now - failedTime > taskMaxWaitInMs` (note: `taskMaxWaitInMs` is measured from **`failedTime`**, inclusive of `taskRetryIntervalInMs`!): marks task communication failed with **`ErrorCode.WAIT_TIME_EXCEED` (`"5004"`)** (`"The task fail over wait timed out."`), reports taskGroup communication, and throws the `AddaxException` (`lines 273-279`).
     - Otherwise calls `lastExecutor.shutdownAndWait(Math.min(sleepIntervalInMillSec, taskMaxWaitInMs - (now - failedTime)))` (`awaitTermination` for up to `100` ms or remaining budget) and `continue`s (`lines 286-287`).
   - **Phase C — Launch Retry (`lastExecutor.isShutdown()`)** (`lines 289-305`): ensures `releaseDiscardedErrorCountIfShutdown()`, deep-clones `taskConfig` (`taskMaxRetryTimes > 1 ? taskConfig.copy() : taskConfig` at `line 296`), starts `new TaskExecutor(taskConfigForRun, attemptCount)`, registers with `TaskMonitor`, and removes `taskId` from `taskFailedExecutorMap`.

### 3.4 Shutdown Ordering & `InterruptedException` Propagation to Writer

1. **Per-Attempt Shutdown Ordering (`TaskExecutor.shutdown`)** (`taskgroup/TaskGroupContainer.java:635-642`):
   ```java
   writerRunner.shutdown();          // 1. receiver.shutdown = true; receiver.buffer.clear(); channel.clear()
   readerRunner.shutdown();          // 2. sender.shutdown = true;   sender.buffer.clear();   channel.clear()
   this.workerExecutor.shutdownNow(); // 3. Thread.interrupt() sent to both writer-* and reader-* threads
   ```
   - `BufferedRecordExchanger.shutdown()` (`transport/exchanger/BufferedRecordExchanger.java:195-205`, `BufferedRecordTransformerExchanger.java:199-209`) sets `volatile boolean shutdown = true`, clears the exchanger's local `buffer`, and calls `channel.clear()`.
   - `MemoryChannel.clear()` (`transport/channel/memory/MemoryChannel.java:66-79`) acquires `lock`, clears `ArrayBlockingQueue`, resets `memoryBytes.set(0)`, and signals `notInsufficient.signalAll()` (unblocking a producer waiting on capacity/bytes).
2. **How Cancellation Propagates to `WriterRunner` (and `ReaderRunner`)**:
   - **Case 1 — Writer (or Reader) is parked inside `MemoryChannel`**:
     - Note that `MemoryChannel.clear()` signals `notInsufficient.signalAll()` but does **not** signal `notEmpty.signalAll()` (`MemoryChannel.java:74`). Therefore, a writer parked in `doPullAll()` on `notEmpty.await(200L, MILLISECONDS)` (`MemoryChannel.java:159`) is woken immediately by step 3 (`workerExecutor.shutdownNow()` → `Thread.interrupt()`), throwing `InterruptedException`.
     - `MemoryChannel` catches `InterruptedException` in `doPush`, `doPushAll`, and `doPullAll`, releases `lock` only `if (lock.isHeldByCurrentThread())` (since `lock.lockInterruptibly()` can throw before acquiring the lock, `MemoryChannel.java:145-147, 171-173`), and calls `interrupted(e)` (`MemoryChannel.java:185-189`):
       ```java
       Thread.currentThread().interrupt(); // restores interrupt flag for plugin cleanup code
       return AddaxException.asAddaxException(RUNTIME_ERROR, cause); // ErrorCode "5001"
       ```
   - **Case 2 — Writer (or Reader) is executing plugin code outside `MemoryChannel`**:
     - On its next call to `getFromReader()`, `sendToWriter()`, `flush()`, or `terminate()`, the exchanger checks `if (shutdown)` first and immediately throws `AddaxException.asAddaxException(ErrorCode.SHUT_DOWN_TASK /* "5003" */, "")` (`BufferedRecordExchanger.java:120-122, 157-159, 169-171, 179-181`).
   - **Case 3 — Preserving the True Root Cause**:
     - When `ReaderRunner` fails first with cause $E_1$, `taskCommunication` is already `FAILED(E_1)`. When `shutdown()` subsequently interrupts `WriterRunner`, `WriterRunner` catches `RUNTIME_ERROR(InterruptedException)` (or `SHUT_DOWN_TASK`) $E_2$ and calls `super.markFail(E_2)` (`WriterRunner.java:90-92`). Because `TaskState.failed()` keeps `this.failure` when non-null (`meta/TaskState.java:100-104`), $E_1$ is preserved and $E_2$ is discarded, while `WriterRunner`'s `finally { super.destroy(); }` still executes (`WriterRunner.java:94-99`).
3. **Cross-TaskGroup Cascade on Job Failure**:
   - When any `TaskGroupContainer` fails (or `StandAloneScheduler` detects an `errorLimit` breach), `StandAloneScheduler.dealFailedStat` calls `taskGroupContainerExecutorService.shutdownNow()` (`StandAloneScheduler.java:172-177`).
   - Every sibling `taskGroup-*` thread wakes with `InterruptedException` in `taskCompletionSignal.tryAcquire(...)` (`TaskGroupContainer.java:333-342`), throws into `TaskGroupContainer.start()`'s outer `catch (Throwable e)` (`lines 348-359`), and invokes `shutdownAll(runTasks, taskFailedExecutorMap)` (`lines 365-373`), interrupting every running reader and writer worker thread across the entire job.

---

## 4. Channel Buffering & Rate Limiting

### 4.1 Configuration Parameters: `conf/core.json` vs. Java Class Fallbacks

Every transport parameter has **two** defaults in upstream Addax — the packaged `core/src/main/conf/core.json` (active in all `ConfigParser.parse` runs) and the Java literal fallback in `Channel` / `MemoryChannel` / `BufferedRecordExchanger` (active in unit/embedded runs without `core.json`):

| Config Key (`CoreConstant`) | `conf/core.json` Value | Java Class Fallback | Source Citations |
| --- | --- | --- | --- |
| `core.transport.channel.capacity` | **`512`** records | `2048` records (`<= 0` throws `IllegalArgumentException`) | `core/src/main/conf/core.json:30`, `transport/channel/Channel.java:70, 74-76` |
| `core.transport.channel.byteCapacity` | **`67108864`** (64 MiB) | `8388608` (8 MiB) | `core/src/main/conf/core.json:31`, `transport/channel/Channel.java:89`, `BufferedRecordExchanger.java:77-78` |
| `core.transport.channel.flowControlInterval` | **`20`** ms | `1000` ms | `core/src/main/conf/core.json:29`, `transport/channel/Channel.java:88` |
| `core.transport.channel.speed.byte` | **`-1`** (disabled) | `1048576` (1 MiB/s) | `core/src/main/conf/core.json:26`, `transport/channel/Channel.java:71` |
| `core.transport.channel.speed.record` | **`-1`** (disabled) | `10000` records/s | `core/src/main/conf/core.json:27`, `transport/channel/Channel.java:72` |
| `core.transport.exchanger.bufferSize` | *(not in `core.json`)* | **`32`** records | `transport/channel/memory/MemoryChannel.java:58`, `BufferedRecordExchanger.java:73` |
| `core.transport.record.class` | *(not in `core.json`)* | `...DefaultRecord` | `transport/exchanger/BufferedRecordExchanger.java:98-100` |

### 4.2 `getByteSize()` vs. `getMemorySize()` Accounting Split

`DefaultRecord` tracks two distinct byte metrics (`transport/record/DefaultRecord.java:48-51, 108-153`, `util/ClassSize.java:50-65`):
- **`getByteSize()` (Payload Bytes)**: $\sum_{c \neq \text{null}} c.\text{getByteSize}()$. Used exclusively for **throughput statistics** (`readSucceedBytes`, `readFailedBytes`, `writeReceivedBytes`, `writeFailedBytes`) and **`byteSpeed` rate limiting** (`transport/channel/Channel.java:134, 157-164, 192-196, 226-243`).
- **`getMemorySize()` (Estimated Heap Bytes)**: $80 + \sum_{c \neq \text{null}} (24 + c.\text{getByteSize}())$, where `ClassSize.DEFAULT_RECORD_HEAD = 80` and `ClassSize.COLUMN_HEAD = 24` (`util/ClassSize.java:61-63`). Used exclusively for **buffer flush thresholds and `MemoryChannel` backpressure against `byteCapacity`** (`BufferedRecordExchanger.java:125, 144, 152`, `MemoryChannel.java:93, 108, 125, 191-198`).
- **`TerminateRecord` (`transport/record/TerminateRecord.java:27-90`)**: Singleton sentinel `TerminateRecord.get()` (`SINGLE`) with `0` columns, `getByteSize() == 0`, and `getMemorySize() == 0` (`lines 55-71`).

### 4.3 Exchanger Batching (`bufferSize`) & Single-Record Oversize Guard

Each task wires a thread-local `RecordSender` (Reader thread) and `RecordReceiver` (Writer thread) around a shared `Channel` (`TaskGroupContainer.java:566-573, 585`):

1. **Sender Path (`BufferedRecordExchanger` & `BufferedRecordTransformerExchanger`)**:
   - Rejects `record == null` via `Validate.notNull` (`BufferedRecordExchanger.java:124`, `BufferedRecordTransformerExchanger.java:119`).
   - **Transformer Execution (when configured)** (`BufferedRecordTransformerExchanger.java:121-125`, `TransformerExchanger.java:63-150`):
     - Runs `record = doTransformer(record)` **before** the `byteCapacity` check and **before** buffering.
     - Validates `columnIndex < record.getColumnNumber()` once on the first record (`!isChecked()`); out-of-bounds throws fatal **`ErrorCode.ILLEGAL_VALUE` (`"1002"`)** directly rather than marking dirty (`TransformerExchanger.java:92-103`).
     - If `evaluate(...)` throws `Exception`: increments `totalFailedRecords`, calls `pluginCollector.collectDirtyRecord(record, errorMsg)` (passing the **original pre-transform** `record` reference, though note `evaluate` may have mutated earlier columns in place), and returns `null` (record dropped, `TransformerExchanger.java:111-118, 132-136`).
     - If `evaluate(...)` returns `null`: increments `totalFilterRecords` and returns `null` (silently filtered — **not** counted as dirty and **not** pushed to `Channel`, `TransformerExchanger.java:120-122, 137-140`).
     - Otherwise increments `totalSuccessRecords` and returns the transformed `Record` (`lines 141-142`). `doStat()` writes all four transformer counters (`totalTransformerSuccessRecords`, `totalTransformerFailedRecords`, `totalTransformerFilterRecords`, `totalTransformerUsedTime`) to `Communication` inside `flush()` (`BufferedRecordTransformerExchanger.java:162-163`, `TransformerExchanger.java:144-150`).
   - **Single-Record Oversize Guard** (`BufferedRecordExchanger.java:126-141`, `BufferedRecordTransformerExchanger.java:127-143`):
     - If `record.getMemorySize() > this.byteCapacity`: records the row via `pluginCollector.collectDirtyRecord(record, new Exception(message))` (catching and ignoring any `AddaxException` from `errorLimit.record` so the specific oversize error is preserved) and throws **`ErrorCode.OVER_LIMIT_ERROR` (`"6003"`)**:
       `"A single record requires %d bytes, which exceeds the transport channel byte capacity of %d. Raise core.transport.channel.byteCapacity to accept records of this size."`
   - **Local Buffer Flush Condition** (`BufferedRecordExchanger.java:143-152, 155-164`):
     - Flushes current buffer to `channel.pushAll(this.buffer)` before appending `record` whenever:
       `this.bufferIndex >= this.bufferSize || this.memoryBytes.get() + record.getMemorySize() > this.byteCapacity`.
   - **Termination (`terminate()`)** (`BufferedRecordExchanger.java:167-174`):
     - Calls `flush()` (note: even if `this.buffer` is empty, `channel.pushAll(emptyBuffer)` runs as a zero-record batch), then calls `this.channel.pushTerminate(TerminateRecord.get())`.
2. **Receiver Path (`BufferedRecordExchanger.getFromReader`)** (`BufferedRecordExchanger.java:177-192, 207-213`):
   - Maintains its own `ArrayList<Record> buffer` and cursor `bufferIndex`.
   - Whenever `this.bufferIndex >= this.buffer.size()`, calls `receive()` → `this.channel.pullAll(this.buffer)` and resets `this.bufferIndex = 0`.
   - Reads `record = this.buffer.get(this.bufferIndex++)`; if `record instanceof TerminateRecord`, returns **`null`** (signaling end-of-stream to `Writer.Task.startWrite`).

### 4.4 `MemoryChannel` Dual-Capacity Queueing (`doPushAll`, `doPullAll`, `doPush`)

`MemoryChannel` (`transport/channel/memory/MemoryChannel.java:39-211`) combines an `ArrayBlockingQueue<Record>(capacity)` with an `AtomicInteger memoryBytes` and a `ReentrantLock lock` guarding two `Condition`s (`notInsufficient`, `notEmpty`):

1. **`doPushAll(Collection<Record> rs)`** (`MemoryChannel.java:100-149`):
   - Re-checks `r.getMemorySize() <= this.byteCapacity` for every record in `rs` (defense-in-depth throwing `OVER_LIMIT_ERROR` `"6003"`, `lines 106-115`).
   - Acquires `lock.lockInterruptibly()` (`line 117`).
   - **Record-by-Record Admission** (`lines 124-136`): iterates `for (Record r : rs)` individually rather than waiting for the entire batch to fit at once (which would deadlock whenever a batch exceeds `capacity` or `byteCapacity`):
     ```java
     while (memoryBytes.get() + bytes > this.byteCapacity || this.queue.remainingCapacity() == 0) {
         notInsufficient.await(200L, TimeUnit.MILLISECONDS);
     }
     this.queue.add(r);
     memoryBytes.addAndGet(bytes);
     notEmpty.signalAll();
     ```
   - Adds total elapsed nanoseconds (`System.nanoTime() - startTime`) to `waitWriterTime` (`line 138`).
2. **`doPullAll(Collection<Record> rs)`** (`MemoryChannel.java:151-176`):
   - Clears `rs`, acquires `lock.lockInterruptibly()`, and loops:
     ```java
     while (this.queue.drainTo(rs, bufferSize) <= 0) {
         notEmpty.await(200L, TimeUnit.MILLISECONDS);
     }
     ```
     Drains at most `bufferSize` (`32` by default) records per `doPullAll`.
   - Adds total elapsed nanoseconds to `waitReaderTime`, subtracts `getRecordBytes(rs)` (sum of `getMemorySize()`) from `memoryBytes`, and calls `notInsufficient.signalAll()` (`lines 162-165`).
3. **`pushTerminate` → `doPush(Record r)` & Upstream 200ms Tail-Stall Quirks** (`Channel.java:124-128`, `MemoryChannel.java:83-98`):
   - `doPush(r)` calls `this.queue.put(r)` directly on `ArrayBlockingQueue` **without acquiring `this.lock` and without signaling `notEmpty.signalAll()`** (`MemoryChannel.java:87-90`).
   - If the writer thread was already parked inside `notEmpty.await(200L, MILLISECONDS)` when `TerminateRecord` was enqueued via `doPush`, it only wakes up when the 200 ms timed wait expires! (Rust's channel/condvar design in Section 7 eliminates this 200 ms tail stall while preserving exact external semantics.)
   - Neither `pushTerminate` (which bypasses `statPush`) nor `statPull` (which skips `each instanceof TerminateRecord`, `Channel.java:234-236`) increments any record or byte counter for `TerminateRecord`.

### 4.5 Windowed Flow Control (`Channel.statPush` & `flowControlInterval`)

Rate limiting runs synchronously on the **Reader thread** inside `Channel.statPush(recordSize, byteSize)` immediately after `doPushAll(rs)` returns (`transport/channel/Channel.java:133-134, 166-224`):

1. Increments `readSucceedRecords += recordSize` and `readSucceedBytes += byteSize` (`lines 168-169`), and on first call binds live `waitReaderTime` and `waitWriterTime` `AtomicLong` accumulators into `currentCommunication` (`lines 174-178`).
2. Returns immediately if `this.byteSpeed <= 0 && this.recordSpeed <= 0` (`lines 180-184`; note: this is the default when `conf/core.json` is active unless overridden).
3. Computes `nowTimestamp = System.currentTimeMillis()` and `interval = nowTimestamp - this.lastTimestamp` (`lines 186-187`). Throttling is evaluated **only when `interval >= this.flowControlInterval`** (`20` ms in `core.json:29`, `1000` ms fallback in `Channel.java:88`):
   - **Window Byte Speed** (when `this.byteSpeed > 0`, `lines 191-197`):
     $$\Delta B = \text{getTotalReadBytes}(\text{comm}) - (\text{lastReadBytes} + \text{lastReadFailedBytes})$$
     $$\text{currentByteSpeed} = \left\lfloor \frac{\Delta B \times 1000}{\text{interval}} \right\rfloor, \quad \text{byteSleepMs} = \begin{cases} \left\lfloor \dfrac{\text{currentByteSpeed} \times \text{interval}}{\text{byteSpeed}} \right\rfloor - \text{interval}, & \text{currentByteSpeed} > \text{byteSpeed} \\ 0, & \text{otherwise} \end{cases}$$
   - **Window Record Speed** (when `this.recordSpeed > 0`, `lines 199-205`):
     $$\Delta R = \text{getTotalReadRecords}(\text{comm}) - (\text{lastReadRecords} + \text{lastReadFailedRecords})$$
     $$\text{currentRecordSpeed} = \left\lfloor \frac{\Delta R \times 1000}{\text{interval}} \right\rfloor, \quad \text{recordSleepMs} = \begin{cases} \left\lfloor \dfrac{\text{currentRecordSpeed} \times \text{interval}}{\text{recordSpeed}} \right\rfloor - \text{interval}, & \text{currentRecordSpeed} > \text{recordSpeed} \\ 0, & \text{otherwise} \end{cases}$$
   - Note that `getTotalReadBytes` and `getTotalReadRecords` **include dirty reader records** (`readFailedBytes` and `readFailedRecords`, `CommunicationTool.java:95-104`).
   - Sleeps `sleepTime = Math.max(byteLimitSleepTime, recordLimitSleepTime)` via `Thread.sleep(sleepTime)` (restoring thread interrupt status on `InterruptedException`, `Channel.java:207-215`).
   - Snapshots `lastReadBytes`, `lastReadFailedBytes`, `lastReadRecords`, `lastReadFailedRecords`, and sets `this.lastTimestamp = nowTimestamp` (**the pre-sleep timestamp**, `Channel.java:218-223`, meaning the post-sleep batch sees `interval >= sleepTime >= flowControlInterval` with only one batch's delta, experiences `0` sleep, and resets `lastTimestamp` to the post-sleep clock).
4. **Startup Log Quirk (`Channel.isFirstPrint`)**: `private static Boolean isFirstPrint = true` logs `"The Channel set byte_speed_limit to ..."` and `"The Channel set record_speed_limit to ..."` once per JVM (unsynchronized static boolean on the scheduling thread inside `TaskExecutor` constructor, `Channel.java:49, 78-82`).

---

## 5. `Communication` State Machine & Statistics Reporting

### 5.1 `State` & `TaskState` Algebraic State Machine

Contrary to older DataX conventions (and the provisional note in `rust/GLOSSARY.md`), upstream Addax 6.x has **only 3 `State` variants** (`meta/State.java:27-32`):
- `State.RUNNING` (`value = 30`)
- `State.FAILED` (`value = 60`)
- `State.SUCCEEDED` (`value = 70`)

*(There are **no** `WAITING` or `KILLED` enum variants in `State.java`.)*

`Communication` holds an `AtomicReference<TaskState>` (`statistics/communication/Communication.java:55`), where `TaskState` (`meta/TaskState.java:52-187`) is an immutable triple `(State status, Throwable failure, long changedAt)` updated exclusively via compare-and-set (`AtomicReference.updateAndGet`) so `status`, `failure`, and `changedAt` are published atomically together:

| Factory / Transition | Signature & Location | Exact Transition Rules |
| --- | --- | --- |
| **Per-task / initial container state** | `new Communication()` → `TaskState.running()` (`Communication.java:55`, `TaskState.java:78-81`) | `(State.RUNNING, null, System.currentTimeMillis())`. |
| **Aggregate fold identity** | `Communication.newAggregate()` → `TaskState.EMPTY` (`Communication.java:75-80`, `TaskState.java:60`) | `(State.SUCCEEDED, null, 0L)`. Folding 0 tasks yields `SUCCEEDED`; folding `EMPTY` with any state $S$ yields $S$. |
| **`markSuccess()`** | `Communication.markSuccess()` (`Communication.java:119-123`), `TaskState.succeeded()` (`TaskState.java:86-93`) | 1. **Always** calls `increaseCounter("stage", 1)` first (even if already `FAILED`).<br>2. If `status == FAILED`, returns `this` (**`FAILED` is absorbing**).<br>3. Otherwise transitions to `(SUCCEEDED, this.failure, now)` (preserving any prior `recordFailure` cause). |
| **`markFailure(cause)`** | `Communication.markFailure(cause)` (`Communication.java:130-133`), `TaskState.failed(cause)` (`TaskState.java:100-104`) | Transitions **any** state (`RUNNING`, `SUCCEEDED`, `FAILED`) → `FAILED` with `(FAILED, this.failure == null ? cause : this.failure, now)`. **First non-null failure cause wins**; `changedAt` updates to `now`. |
| **`recordFailure(cause)`** | `Communication.recordFailure(cause)` (`Communication.java:141-144`), `TaskState.recordFailure(cause)` (`TaskState.java:115-122`) | Does **not** change `status` or `changedAt`. If `this.failure == null && cause != null`, attaches `cause`; otherwise no-op. Used to carry diagnostic error causes across retry snapshots without flipping status to `FAILED`. |
| **`merge(other)`** | `Communication.mergeFrom(other)` (`Communication.java:219-245`), `TaskState.merge(other)` (`TaskState.java:130-154`) | Severity priority (`TaskState.priority`, `lines 147-154`): **`FAILED (2) > RUNNING (1) > SUCCEEDED (0)`** (note: `State.value()` `60 < 70` is deliberately NOT used!).<br>`reason = (this.failure == null) ? other.failure : this.failure` (left-biased first cause).<br>`when = Math.max(this.changedAt, other.changedAt)`. |
| **`isFinished()`** | `Communication.isFinished()` (`Communication.java:249-252`), `TaskState.isFinished()` (`TaskState.java:175-178`) | `status == State.SUCCEEDED || status == State.FAILED`. |

### 5.2 Three-Level Aggregation Hierarchy

```text
Task Communication (1 per taskId in StandaloneTGContainerCommunicator.taskCommunicationMap)
   │  shared live by: Channel, ReaderRunner, WriterRunner, TransformerExchanger,
   │                  Reader TaskPluginCollector, Writer TaskPluginCollector
   ▼  StandaloneTGContainerCommunicator.collect() [folds from Communication.newAggregate()]
   │  + CommunicationTool.getReportCommunication(now, last, taskCountInGroup)
   ▼  StandaloneTGContainerCommunicator.report() -> LocalTGCommunicationManager.updateTaskGroupCommunication(tgId, comm)
TaskGroup Communication Snapshot (1 per taskGroupId in LocalTGCommunicationManager.taskGroupCommunicationMap)
   │  (seeded with new Communication() [RUNNING] at scheduler startup by StandAloneJobContainerCommunicator.registerCommunication)
   ▼  StandAloneJobContainerCommunicator.collect() -> LocalTGCommunicationManager.getJobCommunication() [folds from newAggregate()]
   │  + CommunicationTool.getReportCommunication(now, last, totalTasks)
   ▼  StandAloneJobContainerCommunicator.report() -> LOG.info(Stringify.getSnapshot(comm)) + reportVmInfo()
Job Communication Snapshot
```

- **Messages Map**: `ConcurrentHashMap<String, List<String>>` with `CopyOnWriteArrayList` values (`Communication.java:44, 166-171`). Task plugins push custom strings via `TaskPluginCollector.collectMessage(key, value)` (`AbstractTaskPluginCollector.java:98-101`); `mergeFrom` concatenates lists across tasks and taskGroups (`Communication.java:238-244`); `Job` plugins read them in `post()` / `postHandle()` via `DefaultJobPluginCollector.getMessage()` (`DefaultJobPluginCollector.java:38-51`).
- **Embedded-Use Leak Note**: `LocalTGCommunicationManager.taskGroupCommunicationMap` is a `static final ConcurrentHashMap` with no `clear()` method (`LocalTGCommunicationManager.java:30-80`). In Rust, own this map inside `JobContainer` / `Scheduler` rather than a process-global static so multiple in-process test runs cannot leak taskGroup states into each other.

### 5.3 Complete Counter Catalog & Derived Formulas (`CommunicationTool`)

`Communication` stores `longCounters` (`ConcurrentHashMap<String, AtomicLong>`) and `doubleCounters` (`ConcurrentHashMap<String, DoubleAdder>`, used only for `"percentage"`) (`Communication.java:47-48`). All 19 keys defined in `CommunicationTool.java:30-58`:

| Exact Counter Key | Type | Writer / Source & Exact Formula |
| --- | --- | --- |
| `stage` | `long` | `Communication.markSuccess()` (`increaseCounter("stage", 1)`, `Communication.java:121`): number of completed writer tasks. |
| `readSucceedRecords` | `long` | `Channel.statPush` (`increaseCounter`, `Channel.java:168`): records pushed into `Channel` (post-transformer; excludes filtered/failed records and `TerminateRecord`). |
| `readSucceedBytes` | `long` | `Channel.statPush` (`increaseCounter`, `Channel.java:169`): sum of `record.getByteSize()` for pushed records. |
| `readFailedRecords` | `long` | Reader's `AbstractTaskPluginCollector.collectDirtyRecord` (`increaseCounter(..., 1)`, `AbstractTaskPluginCollector.java:113`): reader dirty records **plus** transformer exception records (since `TransformerExchanger` invokes Reader's `pluginCollector`, `TaskGroupContainer.java:568`). |
| `readFailedBytes` | `long` | Reader's `AbstractTaskPluginCollector.collectDirtyRecord` (`increaseCounter(..., dirtyRecord.getByteSize())`, `AbstractTaskPluginCollector.java:114`). |
| `writeReceivedRecords` | `long` | `Channel.statPull` (`increaseCounter`, `Channel.java:241`): records drained by Writer from `Channel` (excludes `TerminateRecord`). |
| `writeReceivedBytes` | `long` | `Channel.statPull` (`increaseCounter`, `Channel.java:242`): sum of `record.getByteSize()` drained by Writer. |
| `writeFailedRecords` | `long` | Writer's `AbstractTaskPluginCollector.collectDirtyRecord` (`increaseCounter(..., 1)`, `AbstractTaskPluginCollector.java:117`). |
| `writeFailedBytes` | `long` | Writer's `AbstractTaskPluginCollector.collectDirtyRecord` (`increaseCounter(..., dirtyRecord.getByteSize())`, `AbstractTaskPluginCollector.java:118`). |
| `waitWriterTime` | `long` | Live `AtomicLong` registered via `putLongCounter` (`Channel.java:175`), accumulated in **nanoseconds** by `MemoryChannel.doPush` and `doPushAll` (`MemoryChannel.java:91, 138`). |
| `waitReaderTime` | `long` | Live `AtomicLong` registered via `putLongCounter` (`Channel.java:176`), accumulated in **nanoseconds** by `MemoryChannel.doPullAll` (`MemoryChannel.java:162`). |
| `totalTransformerSuccessRecords` | `long` | `TransformerExchanger.doStat()` (`setLongCounter`, `TransformerExchanger.java:146`). |
| `totalTransformerFailedRecords` | `long` | `TransformerExchanger.doStat()` (`setLongCounter`, `TransformerExchanger.java:147`). *(Subset of `readFailedRecords`; NOT added again to `totalErrorRecords`.)* |
| `totalTransformerFilterRecords` | `long` | `TransformerExchanger.doStat()` (`setLongCounter`, `TransformerExchanger.java:148`). *(Excluded from `readSucceedRecords`, `readFailedRecords`, and `totalReadRecords`.)* |
| `totalTransformerUsedTime` | `long` | `TransformerExchanger.doStat()` (`setLongCounter`, `TransformerExchanger.java:149`), accumulated in **nanoseconds** (`TransformerExchanger.java:78, 127`). |
| `totalReadRecords` | `long` | Derived in `getReportCommunication` (`CommunicationTool.java:69, 95-99`): `readSucceedRecords + readFailedRecords`. |
| `totalReadBytes` | `long` | Derived in `getReportCommunication` (`CommunicationTool.java:70, 101-104`): `readSucceedBytes + readFailedBytes`. |
| `totalErrorRecords` | `long` | Derived in `getReportCommunication` (`CommunicationTool.java:71, 106-109`): `readFailedRecords + writeFailedRecords`. |
| `totalErrorBytes` | `long` | Derived in `getReportCommunication` (`CommunicationTool.java:72, 111-114`): `readFailedBytes + writeFailedBytes`. |
| `writeSucceedRecords` | `long` | Derived in `getReportCommunication` (`CommunicationTool.java:73, 116-119`): `writeReceivedRecords - writeFailedRecords`. |
| `writeSucceedBytes` | `long` | Derived in `getReportCommunication` (`CommunicationTool.java:74, 121-124`): `writeReceivedBytes - writeFailedBytes`. |
| `byteSpeed` | `long` | Periodic delta (`CommunicationTool.java:76-81`): `sec = (now.ts - old.ts <= 1000) ? 1 : (now.ts - old.ts) / 1000`; `max(0, (totalReadBytes(now) - totalReadBytes(old)) / sec)`. *(Overwritten at job end by `JobContainer.logStatistics` — see §5.4!)* |
| `recordSpeed` | `long` | Periodic delta (`CommunicationTool.java:76-82`): `max(0, (totalReadRecords(now) - totalReadRecords(old)) / sec)`. *(Overwritten at job end by `JobContainer.logStatistics` — see §5.4!)* |
| `percentage` | `double` | Derived in `getReportCommunication` (`CommunicationTool.java:83`): `now.getLongCounter("stage") / (double) totalStage` (range `[0.0, 1.0]`). |

### 5.4 Exact Progress Snapshot Format, Job Banner & End-of-Job Summary Block

1. **Periodic & Final Progress Line (`CommunicationTool.Stringify.getSnapshot`)** (`CommunicationTool.java:133-193`, logged via `LOG.info` in `StandAloneJobContainerCommunicator.java:60`):
   - **Without active transformer stats**:
     ```text
     Total <totalReadRecords> records, <totalReadBytes> bytes | Speed <StrUtil.stringify(byteSpeed)>/s, <recordSpeed> records/s | Error <totalErrorRecords> records, <totalErrorBytes> bytes |  All Task WaitWriterTime <PerfTrace.unitTime(waitWriterTime)> |  All Task WaitReaderTime <PerfTrace.unitTime(waitReaderTime)> | Percentage <0.00>%
     ```
     - **Exact spacing detail**: Notice the **two spaces** after `|` before `All Task WaitWriterTime` and `All Task WaitReaderTime` (`" |  All Task WaitWriterTime "` at `CommunicationTool.java:145-146, 148-149`).
     - **`StrUtil.stringify(long byteNumber)`** (`util/StrUtil.java:53-71`): uses binary powers of `1024` (`TB`, `GB`, `MB`, `KB`, `B`) tested via integer division `byteNumber / UNIT > 0` with `DecimalFormat("0.00")` for `KB` and above, and raw integer `<n>B` for `< 1024` (e.g., `0B`, `512B`, `1.00KB`, `12.34MB`).
     - **`PerfTrace.unitTime(long nanos)`** (`statistics/PerfTrace.java:46-53`): `String.format("%,.3fs", ((float) nanos) / 1_000_000_000)` (thousand-grouped, 3 decimals, trailing `s`, e.g., `0.000s`, `1,234.567s`).
     - **`Percentage`** (`CommunicationTool.java:129, 188-192`): `DecimalFormat("0.00").format(percentage * 100) + "%"` (e.g., `0.00%`, `100.00%`).
   - **With active transformer stats** (appended before `Percentage` iff any of `totalTransformerUsedTime > 0`, `totalTransformerSuccessRecords > 0`, `totalTransformerFailedRecords > 0`, or `totalTransformerFilterRecords > 0`, `CommunicationTool.java:152-167`):
     ```text
     ... | Transformer Success <succ> records | Transformer Error <fail> records | Transformer Filter <filter> records | Transformer usedTime <PerfTrace.unitTime(usedTime)> | Percentage <0.00>%
     ```
   - Every `StandAloneJobContainerCommunicator.report()` call also checks `AbstractContainerCommunicator.reportVmInfo()`, emitting CPU/memory/GC delta tables every `300_000` ms (5 minutes) (`AbstractContainerCommunicator.java:44-53`, `statistics/VMInfo.java:120-171`).
2. **Startup ASCII Banner (`Engine.main`)** (`Engine.java:164-170`):
   ```text

     ___      _     _            
    / _ \    | |   | |           
   / /_\ \ __| | __| | __ ___  __
   |  _  |/ _` |/ _` |/ _` \ \/ /
   | | | | (_| | (_| | (_| |>  < 
   \_| |_/\__,_|\__,_|\__,_/_/\_\
   :: Addax version ::    (v<version>)
   ```
3. **Final Job Summary Block (`JobContainer.logStatistics`)** (`job/JobContainer.java:521-625`):
   - Emitted only when `!isDryRun && !hasException` (`job/JobContainer.java:195`).
   - Time denominators (`lines 523-527`):
     - `totalCosts = TimeUnit.MILLISECONDS.toSeconds(endTimeStamp - startTimeStamp)` (`(end - start) / 1000`, can be `0`).
     - `transferCosts = TimeUnit.MILLISECONDS.toSeconds(endTransferTimeStamp - startTransferTimeStamp)`; if `transferCosts == 0L`, clamped to **`1L`**.
   - **Subtle Numerator Discrepancy vs. Periodic Reports** (`lines 540-548`):
     - `JobContainer.logStatistics()` sets `long totalReadBytes = communication.getLongCounter(CommunicationTool.READ_SUCCEED_BYTES)` (**succeed bytes only**, excluding `readFailedBytes`!), computes `byteSpeedPerSecond = totalReadBytes / transferCosts` and `recordSpeedPerSecond = READ_SUCCEED_RECORDS / transferCosts` (**succeed records only**!), and **overwrites** `BYTE_SPEED` and `RECORD_SPEED` on `reportCommunication` before emitting the final `report(reportCommunication)` snapshot line!
     - Meanwhile `totalReadRecords = CommunicationTool.getTotalReadRecords(communication)` (**`readSucceedRecords + readFailedRecords`**) and `totalErrorRecords = CommunicationTool.getTotalErrorRecords(communication)` (`readFailedRecords + writeFailedRecords`).
   - Optional HTTP telemetry upload (`lines 553-598, 801-832`): if `core.server.address` is non-blank, `POST`s JSON `{startTimeStamp, endTimeStamp, totalCosts, totalBytes, byteSpeedPerSecond, recordSpeedPerSecond, totalReadRecords, totalErrorRecords, jobName, jobContent}` with timeout `core.server.timeout * 1000` ms (`5` s in `core.json:21`, `2` s fallback in `JobConfig.java:283-286`), logging warnings without failing the job on HTTP errors.
   - Exact final summary table (`job/JobContainer.java:600-624`, date format `"yyyy-MM-dd HH:mm:ss"` at `line 80`):
     ```text

     Job start  at             : 2026-12-28 21:00:00
     Job end    at             : 2026-12-28 21:00:05
     Job took secs             :                  5s
     Total   bytes             :             1048576
     Average   bps             :            204.80KB/s
     Average   rps             :           2000rec/s
     Number of rec             :               10000
     Failed record             :                   0
     ```
     (Format specifier: `%n%-26s: %-18s` for the first 2 timestamp lines, `%n%-26s: %19s` for the remaining numeric lines — note `"Average   bps"` exceeds 19 chars when formatted with `/s` if string length > 19, expanding naturally per Java `%19s`). If `counterSucc + counterFail + counterFilter > 0`, three additional `%n%-26s: %19s` lines are appended in the same `LOG.info` call (`lines 614-623`):
     `Transformer success rec`, `Transformer failed  rec`, `Transformer filter  rec`.

---

## 6. `ErrorLimit` & Dirty-Record Semantics

### 6.1 `ErrorRecordChecker`: Validation, Precedence & Boundary Rules

`ErrorRecordChecker(Long rec, Double percentage)` (`util/ErrorRecordChecker.java:39-112`) reads `job.setting.errorLimit.record` and `job.setting.errorLimit.percentage` (`config/JobConfig.java:110-119`):

1. **Constructor Validation Order & `record` > `percentage` Precedence** (`util/ErrorRecordChecker.java:46-63`):
   - **Step 1**: If `percentageLimit != null`, validates **`0.0 <= percentageLimit && percentageLimit <= 1.0`** via `Validate.isTrue` (throws `IllegalArgumentException("The dirty data percentage limit should be between 0.0 and 1.0")` if outside `[0.0, 1.0]`).
     - Note: `percentage` is a **fraction in `[0.0, 1.0]`** (e.g., `0.01` = 1%, `1.0` = 100%), NOT `0..100` (despite the misleading debug message `"The error limit is set to {}%."` at `line 99`).
     - Because `percentageLimit` is validated *before* checking `recordLimit`, an invalid `percentage: 1.5` throws `IllegalArgumentException` even when `record: 10` is also set!
   - **Step 2**: If `recordLimit != null`, validates **`recordLimit >= 0`** via `Validate.isTrue` (throws `IllegalArgumentException("The number of dirty data records now greater than zero")` if `< 0`), and **unconditionally sets `percentageLimit = null`** (`line 61`).
   - **Precedence Rule**: Whenever `job.setting.errorLimit.record` is non-null (including `0`), `job.setting.errorLimit.percentage` is completely disabled (`percentageLimit = null`).
2. **Threshold Inequality & Exact Exception Messages**:
   - **Record Limit (`checkRecordLimit`)** (`util/ErrorRecordChecker.java:70-92`):
     - Breach condition is **strict `>`** (`if (recordLimit < errorNumber)` at `line 83`):
       - `record: 0` → `0` dirty records allowed; fails on the **`1`st** dirty record.
       - `record: N` → up to `N` dirty records allowed; fails on dirty record **`N + 1`**.
     - Throws **`ErrorCode.OVER_LIMIT_ERROR` (`"6003"`)** with message:
       `"The number of dirty data records did not pass the check. The limit is [%d] records, but [%d] records were actually captured."`
   - **Percentage Limit (`checkPercentageLimit`)** (`util/ErrorRecordChecker.java:94-111`):
     - Active only when `recordLimit == null && percentageLimit != null`.
     - Computes `total = getTotalReadRecords(comm)` (`readSucceedRecords + readFailedRecords`) and `error = getTotalErrorRecords(comm)` (`readFailedRecords + writeFailedRecords`).
     - Breach condition is **strict `>`** guarded by `total > 0` (`line 104`):
       $$\text{total} > 0 \;\land\; \frac{\text{ (double) error }}{\text{ (double) total }} > \text{percentageLimit}$$
     - Note: if `total == 0`, the check never fails; also records filtered out by `Transformer` (`result == null`) do not contribute to `total`, reducing the denominator.
     - Throws **`ErrorCode.OVER_LIMIT_ERROR` (`"6003"`)** with message:
       `"The dirty data percentage check failed. The limit is [%f], but [%f] was actually captured"`
3. **Three Enforcement Points**:
   - **Hot-path synchronous check (`recordLimit` only)**: Inside `AbstractTaskPluginCollector.collectDirtyRecord(...)`, if `errorRecordChecker != null && errorRecordChecker.hasRecordLimit()`, atomically increments the job-wide `AtomicLong errorRecordCounter` (`StandAloneScheduler.java:151`, `TaskGroupContainer.java:564, 584`) and immediately checks `checkRecordLimit(currentErrors)` on the offending worker thread (`AbstractTaskPluginCollector.java:124-127`), aborting the task synchronously with non-retryable `OVER_LIMIT_ERROR`.
   - **Scheduler periodic poll (`recordLimit` and `percentageLimit`)**: `StandAloneScheduler.schedule()` calls both `checkRecordLimit` and `checkPercentageLimit` on every scheduler tick (`StandAloneScheduler.java:117-125`), shutting down all taskGroups via `dealFailedStat(e)` immediately on breach. (Note: despite the Javadoc on `ErrorRecordChecker.java:35` saying percentage is checked when the task ends, `checkPercentageLimit` **is** polled live on every scheduler tick once `TaskGroupContainer` reports after `taskGroup.reportInterval` = 10s or on group finish!)
   - **End-of-schedule final gate**: `JobContainer.checkLimit()` calls both `checkRecordLimit` and `checkPercentageLimit` immediately after `scheduler.schedule()` finishes and before `post()` runs (`job/JobContainer.java:492, 793-798`).

### 6.2 The Exact "Neither-Set" Trap

- Neither `core/src/main/conf/core.json` (`lines 1-44`), nor `addax.sh gen` (`core/src/main/bin/addax.sh:235-248`), nor `JobConfig.getErrorLimitRecord()` / `getErrorLimitPercentage()` (`config/JobConfig.java:110-119`) supplies a default value for `job.setting.errorLimit.record` or `job.setting.errorLimit.percentage`.
- When a job configuration omits both keys (or omits `job.setting.errorLimit` altogether), both accessors return `null`, constructing `new ErrorRecordChecker(null, null)` (`job/JobContainer.java:102`, `StandAloneScheduler.java:72-73`).
- In `ErrorRecordChecker(null, null)`:
  - `hasRecordLimit()` returns `false` (`ErrorRecordChecker.java:67`), skipping hot-path atomic counting in `AbstractTaskPluginCollector.java:124`.
  - `checkRecordLimit(...)` hits `if (recordLimit == null) return;` (`ErrorRecordChecker.java:72, 79`).
  - `checkPercentageLimit(...)` hits `if (percentageLimit == null) return;` (`ErrorRecordChecker.java:96`).
- **Exact Trap Outcome**: **Dirty-record limit enforcement is completely disabled.** Even if 100% of rows fail as dirty records, no `OVER_LIMIT_ERROR` is ever thrown, `post()` and `postHandle()` still execute, `Failed record` is reported in the summary banner, and the process exits with **`0` (`SUCCEEDED`)**. Any user expecting an implicit default of `record: 0` must set `"errorLimit": {"record": 0}` explicitly; `rdx` **must preserve this exact `None`/`None` = unlimited behavior** for parity (ADR-004).

### 6.3 `StdoutPluginCollector`: Default Print Cap (`128`), Off-by-One Quirk & Exact JSON Format

`StdoutPluginCollector` (`statistics/plugin/task/StdoutPluginCollector.java:40-88`) is the default `core.statistics.collector.plugin.taskClass` (`config/JobConfig.java:270-274`):

1. **Per-Collector Scope & Print Cap Off-by-One Behavior**:
   - Reads `core.statistics.collector.plugin.maxDirtyNumber`, defaulting to **`DEFAULT_MAX_DIRTY_NUM = 128`** (`StdoutPluginCollector.java:45, 51-53`).
   - Instantiated **twice per `TaskExecutor` attempt** — once for `PluginType.READER` and once for `PluginType.WRITER` (`TaskGroupContainer.java:563, 583`) — so `currentLogNum` is **per-task-side-attempt**, not job-wide.
   - Exact logging logic (`StdoutPluginCollector.java:78-86`):
     ```java
     int logNum = currentLogNum.getAndIncrement();
     if (logNum == 0 && t != null) {
         LOG.error("", t);
     }
     if (maxLogNum.intValue() < 0 || currentLogNum.intValue() < maxLogNum.intValue()) {
         LOG.error("The dirty data: {}", this.formatDirty(dirtyRecord, t, errorMessage));
     }
     super.collectDirtyRecord(dirtyRecord, t, errorMessage);
     ```
   - **Verified Upstream Off-by-One Quirk**: Because `currentLogNum.getAndIncrement()` increments `currentLogNum` to `1` on the first dirty record before line `82` checks `currentLogNum.intValue() < maxLogNum.intValue()`:
     - When `maxDirtyNumber < 0`: logs **unlimited** `"The dirty data: ..."` lines.
     - When `maxDirtyNumber == 0` or `maxDirtyNumber == 1`: logs **`0`** `"The dirty data: ..."` lines (though on `logNum == 0`, if `t != null`, line `80` still logs `LOG.error("", t)`!).
     - When `maxDirtyNumber == N` ($N \ge 1$, e.g., default `128`): logs at most **`N - 1` (`127`)** `"The dirty data: ..."` lines per collector instance!
   - Logging runs *before* `super.collectDirtyRecord(...)`, so a record that triggers `OVER_LIMIT_ERROR` is logged first (if under the print cap). If `dirtyRecord == null`, `StdoutPluginCollector` still logs `{"type":"..."}`, and `AbstractTaskPluginCollector` then logs `LOG.warn("The dirty record is null.")` and returns without incrementing error counters (`AbstractTaskPluginCollector.java:107-110`).
2. **Exact Dirty-Record JSON Schema (`formatDirty` + `DirtyRecord` / `DirtyColumn`)** (`StdoutPluginCollector.java:57-73`, `statistics/plugin/task/util/DirtyRecord.java:37-230`, `element/Column.java:28-115`):
   - Emitted via `LOG.error("The dirty data: {}", json)` where `json` is `JSON.toJSONString(Map<String, Object>)` containing:
     - `"type"`: `"READER"` or `"WRITER"` (always present).
     - `"message"`: `errorMessage` (omitted when `StringUtils.isBlank(msg)` — note `TaskPluginCollector.collectDirtyRecord(record, t)` passes `""`, so `"message"` is omitted, `plugin/TaskPluginCollector.java:61-64`).
     - `"exception"`: `t.getMessage()` (omitted when `t == null` or `StringUtils.isBlank(t.getMessage())`).
     - `"record"`: array of serialized `DirtyColumn` objects (`[{"byteSize":...,"rawData":...,"type":"..."}, ...]`), omitted only if `dirty == null`:
       - Null `Column` slot → `{"byteSize":0,"type":"NULL"}` (or `"rawData":null` depending on serializer defaults, `DirtyRecord.java:133-135`).
       - Binary `Column` (`rawData instanceof byte[]`, `DirtyRecord.java:129, 144-164`): `rawData` is converted to an uppercase hex preview string capped at **`MAX_BINARY_PREVIEW = 64` bytes**: `"0x<HEX>"` when `bytes.length <= 64`, or `"0x<128-hex-chars>...(<bytes.length> bytes)"` when `bytes.length > 64`.

### 6.4 Exact Process Exit Codes (`Engine` & `bin/addax.sh`)

| Exit Code | Layer & Trigger Condition | Primary Source Citation |
| --- | --- | --- |
| **`0`** | Job (or `dryRun` pre-check) succeeds, or `-v`/`--version`, `gen -h`, `gen -l`, `gen -r <R> -w <W>` succeeds. | `Engine.java:185`, `core/src/main/bin/addax.sh:85, 193, 200, 304, 389` |
| **`1`** | `Engine.main` invoked with `args.length < 2` (`"need a job file"`); or `addax.sh` usage/`-h`/no args, missing `curl` or HTTP job download failure, unwritable/uncreatable log directory, JDK `< 17`, or macOS `getopts` invalid flag. | `Engine.java:171-174`, `core/src/main/bin/addax.sh:73, 102, 108, 130, 136, 171, 366` |
| **`2`** | **Any runtime, configuration, plugin, split-mismatch, timeout, OOM, or `errorLimit` (`OVER_LIMIT_ERROR`) exception thrown inside `Engine.entry`**; or `addax.sh` job file does not exist (`! -f`), or `addax.sh gen` missing `-r` or `-w`. | `Engine.java:178-184`, `core/src/main/bin/addax.sh:116, 205, 389` |
| **`3`** | `addax.sh`: job file is not readable (`! -r`), or `addax.sh gen` specified reader/writer `plugin_job_template.json` does not exist. | `core/src/main/bin/addax.sh:121, 217, 229` |
| **`65`** | `addax.sh` on Linux only (`uname -s == "Linux"`): `getopt` CLI flag parsing failure. | `core/src/main/bin/addax.sh:308-313` |

*(Note: `ErrorCode` numeric strings `"1001"`–`"6003"` in `spi/ErrorCode.java:24-56` appear in `AddaxException` log/stack-trace output; they are **never** used as OS exit codes — `Engine.main` maps every thrown `Throwable` to exit code **`2`**.)*

---

## 7. Recommended Rust Concurrency Architecture (`rdx_core`)

### 7.1 Execution Model: `std::thread::scope` + Sync Channels vs. `tokio`

| Dimension | `std::thread::scope` + Sync Bounded Channel (**Recommended**) | Full-Engine `tokio` Async Runtime |
| --- | --- | --- |
| **Plugin Trait Ergonomics** | Clean synchronous `ReaderTask::start_read(&mut self, sender: &mut dyn RecordSender)` & `WriterTask::start_write(&mut self, receiver: &mut dyn RecordReceiver)` — matches CPU-bound CSV/JSON parsing, `flate2`/`zstd`/`bzip2` streaming, `rusqlite`, `duckdb`, and file I/O directly without `spawn_blocking` wrappers. | Forces async trait indirection across every row/batch or constant `spawn_blocking` bridging for sync codecs, SQLite, DuckDB, and filesystem I/O. |
| **Concurrency Scale** | Typical Addax jobs run `1..32` channels (`2..64` OS threads), where OS thread scheduling and blocking condvars/channels have negligible overhead and deterministic backpressure. | Excels at `10,000+` socket concurrency, unnecessary for bounded batch ETL pipelines. |
| **Rate-Limiting & Backpressure** | Per-channel `wait_timeout` sleeps pause only that reader thread naturally, matching `Channel.statPush`. | Requires careful avoidance of blocking worker threads inside `tokio` tasks. |
| **Wave 3 Async Drivers** | Any async-only Wave 3 driver (e.g., `reqwest`/`aws-sdk-s3`/async DB client) can hold a lightweight `tokio::runtime::Runtime` (or shared lazy engine handle) internally and call `handle.block_on(...)` inside its `ReaderTask`/`WriterTask` impl. | Native for async clients, awkward for sync storage/DB crates. |

**Recommendation**: Build `rdx_core` around **`std::thread::scope`** for structured thread lifetimes (guaranteeing zero leaked background threads on error return, matching `StandAloneScheduler.dealFailedStat`'s embedded-use guarantee without unsafe `'static` requirements) and a dedicated dual-bounded sync channel.

### 7.2 Dual-Bounded `MemoryChannel` Without Upstream's 200ms Tail Stall

Why raw `crossbeam_channel::bounded(capacity)` alone is not enough: Addax's `MemoryChannel` bounds **both** record count (`capacity`, default `512` in `core.json`) **and** estimated memory bytes (`byteCapacity`, default `64 MiB` in `core.json`), and also supports `clear()` on abort plus exact `wait_writer_time_ns` / `wait_reader_time_ns` timing.

Use a `parking_lot::{Mutex, Condvar}` dual-bounded ring queue (or `crossbeam_channel` paired with a byte-budget condvar; the single `Mutex<ChannelInner>` + two `Condvar`s design is simpler, faster for 32-record batch transfers, and race-free):

```rust
pub struct MemoryChannel {
    capacity: usize,
    byte_capacity: usize,
    pull_batch_size: usize, // core.transport.exchanger.bufferSize (default 32)
    inner: parking_lot::Mutex<ChannelInner>,
    not_full: parking_lot::Condvar,
    not_empty: parking_lot::Condvar,
    // Rate-limit & live atomic counters shared with TaskCommunication
    flow_control: FlowControlConfig,
    comm: Arc<TaskCommunication>,
}

struct ChannelInner {
    queue: VecDeque<Record>,
    memory_bytes: usize,
    eof: bool,      // replaces TerminateRecord singleton mutation hazard
    shutdown: bool, // cooperative cancellation flag
}
```

Key invariants enforced by this structure:
1. **Zero 200ms Tail Latency on EOF**: `push_terminate()` acquires `inner`, sets `inner.eof = true`, and calls **`not_empty.notify_all()`** immediately (fixing upstream `MemoryChannel.doPush`'s missing lock/signal and eliminating the 200 ms tail wait when draining short jobs!).
2. **Deadlock-Free Record-by-Record Push Admission**: `push_all(&[Record])` pre-validates `r.memory_size() <= self.byte_capacity` for every record (returning `RdxError::OverLimit` `"6003"` before locking), then under `inner` loops record-by-record waiting on `not_full` while `(inner.memory_bytes + bytes > byte_capacity || inner.queue.len() >= capacity) && !inner.shutdown`, waking `not_empty.notify_one()` as items enter so batches larger than `capacity` never deadlock.
3. **Instant Shutdown Wakeup**: `shutdown()` sets `inner.shutdown = true`, clears `inner.queue`, resets `inner.memory_bytes = 0`, and calls **both** `not_full.notify_all()` and `not_empty.notify_all()`. Any parked reader or writer wakes immediately and returns `Err(RdxError::ShutDownTask)`.

### 7.3 Cooperative Shutdown & Cancellation (Replacing JVM `Thread.interrupt()`)

Because Rust does not asynchronously interrupt threads via POSIX signals:
1. **`CancellationToken`**: Share an `Arc<CancellationToken>` (`AtomicBool` + `parking_lot::{Mutex<bool>, Condvar}`) across the job, task groups, channels, exchangers, and retryable sleepers:
   - `token.sleep_or_cancel(duration)` replaces `Thread.sleep(sleepTime)` in `Channel::stat_push`, `TaskGroupContainer`'s `100 ms` loop / `retryIntervalInMsec` wait, and `StandAloneScheduler`'s `3000 ms` poll loop — waking in microseconds on cancellation instead of hanging for multi-second rate-limit or retry sleeps.
   - Plugins doing long loops check `sender.is_shutdown()` / `token.is_cancelled()` (and `send_to_writer` / `get_from_reader` check `shutdown` on every call, returning `Err(RdxError::ShutDownTask)`).
2. **RAII Guard on `ReaderRunner` & `WriterRunner` (Preventing Orphaned Blocked Peer)**:
   - Wrap the reader thread body in a scope guard: if `ReaderTask::init`, `prepare`, `start_read`, or `post` returns `Err(e)` or panics (`catch_unwind`), the drop guard **immediately** records `comm.mark_failure(e)` and calls `channel.shutdown()`, waking a writer blocked in `pull_all` immediately without waiting for `TaskGroupContainer`'s 100 ms tick!
   - Wrap the writer thread body symmetrically: if `WriterTask` fails or panics early, `comm.mark_failure(e)` and `channel.shutdown()` immediately unblock a reader parked on a full `MemoryChannel`.
3. **Fixing Upstream's `markSuccess()` Teardown Race**:
   - Join **both** `writer_handle` and `reader_handle` inside `TaskExecutor` before declaring a task attempt finished. Call `ReaderTask::destroy` and `WriterTask::destroy` in `Drop` / `finally` blocks on their respective worker threads, and only finalize `comm.mark_success()` after `WriterTask::post()` succeeds **and** `ReaderTask::post()` completes without error.

### 7.4 Lock-Free Atomic Counters & Conflict-Free State Machine

1. **Fixed-Slot Cache-Friendly `TaskCounters` (No String Hashing on Hot Path)**:
   - Replace `ConcurrentHashMap<String, AtomicLong>` with a fixed struct of `AtomicU64` (and `AtomicI64` for `write_succeed_*` derivations):
     ```rust
     pub struct TaskCounters {
         pub stage: AtomicU64,
         pub read_succeed_records: AtomicU64,
         pub read_succeed_bytes: AtomicU64,
         pub read_failed_records: AtomicU64,
         pub read_failed_bytes: AtomicU64,
         pub write_received_records: AtomicU64,
         pub write_received_bytes: AtomicU64,
         pub write_failed_records: AtomicU64,
         pub write_failed_bytes: AtomicU64,
         pub wait_writer_time_ns: AtomicU64,
         pub wait_reader_time_ns: AtomicU64,
         pub transformer_succeed_records: AtomicU64,
         pub transformer_failed_records: AtomicU64,
         pub transformer_filter_records: AtomicU64,
         pub transformer_used_time_ns: AtomicU64,
     }
     ```
   - Use `Ordering::Relaxed` for batch counter increments (`fetch_add`) and `Ordering::AcqRel` on `TaskState` transitions and snapshot collection.
2. **Algebraic `TaskState` Transition Latch**:
   - Hold `parking_lot::Mutex<TaskStateSnapshot>` (`{ status: State, first_failure: Option<Arc<RdxError>>, changed_at_ms: u64 }`) on `TaskCommunication`. State transitions occur only a handful of times per task (`start`, `fail`, `succeed`, `report`), so a uncontended `parking_lot::Mutex` (~15 ns) trivially guarantees atomic `(status, first_failure, changed_at_ms)` publication and implements exact `TaskState::merge` (`FAILED > RUNNING > SUCCEEDED`, first-failure retention, `TaskState::EMPTY` identity) with zero pointer-CAS GC requirements.
3. **Shared `AtomicU64` Dirty-Record Budget (`ErrorLimit`)**:
   - Share `job_error_records: Arc<AtomicU64>` and `ErrorRecordChecker` across all taskGroups and collectors.
   - On `collect_dirty_record`, increment `read_failed_*` or `write_failed_*` first, log via `StdoutPluginCollector` (preserving `maxDirtyNumber` and JSON field schema), then if `record_limit.is_some()`, `let n = job_error_records.fetch_add(1, Ordering::AcqRel) + 1; checker.check_record_limit(n)?;`.
   - On failover retry after **both** worker threads of the failed attempt have joined (`is_shutdown() == true`), atomically subtract that attempt's recorded error count via `fetch_update` saturating at `0` (`current.saturating_sub(discarded_errors)`), guarded by an `error_count_released: bool` flag on `TaskExecutor`.

### 7.5 Deadlock Avoidance Summary Checklist

1. **Always spawn Writer before Reader** within `TaskExecutor` (`TaskGroupContainer.java:523-524`).
2. **Pre-reject single records with `memory_size > byte_capacity`** with `OVER_LIMIT_ERROR` before acquiring channel capacity locks, and **enqueue batches record-by-record** inside `push_all` (`MemoryChannel.java:106-136`).
3. **Guarantee `channel.shutdown()` on either side's exit/error/panic via RAII `Drop`**, notifying both `not_full` and `not_empty` condvars so neither producer nor consumer can ever remain parked on a dead peer.
4. **Never launch a failover retry concurrently with a prior attempt**: wait on actual worker thread join up to `failOver.maxWaitInMsec` (measured from `failed_at`), aborting with `WAIT_TIME_EXCEED` (`"5004"`) if the old attempt fails to terminate in budget (`TaskGroupContainer.java:272-288`).
5. **Avoid global mutable singletons**: scope `TGCommunicationManager` and `TaskMonitor` to the `JobContainer` instance rather than `static` globals (`LocalTGCommunicationManager.java:30`, `TaskMonitor.java:37`) so parallel Rust integration tests run cleanly in one process.
