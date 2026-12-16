# Monitor CI 规范

> 版本：v1.1　维护：monitor 开发　更新：2026-12-16（新增仅验证手动运行，收紧标签复用条件）
>
> 适用范围：本仓库 `.github/workflows/ci.yml`。所有开发者新增或修改测试、调整 CI 前先读本文。

## 1. 目标

- 每次 CI 在约 20 分钟内给出结果（v1.18.46 时约 36 分钟）。
- 不降低检查强度：竞态检测（race）全量保留，任何测试都不允许因为"跑得慢"被跳过。
- 新增测试**不需要改 CI 配置**，会自动被分配并且只跑一次。

## 2. 流水线结构

触发条件：

| 事件 | 是否运行 | 是否发布镜像 |
|---|---|---|
| 推送到 `main` | 是 | 是（`:main`、`:latest`，以及提交短哈希） |
| 推送到 `dev` | 是 | 是（`:dev`，以及提交短哈希） |
| 推送 `v*` 标签 | 是 | 是（版本号镜像） |
| 向 `main`、`dev` 发起或更新 PR | 是 | 否 |
| 推送到其他分支（`fix/*`、`release/*` 等） | 否 | 否 |
| 手动运行 CI，勾选 `verify_only` | 全量验证，包括镜像扫描 | 否；也不导出候选镜像或运维工具 |
| 手动运行 CI，未勾选或省略参数 | 是（保持已有调用方式） | 是，检查通过后发布 |

同一个 PR 再次推送时，会取消上一轮还没跑完的普通验证；重跑、手动、`main`、`dev` 和标签不参加取消。只检查时在已包含本改动的分支执行 `gh workflow run ci.yml --ref <分支> -f verify_only=true`，不要重跑历史发布任务。

任务关系：

```
secrets ──── image-security（5 个镜像，扫描）──────┐
reuse ──┬─ test ───────────────────────────────────┤
        ├─ race-monitor（14 个任务）───────────────┼─ build-push（发布镜像）
        └─ race-monthly（5 个任务）────────────────┴─ build-nginx-ops-tools
```

- `test`：vet、lint、前端测试、各类离线检查，以及 monitor 和 monthlydraft 以外所有包的 race 测试。
- `race-monitor`、`race-monthly`：这两个包测试量最大，单独分配（见第 3 节）。
- `image-security` 只依赖 `secrets`，和测试同时开始；**镜像发布仍然要求测试和扫描全部通过**。
- `reuse`：只在发布标签（含不勾选 `verify_only` 的手动运行标签）时查询同一提交最近 20 条成功 PR 运行。同时满足以下条件才复用测试：
  - 当前 `main` 是发布提交的祖先，也就是 PR 测的合并结果就是这个提交本身；
  - 发布提交的 `ci.yml` 与 `main` 相同；
  - 成功运行来自本仓库（不是 fork）、只关联一个 PR，PR 目标是 `main`，基线就是当前 `main`，PR 头就是这个提交。

  GitHub 只在 PR 仍打开时把运行记录关联到 PR，所以要先打标签、上线稳定后再合并 PR。证据不足、查询失败或仅验证时一律完整测试。每次都在 Summary 写明复用来源或不复用的原因。复用时只跳过 `test`、`race-monitor` 和 `race-monthly`，密钥扫描、镜像构建和漏洞扫描仍须成功，发布的是本次扫描过的镜像，不用 PR 的产物。
- 按上述发版流程，标签 CI 通常只需几分钟。

### 并发上限

本仓库是公开仓库，GitHub 免费额度下同时最多运行约 20 个任务，超出的任务要排队。所以：

- 测试阶段同时运行的任务总数为 20：`test` + race 19 个（monitor 9 并行 + 5 串行，monthly 4 并行 + 1 串行）。`reuse` 和 `secrets` 在开始后 1 分钟内结束，期间最多有 1 个任务排队几十秒；镜像漏洞扫描在有空位后依次运行，只影响推送时的发布，不影响 PR。
- 镜像扫描是 5 个 1–2 分钟的短任务，利用剩余的空位依次完成，不影响总时长。
- **调整任务数时，必须重新核算这个总数。**

## 3. race 测试是怎么分配的

monitor 包约 4200 个测试，monthlydraft 包约 580 个，全部串行跑要 7 个多小时（race 模式）。分配方式：

1. **按实测耗时均分**：`dev/monitor-race-timings.json`、`dev/monthly-race-timings.json` 记录每个测试在 CI 上的实测耗时（秒）。`dev/race-plan.mjs` 按"最长的先放"把测试分给 `任务数 × 3` 个进程，使每个进程的预估总时长接近。（`任务数 × 每任务进程数`，见下表。）
2. **每台机器同时跑 3 个进程**：测试本身是串行的，一个进程只用得上 4 核里的 1 核。`dev/run-race-job.sh` 在每台机器上把 race 测试程序编译一次，再同时启动 3 个进程。2026-11 试过 4 个（PR #59 首轮）：CPU 争用使 monitor 测试整体慢 16%、monthly 慢 45%，个别测试耗时翻倍并出现需重跑的测试，总时长反而变成 22 分钟，所以保持 3 个。
   - race 编译缓存：`setup-go` 自带的缓存按 `go.sum` 只保存一次，不含 race 编译产物，原来每个任务都要从头编译约 2 分 20 秒。现在 race 编译缓存（`~/.cache/go-build`）按提交单独保存：所有 race 任务和 `test` 从最近一次恢复，只由 `race-monitor` 第 0 个任务编译并保存。
3. **SQLite 第三方库关闭 checkptr**：`test`、`race-monitor`、`race-monthly` 三个任务设置 `GOFLAGS=-gcflags=modernc.org/...=-d=checkptr=0 -gcflags=github.com/glebarez/...=-d=checkptr=0`。`-race` 会顺带对所有代码打开 unsafe 指针检查（checkptr），它与数据竞争检测无关；项目用的纯 Go SQLite 大量使用 unsafe，这项检查在它身上开销很大。只对这两个第三方库关闭，race 检测本身和本仓代码的 checkptr 都不变。抽样 40 条测试：monitor 72 秒降到 44 秒，monthly 303 秒降到 226 秒。**不能改用 `-race=false` 让这些库完全不做 race 插桩**：PR #59 实测会让 race 检测器丢失同步关系，在 `encoding/json`、gorm 的内部缓存上报出误报（本机同样复现，完整插桩下为 0）。本机直接运行 `go test -race` 不受影响。
4. **测试清单以实际编译结果为准**：分配用的是 race 编译出的程序自己列出的测试清单（`-test.list`），不是耗时表。耗时表里没有的新测试按默认估计（monitor 30 秒，monthly 90 秒）分配，**照样会跑**。
5. **覆盖校验**：每个 race 任务开始时，`dev/run-race-job.sh` 用 race 编译出的实际清单调用 `dev/race-plan.mjs`，规划过程会证明每个测试恰好属于一个进程，漏了或重复都会让该任务失败。（原来 `test` 任务里单独的校验步骤与此重复，且要额外编译两次，已去掉；本地仍可用下文的 `--verify` 命令检查。）

当前配置（`dev/race-plan.mjs` 的 `racePackages`）：

| 包 | 并行任务 | 每任务进程数 | 串行任务（每任务 1 个进程） | 单进程预估上限 |
|---|---|---|---|---|
| monitor | 9 个（编号 0–8），共 27 个进程 | 3 | 5 个（编号 9–13）：全部 `TestToken*` 测试（每个任务先跑原生、再跑 race，所以比并行任务多分一个） | 15 分钟（目标） |
| monthly | 4 个（编号 0–3），共 12 个进程 | 3 | 1 个（编号 4）：`TestRetentionBoundedReceiverPayloadRace` | 15 分钟（目标） |

### 串行任务（对 CPU 争用敏感的测试）

有一类测试验证的是"受真实时间预算限制"的行为（例如一轮处理只能用 4 秒、提交成本要在预算内分摊、清理要在限定延迟内完成）。和别的进程抢 CPU 时，这类测试会失败。这类测试列在 `dev/monitor-race-serial.json`、`dev/monthly-race-serial.json`，放在串行任务里跑：**每台机器只跑 1 个进程**，不和其他测试并行。

清单格式：

```json
{"format_version": 2, "jobs": 4, "prefixes": ["TestToken"], "tests": ["TestSomeBudgetCase"]}
```

- `prefixes` 按测试名前缀整批归入（monitor 的全部 `TestToken*`，数量以本次编译的测试清单为准），`tests` 逐个列出；`jobs` 是串行任务的数量，这些测试按耗时均分给它们。
- **依据**：v1.18.48 在真实 CI 上试过每台机器 3 个进程，两轮里有 19 个不同的 `TestToken*` 测试和 1 个 monthly 性能测试失败，其余约 3900 个测试全部通过。所以只把这些测试单独运行，其余测试保持 3 个进程并行。
- **只有证据充分才加入**：在并行负载下重复失败、单独运行稳定通过，才列入清单；不要把普通的慢测试放进来。
- 清单里的测试被改名、删除，或者某个前缀已经匹配不到任何测试时，CI 会报错，需要同步更新清单。
- 串行任务的预估总时长同样受 15 分钟目标约束；不够时增加 `jobs`，同时核算总任务数（第 2 节）。

### 串行任务的运行方式（`mode`）

| mode | 做法 | 当前用于 |
|---|---|---|
| `race` | race 模式运行，任何失败都让任务失败（允许单独重跑一次，见第 7 节） | monthly 的性能测试 |
| `native-gate-race-advisory` | 先在**正常模式**（不开 race）运行，所有断言都必须通过，包括性能指标；再在 race 模式运行，只有数据竞争、panic、测试程序卡死、找不到失败测试会让任务失败，其他失败只在 Summary 列为"Race-mode advisory failures" | monitor 的全部 `TestToken*` |

为什么令牌测试用第二种方式：这批测试里有大约 100 个检验"在多少毫秒内至少处理多少条"这类性能指标。race 模式会让程序慢好几倍，GitHub 的机器在 race 模式下达不到这些指标，即使一台机器只跑一个进程、单独重跑也一样。v1.18.48 验证期间有 20 个不同的令牌测试这样失败过，v1.18.44、v1.18.45 当时的 CI 也因此失败。这些指标是按线上（正常模式）速度定的，所以在正常模式下必须通过；race 模式继续检查数据竞争。

这是过渡做法：等这些测试改成不依赖机器速度（第 7 节"待修"），令牌测试恢复为 `race` 模式，和其他测试一样必须在 race 模式下通过。**新写的性能类测试不要依赖这个豁免**，按第 4 节的规则写。

预估值按 CI 上的实测耗时计算；多个进程同时跑会互相抢 CPU，实际会慢一些，所以目标上限定在 15 分钟，单进程超时 25 分钟，任务超时 35 分钟。

## 4. 开发者写测试的规则

1. **单个测试在 race 模式下尽量控制在 60 秒内**；超过 3 分钟的测试要在 PR 里说明原因。CI 的 Summary 页会列出每个进程最慢的 15 个测试。
2. **不要用真实时间等待**（长时间 `time.Sleep`、轮询等待真实时钟）。用可注入的时钟或缩短的测试间隔。
3. **不要假设测试独占机器**：同一台机器上会同时跑 3 个测试进程（串行任务除外）。所以：
   - 不要写固定路径的文件（用 `t.TempDir()`）；
   - 不要监听固定端口（用 `127.0.0.1:0`）；
   - 对执行时间的断言要留足余量。
4. **race 模式比正常慢好几倍**：如果测试必须验证某个正式时限（例如"最大规模的数据要在 5 秒内处理完"），可以在 race 模式下放宽**测试使用的时限**，正式代码里的时限值不变。做法参考 `internal/monthlydraft/archive_test.go` 中的 `TestArchiveFullRecordBoundRoundtrip`：用 `raceDetector` 常量（`race_enabled_test.go` / `race_disabled_test.go`）判断，把包内的时限变量临时调大。
5. **大量造数用批量 SQL**：上千行的测试数据，不要用 ORM 逐条插入（race 模式下非常慢）。用一条 `INSERT ... SELECT`（递归 CTE）或批量插入。
6. **新写的测试如果检验"在多少秒内完成"这类真实时间预算**：先在本地模拟并行负载跑一下（例如同时跑 3 个 `dev/run-race-job.sh` 任务）。如果会失败，优先改成不依赖真实时间；做不到的，在 PR 里说明，并加入串行清单（`TestToken*` 前缀的测试会自动进入串行任务）。
7. **新增需要外部程序的测试**（例如需要预先编译的采集器）：在 `dev/run-race-job.sh` 里统一准备，并通过环境变量传给测试；不要假设测试会落在某一个特定任务里。

## 5. 维护：刷新耗时表与调整任务数

### 什么时候刷新耗时表

- 新增或明显改变了一批慢测试之后；
- CI 的 Summary 显示各进程耗时明显不均（最慢和最快相差超过 3 分钟）；
- `race-plan.mjs` 报错 "predicted race process exceeds the 14-minute target"。

### 怎么刷新

```bash
# 1. 下载一次（或几次）完整通过的 CI 的耗时记录
gh run download <run-id> -p 'monitor-race-*' -D /tmp/race-monitor
gh run download <run-id> -p 'monthly-race-*' -D /tmp/race-monthly

# 2. 更新耗时表（多个 run 时每个测试取最慢的一次；失败或未完成的测试保留原值）
go test -race -list . ./monitor > /tmp/monitor-list.txt
node dev/update-race-timings.mjs monitor --run <run-id> --listing /tmp/monitor-list.txt /tmp/race-monitor
go test -race -list . ./internal/monthlydraft > /tmp/monthly-list.txt
node dev/update-race-timings.mjs monthly --run <run-id> --listing /tmp/monthly-list.txt /tmp/race-monthly

# 3. 检查分配结果
go test -race -list . ./monitor | node dev/race-plan.mjs monitor --verify
go test -race -list . ./internal/monthlydraft | node dev/race-plan.mjs monthly --verify
```

耗时表只包含测试名和秒数，不包含日志或任何业务数据，可以直接提交。

### 怎么调整任务数

测试总量增长、刷新耗时表后仍超过 15 分钟目标时：

1. 改 `dev/race-plan.mjs` 里 `racePackages` 的 `jobs`；
2. 同步改 `.github/workflows/ci.yml` 里 `race-monitor` / `race-monthly` 的 `matrix.job` 列表：并行任务编号 0 到 `jobs-1`，有串行清单的包再加一个编号 `jobs`（`dev/tests/race-plan.test.mjs` 会校验两者一致）；
3. 重新核算并发总数（第 2 节），保持测试阶段的任务数不超过 20。`processes` 已是 4（runner 为 4 核），不能再加；再超时优先缩短最慢的测试（第 4 节），或刷新耗时表重新均分。

## 6. 排查失败

- **哪个测试失败**：在失败的 race 任务日志末尾，`dev/run-race-job.sh` 会列出 `failed: <测试名>`，以及是否做了重跑、不重跑的原因（`not re-run: …`）；Summary 页列出失败和未完成的测试，以及偶发失败清单。
- **完整输出**：每个进程的 Go 测试事件保存在任务的 artifact（`monitor-race-<n>` / `monthly-race-<n>`）里，保留 7 天。
- **本地复现某个任务**（和 CI 完全相同的分配和并行方式）：

  ```bash
  dev/run-race-job.sh monitor 3 /tmp/race-out     # monitor 第 3 个任务
  dev/run-race-job.sh monthly 0 /tmp/race-out     # monthly 第 0 个任务
  ```

- **只跑某一个测试**：`go test -race -count=1 -run '^TestName$' ./monitor`。

## 7. 偶发失败（flaky）的处理

### 自动重跑一次

race 任务里有测试失败时，`dev/run-race-job.sh` 会等这台机器上的所有进程结束，再把失败的测试**单独重跑一次**（同一台机器上不再有其他测试争用 CPU）：

- 重跑通过：任务通过，但会在 PR 页面标出黄色警告（"Flaky race test"），并在 Summary 里列出"Flaky race tests"清单；
- 重跑仍然失败：任务失败；
- 以下情况**不重跑，直接失败**，因为它们不是机器快慢造成的：
  - 报告了数据竞争（`WARNING: DATA RACE`）；
  - 测试 panic，或测试程序整体超时；
  - 进程失败但找不到是哪个测试失败；
  - 同一个任务里失败的测试超过 5 个（`dev/race-failures.mjs` 的 `raceRerunMaxTests`），这说明是系统性问题。

判断逻辑在 `dev/race-failures.mjs`，单元测试在 `dev/tests/race-failures.test.mjs`。

### 偶发失败必须修

重跑只是为了不让偶发失败卡住发版，**不能一直靠重跑**：

- 每次 CI 列出的偶发失败清单就是待修清单。由负责该模块的开发修复，原则上在下一个版本修掉；一时修不了的，记录原因和计划。
- 修法见第 4 节：不依赖真实时间；做不到的，放宽 race 模式下测试用的时限，或者加入串行清单。
- 同一个测试多次被列为偶发失败，又一直没修，要在发版评审时提出来。
- 重跑掩盖不了真问题：稳定会失败的测试，重跑一样失败；数据竞争不会重跑。

### 已知情况

- 已修复：`TestArchiveFullRecordBoundRoundtrip`、`TestRetentionFullReceiverPayloadPerformance`（拆分为两个：完整 512KB 负载的 `TestRetentionFullReceiverPayloadPerformance` 只在非 race 模式运行，作为单独的必过检查；race 模式运行 32KB 负载的 `TestRetentionBoundedReceiverPayloadRace`，记录数不变、正式时限不变）。
- 已列入串行任务：全部 `TestToken*` 测试（`native-gate-race-advisory` 方式，见第 3 节），以及 monthly 的 `TestRetentionBoundedReceiverPayloadRace`（`race` 方式）。
- 已修复：`TestTokenMeteringPaginationCrashResumeAndFencing`（原来要求恢复后一轮内写完，慢机器上稳定失败；改为最多 4 轮，仍检查结果正确）。
- 待修（v1.18.48 验证期间在真实 CI 上出现过）：
  - 在 race 模式下达不到性能指标的令牌测试（共 20 个，集中在 `token_metering_budget_test.go`、`token_commit_latency_test.go` 等）：改成不依赖机器速度后，令牌测试恢复 `race` 模式；CI 每次的"Race-mode advisory failures"清单就是这份待修清单；
  - `TestTokenReviewReplayFailureAndAtomicCompleteness`：单进程也偶发失败；
  - `TestFinanceGiftSeriesBudgetsAndLocks/timeout`：并行时偶发"deadline not respected"；
  - `TestTokenDetectionFairnessMinuteBacklogRestartRecovery`：race 下约 6 分钟，每轮有 5 秒时限，需要观察。
- 历史上 v1.18.44、v1.18.45 的 CI（每台机器 1 个进程）也有 `TestTokenDetection*` 等令牌测试偶发失败，说明这批测试本身对机器快慢敏感，和并行方式无关。
- 待观察：`internal/usagebill/exportjobs` 的 `TestExpiryAndCancellationPreserveOpenLeaseOnly`，机器很忙时偶发"产物未清理"。

## 8. 发版时的 CI

| 场景 | 做法 | CI 行为 |
|---|---|---|
| 正式版、RC | 在发版分支开 PR 到 `main`，等该提交的 PR CI 全部成功，再在 PR 最新提交上推唯一的 `v*` 标签；上线稳定后再合并 PR | 满足第 2 节条件时复用 PR 测试，只做密钥扫描、镜像扫描和发布 |
| 紧急修复 | 可以直接在发版分支打标签，不必等 PR | 没有可复用的证据，完整测试后发布 |
| CI 临时故障 | 同一提交只"重跑失败任务"，不移动标签 | 已成功的任务不重跑 |
| 修改代码 | 新提交用新版本号（递增 RC），已发布的版本号不指向别的提交 | 按新提交重新判断 |
| 回滚 | 线上切回上一版的镜像摘要，不需要重新跑 CI | 不涉及 |
| 只想确认某个分支能否通过 | `gh workflow run ci.yml --ref <分支> -f verify_only=true` | 全量测试和扫描，不发布 |

- PR 会跑一次 CI，合并到 `main` 后还会再跑一次（合并提交与标签提交不同，发布 `:main`、`:latest` 镜像）。
- 手动运行不勾选 `verify_only` 时仍按原流程发布，不要当作预览使用。
- **避免同时推送多个标签或同时触发多个 CI**：它们共用 20 个并发名额，会互相排队，每一轮都变慢。

## 函数长度检查（只许变好）

`test` 任务在 `go vet` 之后运行 `go run ./dev/funcsize`：

- 新写的函数不得超过 120 行或 40 个分支点（if/for/range/case）。
- 现有的超长函数登记在 `dev/function-size-baseline.txt`，只能变短或删除，不能继续变长。
- 重构让某个函数变短或拆掉后，运行 `go run ./dev/funcsize -write` 更新基线；基线文件的改动要在 PR 中能看到，行数或分支数只能减少。
- 检查失败时，优先把函数拆小，不要为了通过检查去改基线。
