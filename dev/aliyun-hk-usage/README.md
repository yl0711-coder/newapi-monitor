# Independent usage collector: bounded continuation

This is a separately deployed source-side tool, **not a modification of New API**,
not a Monitor runtime dependency, and not an automatically installed service.
No deployment, timer activation, source access, or cursor adoption is performed by
tests or by importing these modules. The existing Monitor image excludes `dev/`.

## Compatibility and bounds

- Keep the v1 eighteen-field `aliyun-hk` usage envelope. Source type 2 is consume,
  type 6 is refund. Preserve quota integers and refund sign; unknown caches remain
  null. This tool never decides customer exclusions or billing conversion.
- Keep the existing 300-second business window, 120-second lag, 500 rows per SQL
  page, 24 queries per window per round, four windows per round, one connection,
  keyset `(created_at,id)`, and MySQL `MAX_EXECUTION_TIME(3000)` hint.
- A full 24th page is **not** EOF. Save the acknowledged page position and yield;
  another bounded round checks the tail. This also works for more than 12,000 rows
  having the same timestamp. Page progress is transport evidence, not proof of
  business completeness. Late inserts behind the keyset require separate backfill.
- One SQL page is fully validated before sending any group. Split SLS groups at
  128 KiB of encoded JSON, conservatively below receiver limits even with JSON
  escaping/metadata expansion. Reject invalid source fields and oversized records.
  The CLI partitions an already-validated SQL page and journals each acknowledged
  transport group, without waiting for the entire SQL page. Slow groups can thus
  make progress across round budgets. EOF commits only after the whole queried
  tail is sent. An interrupted group or lost acknowledgement can replay events:
  downstream `(site_id,source_log_id)`
  deduplication remains mandatory, and conflicting economic facts must be rejected.
- A cooperative reserve avoids starting new work late. A process-local 45-second
  POSIX timer includes configuration, authentication, query, SDK retry and state
  commit. Its `BaseException` deadline escapes SDK `Exception` retries. Database
  cleanup follows and can use its configured socket timeout. Retain the existing
  independent **60-second oneshot start limit** as a last resort; do not infer a
  production latency guarantee from the offline tests.

## Durable state and crash recovery

All modifications require the nonblocking `run.lock`. State files must be regular
files, not symlinks or FIFOs; the state directory must not be group/world writable.
Atomic writes use an owned unique temporary file, file fsync, rename and directory
fsync. Invalid state fails closed: no automatic deletion, reset or cursor guess.

`next-window` remains the legacy aligned integer: the first whole window still
needing completion. `page-progress.json` has exactly these fields:

```json
{"version":1,"binding":"source-identity-sha256","window":1797728400,"created_at":1797728401,"source_id":500,"complete":false}
```

The binding covers the non-secret site, source endpoint/port, database/read user,
SLS project and logstore. Secret rotation does not change it. Different source
bindings, unsupported versions, malformed numbers or mismatching parents stop.

| Interruption | Resume behavior |
| --- | --- |
| Before a SLS group acknowledgement | Retain previous acknowledged group; replay only uncommitted tail |
| SLS group succeeded, journal not durable | May replay that group's IDs; receiver deduplicates |
| Page journal durable | Resume strictly after its `(created_at,id)` |
| EOF confirmed, parent not advanced | Durable `complete=true` journal commits the parent without refetching |
| Parent advanced, old complete journal remains | Accept exactly one completed preceding window, then start the next |
| No parent, fresh journal from interrupted initialize | Retry only the exact same initialization |
| Bad/unknown state | Stop and preserve evidence for an approved repair |

Do not remove a progress file to make a failure disappear. A reverse switch to the
old collector ignores page progress, can replay a partial window, and reintroduces
its dense-window limitation. Such a switch needs an explicit recovery decision.

## Configuration and explicit commands

Use the collecting host's separately installed, fixed-version `pymysql` and
`aliyun-log-python-sdk`, the Aliyun CLI and trusted RDS CA. SDK/CLI versions must be
recorded and verified in isolated Linux acceptance before deployment; this change
does not install or upgrade them. The SDK's public `LogClient.timeout` property is
set to five seconds; see the [official client implementation](https://github.com/aliyun/aliyun-log-python-sdk/blob/master/aliyun/log/logclient.py).
Linux arm64 acceptance additionally exercised SDK 0.9.57 with synthetic HTTP
transport: protobuf/compression, the public timeout, retry cancellation, and an
actual CLI run stopping at its 45-second budget without moving progress. This is
not real cloud validation, the deployed SDK version has not been changed, and
the approved target host's exact versions must still be checked before rollout.

Required environment variables contain **references**, never literal credentials:

- `HK_USAGE_SLS_PROJECT`: approved SLS project.
- `HK_USAGE_RAM_ROLE`: collecting ECS role name.
- `HK_USAGE_DB_SECRET_NAME`: approved OOS reader-secret reference.

Optional paths: `HK_USAGE_DB_CONFIG` (default `/etc/nexusapi-hk-usage/db.json`, with
`host` and integer `port`); `HK_USAGE_DB_CA` (default sibling `ca.pem`);
`HK_USAGE_STATE_DIR` (default `/var/lib/nexusapi-hk-usage`);
`HK_USAGE_ALIYUN_CLI` (default `/usr/local/bin/aliyun`). RDS is restricted to a
Hong Kong RDS endpoint and the `hk_usage_ro` / `newapi` source. TLS validation and
session read-only mode stay enabled. Actual secret values exist only in memory.
Logs omit arbitrary exception bodies, driver details and secret subprocess output.

The following commands are an interface reference, **not production authorization**:

```bash
python3 dev/aliyun-hk-usage/collect.py initialize --from-time <aligned-epoch>
python3 dev/aliyun-hk-usage/collect.py adopt
python3 dev/aliyun-hk-usage/collect.py sync
```

`initialize` only accepts an explicitly chosen recent 24-hour boundary and absent
parent cursor. Existing legacy cursors require an explicit, approved `adopt`
after their identity has been checked; adoption adds binding without moving the
parent. Repeating adoption cannot erase an existing page journal. Do not run old
and new collectors together. This replacement implements only initialize/adopt/sync;
it does not replace any old smoke/check operational helper. Historical transport
uses the separate explicit job tool below. `--from-time` on sync/adopt is rejected, not silently ignored as if it
were backfill. Deployment, service configuration, recovery and activation require the
separate operational acceptance and approval.

## Channel list

With `HK_USAGE_CHANNELS=1` (off by default), `sync` also reads `id`, `name`,
`status` and `base_url` of every channel after the usage round. Only the host
name of `base_url` is sent; the key column is neither read nor granted. The list
is one record of kind `channels`, sent when it changed and otherwise about once
an hour. `channels.json` in the state directory only avoids repeats and may be
lost. A failure is reported as `failed:<type>` and never fails or delays usage.

The reader needs `SELECT (id,name,status,base_url)` on `newapi.channels`. Switch
this on only after the AWS receiver that knows the `channels` kind is deployed:
an older receiver stops at the record, usage included.

With `HK_USAGE_NAMES=1` (off by default) it likewise sends one record of kind
`names`: ID and name of every user, and of the tokens that appear in `logs`. The reader
needs `SELECT (id,username)` on `newapi.users` and `SELECT (id,name)` on
`newapi.tokens`; never grant the token key, passwords or e-mail. The same
receiver-first order applies.

## Hourly check

With `HK_USAGE_HOURS=1` (off by default) `sync` finally sends one record of kind
`hours` for each closed hour: count and quota of consume and refund records, the
highest log ID, and per record `group_ratio`, `user_group_ratio`,
`billing_source` and `wallet_quota_deducted` from `other`. Nothing else from
`other` is read out. Monitor compares the totals with what it imported.

It starts at 2026-12-07 00:00 Beijing and works forward, at most 12 hours per
run, so the history is caught up by the normal timer without a separate job.
Every hour is read ten minutes after it closed and again 24 hours later. Progress
is in `hours.json`; losing it only sends the hours again. An hour with more than
500 records is sent in parts. An hour above 50,000 records is refused and stops
this check (never usage), which Monitor then reports.

No new database grant is needed. The same receiver-first order applies.

## Balances and log details

`HK_USAGE_ACCOUNTS=1` (off by default) sends one record of kind `accounts`:
balance, lifetime consumption and creation time of every user, and owner, group,
lifetime consumption and deleted flag of every token. It is sent when it changed
and otherwise hourly.

`HK_USAGE_DETAILS=1` (off by default) sends records of kind `details` for log
types 1 to 6: timing, text and the keys of `other` listed in `OTHER_KEYS`.
`admin_info`, channel data and unknown keys never leave the process. It starts at
the site's first day and follows the log; progress is in `details.json`, and
losing it only sends the logs again.

Grants needed in addition: `SELECT (quota,used_quota,created_at)` on
`newapi.users`, `SELECT (user_id,group,used_quota,deleted_at)` on
`newapi.tokens`, `SELECT (content,use_time,is_stream)` on `newapi.logs`. The same
receiver-first order applies.

## Uninstalled service candidates

`deploy/` contains reviewed candidates, not an installer. The service retains the
existing state directory, vendor path, dynamic identity, read-only filesystem,
192 MiB memory and 25% CPU caps. Its required `EnvironmentFile` provides the three
non-secret references above. The old service has no such environment file:
copying only the new Python entrypoint would fail configuration. Deploy all three
Python modules together, populate the separately protected reference file, and
verify the collecting host's Python/SDK/CA and effective unit before running.
Do not copy an unfilled example into an enabled service.

The timer is unchanged in frequency (five minutes, not persistent). Installing
or reloading units does not authorize enabling them. The service runs only
`sync`; initialization or legacy adoption is never an automatic pre-start action.
The candidate adds explicit process-group termination and a five-second stop
grace after its 60-second start timeout. These are configuration values, not
measured production termination times or proof that a server query has ended.
Preserve progress on stop; a partially acknowledged group may replay safely.

Service execution and filesystem/identity semantics require actual Linux systemd
acceptance on an approved host. Static Python contract checks are not a substitute.
Do not run a historical job in an unrelated dynamic identity that could take
ownership of the live `StateDirectory`; its invocation and identity are reviewed
separately in the historical recovery operation.

## Offline regression

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest discover -s dev/aliyun-hk-usage/tests -v
```

Only Python standard-library dependencies are required. Tests deny sockets, use
small task-owned synthetic state, and include actual child process exit at page,
complete-journal and parent commit points. An additional child verifies an actual
POSIX alarm interrupts blocking code despite an `except Exception` retry loop.
This standard-library suite is separate from the extra fixed-SDK integration
fixture; it is not a claim of power-loss or actual RDS/SLS acceptance. No production
credentials/configuration are imported. No database copies or persistent test
services are created; temporary state is cleaned after each test.

## Independent historical jobs

`backfill.py` supports an explicitly bounded source-RDS recovery job, not a reset
of normal intake and not a change to New API. Prefer replaying already archived
S3/SLS data where available; querying RDS or sending recovered events requires the
separate operational authorization. No source request occurs on create or status.

```bash
python3 dev/aliyun-hk-usage/backfill.py create --job-id <unique-job-id> \
  --from-time <aligned-epoch> --to-time <exclusive-aligned-epoch> \
  --approval-ref <approved-ticket-reference>
python3 dev/aliyun-hk-usage/backfill.py status --job-id <unique-job-id>
python3 dev/aliyun-hk-usage/backfill.py run --job-id <unique-job-id>
```

The range is `[from,to)`, both five-minute aligned, already closed with the same
two-minute lag, and at most one hour. Old source times are accepted only through
this separate job interface; normal initialize still rejects dates over 24 hours
old. `approval-ref` records a ticket/reference, **does not grant authorization**,
and must never contain passwords, credentials or personal data.

`HK_USAGE_BACKFILL_DIR` defaults to `/var/lib/nexusapi-hk-usage-backfill`, disjoint
from the normal state directory. Each job keeps an immutable `manifest.json`, its
own `progress/next-window` and page journal bound to the full manifest, and one
`last-round.json` transport report. Changing range, approval reference, source
binding or manifest version is rejected; repeated create cannot reset progress.
An interrupted initial create can recover only the same manifest/fresh state.
Orphaned or corrupted progress is not automatically adopted or deleted.

Run retains the existing 500-row/three-second SQL and 24-page/four-window round
bounds, transport groups and 45-second process budget. It stops at the exact job
end, even if the live source clock is much later. It also acquires the normal
collector's existing source-access lock, serializing normal/backfill source I/O
without writing normal progress. Lock contention returns a visible failure, not
a completed/empty window. No automatic scheduler, retry loop or job expansion is
installed. An authorized operator reruns a pending job; repeat transport under a
new job remains safe only because downstream event identity/conflict checks stay
enabled.

`transport_complete` means this scan's bounded sends finished. It is **not** source
completeness, billing approval, receipt of S3 objects or proof of zero business
usage. Status explicitly keeps `coverage=unverified`. Rows arriving behind the
keyset later require another approved scan/reconciliation. `last-round.rows` is
only that round's sent count; it is not the job total or a deduplicated fact count.
