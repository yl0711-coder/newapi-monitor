# Bounded HK intake rounds (H05-a, development only)

`New` requires explicit store, read-only archive, matching registered `Trust`
and budgets. It loads no credentials, opens no DB, and starts no worker/timer.
`Run` accepts a live fenced lease from its owner and performs one bounded round:

1. One S3 listing page, atomically observed by `Discover`. An explicitly rejected
   nonempty continuation is durably abandoned using `RestartScan`; the old round
   is not marked complete and existing jobs are retained.
2. Up to `PendingJobs` pending/retry/interrupted claims, with independent time.
3. Up to `AuditJobs` due imported-object rechecks, with independent time.

Whole-round maximum is two minutes; each lane and count is bounded and supplied
by the caller. Network work finishes before its lane deadline, reserving time to
persist backoff/quarantine with a still-live context. Nothing sleeps or writes
using a detached context. Concurrent calls on one runner fail `ErrBusy`.
Holder identity must be unique per process. The host still owns serialized
scheduling, lease acquisition/renewal, shutdown and per-binding fairness; no
production scheduling or Monitor startup integration is enabled here.

Pending and audit queues each inspect at most one indexed candidate per lane,
then test its database-time deadline. Audits are ordered by `verified_at`, not
listing time. Unchanged listing metadata cannot defer a due content check.
Reclaim increments claim revision even in the same term, fencing the old call.
Successful verification resets the retry streak; consecutive unsuccessful claims
back off exponentially to the caller's cap (never over 30 minutes).

Transport outage, changed metadata and fetch timeout are retried; invalid bytes,
bad checksum or source binding are quarantined. Unverified bodies do not supply
a trusted content hash. The immutable rejection stores discovered key/revision,
size/ETag/time only, atomically with quarantine and scope-wide risk/revocation.
Unexpected listing objects follow the same rule within the listing transaction.
Verified fact conflicts retain the more precise existing per-hour revocation.
Without a successful receipt, prior trusted content-conflict evidence prevents
automatic acceptance even after metadata changes or lease takeover. If a new
body no longer identifies the prior affected hours, integrity is blocked at the
source epoch as well as at the new known hours. A late bad-file rejection may
only replay its own invalid_archive evidence, never overwrite a content conflict.
Schema v20 keeps verified_etag (actual GET) separate from etag (listing); legacy
rows stay NULL rather than guessing historical observations.
There is no automatic unblocking, fact/receipt replacement or object deletion.

Commit errors stop the round even if they also wrap timeout, no-work or conflict
classifications, and expose `ErrCommitUnknown` through a redacted
error. No inserted count is guessed. Recovery must use durable jobs and original
receipt reconciliation, not assume a missing response means rollback. A replayed
rejection does not increment revocation twice. Recovery of unresolved in-flight
work does not itself certify source completeness.

Result counts describe this round's transport/import actions only. An error can
accompany earlier committed progress. A successful bounded round does not mean
the entire prefix/queue is drained, that an old quarantine has been resolved,
or that an hour is complete. S3 retention acknowledgements, coverage, business
exclusions, directory sync, summaries and report snapshots remain separate.

The local PG runner includes an actual `Reader -> Runner -> low-privilege PG`
test with only its S3 transport simulated in memory. No cloud identity, source
data, real notifications or public ports are involved. It does not certify
durability, production IAM, throughput or the unfinished Monitor host/UI.
