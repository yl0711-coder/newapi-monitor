# Site usage foundation (P02, work in progress)

This isolated domain follows the approved multi-site identity contract. Scope is
`(site_id, source_epoch)`; account references also contain `user_id`. Domain names,
user names and arrival time are not identity. Source epoch must be explicitly
registered; changing a domain, replaying or restoring PG does not create one.

The zero Scope is invalid. Account zero is the source's unknown bucket, **not** an
all-users filter or a known named principal. JSON IDs use decimal strings. These
types require `Validate` at trust boundaries; full HTTP decoding/authorization is
not implemented here, including unknown-field and duplicate-field rejection.

## Current implementation

### 2026-12-23 G–K consolidated fixes (H05-a, Sol self-test)

Prior trusted unreceipted conflicts cannot be replaced by a first successful
receipt; unknown historical impact blocks the source epoch. Completed dispositions
cannot be overwritten by late rejection. Observation pins are checked before
corruption, optional listing tags are not invented, and contradictory list echoes
cannot advance scans. Schema v20 only adds actual GET tag evidence to jobs;
migrations 1–19 and existing immutable receipts are unchanged. Regressions include
the independent deep-review examples, takeover/commit-unknown recovery, and a
test-only negative overlay. No real feed, host/UI integration or release enabled.

### 2026-12-23 A–F review corrections (H05-a, pending independent re-review)

Schema v19 adds immutable per-claim conflict dispositions, separately from
deduplicated content evidence. Steps 1–18 are unchanged. Reappearing conflicts
revoke again; a failed disposition transaction rolls back evidence and revocation
together. Original facts/receipts are never rewritten.

Verification cancellation/timeout cannot quarantine an object. Unknown commits
outrank recoverable errors at every coordinator stage. S3 pages require an
explicit termination flag and consistent counts. Completed-claim receipt replay
does not refresh verification timestamps or versions; only a newly claimed check
can do that. Explicit immutable approved shard sets support one namespace with
multiple registered shards, with the actual decoded shard rechecked in PG.
No production task, default credentials or report path is enabled.

### 2026-12-23 bounded intake and recovery (H05-a, Sol self-test)

Schema v18 appends verification-time metadata, bounded queue indexes and immutable
unverified-object rejection evidence. Earlier migrations 1–17 are unchanged.
`intake.Runner` now composes listing, claim, verification, import, network backoff
and periodic content audit in an explicitly invoked bounded round. Failed object
verification/unknown impact atomically quarantines and revokes the scope; repeated
rejection cannot revoke twice. Interrupted attempts can be reclaimed with a new
claim revision. See [intake contract](intake/README.md).

The earlier v17 statement about missing queue coordination/static issues is now
historical: the component coordinator exists and full tagged lint passes. This
does NOT enable a host timer, real S3 credentials, Monitor startup/login/report
routes, source completeness proof, directory sync, summaries or UI. Those remain
separate work, as do persistence/capacity and independent acceptance.

### 2026-12-23 atomic raw import (H05-a, Sol self-test)

Schema v17 adds immutable events/import receipts, scoped token/channel references,
batch-hour evidence and conflict audit. Steps 1–16 remain unchanged. Claims pin
observation/attempt/writer term before network work; Import rechecks them and the
registered transport under the fence. Bulk SQL preserves source integers,
NULLs, case and unknown ID zero. Same event fingerprint is a duplicate, never
an overwrite; channel-name-only replay retains the first stored observation.
An import receipt is proof of that transaction, not current source completeness.

Known conflict hours are blocked and revoked after rolling back business work,
within the same transaction; unknown impact blocks/revokes the scope. Existing
facts and receipts stay immutable. H05-c/H06 business readers must enforce the
per-hour manifest revisions; this is not yet a safe enabled report API.
The first Unix hour (start 0, valid positive source seconds) is now representable.

Receipt reconciliation, bounded network retry and in-flight writer takeover are
local APIs only. No queue scheduler, invalid-archive failure coordinator, periodic
audit loop, real S3 connection, completeness proof, rule exclusion, aggregation,
publication or HTTP/UI is enabled. These and persistence/performance checks are
still required. Full static lint also has recorded pre-existing foundation
issues; this development checkpoint is not PR/release acceptance.

### 2026-12-23 archive discovery (H05-a, Sol self-test)

Schema v16 adds scan_state, ingest_jobs and immutable scan_pages receipts;
steps 1–15 stay unchanged. After explicit access installation the scoped writer
can persist one validated listing page and its next position atomically through
the existing lease/source/schema gate. Same expected revision+page replays its
receipt, different contents conflict; uncertain commit can be retried against
that receipt. Completed rounds restart at the prefix head. An explicit token
restart preserves jobs without certifying the abandoned round complete.

Metadata changes reopen verification with an observation revision. A future
job claimant/importer must pin and recheck that revision: metadata observations
alone never certify content unchanged or imported. This is not yet an importer,
worker, scheduler, periodic content audit or business completeness proof.
Runtime provisioning remains explicit; no migration or grant runs at startup.
Actual source/S3 integration, fact import and publication/UI remain disabled.

### 2026-12-23 A–E review fixes (pending independent review)

Schema v15 is an additive correction; steps 1–14 are unchanged. Historical
receipt actors no longer depend on the restoring session identity. Forced
actor RLS still protects ordinary INSERT and actor-private reads; only an
explicitly privileged isolated restore may reproduce other actors' history.
New command receipts retain ApprovalRef; session audit joins by actor and
transaction ID. Principal pause and its automatic session revocations share
that transaction/receipt. Legacy receipts are not assigned invented approvals.

QualifiedAuthority uses one versioned primary observation per review, never a
second boolean-only source lookup. WithAuthorizedViewRead brackets final
authorization with fresh revision checks; the final revision observation is
the local delivery decision point. Cross-database observations and actual
network transmission are not atomic. HTTP/login integration is still absent.

Directory holds and purge markers lock prefixes in ascending order. A rejected
predecessor with known recovery metadata and no profile contribution is not a
name dependency; unknown metadata remains protected. Accepted predecessors are
conservatively protected. This does not delete profile history or enable Sweep.

GC preview retries a fitting object on the next page when only the remaining
page bytes are insufficient; a single oversized object has an explicit skip
and advances the cursor. Counts by kind and oldest eligible age accompany
known bytes/unknown payload counts. These are page statistics, never a frozen
purge manifest or permission to delete. Local tmpfs logical-restore tests do
not certify durable storage, PITR, production capacity or feature readiness.

### 2026-12-23 consolidated foundation handoff (development)

Schema v14 adds maintenance-only auth capability certificates (profile 1 plus a
deterministic definition digest), without changing migrations 1–13. Explicit
installation can certify an unversioned v13 profile only after its complete
footprint is proven. Missing/revoked grants, partial registration, OID replacement
or an unsupported certificate refuse installation; no speculative re-grant.
Future capability changes require a reviewed profile upgrade, not a schema-number
guess. Earlier unknown/incomplete profiles do not have an auto-repair path.

ReadViewRevision now uses a fixed scope/epoch/version-handshaken function owned
by the narrow read definer; report/ops/directory still have no raw view table
access or writer credentials. WithAuthorizedViewRead composes qualified auth,
revision review and buffered delivery. It remains a core primitive, not an HTTP
snapshot/TTL/query-manifest implementation or production login integration.
Runtime auth rejects SET ROLE identity substitution and missing capability grants
remain revoked across reinstall. No worker, frontend, source or deployment is
enabled by these changes. See the external consolidated Astra handoff.

### 2026-12-23 version protection and read-only GC preview (development)

Schema v12/v13 adds metadata, not business payloads: hour_state/builds,
build_holds/directory_holds/directory_payload_state, view_state/view_revisions
and the future gc_runs ledger. Historical migrations 1–11 remain unchanged.
Build allocation consumes the per-hour next generation atomically; metadata
cannot be deleted or reassigned. Publication requires digest/check metadata;
current/running heads must reference ready/building versions at commit.
Actual fact aggregation/verification and business publication remain H05 work.

HoldVersions/ReleaseHolds use the writer fence and sorted, atomic version locks.
Holds are permanent records, explicitly released with evidence, never expired
by review deadline. Released refs cannot be resurrected. Purging/purged payloads
refuse new references. A held directory version also protects earlier payload
dependencies; profile history remains undeletable. Pre-v12 directory receipts
have no invented payload/recovery proof: absent metadata fails closed.

New directory payload metadata is created by a narrow trigger; publication time
is recorded by the head trigger, not client input. A recovery-evidence reference
is only a reference supplied by a trusted workflow, not proof that a real restore
was performed. These synthetic tests do not certify any production recovery set.

PlanGC is a maintenance-only read-only consistent transaction through the scoped
writer connection. It takes no lease and writes no gc_run or purge marker. A
bounded primary-key window precedes joins/size lookup; output is per-page counts,
reasons, known directory payload bytes and an explicitly unknown build-payload
count (business payload tables do not exist yet). A truncated result/resume key
is NOT a complete total or an authorized deletion list. Minimum candidate age
is at least 24 hours; production policy and budgets still need approval.

ReviseView separates ordinary visibility progress from directory/global/recovery
revocation. Control commands have immutable scope+ID receipts and CAS; unblocking
also advances global revocation so old views cannot revive. CheckViewRevision is
only the revocation component: it neither authorizes a user nor issues/verifies
an HTTP snapshot, generation manifest or five-minute TTL.

There is NO Sweep, chunk deletion or purge-completion path in this phase.
Existing chunk/profile deletion guards remain. Internal synthetic tests can
advance metadata to purging to exercise races, without deleting any payload.
H05 must implement approved, bounded execution/rechecks and recovery; H06 must
integrate real login, snapshots and UI. Do not interpret this as P02/Q4/HK ready.

### 2026-12-23 authentication journal (development)

Schema v11 adds immutable command receipts and trigger-based mutation audit.
ExecuteAuth is the new controlled command entry for principal/grant changes,
qualified session issue and revocation. It uses the existing transaction cores:
source checks precede DB locks; receipt reservation, mutation and audit commit
together. Same DB actor/command ID/parameters replay the original result without
extending TTL; changed parameters conflict. Failed commands leave no receipt.

Receipts are actor-private via forced RLS and an explicit actor predicate;
actor is the actual DB session identity, not caller-supplied text. The digest
covers the complete typed request. Audit uses the same PostgreSQL transaction
ID and records target identity, revision, action, approval reference and DB
actor; session identifiers are digested, not copied into audit. No passwords,
API keys, cookie tokens, prompts or user names enter audit. Audit is a technical
DB-actor trail; verified human-operator attribution belongs to future HTTP/login
integration and must not be inferred from the target subject.

ReconcileAuth is a fresh bounded read by the same service DB actor, requiring
no live upstream. A matching receipt proves the committed command; missing
is NOT proof of rollback while the original transaction may remain unresolved.
A commit error returns ErrAuthCommitUnknown, never guessed success. Journal
rows/audit do not enter business payload GC and need growth budgets.

Legacy trusted mutation primitives also trigger audit but do not accept command
IDs. New routes must use ExecuteAuth, not invent retries around the primitives.
HTTP/Monitor wiring, holds/revocations/GC and production validation are unfinished.

### 2026-12-23 authentication capabilities and source binding (development)

Schema v10 adds only auth_access and auth_session_sources. Historical steps
1–8 remain byte-for-byte unchanged. Explicit owner-only InstallAuthAccess
registers existing dedicated NOLOGIN auth-read, session-write and grant-admin
groups with permanent name/OID bindings. It rejects ACL/membership/ownership
drift, conflicting role reuse, replacement OIDs, unknown managed grants and
invalid approval references, rather than silently repairing them. Real LOGIN
provisioning remains an independently audited deployment action.

Runtime auth-read can read only the auth ledger/bindings. Session-write may
issue/revoke sessions but cannot enroll principals or change grants. Grant-admin
may manage principals/grants and revoke sessions but cannot issue them. None
owns the schema or reads business tables. Source credentials are immutable,
inserted only by the session service in the same transaction as session creation.
Missing source bindings never get inferred/backfilled from current source state.

CreateQualifiedSession requires trusted login credentials and a versioned main
primary adapter. QualifiedAuthority is the exported HK authorization adapter;
the previous boolean ledger reader is now package-private (ledgerAuthority),
retained only as an internal component and legacy-behavior regression evidence.
Old unbound sessions, changed source revisions including positive rollback,
epoch mismatch and failed final review cannot yield business results.

Monitor HTTP/login integration, real main auth_version write-path coverage,
command audit/idempotence, holds/revocations/GC and deployment are NOT complete.
No role is installed on startup and no live task or route is enabled.

### 2026-12-23 comprehensive-review corrections (Sol self-test)

At this earlier correction checkpoint schema was v8; all eight historical SQL files are unchanged. The
write migrator pins READ COMMITTED so legacy commits made during a table-lock
wait cannot evade the pre-v6 history gate. Access installation uses the same
approval-reference contract as authorization maintenance. Formal tests include
the independent counterexamples, every older embedded version, real v6/v7
data, rollback/retry and preservation of existing policies/ACLs on rejection.

`withDirectoryRunTx` is the internal foundation gate for future writes to an
existing staged directory run: writer fencing, scope/source locks, current
run ownership and active producer/binding are checked. It refuses orphan
takeover; no recovery protocol or directory importer has been implemented.
New staging must derive owner_term from the validated lease. Producer term and
writer term remain independent. All future directory writers must use this
gate; the lower-level callback is not an archive-facing API.

`OpenPools` is opt-in and lazy, with separate capability connectors. It reserves
at most one writer connection and two reader connections TOTAL, not per role.
Both switches off opens no pool. No idle connections are retained. Callers
must use bounded operation contexts and divide the total budget across any
processes/instances; per-process limits are not a distributed semaphore.
Authentication and Monitor startup/HTTP wiring remain unfinished; these
primitives are not evidence of P02/Q4 completion or permission to enable HK.

The dated review sections below are historical checkpoints, not the current
schema number or current acceptance state. See the external Sol workboard.

- Identity types and five identity tables: sites, origins, bindings, shards and
  accounts, with a separate migration ledger. No origins or live permissions
  are seeded. Historical identities and bindings cannot be reassigned/deleted.
- `pgstore.Migrate(ctx, dedicatedDB)` applies embedded expand-only SQL in one
  transaction under a nonblocking transaction-level migration lock. It verifies
  every known version/name/checksum and rejects unmanaged prototypes. Never use
  it from application startup. A commit error requires a fresh history check.
- `CheckCompatibility` is read-only. Future schemas are accepted by an old reader
  only if their privileged migration history explicitly declares that reader
  compatible. `CheckWriterCompatibility` and old migrators reject all unknown
  future versions. New migrations default to their own version as reader floor;
  lowering it requires actual compatibility tests and a reviewed manifest change.
- Public schema/table/function permissions are revoked. This does **not** yet
  by itself implement service-role isolation; explicit access installation below
  is a separate maintenance action, not part of migration or application startup.
- Migration 0002 adds a permanent per-origin writer fence. `NewWriter` requires
  a dedicated pool, explicit Scope and nonzero transaction/statement/lock/TTL
  budgets. It creates no connections or tasks. `Acquire`, `Renew`, `Release`
  use PG time and monotonic terms; even the same holder cannot reacquire a live
  lease. Source/site state and the fence are checked inside each short write
  transaction and again before committing. Expired work rolls back. An uncertain
  commit must be reconciled through a business receipt before retrying.
- All future domain writes must use the internal fenced transaction gate.
  Writers take a shared transaction-level schema lock and validate the migration
  ledger; the maintenance migrator takes it exclusively. Row locks are scoped
  by site+epoch. The pool itself is supplied/shared by the runtime, not grown by
  each importer. These APIs are not remote authorization or a finished importer.
- Migration 0003 establishes directory producers, receipt/staging runs, chunks,
  profile versions and a forward-only accepted head. Producer term+sequence is
  distinct from both source epoch and writer term. A missing manifest is NULL,
  not an empty directory; either delivery order is permitted. Terminal receipts,
  manifest identity and profile history are immutable. Profile inserts require a
  staging version and a deferred accepted-version check at transaction commit.
- Directory transport counts/bounds and binding kind are checked structurally.
  Canonical bytes, full payload digests, duplicate source IDs, shrink/empty policy,
  privacy revocation and current projection are still H05-b work. DB acceptance
  is a trusted-verifier transition, not evidence that those checks exist today.
  Chunks cannot yet be purged: retention/holds/GC must be added and tested before
  exposing deletion. All new table/function PUBLIC permissions remain revoked;
  directory/business report functions are not yet exposed by service roles.

## Explicit service-role installation (P02 partial)

Migration 0004 adds an immutable `(site, epoch, capability)` role-name/OID binding
ledger, but creates no roles or privileges. An operator supplies five existing,
dedicated `site_usage_*` NOLOGIN/NOINHERIT groups: writer, report, directory, ops
and reader_owner. No group may be SUPERUSER, BYPASSRLS, CREATEROLE, CREATEDB or
REPLICATION, have unrelated ownership/explicit privileges, or inherit another
group. The function owner can have no application members. Actual LOGIN users,
their credentials and memberships must be provisioned/reviewed separately.

`InstallAccess(ctx, maintenanceDB, spec)` requires the schema owner, explicit HK
Scope and approval reference. This reference is an audit field, not production
authorization. It shares the exclusive migration lock and requires the current
writer-compatible schema. Metadata, policies, grants and functions commit in one
bounded transaction. Unknown policies, unsafe roles, OID/name replacement and
different existing bindings are refused. Reapplying the same safe configuration
is idempotent; role/OID rotation or restore rebinding needs reviewed maintenance,
never automatic adoption. This internal API has no production CLI or HTTP route.

All current domain tables get FORCE RLS with fixed, registered site/epoch
constants, not caller-controlled session variables. Only the maintenance owner
gets an all-scope policy. Writer has the DML required by current fenced writes,
no DELETE/TRUNCATE/DDL or source/config mutation; identity-column UPDATE grants
only permit PG row locking, not cross-scope reassignment. The dedicated runtime
pool and all business write methods must still use the internal fencing gate:
RLS isolates scope but is not a replacement for writer-lease correctness.

Report/directory/ops have no direct business-table reads. At this stage they can
only EXECUTE the fixed `hk_scope_status_e<epoch>(site,epoch,reader,manifest)`
function, which validates scope, the caller's compiled manifest and compatibility. It returns
scope, enabled/source-state and schema version, not users, names, source refs,
staging payloads, billing totals or completeness. Its NOLOGIN, non-owner-of-tables
definer has SELECT only on metadata under its scoped RLS policy, with fixed
`search_path=pg_catalog` and `row_security=on`. Business/directory reads remain
closed until publication, snapshots and per-person revocation are implemented.

`ReadScopeStatus` is a bounded, per-call read-only REPEATABLE READ wrapper using
only that function. It is not an HTTP authorization implementation, a global
health/readiness dependency or H06's versioned report API. No cross-request DB
transaction, naked table fallback or main-site connection is introduced.

The package has no initialization side effects or global DB. Monitor does not yet
import it: no worker, source connection, storage fallback, startup DDL or UI is
enabled. The directory schema is not a live directory synchronizer. Import and
publication tables, business read functions, runtime LOGIN identity audits,
holds/GC and stable admin-principal binding remain P02/H05 work. This is not a
completed PG store.

## Separate maintenance tool

`cmd/siteusagemigrate` is explicitly invoked, uses only
`SITE_USAGE_DATABASE_URL`, never borrows the main DSN, and limits its pool to one.
Default operation checks read compatibility; applying requires BOTH `--apply`
and `--confirm=APPLY_SITE_USAGE_SCHEMA`. Confirmation is a guard, not authorization
to operate production. Read/SQL operations are bounded; migration has a 10-second
outer limit, 5-second statement limit and 250ms lock limit. Do not apply that
initial small-schema budget blindly to future data backfills or index builds.
Connection strings/driver errors are not printed. No source/usage rows are read
by the command. Neither package nor tool is yet in the production Docker context.

## Tests

```sh
go test ./internal/siteusage/... ./cmd/siteusagemigrate
go test -race ./internal/siteusage/... ./cmd/siteusagemigrate
go vet ./internal/siteusage/... ./cmd/siteusagemigrate
```

Real PG cases require the explicit `siteusage_pgtest` build tag. Their helper
rejects any DSN except the exact synthetic loopback target and explicit local
confirmation. Run only in an approved isolated test namespace; the tests create
and drop their own schema. No Skip is used when that explicit suite lacks its
fixture. Do not point it at an existing business database. PG tests are not yet
wired into CI; that gate must be added before claiming P02/PR readiness.

The PG suite covers version-1/2/3/4/5 -> version-6 expansion, lease contention, stale
holders/terms, cross-site/epoch refusal, database-clock authority, cancellation,
callback error/panic rollback, precommit expiry/source checks and schema locks.
Access cases use real isolated LOGIN users, not merely owner-side `SET ROLE`, to
test the scoped writer, account/profile transaction, direct-read/DDL rejection,
fixed status capabilities, session-variable independence, installation rollback,
unknown policies, privilege/membership drift, OID replacement, independent epochs
and reader/writer compatibility. They are not production identity certification.
Directory cases cover receipt/chunk ordering and completeness, staging/accepted
atomicity, scoped foreign keys, same-name users, historical name versions,
missing/deleted NULL names, frozen producers/bindings, forward-only heads, PUBLIC
refusal and the composite lookup index. No runtime source metadata is registered.
This is synthetic structural validation, not a full directory import, throughput,
persistent recovery or a native Linux PG race result. Main Monitor and its legacy
storage are unchanged.

## Astra review fixes (pending independent re-review)

The original four SQL files are immutable; migration 0005 adds directory
publication guards. Changed profiles must commit with an accepted, advancing
head. Older snapshots can keep receipts but cannot insert history in the middle
of a published changes-only projection. Acceptance/head changes hold producer
and binding locks; source freeze and publication cannot both race to success.
The lease gate now locks first, then evaluates database expiry in a new statement.

Access installation audits the managed objects' grantees and owners, including
PUBLIC and other registered epochs, and validates policy definitions (not just
names). Unexpected grants/policies are refused, not silently removed. A normal
schema-owner maintainer with both SET and effective inherited privileges of
reader_owner is supported (preflight rejects missing privileges): CREATE is
granted transiently inside the maintenance transaction for ownership transfer,
then removed. Runtime identities still require their own certification.

The status function now takes the compiled client migration version and manifest
in addition to scope; it checks known names/digests and the current minimum reader
floor. Reinstalling by a newer binary does not raise the old client's claimed
version. Any pre-review two-argument function is preserved but fails closed with
55000; no raw migration-ledger reads are granted to report/directory/ops.
The migrator refuses preexisting empty, non-table or malformed ledgers before
executing new migrations. This is structural validation, not proof against a
privileged operator forging an entire database.

Run the full synthetic PG suite (including the two separately compiled version
fixtures) with:

```sh
bash dev/run-siteusage-pg-tests.sh
```

It uses only the existing fixed image, offline cached Go dependencies, bounded
tmpfs and no published ports or network. It never accepts a caller-supplied DSN,
creates no real source bindings, and cleans only its own container and temporary
build outputs. Save the bounded stdout for evidence. The explicit PG build-tag
suite intentionally fails rather than skips if its fixture binary is missing.
This does not replace persistent recovery, target-architecture CI, real-directory
verification, business import/publication or per-person authorization tests.

## Second review corrections (Sol self-test; Astra review still required)

Migration 0006 is a conservative legacy-directory trust gate. Versions 3/4 did
not record individual publication proofs; an existing version 5 may already
have incorporated those rows. A current head, an accepted receipt, or a
plausible name does not prove the history safe. Explicit migration takes a
conflicting table lock and performs EXISTS (no full-history export). If any
pre-v6 profile exists, it returns SQLSTATE 55000 with the stable reason
`legacy directory publication requires verification`. The whole migration
transaction rolls back, preserving data, original receipts and schema. This
also rejects apparently legitimate pre-v6 profiles whose publication cannot
be certified. There is no override, automatic deletion or in-place repair.
An old directory recovery requires a separately reviewed proof/rebuild process;
that process is not implemented or authorized by this repair.

An empty profile history can advance with its identity/archive/receipt data
preserved. New readers, writers and access installers require version 6, so
failed migration cannot enable the new domain. Version 6 creates the clean
trust boundary; normal publication afterward follows 0005's guards and repeated
migration does not recheck or reject legitimately published version-6 profiles.
Nothing is added to application startup or page requests. The first five SQL
files remain byte-identical. The currently isolated foundation is not deployed.

The writer rechecks the lease after source locks as well as after work. Policy
auditing compares the exact PG typed bigint form across the int32 boundary;
it does not remove arbitrary quotes/casts or narrow the BIGINT identity range.
Access maintenance requires both SET capability and effective inherited owner
privileges before any grants, policies or bindings are written. SET-only and
inherit-only maintenance accounts receive `ErrAccessMaintenance` with no partial
installation; provision the documented maintainer separately. No runtime user
gets extra owner membership or permanent schema CREATE rights.

## Second re-review repair (Sol self-test, independent acceptance pending)

All six SQL files remain byte-identical. Before executing step 6, the explicit
Go migrator now locks profile_versions in the same transaction and proves full
SELECT visibility. If RLS applies, it requires an applicable unconditional
permissive SELECT/ALL policy and no filtering restrictive SELECT/ALL policy.
Effective membership is checked, not SET capability. Missing/filtered visibility
returns ErrDirectoryHistoryUnverified, even for an apparently empty table.
This does not modify row security, privileges, policies or old data. With proven
visibility the original SQL still rejects every pre-v6 profile. A legitimate
empty baseline and new v6 publications remain supported and idempotent.

This preflight belongs to Migrate, not a new SQL checksum or an application
startup scan. Do not run the raw step 6 SQL or an earlier migrator as a substitute.
No deployed site_usage store was accessed by this repair. An existing v6 copy
whose trust boundary was established by the earlier faulty tool cannot be
certified by its version alone: isolate and independently verify/rebuild it
under a separately approved recovery procedure. This repair does not implement
that recovery or auto-approve unknown copies.

Policy auditing now compares exact generated PostgreSQL 17 deparse expressions,
including typed bigint constants. It performs no whitespace/parenthesis/cast
normalization. USING and WITH CHECK drift are rejected without rewriting them.
A different PG deparse requires reviewed compatibility tests, not permissive
normalization. The formal runner additionally builds the migration CLI for the
same isolated PG target and checks both visible and hidden-history refusals.
