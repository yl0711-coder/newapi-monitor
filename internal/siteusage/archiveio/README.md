# Bounded read-only archive adapter (H05-a development)

This package requires an explicitly supplied S3 client, registered wirev1.Trust
and an operation timeout (1 ms..30 s). It does not load AWS config/credentials,
start a worker, discover sources or open a DB. No production service imports it.
The client interface exposes only GetObject and ListObjectsV2; deployment IAM
still needs its own least-privilege approval/verification.

Fetch accepts only a canonical batch key. VersionId and IfMatch may pin known
metadata; neither replaces full-object SHA-256. It requests checksum mode,
rejects composite/missing/mismatching SHA-256, caps bytes at 1 MiB+1 and requires
length equality, then invokes wirev1.Verify. Empty checksum-type is accepted for
the legacy receiver's single full-object SHA header, but checksum bytes must
still equal the calculated full-body SHA. Streams close on all return paths.
Raw SDK errors, bodies and credentials are not included in adapter errors.
Intake supplies the observed size/time and optional ETag on ObjectRef. Response
metadata is checked before body validation: a different/missing observation is
ErrChanged, not proof that the original file is corrupt. An absent listing tag
is optional; a supplied tag remains mandatory. GET evidence is never relabelled
as metadata known before the request.
Cancellation and deadlines from canonical verification retain their context
classification, never an invalid-object marker.

ListPage observes one page of 1..500 keys at the registered prefix. A nonterminal
page requires a nonempty, changed continuation token. Unexpected objects are
explicit quarantine candidates; they are not silently dropped and Fetch rejects
noncanonical keys. Complete marks a complete S3 listing round, not usage coverage.
Missing IsTruncated, contradictory KeyCount or unexpected CommonPrefixes are
invalid responses, never a complete round. Next round starts at empty token,
not at the last hash key.
Explicit bucket/prefix/continuation echoes must match the request; a nonempty
delimiter is invalid. Absent echoes remain distinct from contradictory values.
Invalid-token errors
do not change progress; the explicit intake coordinator can durably arrange a
fresh round. Only InvalidToken/InvalidArgument with a nonempty token qualifies;
generic permission/bucket/network errors never discard a scan position.

IMPORTANT: persist this ENTIRE page and next scan position in one fenced PG
transaction, only after network I/O completes. This package alone does not do
that. pgstore now supplies the separately fenced ScanPosition/Discover/
RestartScan APIs for atomic page persistence and replay. The separate `intake`
package composes bounded rounds, persisted retries, in-flight recovery and audits;
no production timer or Monitor startup hook is enabled. This adapter itself never
writes S3/source cursors, deletes objects or acknowledges retention. Version/ETag
pins are available to the job layer; listing v2 itself has no VersionId.

Tests include the actual pinned AWS Go SDK with an in-memory HTTP transport.
No sockets, AWS identity, real bucket or credentials are used. Functional tests
cannot certify production IAM, S3 retention, throughput or durable recovery.
