package pgstore

// Fetch at most one indexed row from each lane before testing its deadline.
// Testing eligibility AFTER LIMIT also bounds an all-future retry/audit queue.
// The writer fence is held before these statements; loadImportJob locks the
// selected row before claim mutation. No cross-process SKIP LOCKED pool.
const importReadyQuery = `SELECT object_key FROM (
 (SELECT object_key,first_seen_at AS ready_at FROM site_usage.ingest_jobs
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND state IN ('pending','in_flight')
 ORDER BY first_seen_at,object_key LIMIT 1)
 UNION ALL
 (SELECT object_key,coalesce(next_retry,first_seen_at) AS ready_at FROM (
 SELECT object_key,next_retry,first_seen_at FROM site_usage.ingest_jobs
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND state='retry'
 ORDER BY next_retry NULLS FIRST,object_key LIMIT 1
 ) retry WHERE next_retry IS NULL OR next_retry<=statement_timestamp())
 ) ready ORDER BY ready_at,object_key LIMIT 1`

const importAuditQuery = `SELECT object_key FROM (
 SELECT object_key,verified_at FROM site_usage.ingest_jobs
 WHERE site_id=$1 AND source_epoch=$2 AND binding_id=$3 AND state='imported'
 ORDER BY verified_at NULLS FIRST,object_key LIMIT 1
 ) audit WHERE verified_at IS NULL OR verified_at<=statement_timestamp()-$4::bigint*interval '1 second'`
