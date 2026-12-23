package pgstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"github.com/yl0711-coder/newapi-monitor/internal/siteusage/wirev1"
	"sort"
)

func (w *Writer) classifyFacts(ctx context.Context, tx *sql.Tx, p preparedImport) ([]preparedRecord, error) {
	seen := map[int64][]byte{}
	rows, e := tx.QueryContext(ctx, "SELECT source_log_id,fingerprint FROM site_usage.events WHERE site_id=$1 AND source_epoch=$2 AND source_log_id=ANY($3::bigint[])", w.scope.SiteID, w.scope.SourceEpoch, p.ids)
	if e != nil {
		return nil, e
	}
	for rows.Next() {
		var id int64
		var fp []byte
		if e = rows.Scan(&id, &fp); e != nil {
			rows.Close()
			return nil, e
		}
		seen[id] = fp
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return nil, e
	}
	fresh := []preparedRecord{}
	for _, r := range p.records {
		id := r.record.SourceLogID
		if old, ok := seen[id]; ok {
			if !bytes.Equal(old, r.fp) {
				return nil, importConflict{reason: "event_conflict"}
			}
			continue
		}
		seen[id] = r.fp
		fresh = append(fresh, r)
	}
	return fresh, nil
}
func (w *Writer) writeImportReceipt(ctx context.Context, tx *sql.Tx, p preparedImport, r *ImportReceipt, version string) error {
	from, to := sha256.Sum256([]byte(p.batch.FromCursor)), sha256.Sum256([]byte(p.batch.ToCursor))
	sha, _ := hex.DecodeString(p.archive.Digest())
	return tx.QueryRowContext(ctx, `INSERT INTO site_usage.imports
 (site_id,source_epoch,batch_id,binding_id,shard_id,object_key,object_version,body_sha,from_cursor_digest,to_cursor_digest,schema_version,new_count,dup_count,smoke_count,row_count)
 VALUES($1,$2,$3,$4,$5,$6,nullif($7,''),$8,$9,$10,1,$11,$12,$13,$14) RETURNING committed_at`,
		w.scope.SiteID, w.scope.SourceEpoch, r.BatchID, p.archive.Trust().BindingID, p.batch.Binding.ShardID, p.archive.ObjectKey(), version, sha, from[:], to[:], r.New, r.Duplicate, r.Smoke, int64(len(p.records))).Scan(&r.CommittedAt)
}

type storedEvent struct {
	wirev1.Record
	Fingerprint string `json:"fingerprint"`
}

func (w *Writer) writeEvents(ctx context.Context, tx *sql.Tx, id string, records []preparedRecord) error {
	if len(records) == 0 {
		return nil
	}
	users, tokens, channels := []int64{}, []int64{}, []int64{}
	body := make([]storedEvent, 0, len(records))
	for _, r := range records {
		users = append(users, r.record.UserID)
		tokens = append(tokens, r.record.TokenID)
		channels = append(channels, r.record.ChannelID)
		body = append(body, storedEvent{r.record, hex.EncodeToString(r.fp)})
	}
	_, e := tx.ExecContext(ctx, `INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind)
 SELECT $1,$2,x,CASE WHEN x=0 THEN 'unknown' ELSE 'source' END FROM unnest($3::bigint[]) x ON CONFLICT DO NOTHING`, w.scope.SiteID, w.scope.SourceEpoch, users)
	if e != nil {
		return e
	}
	_, e = tx.ExecContext(ctx, "INSERT INTO site_usage.token_refs SELECT $1,$2,x FROM unnest($3::bigint[]) x ON CONFLICT DO NOTHING", w.scope.SiteID, w.scope.SourceEpoch, tokens)
	if e != nil {
		return e
	}
	_, e = tx.ExecContext(ctx, "INSERT INTO site_usage.channel_refs SELECT $1,$2,x FROM unnest($3::bigint[]) x ON CONFLICT DO NOTHING", w.scope.SiteID, w.scope.SourceEpoch, channels)
	if e != nil {
		return e
	}
	raw, e := json.Marshal(body)
	if e != nil {
		return e
	}
	_, e = tx.ExecContext(ctx, `INSERT INTO site_usage.events
 (site_id,source_epoch,source_log_id,first_batch_id,fingerprint,fingerprint_ver,schema_version,record_kind,created_at,event_type,user_id,token_id,channel_id,channel_name,group_name,model,request_id,quota,prompt_tokens,completion_tokens,cache_read_tokens,cache_write_tokens)
 SELECT $1,$2,r.source_log_id,$3,decode(r.fingerprint,'hex'),1,r.schema_version,r.record_kind,r.created_at,r.event_type,r.user_id,r.token_id,r.channel_id,r.channel_name,r."group",r.model,r.request_id,r.quota,r.prompt_tokens,r.completion_tokens,r.cache_read_tokens,r.cache_write_tokens
 FROM jsonb_to_recordset($4::jsonb) AS r(source_log_id bigint,fingerprint text,schema_version bigint,record_kind text,created_at bigint,event_type text,user_id bigint,token_id bigint,channel_id bigint,channel_name text,"group" text,model text,request_id text,quota bigint,prompt_tokens bigint,completion_tokens bigint,cache_read_tokens bigint,cache_write_tokens bigint)`,
		w.scope.SiteID, w.scope.SourceEpoch, id, string(raw))
	return e
}
func (w *Writer) writeBatchHours(ctx context.Context, tx *sql.Tx, p preparedImport, dirty map[int64]bool) error {
	if len(p.hours) == 0 {
		return nil
	}
	counts := []int64{}
	digests := []string{}
	changed := []int64{}
	for _, h := range p.hours {
		counts = append(counts, int64(p.hourCount[h]))
		digests = append(digests, hex.EncodeToString(p.hourDigest[h]))
		if dirty[h] {
			changed = append(changed, h)
		}
	}
	_, e := tx.ExecContext(ctx, `INSERT INTO site_usage.batch_hours SELECT $1,$2,$3,x.h,x.n,decode(x.d,'hex')
 FROM unnest($4::bigint[],$5::bigint[],$6::text[]) AS x(h,n,d) ORDER BY h`,
		w.scope.SiteID, w.scope.SourceEpoch, p.archive.BatchID(), p.hours, counts, digests)
	if e != nil {
		return e
	}
	if len(changed) == 0 {
		return nil
	}
	sort.Slice(changed, func(i, j int) bool { return changed[i] < changed[j] })
	_, e = tx.ExecContext(ctx, `INSERT INTO site_usage.hour_state AS h(site_id,source_epoch,hour_start,dirty_since,next_due_at)
 SELECT $1,$2,x,clock_timestamp(),clock_timestamp() FROM unnest($3::bigint[]) x ORDER BY x
 ON CONFLICT(site_id,source_epoch,hour_start) DO UPDATE SET input_rev=h.input_rev+1,
 dirty_since=coalesce(h.dirty_since,excluded.dirty_since),next_due_at=coalesce(h.next_due_at,excluded.next_due_at),
 proof_rev=NULL,coverage_rev=h.coverage_rev+1`, w.scope.SiteID, w.scope.SourceEpoch, changed)
	return e
}
