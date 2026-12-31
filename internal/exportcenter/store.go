package exportcenter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const schema = `
CREATE TABLE IF NOT EXISTS export_tasks (
	id text PRIMARY KEY,
	group_id bigint NOT NULL,
	kind text NOT NULL,
	request_key text NOT NULL,
	title text NOT NULL,
	detail text NOT NULL,
	name text NOT NULL,
	query text NOT NULL,
	keep_seconds bigint NOT NULL,
	join_rows bigint NOT NULL DEFAULT 0,
	removed boolean NOT NULL DEFAULT false, -- by the customer
	state text NOT NULL DEFAULT 'queued',
	spec jsonb NOT NULL,
	parts jsonb NOT NULL,
	part int NOT NULL DEFAULT 0,
	cursor jsonb,
	seq int NOT NULL DEFAULT 0,
	rows bigint NOT NULL DEFAULT 0,
	bytes bigint NOT NULL DEFAULT 0,
	object_key text NOT NULL,
	stalls int NOT NULL DEFAULT 0,
	restarts int NOT NULL DEFAULT 0, -- of the current part
	last_error text NOT NULL DEFAULT '',
	reason text NOT NULL DEFAULT '',
	cleaned boolean NOT NULL DEFAULT false,
	created_at timestamptz NOT NULL DEFAULT now(),
	finished_at timestamptz,
	expires_at timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS export_tasks_active ON export_tasks (group_id, request_key) WHERE state IN ('queued','running');
CREATE INDEX IF NOT EXISTS export_tasks_group ON export_tasks (group_id, created_at DESC);
CREATE TABLE IF NOT EXISTS export_chunks (
	task_id text NOT NULL REFERENCES export_tasks (id) ON DELETE CASCADE,
	seq int NOT NULL,
	part int NOT NULL,
	key text NOT NULL,
	size bigint NOT NULL,
	packed bigint NOT NULL,
	crc bigint NOT NULL,
	rows bigint NOT NULL,
	hidden bigint NOT NULL,
	amount bigint NOT NULL,
	note jsonb,
	PRIMARY KEY (task_id, seq)
);`

const taskColumns = `id,group_id,kind,title,detail,name,query,keep_seconds,join_rows,state,spec,parts,part,cursor,seq,rows,bytes,object_key,created_at,finished_at,expires_at,reason`

type store struct{ db *pgxpool.Pool }

func scanTask(row pgx.Row) (Task, error) {
	var t Task
	var parts []byte
	var keep int64
	err := row.Scan(&t.ID, &t.GroupID, &t.Kind, &t.Title, &t.Detail, &t.Name, &t.Query, &keep, &t.JoinRows, &t.State, &t.Spec, &parts, &t.Part, &t.Cursor, &t.Seq, &t.Rows, &t.Bytes, &t.ObjectKey, &t.CreatedAt, &t.FinishedAt, &t.ExpiresAt, &t.Reason)
	if errors.Is(err, pgx.ErrNoRows) {
		return t, ErrNotFound
	}
	if err != nil {
		return t, err
	}
	t.Keep = time.Duration(keep) * time.Second
	if t.State == Ready && t.ExpiresAt != nil && !time.Now().Before(*t.ExpiresAt) {
		t.State = Expired
	}
	return t, json.Unmarshal(parts, &t.Parts)
}

func (s store) task(ctx context.Context, id string) (Task, error) {
	return scanTask(s.db.QueryRow(ctx, "SELECT "+taskColumns+" FROM export_tasks WHERE id=$1", id))
}

// create returns the unfinished task of an equal request instead of a second one.
func (s store) create(ctx context.Context, tx pgx.Tx, r Request, limits [2]int) (Task, bool, error) {
	// Serialize the requests of one customer: the count below must hold.
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1,hashtext('export_tasks'))", int32(r.GroupID)); err != nil { //nolint:gosec // a lock key, collisions only wait
		return Task{}, false, err
	}
	t, err := scanTask(tx.QueryRow(ctx, "SELECT "+taskColumns+" FROM export_tasks WHERE group_id=$1 AND request_key=$2 AND state IN ('queued','running')", r.GroupID, r.Key))
	if !errors.Is(err, ErrNotFound) {
		return t, false, err
	}
	var active int
	limit := limits[0]
	if len(r.Parts) == 0 {
		limit = limits[1]
	}
	if err = tx.QueryRow(ctx, "SELECT count(*) FROM export_tasks WHERE group_id=$1 AND state IN ('queued','running') AND (parts='[]')=$2", r.GroupID, len(r.Parts) == 0).Scan(&active); err != nil {
		return Task{}, false, err
	}
	if active >= limit {
		return Task{}, false, ErrTooMany
	}
	id := make([]byte, 16)
	if _, err = rand.Read(id); err != nil {
		return Task{}, false, err
	}
	if r.Parts == nil {
		r.Parts = []string{}
	}
	parts, err := json.Marshal(r.Parts)
	if err != nil {
		return Task{}, false, err
	}
	t, err = scanTask(tx.QueryRow(ctx, "INSERT INTO export_tasks (id,group_id,kind,request_key,title,detail,name,query,keep_seconds,object_key,spec,parts,join_rows) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) RETURNING "+taskColumns,
		hex.EncodeToString(id), r.GroupID, r.Kind, r.Key, r.Title, r.Detail, r.Name, r.Query, int64(r.Keep/time.Second), objectKey(r, hex.EncodeToString(id), time.Now()), r.Spec, parts, r.JoinRows))
	return t, err == nil, err
}

// objectKey is files/<kind>/<year>/<month>/g<customer>/<task>.<ext>: the kind
// comes first because the bucket's lifecycle rules go by prefix.
func objectKey(r Request, id string, at time.Time) string {
	return fmt.Sprintf("files/%s/%s/g%d/%s%s", r.Kind, at.In(beijing).Format("2006/01"), r.GroupID, id, path.Ext(r.Name))
}

// joined gives the task the name and the key of a CSV. It comes before the
// upload, so that the file is found again whatever happens next.
func (s store) joined(ctx context.Context, t Task) (Task, error) {
	csv := func(name string) string { return strings.TrimSuffix(name, path.Ext(name)) + ".csv" }
	next, err := scanTask(s.db.QueryRow(ctx, "UPDATE export_tasks SET name=$2,object_key=$3 WHERE id=$1 AND state='running' RETURNING "+taskColumns, t.ID, csv(t.Name), csv(t.ObjectKey)))
	if errors.Is(err, ErrNotFound) {
		return t, errStopped
	}
	return next, err
}

// saveChunk records a stored chunk together with the new position. It fails
// when another run moved the task on, or it was cancelled.
func (s store) saveChunk(ctx context.Context, t Task, c Chunk, p Page) (Task, error) {
	var next Task
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		part, cursor := t.Part, p.Next
		if p.Done {
			part, cursor = t.Part+1, nil
		}
		var err error
		next, err = scanTask(tx.QueryRow(ctx, `UPDATE export_tasks SET part=$3,cursor=$4,seq=seq+1,rows=rows+$5,stalls=0,last_error='',restarts=CASE WHEN part=$3 THEN restarts ELSE 0 END
			WHERE id=$1 AND seq=$2 AND state='running' RETURNING `+taskColumns, t.ID, t.Seq, part, cursor, p.Rows-p.Hidden))
		if errors.Is(err, ErrNotFound) {
			return errStopped
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO export_chunks (task_id,seq,part,key,size,packed,crc,rows,hidden,amount,note) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
			t.ID, t.Seq, t.Part, c.Key, c.Size, c.Packed, int64(c.CRC), p.Rows, p.Hidden, p.Amount, p.Note)
		return err
	})
	return next, err
}

// restartPart drops the saved chunks of the current part.
func (s store) restartPart(ctx context.Context, t Task) error {
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE export_tasks SET cursor=NULL,restarts=restarts+1,
			seq=seq-(SELECT count(*) FROM export_chunks WHERE task_id=$1 AND part=$3),
			rows=rows-(SELECT coalesce(sum(rows-hidden),0) FROM export_chunks WHERE task_id=$1 AND part=$3)
			WHERE id=$1 AND seq=$2 AND state='running' AND restarts<$4`, t.ID, t.Seq, t.Part, maxRestarts)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return errRestarts
		}
		_, err = tx.Exec(ctx, "DELETE FROM export_chunks WHERE task_id=$1 AND part=$2", t.ID, t.Part)
		return err
	})
}

func (s store) partTotals(ctx context.Context, t Task) (rows, amount int64, err error) {
	err = s.db.QueryRow(ctx, "SELECT coalesce(sum(rows),0)::bigint,coalesce(sum(amount),0)::bigint FROM export_chunks WHERE task_id=$1 AND part=$2", t.ID, t.Part).Scan(&rows, &amount)
	return rows, amount, err
}

func (s store) notes(ctx context.Context, id string) ([]json.RawMessage, error) {
	rows, err := s.db.Query(ctx, "SELECT note FROM export_chunks WHERE task_id=$1 AND note IS NOT NULL ORDER BY seq", id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[json.RawMessage])
}

func (s store) files(ctx context.Context, t Task) ([]zipFile, error) {
	files := make([]zipFile, len(t.Parts))
	for i, name := range t.Parts {
		files[i].Name = name
	}
	rows, err := s.db.Query(ctx, "SELECT part,key,size,packed,crc FROM export_chunks WHERE task_id=$1 ORDER BY seq", t.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	n := 0
	for ; rows.Next(); n++ {
		var part int
		var c Chunk
		var crc int64
		if err := rows.Scan(&part, &c.Key, &c.Size, &c.Packed, &crc); err != nil {
			return nil, err
		}
		if part < 0 || part >= len(files) {
			return nil, errChunkDamaged
		}
		c.CRC = uint32(crc) //nolint:gosec // written from a uint32
		files[part].Chunks = append(files[part].Chunks, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if n != t.Seq {
		return nil, fmt.Errorf("%w: %d of %d", errChunkDamaged, n, t.Seq)
	}
	return files, nil
}
