package exportcenter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

type Options struct {
	Slice     time.Duration // one turn of a task; then the next task gets a turn
	Pace      time.Duration // least time per 5,000 records: exports share the server; negative for none
	PerGroup  int           // unfinished tasks per customer
	PerSmall  int           // the same for single small files
	History   time.Duration // a finished task stays listed
	Grace     time.Duration // an expired file stays for the links already given out
	MaxStalls int           // failures in a row without any progress
	RetryWait func(stalls int) time.Duration
	Rescue    time.Duration // a turn whose process died is taken over after this
}

func (o Options) withDefaults() Options {
	if o.Slice <= 0 {
		o.Slice = 20 * time.Second // how long a small export waits behind a large one
	}
	if o.Pace == 0 {
		o.Pace = time.Second
	}
	if o.PerSmall <= 0 {
		o.PerSmall = 20
	}
	if o.History <= 0 {
		o.History = 90 * 24 * time.Hour
	}
	if o.Grace <= 0 {
		o.Grace = time.Hour
	}
	if o.PerGroup <= 0 {
		o.PerGroup = 3
	}
	if o.MaxStalls <= 0 {
		o.MaxStalls = 40 // about 6 hours of a source that is down
	}
	if o.RetryWait == nil {
		o.RetryWait = func(n int) time.Duration { return min(time.Duration(n)*15*time.Second, 10*time.Minute) }
	}
	if o.Rescue <= 0 {
		o.Rescue = 15 * time.Minute
	}
	return o
}

type Center struct {
	store   store
	source  Source
	objects Objects
	opt     Options
	river   *river.Client[pgx.Tx]
	cancel  context.CancelFunc
}

type turnArgs struct {
	Task string `json:"task"`
}

func (turnArgs) Kind() string { return "export_turn" }

type sweepArgs struct{}

func (sweepArgs) Kind() string { return "export_sweep" }

// Migrate creates River's tables and ours.
func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	m, err := rivermigrate.New(riverpgxv5.New(db), nil)
	if err != nil {
		return err
	}
	if _, err = m.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		return err
	}
	_, err = db.Exec(ctx, schema)
	return err
}

func New(db *pgxpool.Pool, source Source, objects Objects, opt Options) (*Center, error) {
	c := &Center{store: store{db}, source: source, objects: objects, opt: opt.withDefaults()}
	workers := river.NewWorkers()
	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, j *river.Job[turnArgs]) error { return c.turn(ctx, j.Args.Task) }))
	river.AddWorker(workers, river.WorkFunc(func(ctx context.Context, _ *river.Job[sweepArgs]) error { return c.sweep(ctx) }))
	var err error
	c.river, err = river.NewClient(riverpgxv5.New(db), &river.Config{
		Workers:              workers,
		Queues:               map[string]river.QueueConfig{"export": {MaxWorkers: 1}, "small": {MaxWorkers: 1}, "sweep": {MaxWorkers: 1}},
		JobTimeout:           c.opt.Rescue - c.opt.Rescue/10,
		RescueStuckJobsAfter: c.opt.Rescue,
		PeriodicJobs: []*river.PeriodicJob{river.NewPeriodicJob(river.PeriodicInterval(10*time.Minute), func() (river.JobArgs, *river.InsertOpts) {
			return sweepArgs{}, &river.InsertOpts{Queue: "sweep", UniqueOpts: river.UniqueOpts{ByPeriod: 10 * time.Minute}}
		}, &river.PeriodicJobOpts{RunOnStart: true})},
		Logger: slog.Default(),
	})
	return c, err
}

// Start works on tasks until Stop. Creating and listing need no Start.
func (c *Center) Start(ctx context.Context) error {
	ctx, c.cancel = context.WithCancel(ctx) //nolint:gosec // cancelled by Stop
	return c.river.Start(ctx)
}

func (c *Center) Stop(ctx context.Context) error {
	err := c.river.StopAndCancel(ctx) // a saved chunk is never lost
	if c.cancel != nil {
		c.cancel()
	}
	return err
}

func (c *Center) Create(ctx context.Context, r Request) (Task, error) {
	if r.GroupID <= 0 || r.Key == "" || r.Kind == "" || r.Folder == "" || r.Name == "" || r.Keep < time.Second {
		return Task{}, errors.New("invalid export request")
	}
	var t Task
	err := pgx.BeginFunc(ctx, c.store.db, func(tx pgx.Tx) error {
		var created bool
		var err error
		if t, created, err = c.store.create(ctx, tx, r, [2]int{c.opt.PerGroup, c.opt.PerSmall}); err != nil || !created {
			return err
		}
		_, err = c.river.InsertTx(ctx, tx, turnArgs{t.ID}, &river.InsertOpts{Queue: queueOf(len(t.Parts))})
		return err
	})
	return t, err
}

// queueOf keeps single small files from waiting behind large exports.
func queueOf(parts int) string {
	if parts == 0 {
		return "small"
	}
	return "export"
}

func (c *Center) List(ctx context.Context, group int64, limit int) ([]Task, error) {
	rows, err := c.store.db.Query(ctx, "SELECT "+taskColumns+" FROM export_tasks WHERE group_id=$1 AND NOT removed ORDER BY created_at DESC,id LIMIT $2", group, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Task{}
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (c *Center) Get(ctx context.Context, group int64, id string) (Task, error) {
	t, err := c.store.task(ctx, id)
	if err == nil && t.GroupID != group {
		return Task{}, ErrNotFound
	}
	return t, err
}

// Cancel takes effect at the next chunk; its files are removed by the sweep.
func (c *Center) Cancel(ctx context.Context, group int64, id string) error {
	tag, err := c.store.db.Exec(ctx, "UPDATE export_tasks SET state='cancelled',finished_at=now() WHERE id=$1 AND group_id=$2 AND state IN ('queued','running')", id, group)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// Remove takes a task without a file off the customer's list.
func (c *Center) Remove(ctx context.Context, group int64, id string) error {
	tag, err := c.store.db.Exec(ctx, `UPDATE export_tasks SET removed=true WHERE id=$1 AND group_id=$2 AND NOT removed
		AND (state IN ('failed','cancelled') OR state='ready' AND expires_at<=now())`, id, group)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// turn works on a task for one slice, then lets other tasks have a turn.
func (c *Center) turn(ctx context.Context, id string) error {
	if _, err := c.store.db.Exec(ctx, "UPDATE export_tasks SET state='running' WHERE id=$1 AND state='queued'", id); err != nil {
		return river.JobSnooze(c.opt.RetryWait(1))
	}
	t, err := c.store.task(ctx, id)
	if errors.Is(err, ErrNotFound) || err == nil && t.State != Running {
		return nil
	}
	if err == nil {
		err = c.advance(ctx, t)
	}
	switch {
	case err == nil || errors.Is(err, errStopped):
		return nil
	case errors.Is(err, errSliceUsed):
		return river.JobSnooze(0)
	case ctx.Err() != nil:
		return river.JobSnooze(0) // shutting down; continue after the restart
	}
	return c.failed(ctx, id, err)
}

const maxRestarts = 5

var (
	errSliceUsed = errors.New("slice used")
	errRestarts  = errors.New("part keeps differing from the source")
)

func (c *Center) advance(ctx context.Context, t Task) error {
	end := time.Now().Add(c.opt.Slice)
	if err := c.source.Authorize(ctx, t); err != nil {
		return err
	}
	if len(t.Parts) == 0 {
		b, err := c.source.File(ctx, t)
		if err != nil {
			return err
		}
		if err = c.objects.Put(ctx, t.ObjectKey, t.Name, newReader(b)); err != nil {
			return err
		}
		return c.ready(ctx, t, int64(len(b)))
	}
	for t.Part < len(t.Parts) {
		began := time.Now()
		t.Notes = func(ctx context.Context) ([]json.RawMessage, error) { return c.store.notes(ctx, t.ID) }
		page, err := c.source.Read(ctx, t)
		if err != nil {
			return err
		}
		if page.Done {
			rows, amount, err := c.store.partTotals(ctx, t)
			if err == nil {
				err = c.source.Verify(ctx, t, rows+page.Rows, amount+page.Amount)
			}
			if err != nil {
				return err
			}
		}
		p, err := pack(page.CSV)
		if err != nil {
			return err
		}
		chunk := Chunk{Key: "chunks/" + t.ID + "/" + strconv.Itoa(t.Seq), Size: p.Size, Packed: int64(len(p.Data)), CRC: p.CRC}
		if err = c.objects.Put(ctx, chunk.Key, "", newReader(p.Data)); err != nil {
			return err
		}
		if t, err = c.store.saveChunk(ctx, t, chunk, page); err != nil {
			return err
		}
		if t.Part < len(t.Parts) {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Until(began.Add(c.opt.Pace * time.Duration(min(page.Rows, 5000)) / 5000))): // days without records pass quickly
			}
		}
		if time.Now().After(end) {
			return errSliceUsed
		}
	}
	return c.finish(ctx, t)
}

func (c *Center) finish(ctx context.Context, t Task) error {
	files, err := c.store.files(ctx, t)
	if err != nil {
		return err
	}
	// Access may have changed while the task ran for hours.
	if err = c.source.Authorize(ctx, t); err != nil {
		return err
	}
	write := writeZip
	if t.Rows <= t.JoinRows {
		if t, err = c.store.joined(ctx, t); err != nil {
			return err
		}
		write = writeCSV
	}
	r, w := io.Pipe()
	count := &countingWriter{w: w}
	go func() { w.CloseWithError(write(ctx, count, files, t.CreatedAt, c.objects.Get)) }()
	err = c.objects.Put(ctx, t.ObjectKey, t.Name, r)
	_ = r.CloseWithError(errStopped)
	if err != nil {
		return err
	}
	if err = c.ready(ctx, t, count.n); errors.Is(err, errStopped) {
		// Cancelled during the upload; the sweep may have passed already.
		return errors.Join(err, c.objects.Delete(ctx, t.ObjectKey))
	}
	return err
}

func (c *Center) ready(ctx context.Context, t Task, size int64) error {
	tag, err := c.store.db.Exec(ctx, `UPDATE export_tasks SET state='ready',bytes=$2,finished_at=now(),expires_at=now()+make_interval(secs=>keep_seconds)
		WHERE id=$1 AND state='running'`, t.ID, size)
	if err == nil && tag.RowsAffected() == 0 {
		return errStopped
	}
	return err
}

// failed keeps the task alive as long as it now and then gets further.
func (c *Center) failed(ctx context.Context, id string, cause error) error {
	limit := c.opt.MaxStalls
	if errors.Is(cause, ErrMismatch) {
		if t, err := c.store.task(ctx, id); err == nil {
			if err = c.store.restartPart(ctx, t); errors.Is(err, errRestarts) {
				cause = errors.Join(errRestarts, cause)
			}
		}
	}
	if errors.Is(cause, ErrRevoked) || errors.Is(cause, ErrRefused) || errors.Is(cause, errRestarts) {
		limit = 0
	}
	reason := "导出未能完成，请重新导出"
	switch {
	case errors.Is(cause, ErrRefused):
		reason = cause.Error()
	case errors.Is(cause, ErrRevoked):
		reason = "成员范围已变化，请重新导出"
	}
	var state string
	var stalls int
	err := c.store.db.QueryRow(ctx, `UPDATE export_tasks SET stalls=stalls+1,last_error=left($2,500),reason=CASE WHEN stalls>=$3 THEN $4 ELSE '' END,
		state=CASE WHEN stalls>=$3 THEN 'failed' ELSE state END, finished_at=CASE WHEN stalls>=$3 THEN now() END
		WHERE id=$1 AND state='running' RETURNING state,stalls`, id, cause.Error(), limit, reason).Scan(&state, &stalls)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && state == Failed {
		slog.Warn("导出任务失败", "task", id, "err", cause)
		return nil
	}
	slog.Info("导出任务稍后继续", "task", id, "stalls", stalls, "err", cause)
	return river.JobSnooze(c.opt.RetryWait(max(stalls, 1)))
}

// sweep deletes chunks of finished tasks and files past their expiry. The S3
// lifecycle rule is the second line for anything left behind.
func (c *Center) sweep(ctx context.Context) error {
	if err := c.requeue(ctx); err != nil {
		return err
	}
	if _, err := c.store.db.Exec(ctx, "DELETE FROM export_tasks WHERE cleaned AND finished_at<now()-make_interval(secs=>$1)", c.opt.History.Seconds()); err != nil {
		return err
	}
	rows, err := c.store.db.Query(ctx, `SELECT id,seq,object_key,(state<>'ready' OR expires_at<=now()-make_interval(secs=>$1)) FROM export_tasks
		WHERE NOT cleaned AND state NOT IN ('queued','running') AND (state<>'ready' OR expires_at<=now()-make_interval(secs=>$1)
		OR EXISTS(SELECT 1 FROM export_chunks k WHERE k.task_id=id)) AND finished_at<now()-interval '1 minute' LIMIT 50`, c.opt.Grace.Seconds())
	if err != nil {
		return err
	}
	type item struct {
		id, key string
		seq     int
		drop    bool
	}
	items, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (i item, err error) {
		err = r.Scan(&i.id, &i.seq, &i.key, &i.drop)
		return i, err
	})
	if err != nil {
		return err
	}
	for _, i := range items {
		// One past the saved ones: it may be stored without being recorded.
		for n := range i.seq + 1 {
			if err := c.objects.Delete(ctx, fmt.Sprintf("chunks/%s/%d", i.id, n)); err != nil {
				return err
			}
		}
		if i.drop {
			if err := c.objects.Delete(ctx, i.key); err != nil {
				return err
			}
		}
		if err := pgx.BeginFunc(ctx, c.store.db, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "DELETE FROM export_chunks WHERE task_id=$1", i.id); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, "UPDATE export_tasks SET cleaned=$2 WHERE id=$1", i.id, i.drop)
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

// requeue gives an unfinished task a new job when River no longer has one, for
// example after a process was killed more often than River retries.
func (c *Center) requeue(ctx context.Context) error {
	rows, err := c.store.db.Query(ctx, `SELECT id,jsonb_array_length(parts) FROM export_tasks t WHERE state IN ('queued','running') AND NOT EXISTS (
		SELECT 1 FROM river_job j WHERE j.kind='export_turn' AND j.args->>'task'=t.id AND j.finalized_at IS NULL)`)
	if err != nil {
		return err
	}
	type lost struct {
		ID    string
		Parts int
	}
	tasks, err := pgx.CollectRows(rows, pgx.RowToStructByPos[lost])
	if err != nil {
		return err
	}
	for _, t := range tasks {
		slog.Warn("导出任务重新排队", "task", t.ID)
		if _, err := c.river.Insert(ctx, turnArgs{t.ID}, &river.InsertOpts{Queue: queueOf(t.Parts)}); err != nil {
			return err
		}
	}
	return nil
}
