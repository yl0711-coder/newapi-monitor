package exportcenter

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type memory struct {
	mu sync.Mutex
	m  map[string][]byte
}

func (s *memory) Put(_ context.Context, k, name string, r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[k] = b
	return nil
}

func (s *memory) Get(_ context.Context, k string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if b, ok := s.m[k]; ok {
		return b, nil
	}
	return nil, errors.New("no object " + k)
}

func (s *memory) Delete(_ context.Context, k string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.m, k)
	return nil
}

func (s *memory) has(k string) bool { s.mu.Lock(); defer s.mu.Unlock(); _, ok := s.m[k]; return ok }

func (s *memory) keys() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.m) }

const pages, perPage = 4, 50

type fake struct {
	mu      sync.Mutex
	delay   time.Duration
	reads   map[string]int
	fail    func(t Task, page int) error
	revoked bool
	count   int64
	late    int // verifications that fail before the source settles
}

func (f *fake) Authorize(context.Context, Task) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.revoked {
		return ErrRevoked
	}
	return nil
}

func (f *fake) Read(ctx context.Context, t Task) (Page, error) {
	n := 0
	if t.Cursor != nil {
		if err := json.Unmarshal(t.Cursor, &n); err != nil {
			return Page{}, err
		}
	}
	select {
	case <-ctx.Done():
		return Page{}, ctx.Err()
	case <-time.After(f.delay):
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		if err := f.fail(t, n); err != nil {
			return Page{}, err
		}
	}
	f.reads[fmt.Sprintf("%s/%d/%d", t.ID, t.Part, n)]++
	var b strings.Builder
	for i := range perPage {
		fmt.Fprintf(&b, "%s,%d\r\n", t.Parts[t.Part], n*perPage+i)
	}
	next, _ := json.Marshal(n + 1)
	return Page{CSV: []byte(b.String()), Rows: perPage, Amount: perPage * 3, Next: next, Done: n == pages-1}, nil
}

func (f *fake) File(context.Context, Task) ([]byte, error) { return []byte("one file"), nil }

func (f *fake) Verify(_ context.Context, _ Task, rows, amount int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.late > 0 {
		f.late--
		return ErrMismatch
	}
	if rows != f.count || amount != f.count*3 {
		return fmt.Errorf("%w: rows %d amount %d", ErrMismatch, rows, amount)
	}
	return nil
}

func testDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("EXPORT_TEST_PG")
	if dsn == "" {
		t.Skip("EXPORT_TEST_PG is not set")
	}
	db, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	if err := Migrate(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), "TRUNCATE export_tasks,export_chunks,river_job"); err != nil {
		t.Fatal(err)
	}
	return db
}

func options() Options {
	return Options{Pace: -1, Slice: 40 * time.Millisecond, Rescue: 3 * time.Second, MaxStalls: 3, RetryWait: func(int) time.Duration { return 10 * time.Millisecond }}
}

func start(t *testing.T, db *pgxpool.Pool, f *fake, o Objects) *Center {
	t.Helper()
	c, err := New(db, f, o, options())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	return c
}

func request(group int64, key string, days int) Request {
	r := Request{GroupID: group, Kind: "logs", Folder: "a", Key: key, Title: key, Name: key + ".zip", Keep: time.Hour, Spec: json.RawMessage(`{}`)}
	for d := range days {
		r.Parts = append(r.Parts, fmt.Sprintf("2026-12-%02d.csv", d+1))
	}
	return r
}

func await(t *testing.T, c *Center, group int64, id, state string) Task {
	t.Helper()
	for end := time.Now().Add(60 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if v, err := c.Get(t.Context(), group, id); err == nil && v.State == state {
			return v
		}
	}
	v, err := c.Get(t.Context(), group, id)
	t.Fatalf("still %s, want %s (%v)", v.State, state, err)
	return v
}

func checkZip(t *testing.T, o *memory, v Task) {
	t.Helper()
	b, err := o.Get(t.Context(), v.ObjectKey)
	if err != nil || int64(len(b)) != v.Bytes {
		t.Fatal(err, len(b), v.Bytes)
	}
	z, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
	if err != nil || len(z.File) != len(v.Parts) {
		t.Fatal(err)
	}
	for _, f := range z.File {
		r, _ := f.Open()
		got, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		var want strings.Builder
		for i := range pages * perPage {
			fmt.Fprintf(&want, "%s,%d\r\n", f.Name, i)
		}
		if string(got) != want.String() {
			t.Fatalf("%s: rows lost, repeated or out of order", f.Name)
		}
	}
}

func TestExportSurvivesRestartsAndErrors(t *testing.T) {
	db, o := testDB(t), &memory{m: map[string][]byte{}}
	n := 0
	f := &fake{delay: 8 * time.Millisecond, reads: map[string]int{}, count: pages * perPage}
	f.fail = func(Task, int) error {
		if n++; n%5 == 0 { // often, but never without progress in between
			return errors.New("replica timeout")
		}
		return nil
	}
	c := start(t, db, f, o)
	v, err := c.Create(t.Context(), request(1, "nov", 12))
	if err != nil {
		t.Fatal(err)
	}
	if again, err := c.Create(t.Context(), request(1, "nov", 12)); err != nil || again.ID != v.ID {
		t.Fatal("a second click must return the same task", err)
	}
	for range 3 { // restart in the middle
		time.Sleep(120 * time.Millisecond)
		if err := c.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		c = start(t, db, f, o)
	}
	v = await(t, c, 1, v.ID, Ready)
	if v.Rows != 12*pages*perPage || v.ExpiresAt == nil {
		t.Fatal(v)
	}
	checkZip(t, o, v)
	repeated := 0
	for _, k := range f.reads {
		repeated += k - 1
	}
	if repeated > 3 {
		t.Fatalf("%d pages were read again after 3 restarts", repeated)
	}
	// Another customer sees nothing.
	if _, err := c.Get(t.Context(), 2, v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if err := c.Cancel(t.Context(), 2, v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	// Chunks go away, the file stays until it expires.
	sweepNow := func() {
		if _, err := db.Exec(t.Context(), "UPDATE export_tasks SET finished_at=finished_at-interval '1 hour'"); err != nil {
			t.Fatal(err)
		}
		if err := c.sweep(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	sweepNow()
	if o.keys() != 1 {
		t.Fatal(o.keys())
	}
	if _, err := db.Exec(t.Context(), "UPDATE export_tasks SET expires_at=now()-interval '2 hours'"); err != nil {
		t.Fatal(err)
	}
	if v, _ = c.Get(t.Context(), 1, v.ID); v.State != Expired {
		t.Fatal(v.State)
	}
	sweepNow()
	if o.keys() != 0 {
		t.Fatal(o.keys())
	}
}

func TestSmallExportIsNotBlockedByLargeOne(t *testing.T) {
	db, o := testDB(t), &memory{m: map[string][]byte{}}
	f := &fake{delay: 5 * time.Millisecond, reads: map[string]int{}, count: pages * perPage}
	c := start(t, db, f, o)
	large, err := c.Create(t.Context(), request(1, "large", 30))
	if err != nil {
		t.Fatal(err)
	}
	small, err := c.Create(t.Context(), request(2, "small", 1))
	if err != nil {
		t.Fatal(err)
	}
	await(t, c, 2, small.ID, Ready)
	if v, _ := c.Get(t.Context(), 1, large.ID); v.State != Running {
		t.Fatal("the small export waited for the large one:", v.State)
	}
	checkZip(t, o, await(t, c, 1, large.ID, Ready))
}

type cancelOnPut struct {
	*memory
	cancel func(id string)
}

func (s *cancelOnPut) Put(ctx context.Context, k, name string, r io.Reader) error {
	if name, ok := strings.CutPrefix(k, "files/"); ok {
		s.cancel(strings.TrimSuffix(path.Base(name), path.Ext(name)))
	}
	return s.memory.Put(ctx, k, name, r)
}

func TestCancelDuringTheUploadLeavesNoFile(t *testing.T) {
	db, o := testDB(t), &cancelOnPut{memory: &memory{m: map[string][]byte{}}}
	put := make(chan struct{}, 1)
	var c *Center
	o.cancel = func(id string) {
		if err := c.Cancel(context.Background(), 1, id); err != nil {
			t.Error(err)
		}
		put <- struct{}{}
	}
	c, err := New(db, &fake{reads: map[string]int{}, count: pages * perPage}, o, options())
	if err != nil {
		t.Fatal(err)
	}
	v, err := c.Create(t.Context(), request(1, "late", 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	<-put
	await(t, c, 1, v.ID, Cancelled)
	for end := time.Now().Add(5 * time.Second); o.has(v.ObjectKey) || time.Now().Before(end.Add(-4*time.Second)); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the file of a cancelled export was kept")
		}
	}
}

func TestExportStops(t *testing.T) {
	db, o := testDB(t), &memory{m: map[string][]byte{}}
	f := &fake{delay: 10 * time.Millisecond, reads: map[string]int{}, count: pages * perPage}
	c := start(t, db, f, o)
	v, _ := c.Create(t.Context(), request(1, "a", 30))
	time.Sleep(100 * time.Millisecond)
	if err := c.Cancel(t.Context(), 1, v.ID); err != nil {
		t.Fatal(err)
	}
	next, err := c.Create(t.Context(), request(1, "a", 1)) // a new export right after
	if err != nil || next.ID == v.ID {
		t.Fatal(err)
	}
	await(t, c, 1, next.ID, Ready)
	if v, _ = c.Get(t.Context(), 1, v.ID); v.State != Cancelled {
		t.Fatal(v.State)
	}
	// Numbers that do not match the source are never offered for download.
	f.count++
	bad, _ := c.Create(t.Context(), request(1, "b", 1))
	if v := await(t, c, 1, bad.ID, Failed); v.Bytes != 0 || v.ExpiresAt != nil || o.has(v.ObjectKey) {
		t.Fatal(v)
	}
	f.mu.Lock()
	f.revoked = true
	f.mu.Unlock()
	gone, _ := c.Create(t.Context(), request(1, "c", 1))
	if v := await(t, c, 1, gone.ID, Failed); !strings.Contains(v.Reason, "成员范围") {
		t.Fatal(v.Reason)
	}
	f.mu.Lock()
	f.revoked, f.fail = false, func(Task, int) error { return Refuse("cannot be billed") }
	f.mu.Unlock()
	refused, _ := c.Create(t.Context(), request(1, "d", 1))
	if v := await(t, c, 1, refused.ID, Failed); v.Reason != "cannot be billed" {
		t.Fatal(v)
	}
}

func TestHiddenRowsAndNotes(t *testing.T) {
	db := testDB(t)
	c, err := New(db, &fake{}, &memory{m: map[string][]byte{}}, options()) // not started
	if err != nil {
		t.Fatal(err)
	}
	v, err := c.Create(t.Context(), request(1, "a", 2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(t.Context(), "UPDATE export_tasks SET state='running'"); err != nil {
		t.Fatal(err)
	}
	for i := range 3 { // the second chunk ends the first part
		if v, err = c.store.saveChunk(t.Context(), v, Chunk{Key: fmt.Sprint(i)}, Page{Rows: 10, Hidden: 4, Amount: 5, Note: json.RawMessage(fmt.Sprint(i)), Next: json.RawMessage("1"), Done: i == 1}); err != nil {
			t.Fatal(err)
		}
	}
	rows, amount, err := c.store.partTotals(t.Context(), v)
	if err != nil || rows != 10 || amount != 5 || v.Rows != 18 {
		t.Fatal(err, rows, amount, v.Rows)
	}
	if err = c.store.restartPart(t.Context(), v); err != nil {
		t.Fatal(err)
	}
	v, _ = c.Get(t.Context(), 1, v.ID)
	notes, err := c.store.notes(t.Context(), v.ID)
	if err != nil || v.Rows != 12 || v.Seq != 2 || len(notes) != 2 || string(notes[1]) != "1" {
		t.Fatal(err, v, notes)
	}
}

func TestCreateLimit(t *testing.T) {
	db := testDB(t)
	c, err := New(db, &fake{}, &memory{}, options()) // not started
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() { _, _ = c.Create(t.Context(), request(1, fmt.Sprint(i%6), 1)) })
	}
	wg.Wait()
	list, err := c.List(t.Context(), 1, 50)
	if err != nil || len(list) != 3 {
		t.Fatal(err, len(list))
	}
	if _, err := c.Create(t.Context(), request(1, "x", 1)); !errors.Is(err, ErrTooMany) {
		t.Fatal(err)
	}
}

func TestAbandonedTaskIsResumed(t *testing.T) {
	db, o := testDB(t), &memory{m: map[string][]byte{}}
	f := &fake{delay: time.Millisecond, reads: map[string]int{}, count: pages * perPage}
	idle, err := New(db, f, o, options())
	if err != nil {
		t.Fatal(err)
	}
	v, err := idle.Create(t.Context(), request(1, "a", 3))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), "UPDATE river_job SET state='discarded',finalized_at=now()"); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second sweep must not add another job
		if err := idle.sweep(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var jobs int
	if err := db.QueryRow(t.Context(), "SELECT count(*) FROM river_job WHERE finalized_at IS NULL").Scan(&jobs); err != nil || jobs != 1 {
		t.Fatal(err, jobs)
	}
	c := start(t, db, f, o)
	checkZip(t, o, await(t, c, 1, v.ID, Ready))
}

func TestPartIsReadAgainWhenTheSourceSettles(t *testing.T) {
	db, o := testDB(t), &memory{m: map[string][]byte{}}
	f := &fake{delay: time.Millisecond, reads: map[string]int{}, count: pages * perPage, late: 2}
	c := start(t, db, f, o)
	v, err := c.Create(t.Context(), request(1, "a", 3))
	if err != nil {
		t.Fatal(err)
	}
	v = await(t, c, 1, v.ID, Ready)
	if v.Rows != 3*pages*perPage {
		t.Fatal(v.Rows)
	}
	checkZip(t, o, v)
}

func TestSmallFilesExpireAndLeaveTheList(t *testing.T) {
	db, o := testDB(t), &memory{m: map[string][]byte{}}
	f := &fake{delay: 20 * time.Millisecond, reads: map[string]int{}, count: pages * perPage}
	c := start(t, db, f, o)
	large, err := c.Create(t.Context(), request(1, "large", 30))
	if err != nil {
		t.Fatal(err)
	}
	bill := request(1, "bill", 0)
	bill.Kind, bill.Folder, bill.Name, bill.Query = "bills", "b", "a.xlsx", "period=day"
	began := time.Now()
	v, err := c.Create(t.Context(), bill)
	if err != nil {
		t.Fatal(err)
	}
	v = await(t, c, 1, v.ID, Ready)
	if time.Since(began) > 5*time.Second || v.Bytes != 8 || v.ObjectKey != "files/b/"+v.ID+".xlsx" {
		t.Fatal(time.Since(began), v)
	}
	if b, err := o.Get(t.Context(), v.ObjectKey); err != nil || string(b) != "one file" {
		t.Fatal(err, b)
	}
	// Neither a running task nor a file that can be downloaded is removed.
	for _, id := range []string{v.ID, large.ID} {
		if err := c.Remove(t.Context(), 1, id); !errors.Is(err, ErrNotFound) {
			t.Fatal(id, err)
		}
	}
	if err := c.Cancel(t.Context(), 1, large.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(t.Context(), "UPDATE export_tasks SET expires_at=now()-interval '1 minute',finished_at=now()-interval '1 hour' WHERE id=$1", v.ID); err != nil {
		t.Fatal(err)
	}
	if v, _ = c.Get(t.Context(), 1, v.ID); v.State != Expired || v.Query != bill.Query {
		t.Fatal(v)
	}
	// A link given out in the last minute still finds its file.
	if err := c.sweep(t.Context()); err != nil || !o.has(v.ObjectKey) {
		t.Fatal("the file went before the links to it", err)
	}
	if _, err := db.Exec(t.Context(), "UPDATE export_tasks SET expires_at=now()-interval '61 minutes' WHERE id=$1", v.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.Remove(t.Context(), 2, v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("another customer removed it", err)
	}
	if err := c.Remove(t.Context(), 1, v.ID); err != nil {
		t.Fatal(err)
	}
	if list, err := c.List(t.Context(), 1, 50); err != nil || len(list) != 1 || list[0].ID != large.ID {
		t.Fatal(err, list)
	}
	if err := c.sweep(t.Context()); err != nil { // the file goes although the task is hidden
		t.Fatal(err)
	}
	if _, err := o.Get(t.Context(), v.ObjectKey); err == nil {
		t.Fatal("an expired file was kept")
	}
	if _, err := db.Exec(t.Context(), "UPDATE export_tasks SET finished_at=now()-interval '91 days' WHERE id=$1", v.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.sweep(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(t.Context(), 1, v.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("old history was kept", err)
	}
}
