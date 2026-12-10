package monitor

// A checkpointed large SQLite file is read sequentially once, then SQLite runs
// its unchanged full quick_check against losslessly compressed memory blocks.
// This avoids repeated small physical reads on cold container filesystems. A
// real SQLite read transaction remains open throughout; a nonempty WAL/journal
// always uses SQLite's ordinary file view instead.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/s2"
	"golang.org/x/sys/unix"
	"modernc.org/sqlite/vfs"
)

const (
	integrityCacheBlock = 64 << 10
	integrityCacheArena = 16 << 20
	integrityCacheFile  = "/monitor-startup-integrity.db"
)

// Keep exactly one VFS registration for the process lifetime. In our pinned
// modernc.org/sqlite v1.23.1, FS.Close frees sqlite3_malloc memory with libc.free
// (without its 8-byte allocation header), corrupting the shared allocator.
// A registered VFS is only a small routing object: each check still closes its
// SQLite connection, detaches the cache and unmaps every arena before returning.
// Serial admission also prevents concurrent multi-GiB cache budgets stacking.
var integrityCacheGate = make(chan struct{}, 1)
var integrityCacheRouter integrityCacheRoutingFS
var integrityCacheVFS = sync.OnceValues(func() (integrityCacheRegistration, error) {
	name, registered, err := vfs.New(&integrityCacheRouter)
	return integrityCacheRegistration{name: name, registered: registered}, err
})

type integrityCacheRegistration struct {
	name       string
	registered *vfs.FS // Retain the registration and its TLS for the process lifetime.
}

type integrityCacheRoutingFS struct {
	mu    sync.RWMutex
	cache *integrityCacheFS
}

func (r *integrityCacheRoutingFS) Open(name string) (fs.File, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.cache == nil {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return r.cache.Open(name)
}

func (r *integrityCacheRoutingFS) set(cache *integrityCacheFS) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cache = cache
}

func startupSQLiteQuickCheck(ctx context.Context, db *sql.DB, path string, info os.FileInfo) error {
	if info.Size() < 256<<20 {
		return sqliteQuickCheck(ctx, db)
	}
	budget := startupIntegrityCacheBudget()
	if budget < 256<<20 {
		slog.Info("SQLite 使用原生文件视图", "reason", "compressed_cache_memory_unavailable", "cache_budget_bytes", budget)
		return sqliteQuickCheck(ctx, db)
	}
	return checkpointedSQLiteQuickCheck(ctx, db, path, info, budget)
}

func checkpointedSQLiteQuickCheck(ctx context.Context, db *sql.DB, path string, info os.FileInfo, budget int64) error {
	select {
	case integrityCacheGate <- struct{}{}:
		defer func() { <-integrityCacheGate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	// Read-only transaction; a rollback failure cannot lose data.
	defer func() { _ = tx.Rollback() }()
	// BEGIN alone is deferred and holds no read lock. Reading the schema pins
	// SQLite's snapshot before inspecting the main file and its sidecars.
	var tables int64
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_schema").Scan(&tables); err != nil {
		return err
	}
	if err := integrityCacheSidecarsClear(path); err != nil {
		slog.Info("SQLite 使用原生文件视图", "reason", "wal_or_journal", "err", err)
		return sqliteQuickCheckQuery(ctx, tx)
	}
	cache := &integrityCacheFS{ctx: ctx, info: info, budget: budget}
	defer cache.close()
	if err := runStoreStage(ctx, "current_sequential_preload", path, func() error {
		return cache.load(path)
	}); err != nil {
		return err
	}
	if err := integrityCacheSourceUnchanged(path, info); err != nil {
		return err
	}
	slog.Info("SQLite 顺序预读完成", "source_bytes", info.Size(), "cache_bytes", cache.allocated, "cache_budget_bytes", budget, "blocks", len(cache.blocks))
	registration, err := integrityCacheVFS()
	if err != nil {
		return err
	}
	integrityCacheRouter.set(cache)
	defer integrityCacheRouter.set(nil)
	u := &url.URL{Scheme: "file", Path: integrityCacheFile}
	q := u.Query()
	q.Set("mode", "ro")
	q.Set("immutable", "1") // Only the locked, validated, in-memory byte view.
	q.Set("vfs", registration.name)
	q.Add("_pragma", "temp_store(2)")
	q.Add("_pragma", "cache_size(-65536)")
	u.RawQuery = q.Encode()
	view, err := sql.Open("sqlite", u.String())
	if err != nil {
		return err
	}
	view.SetMaxOpenConns(1)
	err = runStoreStage(ctx, "current_cached_quick_check", path, func() error { return sqliteQuickCheck(ctx, view) })
	closeErr := view.Close() // Close SQLite before detaching the cache or unmapping.
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return integrityCacheSourceUnchanged(path, info)
}

func integrityCacheSidecarsClear(path string) error {
	for _, suffix := range []string{"-wal", "-journal"} {
		info, err := os.Lstat(path + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() != 0 {
			return fmt.Errorf("SQLite %s 活动，不能使用主文件缓存", suffix)
		}
	}
	return nil
}

func integrityCacheSourceUnchanged(path string, before os.FileInfo) error {
	after, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !after.Mode().IsRegular() || !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return errors.New("SQLite 预读期间主文件发生变化，拒绝使用缓存结果")
	}
	return integrityCacheSidecarsClear(path)
}

// The cache is outside the Go heap so GC cannot temporarily double a multi-GiB
// live heap. It is still strictly charged to the measured host/cgroup headroom
// and to any configured Go memory budget, and is unmapped before serving.
func startupIntegrityCacheBudget() int64 {
	data, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	var available int64
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "MemAvailable:" {
			value, err := strconv.ParseInt(fields[1], 10, 64)
			if err == nil && value > 0 && value < 1<<50 {
				available = value * 1024
			}
		}
	}
	if available == 0 {
		return 0
	}
	for _, pair := range [][2]string{{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory.current"}, {"/sys/fs/cgroup/memory/memory.limit_in_bytes", "/sys/fs/cgroup/memory/memory.usage_in_bytes"}} {
		limitData, limitErr := os.ReadFile(pair[0])
		usedData, usedErr := os.ReadFile(pair[1])
		if limitErr != nil || usedErr != nil {
			continue
		}
		limit, lerr := strconv.ParseInt(strings.TrimSpace(string(limitData)), 10, 64)
		used, uerr := strconv.ParseInt(strings.TrimSpace(string(usedData)), 10, 64)
		if lerr == nil && uerr == nil && limit > 0 && used >= 0 {
			available = min(available, max(0, limit-used))
		}
	}
	budget := min(int64(5<<30), max(0, available-max(int64(1<<30), available/4)))
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	goUsed := int64(memory.Sys - memory.HeapReleased)
	return min(budget, max(0, debug.SetMemoryLimit(-1)-goUsed-(512<<20)))
}

type integrityCacheFS struct {
	ctx               context.Context
	info              os.FileInfo
	budget, allocated int64
	arenas, blocks    [][]byte
}

func (c *integrityCacheFS) close() {
	c.blocks = nil
	for _, arena := range c.arenas {
		_ = unix.Munmap(arena[:cap(arena)])
	}
	c.arenas = nil
	c.allocated = 0
}

func (c *integrityCacheFS) appendBlock(data []byte) error {
	var space []byte
	if len(c.arenas) != 0 {
		last := c.arenas[len(c.arenas)-1]
		space = last[len(last):cap(last)]
	}
	if len(space) < len(data) {
		allocation := min(int64(integrityCacheArena), c.budget-c.allocated)
		if allocation < int64(len(data)) {
			return fmt.Errorf("SQLite 预读内存预算不足: used=%d budget=%d", c.allocated, c.budget)
		}
		arena, err := unix.Mmap(-1, 0, int(allocation), unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
		if err != nil {
			return fmt.Errorf("SQLite 预读分配失败: %w", err)
		}
		c.allocated += allocation
		c.arenas = append(c.arenas, arena[:0])
		space = arena
	}
	copy(space, data)
	c.blocks = append(c.blocks, space[:len(data):len(data)])
	last := len(c.arenas) - 1
	c.arenas[last] = c.arenas[last][:len(c.arenas[last])+len(data)]
	return nil
}

func (c *integrityCacheFS) load(path string) error {
	handle, err := os.Open(path)
	if err != nil {
		return err
	}
	info, err := handle.Stat()
	if err != nil {
		_ = handle.Close()
		return err
	}
	if !os.SameFile(c.info, info) || c.info.Size() != info.Size() || !c.info.ModTime().Equal(info.ModTime()) {
		_ = handle.Close()
		return errors.New("SQLite 预读前文件身份变化")
	}
	type input struct {
		data []byte
		err  error
	}
	inputs, pool := make(chan input, 2), make(chan []byte, 4)
	for range 4 {
		pool <- make([]byte, 1<<20)
	}
	readCtx, cancel := context.WithCancel(c.ctx)
	done := make(chan struct{})
	(*Monitor)(nil).goGuarded("sqlite_integrity_read_ahead", func() {
		defer close(done)
		defer close(inputs)
		for {
			var buffer []byte
			select {
			case <-readCtx.Done():
				return
			case buffer = <-pool:
			}
			n, err := io.ReadFull(handle, buffer)
			select {
			case <-readCtx.Done():
				return
			case inputs <- input{buffer[:n], err}:
			}
			if err != nil {
				return
			}
		}
	})
	defer func() { cancel(); _ = handle.Close(); <-done }()
	packed := make([]byte, 0, s2.MaxEncodedLen(integrityCacheBlock))
	var readBytes int64
	lastLog := time.Now()
	for record := range inputs {
		if err := c.ctx.Err(); err != nil {
			return err
		}
		if record.err != nil && !errors.Is(record.err, io.EOF) && !errors.Is(record.err, io.ErrUnexpectedEOF) {
			return record.err
		}
		for offset := 0; offset < len(record.data); offset += integrityCacheBlock {
			if err := c.ctx.Err(); err != nil {
				return err
			}
			end := min(offset+integrityCacheBlock, len(record.data))
			packed = s2.EncodeBetter(packed[:0], record.data[offset:end])
			if err := c.appendBlock(packed); err != nil {
				return err
			}
		}
		readBytes += int64(len(record.data))
		pool <- record.data[:cap(record.data)]
		if time.Since(lastLog) >= 30*time.Second {
			slog.Info("SQLite 顺序预读进度", "read_bytes", readBytes, "source_bytes", info.Size(), "cache_bytes", c.allocated)
			lastLog = time.Now()
		}
	}
	if err := c.ctx.Err(); err != nil {
		return err
	}
	if readBytes != info.Size() {
		return fmt.Errorf("SQLite 预读大小变化: read=%d expected=%d", readBytes, info.Size())
	}
	return integrityCacheSourceUnchanged(path, info)
}

func (c *integrityCacheFS) Open(name string) (fs.File, error) {
	if name != integrityCacheFile {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	if err := c.ctx.Err(); err != nil {
		return nil, err
	}
	return &integrityCacheFileReader{source: c}, nil
}

type integrityDecodedBlock struct {
	index int64
	data  []byte
}
type integrityCacheFileReader struct {
	source  *integrityCacheFS
	offset  int64
	decoded [1024]integrityDecodedBlock
}

func (f *integrityCacheFileReader) Stat() (fs.FileInfo, error) { return f.source.info, nil }
func (f *integrityCacheFileReader) Close() error {
	for i := range f.decoded {
		f.decoded[i].data = nil
	}
	return nil
}
func (f *integrityCacheFileReader) Seek(offset int64, whence int) (int64, error) {
	if whence != io.SeekStart || offset < 0 {
		return 0, fs.ErrInvalid
	}
	if err := f.source.ctx.Err(); err != nil {
		return 0, err
	}
	f.offset = offset
	return offset, nil
}
func (f *integrityCacheFileReader) Read(p []byte) (int, error) {
	if err := f.source.ctx.Err(); err != nil {
		return 0, err
	}
	total := 0
	for len(p) > 0 {
		index := f.offset / integrityCacheBlock
		if f.offset >= f.source.info.Size() || index >= int64(len(f.source.blocks)) {
			return total, io.EOF
		}
		block := &f.decoded[index%int64(len(f.decoded))]
		if block.data == nil || block.index != index {
			decoded, err := s2.Decode(block.data[:0], f.source.blocks[index])
			if err != nil {
				return total, err
			}
			block.data, block.index = decoded, index
		}
		inside := int(f.offset % integrityCacheBlock)
		if inside >= len(block.data) {
			return total, io.ErrUnexpectedEOF
		}
		n := copy(p, block.data[inside:])
		p = p[n:]
		f.offset += int64(n)
		total += n
	}
	return total, nil
}
