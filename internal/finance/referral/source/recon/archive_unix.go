//go:build unix

package recon

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"

	"golang.org/x/sys/unix"
)

type archiveFile = *os.File
type archiveDisk struct {
	root, lock *os.File
	syncParent func() error
}
type archiveStage struct {
	root *archiveDisk
	dir  *os.File
	name string
}

func archiveOpenAt(parent int, name string, directory bool, flags int) (*os.File, error) {
	fd, e := unix.Openat(parent, name, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0600)
	if e != nil {
		return nil, e
	}
	f := os.NewFile(uintptr(fd), name)
	var st unix.Stat_t
	e = unix.Fstat(fd, &st)
	// Stat_t.Mode is uint16 on macOS and uint32 on Linux: compare untyped constants.
	kind := st.Mode&unix.S_IFMT == unix.S_IFREG
	if directory {
		kind = st.Mode&unix.S_IFMT == unix.S_IFDIR
	}
	if e != nil || !kind || st.Mode&0077 != 0 || st.Uid != uint32(os.Geteuid()) || !directory && st.Nlink != 1 {
		f.Close()
		return nil, ErrArchiveUnsafe
	}
	return f, nil
}

func openArchiveDisk(path string) (*archiveDisk, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, ErrArchiveUnsafe
	}
	// Resolve parent symlinks (macOS /var) but reject a symlink at the caller's
	// root. Subsequent operations stay anchored to verified directory FDs.
	st, e := os.Lstat(path)
	if e != nil || !st.IsDir() {
		return nil, ErrArchiveUnsafe
	}
	root, e := archiveOpenAt(unix.AT_FDCWD, path, true, unix.O_RDONLY|unix.O_DIRECTORY)
	if e != nil {
		return nil, e
	}
	lock, e := archiveOpenAt(int(root.Fd()), "archive.lock", false, unix.O_CREAT|unix.O_RDWR)
	if e != nil {
		root.Close()
		return nil, e
	}
	if e = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); e != nil {
		lock.Close()
		root.Close()
		return nil, ErrArchiveBusy
	}
	return &archiveDisk{root: root, lock: lock, syncParent: root.Sync}, nil
}

func (d *archiveDisk) close() error { return errors.Join(d.lock.Close(), d.root.Close()) }
func (d *archiveDisk) stage() (*archiveStage, error) {
	var b [16]byte
	if _, e := rand.Read(b[:]); e != nil {
		return nil, e
	}
	name := ".receive-" + hex.EncodeToString(b[:])
	if e := unix.Mkdirat(int(d.root.Fd()), name, 0700); e != nil {
		return nil, e
	}
	f, e := archiveOpenAt(int(d.root.Fd()), name, true, unix.O_RDONLY|unix.O_DIRECTORY)
	if e != nil {
		return nil, e
	}
	return &archiveStage{d, f, name}, nil
}
func (s *archiveStage) create(name string) (*os.File, error) {
	return archiveOpenAt(int(s.dir.Fd()), name, false, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY)
}
func syncArchiveFile(f *os.File) (int64, error) {
	if e := f.Sync(); e != nil {
		return 0, e
	}
	st, e := f.Stat()
	if e != nil {
		return 0, e
	}
	return st.Size(), nil
}
func (s *archiveStage) close() {
	// Only our unpublished transient directory, exactly these three generated
	// basenames. Never walk a caller path or remove a published receipt.
	defer s.dir.Close()
	if s.name == "" {
		return
	}
	for _, name := range []string{"facts.csv", "audit.json", "receipt.json"} {
		_ = unix.Unlinkat(int(s.dir.Fd()), name, 0)
	}
	_ = unix.Unlinkat(int(s.root.root.Fd()), s.name, unix.AT_REMOVEDIR)
}
func (s *archiveStage) publish(id string) (bool, error) {
	if e := s.dir.Sync(); e != nil {
		return false, e
	}
	parent := int(s.root.root.Fd())
	if e := archiveRenameExclusive(parent, s.name, id); e != nil {
		// Exclusive rename never replaces even an empty destination or link.
		// The replay path must fully validate any pre-existing destination.
		if errors.Is(e, unix.ENOTEMPTY) || errors.Is(e, unix.EEXIST) {
			return true, nil
		}
		return false, e
	}
	s.name = "" // From here, even fsync failure MUST retain the receipt.
	if e := s.root.syncParent(); e != nil {
		return false, ErrArchiveUnknown
	}
	return false, nil
}

func archiveReadFile(parent *os.File, name string, max int64) ([]byte, error) {
	f, e := archiveOpenAt(int(parent.Fd()), name, false, unix.O_RDONLY)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil || st.Size() > max {
		return nil, ErrInvalid
	}
	b, e := io.ReadAll(io.LimitReader(f, max+1))
	if e != nil || len(b) > int(max) || int64(len(b)) != st.Size() {
		return nil, ErrInvalid
	}
	return b, nil
}
func (d *archiveDisk) read(ctx context.Context, id string) (Receipt, Batch, error) {
	if !validDigest(id) || ctx.Err() != nil {
		return Receipt{}, Batch{}, ErrInvalid
	}
	dir, e := archiveOpenAt(int(d.root.Fd()), id, true, unix.O_RDONLY|unix.O_DIRECTORY)
	if e != nil {
		return Receipt{}, Batch{}, e
	}
	defer dir.Close()
	b, e := archiveReadFile(dir, "receipt.json", 16<<10)
	if e != nil {
		return Receipt{}, Batch{}, e
	}
	var r Receipt
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if e = dec.Decode(&r); e != nil {
		return Receipt{}, Batch{}, ErrInvalid
	}
	canonical, _ := json.Marshal(r)
	if !bytes.Equal(b, canonical) || r.Version != 1 || r.ID != id || r.ID != receiptID(r) || r.Status != "verified-not-imported" || r.ReceivedAt <= 0 || !reflect.DeepEqual(r.FactsHeader, archiveHeaders(r.FactsHeader, false)) || r.Permit.Sequence == 0 && !reflect.DeepEqual(r.EvidenceHeader, archiveHeaders(r.EvidenceHeader, true)) {
		return Receipt{}, Batch{}, ErrInvalid
	}
	facts, e := archiveReadFile(dir, "facts.csv", maxBytes)
	if e != nil || int64(len(facts)) != r.FactsBytes || digest(facts) != r.FactsSHA256 {
		return Receipt{}, Batch{}, ErrInvalid
	}
	var batch Batch
	f := Artifact{bytes.NewReader(facts), r.FactsHeader}
	if r.Permit.Sequence > 0 {
		if r.EvidenceBytes != 0 || r.EvidenceSHA256 != "" || len(r.EvidenceHeader) != 0 {
			return Receipt{}, Batch{}, ErrInvalid
		}
		batch, e = Fixed(ctx, r.Permit, f)
	} else {
		var evidence []byte
		evidence, e = archiveReadFile(dir, "audit.json", maxBytes)
		if e != nil || int64(len(evidence)) != r.EvidenceBytes || digest(evidence) != r.EvidenceSHA256 {
			return Receipt{}, Batch{}, ErrInvalid
		}
		batch, e = Current(ctx, r.Permit, f, Artifact{bytes.NewReader(evidence), r.EvidenceHeader})
	}
	if e != nil || len(batch.Rows) != r.Rows || len(batch.Users) != r.Users || len(batch.Company) != r.Company || batch.FactsSHA256 != r.FactsSHA256 || batch.EvidenceSHA256 != r.EvidenceSHA256 {
		return Receipt{}, Batch{}, ErrInvalid
	}
	// No foreign files: accidental audit attachment to a fixed close is not a
	// valid bundle. os.File.ReadDir is bounded by the four expected entries.
	entries, e := dir.ReadDir(5)
	if e != nil && !errors.Is(e, io.EOF) || len(entries) != 2 && r.Permit.Sequence > 0 || len(entries) != 3 && r.Permit.Sequence == 0 {
		return Receipt{}, Batch{}, ErrInvalid
	}
	for _, entry := range entries {
		if entry.Name() != "facts.csv" && entry.Name() != "audit.json" && entry.Name() != "receipt.json" {
			return Receipt{}, Batch{}, ErrInvalid
		}
	}
	// Reconcile a possibly successful rename whose parent fsync failed. A
	// readable directory alone does not prove its name survived a crash.
	if e = d.syncParent(); e != nil {
		return Receipt{}, Batch{}, ErrArchiveUnknown
	}
	return r, batch, nil
}
