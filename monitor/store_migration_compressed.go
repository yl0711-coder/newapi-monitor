package monitor

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

type migrationContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r migrationContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func copyMigrationSnapshot(ctx context.Context, dst io.Writer, src io.Reader, s preMigrationSnapshotStore) error {
	if s.SizeBytes <= 0 || s.SizeBytes == 1<<63-1 {
		return errors.New("invalid decoded snapshot size")
	}
	var reader io.Reader = src
	if s.Encoding != "" {
		if s.Encoding != "gzip-v1" {
			return errors.New("unknown migration snapshot encoding")
		}
		gz, err := gzip.NewReader(bufio.NewReaderSize(src, 1<<20))
		if err != nil {
			return err
		}
		defer gz.Close()
		reader = gz
	}
	buffered := bufio.NewWriterSize(dst, 1<<20)
	n, err := io.CopyBuffer(buffered, migrationContextReader{ctx, io.LimitReader(reader, s.SizeBytes+1)}, make([]byte, 1<<20))
	err = errors.Join(err, buffered.Flush())
	if err != nil {
		return err
	}
	if n != s.SizeBytes {
		return errors.New("snapshot decoded size mismatch")
	}
	return nil
}

// copyVerifiedRestoreMember hashes the physical source in the same pass that
// copies it. For gzip this is the encoded digest; gzip decoding validates CRC
// and decoded length, and the restore caller verifies the staged SQLite and
// its decoded digest. No source-side SQLite scan or decompressed scratch copy.
func copyVerifiedRestoreMember(ctx context.Context, dst io.Writer, path string, store preMigrationSnapshotStore) (err error) {
	wantSize, wantHash := store.SizeBytes, store.FileSHA256
	if store.Encoding != "" {
		wantSize, wantHash = store.EncodedBytes, store.EncodedSHA256
	}
	if wantSize <= 0 || len(wantHash) != sha256.Size*2 {
		return errors.New("快照文件大小或摘要无效")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	initial, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !initial.Mode().IsRegular() || initial.Size() != wantSize {
		return errors.New("快照不是预期大小的普通文件")
	}
	if _, err := checkSealedSnapshotSidecars(path); err != nil {
		return err
	}
	src, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, src.Close()) }()
	opened, err := src.Stat()
	if err != nil {
		return err
	}
	if !snapshotFileUnchanged(initial, opened) {
		return errors.New("快照文件在打开时已变化")
	}
	digest := sha256.New()
	bounded := &io.LimitedReader{R: migrationContextReader{ctx, src}, N: wantSize}
	if err := copyMigrationSnapshot(ctx, dst, io.TeeReader(bounded, digest), store); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if bounded.N != 0 || hex.EncodeToString(digest.Sum(nil)) != wantHash {
		return errors.New("源快照文件哈希/大小与 manifest 不一致")
	}
	after, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !snapshotFileUnchanged(initial, after) {
		return errors.New("源快照文件在读取期间变化")
	}
	_, err = checkSealedSnapshotSidecars(path)
	return err
}

func verifyCompressedMigrationSnapshot(ctx context.Context, path string, s preMigrationSnapshotStore, files, pinned bool) error {
	if s.Encoding != "gzip-v1" || s.EncodedBytes <= 0 || len(s.EncodedSHA256) != 64 {
		return errors.New("invalid compressed snapshot metadata")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != s.EncodedBytes {
		return errors.New("compressed snapshot size/type mismatch")
	}
	if !files {
		return nil
	}
	digest, size, err := verifyPinnedSQLiteSnapshotBytes(ctx, path)
	if err != nil {
		return err
	}
	if digest != s.EncodedSHA256 || size != s.EncodedBytes {
		return errors.New("compressed snapshot hash mismatch")
	}
	if pinned {
		return nil
	} // immutable bytes already verified when the pin was created
	tmp, err := os.CreateTemp("", "migration-verify-*.db")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	src, err := os.Open(path)
	if err != nil {
		tmp.Close()
		return err
	}
	err = copyMigrationSnapshot(ctx, tmp, src, s)
	src.Close()
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	hash, n, err := verifySQLiteSnapshotFile(ctx, name, sqliteLogicalInventory{SchemaSHA256: s.SchemaSHA256, TableRows: s.TableRows})
	if err != nil {
		return err
	}
	if hash != s.FileSHA256 || n != s.SizeBytes {
		return errors.New("decoded snapshot content mismatch")
	}
	return nil
}

// compressRecoveryInput integrity-checks one stopped recovery input, writes its
// gzip-v1 copy into tmp and fills s. The source must not change while it is
// read; the finished stream is decompressed and compared byte for byte.
func compressRecoveryInput(ctx context.Context, sourcePath, snapshotFile, tmp string, s *preMigrationSnapshotStore) error {
	if err := verifyPinnedSnapshotSidecars(sourcePath); err != nil {
		return err
	}
	before, err := os.Lstat(sourcePath)
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() {
		return errors.New("source must be a regular file")
	}
	// These are explicitly stopped checkpointed recovery inputs. An
	// immutable view avoids creating WAL/SHM in a read-only mount; the
	// sidecar checks and before/after identity guard remain mandatory.
	db, err := sql.Open("sqlite", sqliteReadOnlyDSN(sourcePath)+"&immutable=1")
	if err != nil {
		return err
	}
	if err := runStoreStage(ctx, "recovery_input_quick_check", sourcePath, func() error { return startupSQLiteQuickCheck(ctx, db, sourcePath, before) }); err != nil {
		db.Close()
		return err
	}
	inventory, err := inspectSQLiteLogicalInventory(ctx, db)
	db.Close()
	if err != nil {
		return err
	}
	s.Encoding = "gzip-v1"
	s.SnapshotFile = snapshotFile + ".gz"
	s.SchemaSHA256 = inventory.SchemaSHA256
	s.TableRows = inventory.TableRows
	dest, err := os.OpenFile(filepath.Join(tmp, s.SnapshotFile), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	src, err := os.Open(sourcePath)
	if err != nil {
		dest.Close()
		return err
	}
	rawHash, encodedHash := sha256.New(), sha256.New()
	buffered := bufio.NewWriterSize(io.MultiWriter(dest, encodedHash), 1<<20)
	gz, _ := gzip.NewWriterLevel(buffered, gzip.BestSpeed)
	n, copyErr := io.CopyBuffer(gz, migrationContextReader{ctx, io.TeeReader(src, rawHash)}, make([]byte, 1<<20))
	gzErr := gz.Close()
	flushErr := buffered.Flush()
	syncErr := dest.Sync()
	closeErr := dest.Close()
	src.Close()
	if err := errors.Join(copyErr, gzErr, flushErr, syncErr, closeErr); err != nil {
		return err
	}
	after, err := os.Lstat(sourcePath)
	if err != nil {
		return err
	}
	if !os.SameFile(before, after) || before.Size() != n || after.Size() != n || !before.ModTime().Equal(after.ModTime()) {
		return errors.New("recovery input changed during preparation")
	}
	if err := verifyPinnedSnapshotSidecars(sourcePath); err != nil {
		return err
	}
	s.SizeBytes = n
	s.FileSHA256 = hex.EncodeToString(rawHash.Sum(nil))
	s.EncodedSHA256 = hex.EncodeToString(encodedHash.Sum(nil))
	encoded, err := os.Stat(filepath.Join(tmp, s.SnapshotFile))
	if err != nil {
		return err
	}
	s.EncodedBytes = encoded.Size()
	// Re-read/decompress the finished stream, validating CRC, size and
	// exact bytes against the fully integrity-checked original.
	read, err := os.Open(filepath.Join(tmp, s.SnapshotFile))
	if err != nil {
		return err
	}
	h := sha256.New()
	err = copyMigrationSnapshot(ctx, h, read, *s)
	read.Close()
	if err != nil {
		return err
	}
	if hex.EncodeToString(h.Sum(nil)) != s.FileSHA256 {
		return errors.New("compressed recovery verification mismatch")
	}
	return nil
}

// PrepareCompressedMigrationSnapshot prepares a current recovery set on the
// explicitly selected offline filesystem. Inputs must be stopped checkpointed
// copies; it never mutates a source or replaces an application database. This
// permits a large current recovery point on a small runtime backup volume.
func PrepareCompressedMigrationSnapshot(parent context.Context, mainPath, factsPath, backupDir, runtimeMain, runtimeFacts string) (string, error) {
	for _, p := range []string{mainPath, factsPath, backupDir, runtimeMain, runtimeFacts} {
		if !filepath.IsAbs(p) {
			return "", errors.New("absolute recovery paths required")
		}
	}
	ctx, cancel := context.WithTimeout(parent, 2*time.Hour)
	defer cancel()
	plan, err := InspectPreMigrationPlan(ctx, mainPath, false)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(backupDir, 0700); err != nil {
		return "", err
	}
	name := preMigrationSnapshotPrefix + time.Now().UTC().Format("20060102T150405.000000000Z")
	tmp := filepath.Join(backupDir, "."+name)
	final := filepath.Join(backupDir, name)
	if err := os.Mkdir(tmp, 0700); err != nil {
		return "", err
	}
	published := false
	defer func() {
		if !published {
			_ = os.RemoveAll(tmp)
		}
	}()
	manifest := preMigrationSnapshotManifest{FormatVersion: preMigrationSnapshotVersion, MigrationPlan: plan, CreatedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	for _, source := range preMigrationSources(mainPath, factsPath) {
		present, err := existingRegularStore(source.path)
		if err != nil {
			return "", err
		}
		s := preMigrationSnapshotStore{Role: source.role, SourceFile: source.sourceFile, Present: present}
		if present {
			if err := compressRecoveryInput(ctx, source.path, source.snapshotFile, tmp, &s); err != nil {
				return "", err
			}
		}
		manifest.Stores = append(manifest.Stores, s)
	}
	data, err := marshalAndSyncSnapshotManifest(tmp, manifest)
	if err != nil {
		return "", err
	}
	if err := syncDirectory(tmp); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, final); err != nil {
		return "", err
	}
	published = true
	if err := syncDirectory(backupDir); err != nil {
		return "", err
	}
	hash := sha256.Sum256(data)
	if err := writePreMigrationPlanReference(backupDir, runtimeMain, runtimeFacts, name, hex.EncodeToString(hash[:]), plan); err != nil {
		return "", fmt.Errorf("snapshot published but pin failed: %w", err)
	}
	return final, nil
}
