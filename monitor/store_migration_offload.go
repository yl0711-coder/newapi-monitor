package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// The pinned pre-migration snapshot is a rollback copy, not a runtime input.
// Once the release is stable and two verified copies exist elsewhere, the host
// job removes its database files and leaves the manifest, READY and this
// record. Startup then still proves that the pin belongs to this plan and that
// the live stores are present and intact; restoring needs the files back.
const preMigrationOffloadName = "OFFLOADED"

type snapshotFileCheck int

const (
	snapshotFilesVerified  snapshotFileCheck = iota // every byte
	snapshotFilesSized                              // presence and size only
	snapshotFilesOffloaded                          // moved off this host on record
)

type snapshotOffloadRecord struct {
	FormatVersion  int    `json:"format_version"`
	SnapshotDir    string `json:"snapshot_dir"`
	ManifestSHA256 string `json:"manifest_sha256"`
}

// snapshotOffloaded reports whether this exact snapshot was moved away. Files
// missing without a matching record stay an error, as before.
func snapshotOffloaded(snapshotDir, manifestHash string) (bool, error) {
	raw, err := readSnapshotControlFile(filepath.Join(snapshotDir, preMigrationOffloadName))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("读取快照外传记录失败: %w", err)
	}
	var record snapshotOffloadRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		return false, fmt.Errorf("解析快照外传记录失败: %w", err)
	}
	if record.FormatVersion != 1 || record.SnapshotDir != filepath.Base(snapshotDir) || record.ManifestSHA256 != manifestHash {
		return false, errors.New("快照外传记录与固定快照不一致")
	}
	return true, nil
}

func loadStartupPinnedSnapshot(ctx context.Context, snapshotDir, manifestHash string) (preMigrationSnapshotManifest, bool, error) {
	offloaded, err := snapshotOffloaded(snapshotDir, manifestHash)
	if err != nil {
		return preMigrationSnapshotManifest{}, false, err
	}
	files := snapshotFilesVerified
	if offloaded {
		files = snapshotFilesOffloaded
	}
	manifest, _, err := verifyPreMigrationSnapshotMode(ctx, snapshotDir, manifestHash, files)
	return manifest, offloaded, err
}
