//go:build linux

package monitor

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

const startupCacheReleaseAvailable = true

func discardStartupFileCache(path string) error {
	before, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() {
		return errors.New("startup cache hint requires a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return err
	}
	if !snapshotFileUnchanged(before, opened) {
		return errors.New("startup cache hint file changed while opening")
	}
	return unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED)
}
