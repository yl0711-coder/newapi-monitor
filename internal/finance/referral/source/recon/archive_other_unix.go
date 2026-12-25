//go:build unix && !linux && !darwin

package recon

func archiveRenameExclusive(int, string, string) error { return ErrArchiveUnsafe }
