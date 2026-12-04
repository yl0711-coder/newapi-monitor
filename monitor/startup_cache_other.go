//go:build !linux

package monitor

const startupCacheReleaseAvailable = false

func discardStartupFileCache(string) error { return nil }
