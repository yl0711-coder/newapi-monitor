//go:build libc.memgrind

package monitor

import (
	"testing"

	"modernc.org/libc"
)

// Run alone with -tags=libc.memgrind: the allocator audit is process-wide.
// The old per-check VFS.Close fails deterministically on its first invalid free.
func TestStartupIntegrityCacheAllocatorLifecycle(t *testing.T) {
	libc.MemAuditStart()
	defer libc.MemAuditReport() // Ends the audit; SQLite/VFS globals remain registered.
	TestStartupIntegrityCacheRepeatedUseAndConnectionClose(t)
	TestStartupIntegrityCacheConcurrentChecksKeepSourcesIsolated(t)
}
