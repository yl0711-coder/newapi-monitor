package siteusage

import "time"

// ArchivePage is a bounded transport observation, not source coverage.
// It contains no payload or credential. The store must validate it again.
type ArchiveCandidate struct {
	Key, ETag  string
	Size       int64
	ModifiedAt time.Time
	Unexpected bool
}
type ArchivePage struct {
	Objects  []ArchiveCandidate
	Next     string
	Complete bool
}
