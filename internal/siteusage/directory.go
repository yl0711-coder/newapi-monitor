package siteusage

import (
	"errors"
	"strings"
	"unicode/utf8"
)

var ErrDirectoryIdentity = errors.New("invalid site usage directory identity")

// DirectoryVersion is a registered producer term and its persisted sequence,
// not a source epoch, arrival time or writer lease term. Zero is never defaulted.
type DirectoryVersion struct {
	Term int64 `json:"term,string"`
	Seq  int64 `json:"seq,string"`
}

func (v DirectoryVersion) Validate() error {
	if v.Term <= 0 || v.Seq <= 0 {
		return ErrDirectoryIdentity
	}
	return nil
}

// Compare orders validated versions lexicographically, never by concatenation.
func (v DirectoryVersion) Compare(other DirectoryVersion) int {
	if v.Term < other.Term || v.Term == other.Term && v.Seq < other.Seq {
		return -1
	}
	if v != other {
		return 1
	}
	return 0
}

// DirectoryRef binds a version to an explicit origin and transport registration.
// It is not an authorized read request or a decoded, verified snapshot.
type DirectoryRef struct {
	Scope
	DirectoryVersion
	BindingID string `json:"binding_id"`
}

func (r DirectoryRef) Validate() error {
	if r.Scope.Validate() != nil || r.DirectoryVersion.Validate() != nil ||
		len(r.BindingID) < 1 || len(r.BindingID) > 128 || !utf8.ValidString(r.BindingID) || strings.ContainsRune(r.BindingID, 0) {
		return ErrDirectoryIdentity
	}
	return nil
}
