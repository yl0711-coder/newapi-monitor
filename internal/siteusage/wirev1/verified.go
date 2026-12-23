package wirev1

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"

	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

var ErrTrust = errors.New("usage archive transport binding rejected")

var bindingName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// Trust is supplied by the registered source configuration, never by an object
// or HTTP request. PG must recheck this registration under its writer fence.
// V1 has no epoch in the body: only the approved first epoch may use this
// historical namespace. A later epoch needs a separately designed namespace.
type Trust struct {
	Scope     su.Scope
	BindingID string
	Bucket    string
	Prefix    string
	Binding   Binding
	// Immutable canonical set, configured only through WithShards. Empty keeps
	// the legacy single-shard trust. It is not part of the archive wire format.
	shards string
}

func (t Trust) valid() bool {
	return t.Scope.SiteID == su.HongKongSite && t.Scope.SourceEpoch == 1 &&
		bindingName.MatchString(t.BindingID) && t.Bucket != "" && len(t.Bucket) <= 255 &&
		!strings.ContainsAny(t.Bucket, "\x00/\r\n\t ") &&
		t.Prefix == NamespacePrefix && t.Binding.valid() && t.allowsShard(t.Binding.ShardID)
}

// Validate checks configuration shape only; runtime registration and state
// must still be checked by the importing store under its fence.
func (t Trust) Validate() error {
	if !t.valid() {
		return ErrTrust
	}
	return nil
}

// Verified owns an immutable copy of canonical archive bytes. Its zero value
// is invalid. It is not an import receipt, source coverage proof or authority
// to delete S3 data. No storage/network operation is performed here.
type Verified struct {
	trust                 Trust
	id, key, digest, body string
}

func Verify(ctx context.Context, t Trust, bucket, key, digest string, body []byte) (Verified, error) {
	var zero Verified
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if !t.valid() || bucket != t.Bucket {
		return zero, ErrTrust
	}
	b, a, err := checkArchive(key, digest, body)
	if err != nil {
		return zero, err
	}
	if !t.Accepts(b.Binding) {
		return zero, ErrTrust
	}
	// PostgreSQL text cannot represent NUL. Reject, never trim or replace the
	// label or other strings, and leave the original receiver contract unchanged.
	for _, r := range b.Records {
		if strings.ContainsRune(r.Group+r.Model+r.RequestID, 0) ||
			r.ChannelName != nil && strings.ContainsRune(*r.ChannelName, 0) {
			return zero, ErrRecord
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return Verified{trust: t, id: a.id, key: a.key, digest: a.digest, body: string(a.body)}, nil
}

func (v Verified) Trust() Trust      { return v.trust }
func (v Verified) BatchID() string   { return v.id }
func (v Verified) ObjectKey() string { return v.key }
func (v Verified) Digest() string    { return v.digest }
func (v Verified) Size() int64       { return int64(len(v.body)) }

// Batch returns a fresh value including all pointer/slice backing storage.
// Mutating the caller's copy cannot change this verified input's facts.
func (v Verified) Batch() (Batch, error) {
	var b Batch
	if !v.trust.valid() || v.body == "" {
		return b, ErrTrust
	}
	if err := json.Unmarshal([]byte(v.body), &b); err != nil {
		return Batch{}, ErrBatch
	}
	return b, nil
}
