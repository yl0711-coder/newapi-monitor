package wirev1

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"unicode/utf8"
)

type archive struct {
	id, key, digest string
	body            []byte
}

func hashBytes(body []byte) string {
	h := sha256.Sum256(body)
	return hex.EncodeToString(h[:])
}

func makeArchive(b Batch) (archive, error) {
	if !b.Binding.valid() || b.SchemaVersion != 1 || !validCursor(b.FromCursor) || !validCursor(b.ToCursor) ||
		b.Records == nil || len(b.Records) > MaxBatchRecords || b.SmokeExcluded < 0 || b.SmokeExcluded > MaxBatchRecords-len(b.Records) ||
		(b.FromCursor == b.ToCursor && b.SmokeExcluded+len(b.Records) != 0) {
		return archive{}, ErrBatch
	}
	for _, r := range b.Records {
		if !validUsage(r) || r.Site != b.Binding.Site || !validRecordText(r) {
			return archive{}, ErrBatch
		}
		body, err := json.Marshal(r)
		if err != nil || len(body) > MaxRecordBytes {
			return archive{}, ErrBatch
		}
	}
	body, err := json.Marshal(b)
	if err != nil || len(body) > MaxBatchBytes {
		return archive{}, ErrBatch
	}
	identity, _ := json.Marshal(struct {
		Binding  Binding
		From, To string
	}{b.Binding, b.FromCursor, b.ToCursor})
	id := hashBytes(identity)
	return archive{id: id, key: hkArchivePrefix + id + ".json", digest: hashBytes(body), body: body}, nil
}

func validRecordText(r Record) bool {
	return utf8.ValidString(r.Group) && utf8.ValidString(r.Model) && utf8.ValidString(r.RequestID) &&
		(r.ChannelName == nil || utf8.ValidString(*r.ChannelName))
}

// Only accept the exact canonical bytes written by this receiver. Re-encoding
// catches extra and duplicate fields (including nested records), and checking
// both the object name and independently recorded digest binds the input.
func checkArchive(key, digest string, body []byte) (Batch, archive, error) {
	var b Batch
	if len(body) == 0 || len(body) > MaxBatchBytes || len(digest) != 64 || hashBytes(body) != digest ||
		!utf8.Valid(body) || json.Unmarshal(body, &b) != nil || b.FromCursor == b.ToCursor {
		return Batch{}, archive{}, ErrBatch
	}
	a, err := makeArchive(b)
	if err != nil || a.key != key || !bytes.Equal(a.body, body) {
		return Batch{}, archive{}, ErrBatch
	}
	return b, a, nil
}

// ValidateArchive checks wire integrity only. New PG intake must use Verify
// as well, to bind the archive to registered transport and source identity.
func ValidateArchive(key, digest string, body []byte) error {
	_, _, err := checkArchive(key, digest, body)
	return err
}
