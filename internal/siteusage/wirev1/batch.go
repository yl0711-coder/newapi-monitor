package wirev1

import (
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"
)

const MaxBatchRecords = 500
const MaxBatchBytes = 1 << 20

var ErrBatch = errors.New("invalid site usage batch")

type Binding struct {
	Site     string `json:"site_id"`
	Project  string `json:"project"`
	Logstore string `json:"logstore"`
	ShardID  int64  `json:"shard_id"`
}

// slsProjectName is the SLS project naming rule (lowercase letters, digits and
// hyphens, 3–63 characters). The deployed project comes from configuration and
// is pinned by the seeded checkpoint, which rejects any other binding.
var slsProjectName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)

func (b Binding) valid() bool {
	return b.Site == HongKongSite && slsProjectName.MatchString(b.Project) && b.Logstore == "hk-usage" && b.ShardID >= 0
}

type Envelope struct {
	Kind string
	Body []byte
}

// Cursors are SLS opaque transport positions, NOT a proof that a source-time
// window is complete. Empty pages/smoke may advance transport, never coverage.
type Batch struct {
	SchemaVersion int      `json:"schema_version"`
	Binding       Binding  `json:"binding"`
	FromCursor    string   `json:"from_cursor"`
	ToCursor      string   `json:"to_cursor"`
	SmokeExcluded int      `json:"smoke_excluded"`
	Records       []Record `json:"records"`
}

func validCursor(s string) bool {
	return s != "" && len(s) <= 4096 && utf8.ValidString(s) && !strings.ContainsAny(s, "\x00\r\n")
}

const NamespacePrefix = "site-usage/v1/site=aliyun-hk/"
const hkArchivePrefix = NamespacePrefix + "batch="

// BatchIDFromKey accepts only the receiver's canonical object namespace.
func BatchIDFromKey(key string) string {
	id, ok := strings.CutPrefix(key, hkArchivePrefix)
	if !ok || !strings.HasSuffix(id, ".json") {
		return ""
	}
	id = strings.TrimSuffix(id, ".json")
	if len(id) != 64 {
		return ""
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return ""
		}
	}
	return id
}
