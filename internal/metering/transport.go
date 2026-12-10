package metering

import (
	"encoding/json"
	"strings"
)

// Transport is optional metadata about bytes on the wire, never decoded
// request content. The zero value supports collectors predating these fields.
type Transport struct {
	ContentLength      *int64 `json:"content_length,omitempty"`
	ContentLengthState string `json:"content_length_state,omitempty"`
	ContentEncoding    string `json:"content_encoding,omitempty"`
}

func ParseTransport(length, encoding json.RawMessage) Transport {
	n, s := RequestLength(length)
	t := Transport{ContentLength: n, ContentLengthState: s, ContentEncoding: "missing"}
	if len(encoding) == 0 {
		return t
	}
	var label string
	if string(encoding) == "null" {
		t.ContentEncoding = "null"
		return t
	}
	if json.Unmarshal(encoding, &label) == nil {
		switch enc := strings.ToLower(strings.TrimSpace(label)); enc {
		case "identity", "gzip", "br", "zstd", "deflate":
			t.ContentEncoding = enc
			return t
		case "", "-":
			t.ContentEncoding = "unknown"
			return t
		}
	}
	t.ContentEncoding = "unknown"
	return t
}

func (t Transport) Valid() bool {
	switch t.ContentEncoding {
	case "", "missing", "null", "unknown", "identity", "gzip", "br", "zstd", "deflate", "conflict":
	default:
		return false
	}
	switch t.ContentLengthState {
	case "valid":
		return t.ContentLength != nil && *t.ContentLength >= 0
	case "", "missing", "null", "invalid", "sentinel", "conflict":
		return t.ContentLength == nil
	default:
		return false
	}
}

func (t Transport) Merge(n Transport) Transport {
	if t.ContentLengthState != "conflict" && n.ContentLengthState == "valid" {
		if t.ContentLengthState == "valid" && t.ContentLength != nil && n.ContentLength != nil && *t.ContentLength != *n.ContentLength {
			t.ContentLengthState, t.ContentLength = "conflict", nil
		} else {
			t.ContentLengthState, t.ContentLength = n.ContentLengthState, n.ContentLength
		}
	} else if t.ContentLengthState == "" {
		t.ContentLengthState = n.ContentLengthState
	}
	known := func(s string) bool { return s != "" && s != "missing" && s != "null" && s != "unknown" }
	if !known(t.ContentEncoding) {
		if known(n.ContentEncoding) || t.ContentEncoding == "" {
			t.ContentEncoding = n.ContentEncoding
		}
	} else if known(n.ContentEncoding) && t.ContentEncoding != n.ContentEncoding {
		t.ContentEncoding = "conflict"
	}
	return t
}
