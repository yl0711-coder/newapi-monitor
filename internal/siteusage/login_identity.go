package siteusage

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"
)

// ParseMainLoginIdentity only accepts a bounded, successful trusted upstream
// login response. It is not a client authentication endpoint. No name or token
// is returned or logged. Missing IDs never fall back to a display name.
func ParseMainLoginIdentity(body []byte, epoch int64) (AccountRef, error) {
	var zero AccountRef
	if len(body) == 0 || len(body) > 32768 || epoch <= 0 {
		return zero, ErrUnauthenticated
	}
	d := json.NewDecoder(bytes.NewReader(body))
	d.UseNumber()
	if err := uniqueJSON(d, 0); err != nil {
		return zero, ErrUnauthenticated
	}
	if _, e := d.Token(); e != io.EOF {
		return zero, ErrUnauthenticated
	}
	var envelope map[string]json.RawMessage
	var success bool
	if json.Unmarshal(body, &envelope) != nil || json.Unmarshal(envelope["success"], &success) != nil || !success {
		return zero, ErrUnauthenticated
	}
	var data map[string]json.RawMessage
	if json.Unmarshal(envelope["data"], &data) != nil {
		return zero, ErrUnauthenticated
	}
	flat, e := loginID(data)
	if e != nil {
		return zero, e
	}
	var nested int64
	if b, ok := data["user"]; ok {
		var user map[string]json.RawMessage
		if json.Unmarshal(b, &user) != nil || user == nil {
			return zero, ErrUnauthenticated
		}
		nested, e = loginID(user)
		if e != nil {
			return zero, e
		}
	}
	if flat != 0 && nested != 0 && flat != nested {
		return zero, ErrUnauthenticated
	}
	id := flat
	if nested != 0 {
		id = nested
	}
	ref := AccountRef{Scope: Scope{SiteID: MainSite, SourceEpoch: epoch}, UserID: id}
	if ref.RequireKnown() != nil {
		return zero, ErrUnauthenticated
	}
	return ref, nil
}
func loginID(m map[string]json.RawMessage) (int64, error) {
	b, ok := m["id"]
	if !ok {
		return 0, nil
	}
	var text string
	if len(b) > 0 && b[0] == '"' {
		if json.Unmarshal(b, &text) != nil {
			return 0, ErrUnauthenticated
		}
	} else {
		text = string(b)
	}
	id, e := strconv.ParseInt(text, 10, 64)
	if e != nil || id <= 0 || strconv.FormatInt(id, 10) != text {
		return 0, ErrUnauthenticated
	}
	return id, nil
}

// Token walk rejects duplicate keys at every level before struct decoding,
// whose normal last-key-wins behavior is inappropriate for subject identity.
func uniqueJSON(d *json.Decoder, depth int) error {
	if depth > 24 {
		return ErrUnauthenticated
	}
	tok, e := d.Token()
	if e != nil {
		return ErrUnauthenticated
	}
	delim, compound := tok.(json.Delim)
	if !compound {
		return nil
	}
	switch delim {
	case '{':
		seen := map[string]bool{}
		for d.More() {
			k, e := d.Token()
			if e != nil {
				return ErrUnauthenticated
			}
			name, ok := k.(string)
			if !ok || seen[name] {
				return ErrUnauthenticated
			}
			seen[name] = true
			if e = uniqueJSON(d, depth+1); e != nil {
				return e
			}
		}
		end, e := d.Token()
		if e != nil || end != json.Delim('}') {
			return ErrUnauthenticated
		}
	case '[':
		for d.More() {
			if e := uniqueJSON(d, depth+1); e != nil {
				return e
			}
		}
		end, e := d.Token()
		if e != nil || end != json.Delim(']') {
			return ErrUnauthenticated
		}
	default:
		return ErrUnauthenticated
	}
	return nil
}
