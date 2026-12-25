package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// LoadStaffBootstrap reads only an explicitly selected private manifest, never
// environment credentials, directory scans or a guessed default roster.
func LoadStaffBootstrap(path string) (StaffBootstrap, error) {
	var in StaffBootstrap
	if !filepath.IsAbs(path) {
		return in, ErrInvalid
	}
	f, e := privateFile(path, os.O_RDONLY)
	if e != nil {
		return in, e
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, 65537))
	if e != nil || len(b) > 65536 {
		return in, ErrInvalid
	}
	decoder := json.NewDecoder(bytes.NewReader(b))
	if e = uniqueBootstrapJSON(decoder, 0); e != nil {
		return StaffBootstrap{}, ErrInvalid
	}
	if _, e = decoder.Token(); !errors.Is(e, io.EOF) {
		return StaffBootstrap{}, ErrInvalid
	}
	decoder = json.NewDecoder(bytes.NewReader(b))
	decoder.DisallowUnknownFields()
	if e = decoder.Decode(&in); e != nil {
		return StaffBootstrap{}, ErrInvalid
	}
	var extra any
	if e = decoder.Decode(&extra); !errors.Is(e, io.EOF) {
		return StaffBootstrap{}, ErrInvalid
	}
	return in, nil
}

func uniqueBootstrapJSON(d *json.Decoder, depth int) error {
	if depth > 16 {
		return ErrInvalid
	}
	t, e := d.Token()
	if e != nil {
		return e
	}
	delim, ok := t.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		keys := map[string]bool{}
		for d.More() {
			key, e := d.Token()
			if e != nil {
				return e
			}
			name, ok := key.(string)
			name = strings.ToLower(name) // Go's struct decoder also matches field names case-insensitively.
			if !ok || keys[name] {
				return ErrInvalid
			}
			keys[name] = true
			if e = uniqueBootstrapJSON(d, depth+1); e != nil {
				return e
			}
		}
	case '[':
		for d.More() {
			if e = uniqueBootstrapJSON(d, depth+1); e != nil {
				return e
			}
		}
	default:
		return ErrInvalid
	}
	_, e = d.Token()
	return e
}
