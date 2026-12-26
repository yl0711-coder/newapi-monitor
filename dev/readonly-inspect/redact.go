package main

import (
	"encoding/json"
	"io"
	"net/url"
	"regexp"
	"strings"
)

const hidden = "[REDACTED]"

var (
	// Common credential shapes, removed from every line of output.
	credential = regexp.MustCompile(`(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}|\bsk-[A-Za-z0-9_-]{8,}|\bAIza[A-Za-z0-9_-]{20,}|\bAKIA[A-Z0-9]{12,}|\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9._-]+|\b[a-z][a-z0-9+.-]*://[^\s/@"']+@`)
	// Named credentials, such as key=..., "api_key": "..." or token: ...
	named = regexp.MustCompile(`(?i)((?:api[_-]?key|access[_-]?key|secret|password|passwd|token|\bkey)["']?\s*[=:]\s*["']?)([^\s"'&,;}]{6,})`)
	word  = regexp.MustCompile(`[A-Za-z0-9_-]{16,}`)
	uuid  = regexp.MustCompile(`(?i)^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$`)
)

// redactor removes the database password in every spelling the output may use.
type redactor struct{ secrets []string }

func newRedactor(password string) *redactor {
	r := &redactor{}
	if password == "" {
		return r
	}
	quoted, _ := json.Marshal(password)
	r.secrets = []string{password, strings.Trim(string(quoted), `"`), url.QueryEscape(password), url.PathEscape(password)}
	return r
}
func (r *redactor) known(v string) string {
	for _, s := range r.secrets {
		v = strings.ReplaceAll(v, s, hidden)
	}
	return credential.ReplaceAllString(v, hidden)
}

// text is for errors and free text: it also removes anything key-like.
func (r *redactor) text(v string) string { return freeText(r.known(v), nil) }

type redactingWriter struct {
	r *redactor
	w io.Writer
}

// writer covers complete lines; every caller prints one line per call.
func (r *redactor) writer(w io.Writer) io.Writer { return redactingWriter{r, w} }
func (w redactingWriter) Write(b []byte) (int, error) {
	if _, e := io.WriteString(w.w, w.r.known(string(b))); e != nil {
		return 0, e
	}
	return len(b), nil
}

// freeText hides credentials whose format is unknown: long mixed strings and
// UUIDs. Values in keep, the Request IDs that were asked for, stay readable.
// Dated model names stay readable because each part between dashes is short.
func freeText(v string, keep map[string]bool) string {
	v = credential.ReplaceAllString(v, hidden)
	v = named.ReplaceAllString(v, "${1}"+hidden)
	return word.ReplaceAllStringFunc(v, func(s string) string {
		if keep[s] {
			return s
		}
		if uuid.MatchString(s) {
			return hidden
		}
		for _, part := range strings.Split(s, "-") {
			if len(part) >= 16 && strings.ContainsAny(part, "0123456789") && strings.ContainsFunc(part, func(c rune) bool { return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' }) {
				return hidden
			}
		}
		return s
	})
}

// plainURL shows only scheme, host and path. "user:pass@host" without a scheme
// parses as a scheme plus opaque text, so anything without a host is hidden.
func plainURL(v string) string {
	if v == "" {
		return ""
	}
	u, e := url.Parse(v)
	if e != nil || u.Host == "" || u.Opaque != "" {
		return "configured (unparseable)"
	}
	return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}).String()
}

// cell makes a value safe for one TSV column.
func cell(v string, keep map[string]bool) string {
	return strings.NewReplacer("\t", " ", "\r", " ", "\n", " ").Replace(freeText(v, keep))
}
