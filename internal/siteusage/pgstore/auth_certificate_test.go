package pgstore

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestAuthPrivilegeManifestIsDeterministic(t *testing.T) {
	a, e := json.Marshal(requiredAuthManifest("auth_read"))
	if e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 20; i++ {
		b, e := json.Marshal(requiredAuthManifest("auth_read"))
		if e != nil || !bytes.Equal(a, b) {
			t.Fatal("unstable certificate input", e)
		}
	}
	b, e := json.Marshal(requiredAuthManifest("session_write"))
	if e != nil || bytes.Equal(a, b) {
		t.Fatal("capability profiles merged")
	}
}
