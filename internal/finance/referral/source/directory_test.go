package source

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDirectoryObservationIsConsistentMinimalAndNotHistory(t *testing.T) {
	db, e := sql.Open("sqlite", filepath.Join(t.TempDir(), "directory.sqlite"))
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, e = db.Exec(`CREATE TABLE customer_groups(id INTEGER PRIMARY KEY,name TEXT,portal_pw_admin TEXT,note TEXT);CREATE TABLE tracked_users(user_id INTEGER PRIMARY KEY,group_id INTEGER,email TEXT);INSERT INTO customer_groups VALUES(7,'Company','secret-password-hash','private note');INSERT INTO tracked_users VALUES(2,7,'private@example.invalid'),(1,7,'private@example.invalid'),(3,8,'other@example.invalid')`); e != nil {
		t.Fatal(e)
	}
	a := &MonitorDirectory{DB: db, DirectoryEpoch: "directory-e1", SiteID: "main", SourceEpoch: "e1"}
	s, e := a.Snapshot(t.Context(), 7)
	if e != nil || s.Deleted || len(s.Members) != 2 || s.Members[0] != 1 || s.Members[1] != 2 {
		t.Fatal(s, e)
	}
	_, first, e := s.Canonical()
	if e != nil {
		t.Fatal(e)
	}
	s.ObservedAt++
	_, second, e := s.Canonical()
	if e != nil || first != second {
		t.Fatal("observation time changed content identity", e)
	}
	b, e := json.Marshal(s)
	if e != nil {
		t.Fatal(e)
	}
	for _, secret := range []string{"password", "private@", "private note", "ObservedAt"} {
		if strings.Contains(string(b), secret) {
			t.Fatal("directory projection leaked unrelated data")
		}
	}
	if _, e = db.Exec("UPDATE customer_groups SET name='Renamed' WHERE id=7;DELETE FROM tracked_users WHERE user_id=2"); e != nil {
		t.Fatal(e)
	}
	n, e := a.Snapshot(t.Context(), 7)
	if e != nil || n.Name != "Renamed" || len(n.Members) != 1 {
		t.Fatal(n, e)
	}
	if _, e = db.Exec("DELETE FROM customer_groups WHERE id=7"); e != nil {
		t.Fatal(e)
	}
	n, e = a.Snapshot(t.Context(), 7)
	if e != nil || !n.Deleted || len(n.Members) != 0 {
		t.Fatal(n, e)
	}
}
func TestDirectoryRejectsUnboundedOrInvalidEvidence(t *testing.T) {
	good := DirectorySnapshot{DirectoryEpoch: "d1", SiteID: "main", SourceEpoch: "e1", GroupID: 1, Name: "A", ObservedAt: time.Now().Unix(), Members: []int64{1}}
	for _, kind := range []string{"duplicate", "zero-id", "too-many", "deleted-with-members", "missing-epoch", "too-long-epoch", "missing-name"} {
		t.Run(kind, func(t *testing.T) {
			s := good
			switch kind {
			case "duplicate":
				s.Members = []int64{1, 1}
			case "zero-id":
				s.Members = []int64{0}
			case "too-many":
				s.Members = make([]int64, 501)
			case "deleted-with-members":
				s.Deleted = true
			case "missing-epoch":
				s.DirectoryEpoch = ""
			case "too-long-epoch":
				s.DirectoryEpoch = strings.Repeat("d", 81)
			case "missing-name":
				s.Name = ""
			}
			if _, _, e := s.Canonical(); e == nil {
				t.Fatal(kind)
			}
		})
	}
}
