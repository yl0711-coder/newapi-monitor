package source

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

// DirectorySnapshot is an observation, never proof of historical membership.
// No contact information, password hashes, portal credentials or notes enter it.
type DirectorySnapshot struct {
	DirectoryEpoch, SiteID, SourceEpoch string
	GroupID                             int64
	Name                                string
	Deleted                             bool
	Members                             []int64
	ObservedAt                          int64 `json:"-"`
}

func (s DirectorySnapshot) Canonical() (DirectorySnapshot, string, error) {
	if !validProof(s.DirectoryEpoch) || len(s.DirectoryEpoch) > 80 || !(ident.Subject{SiteID: s.SiteID, SourceEpoch: s.SourceEpoch, UserID: s.GroupID}).Valid() || s.ObservedAt <= 0 || len(s.Members) > 500 || (!s.Deleted && (s.Name == "" || !utf8.ValidString(s.Name) || utf8.RuneCountInString(s.Name) > 128 || strings.TrimSpace(s.Name) != s.Name || strings.ContainsAny(s.Name, "\x00\r\n"))) || (s.Deleted && (s.Name != "" || len(s.Members) > 0)) {
		return DirectorySnapshot{}, "", ident.ErrInvalid
	}
	s.Members = slices.Clone(s.Members)
	if s.Members == nil {
		s.Members = []int64{}
	}
	slices.Sort(s.Members)
	for i, id := range s.Members {
		if id < 1 || (i > 0 && id == s.Members[i-1]) {
			return DirectorySnapshot{}, "", ident.ErrInvalid
		}
	}
	b, e := json.Marshal(s)
	if e != nil {
		return DirectorySnapshot{}, "", e
	}
	h := sha256.Sum256(b)
	return s, hex.EncodeToString(h[:]), nil
}

type DirectoryReader interface {
	Snapshot(context.Context, int64) (DirectorySnapshot, error)
}

// MonitorDirectory reads the already-local Monitor directory in one read
// transaction. The caller owns the DB; this adapter never closes/migrates it.
type MonitorDirectory struct {
	DB                                  *sql.DB
	DirectoryEpoch, SiteID, SourceEpoch string
}

func (a *MonitorDirectory) Snapshot(ctx context.Context, id int64) (DirectorySnapshot, error) {
	if a == nil || a.DB == nil || !validProof(a.DirectoryEpoch) || !(ident.Subject{SiteID: a.SiteID, SourceEpoch: a.SourceEpoch, UserID: id}).Valid() {
		return DirectorySnapshot{}, ident.ErrBackendUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	tx, e := a.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		return DirectorySnapshot{}, ident.ErrBackendUnavailable
	}
	defer func() { _ = tx.Rollback() }()
	s := DirectorySnapshot{DirectoryEpoch: a.DirectoryEpoch, SiteID: a.SiteID, SourceEpoch: a.SourceEpoch, GroupID: id, Members: []int64{}, ObservedAt: time.Now().Unix()}
	e = tx.QueryRowContext(ctx, "SELECT name FROM customer_groups WHERE id=?", id).Scan(&s.Name)
	if errors.Is(e, sql.ErrNoRows) {
		s.Deleted = true
	} else if e != nil {
		return DirectorySnapshot{}, ident.ErrBackendUnavailable
	}
	if !s.Deleted {
		rows, e := tx.QueryContext(ctx, "SELECT user_id FROM tracked_users WHERE group_id=? ORDER BY user_id LIMIT 501", id)
		if e != nil {
			return DirectorySnapshot{}, ident.ErrBackendUnavailable
		}
		for rows.Next() {
			var uid int64
			if e = rows.Scan(&uid); e != nil {
				_ = rows.Close()
				return DirectorySnapshot{}, ident.ErrBackendUnavailable
			}
			s.Members = append(s.Members, uid)
		}
		err := rows.Err()
		if e = rows.Close(); e != nil || err != nil {
			return DirectorySnapshot{}, ident.ErrBackendUnavailable
		}
	}
	if e = tx.Commit(); e != nil {
		return DirectorySnapshot{}, ident.ErrBackendUnavailable
	}
	s, _, e = s.Canonical()
	return s, e
}
