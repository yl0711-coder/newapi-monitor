// Package siteusage contains the isolated multi-site usage domain. It does not
// initialize connections, workers, configuration or existing Monitor storage.
package siteusage

import (
	"errors"
	"strconv"
)

const (
	MainSite     = "main"
	HongKongSite = "aliyun-hk"
)

var ErrIdentity = errors.New("invalid site usage identity")

// Scope is an origin's identity, not a domain name or a collection checkpoint.
// The zero value is deliberately invalid. Missing epochs are never defaulted.
type Scope struct {
	SiteID      string `json:"site_id"`
	SourceEpoch int64  `json:"source_epoch,string"`
}

func (s Scope) Validate() error {
	if (s.SiteID != MainSite && s.SiteID != HongKongSite) || s.SourceEpoch <= 0 {
		return ErrIdentity
	}
	return nil
}

// ParseScope requires the canonical decimal form used in URLs/configuration.
func ParseScope(siteID, epoch string) (Scope, error) {
	n, err := strconv.ParseInt(epoch, 10, 64)
	s := Scope{siteID, n}
	if err != nil || strconv.FormatInt(n, 10) != epoch || s.Validate() != nil {
		return Scope{}, ErrIdentity
	}
	return s, nil
}

// AccountRef keeps unknown ID zero separate from an omitted all-users filter.
// Validate permits zero for storage. RequireKnown is for named identities only.
type AccountRef struct {
	Scope
	UserID int64 `json:"user_id,string"`
}

func (a AccountRef) Validate() error {
	if a.Scope.Validate() != nil || a.UserID < 0 {
		return ErrIdentity
	}
	return nil
}

func (a AccountRef) RequireKnown() error {
	if a.Validate() != nil || a.UserID == 0 {
		return ErrIdentity
	}
	return nil
}
