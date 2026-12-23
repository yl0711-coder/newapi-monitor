package pgstore

import (
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"math"
	"testing"
)

func TestAuthMutationRequiresOneValidOperation(t *testing.T) {
	base := AuthMutation{ID: "command", Subject: su.AccountRef{Scope: su.Scope{SiteID: su.MainSite, SourceEpoch: 1}, UserID: 7}, ApprovalRef: "approval", Principal: &PrincipalMutation{Expected: 1}}
	for _, mutate := range []func(*AuthMutation){
		func(c *AuthMutation) { c.ID = "" }, func(c *AuthMutation) { c.Subject.UserID = 0 },
		func(c *AuthMutation) { c.Principal = nil }, func(c *AuthMutation) { c.ApprovalRef = "bad\nref" },
		func(c *AuthMutation) { c.Grant = &GrantMutation{} },
		func(c *AuthMutation) { c.Principal = &PrincipalMutation{Expected: math.MaxInt64} },
		func(c *AuthMutation) { c.Principal = &PrincipalMutation{Expected: -1} },
	} {
		c := base
		mutate(&c)
		if _, _, e := c.describe(); !errors.Is(e, ErrAuthCommand) {
			t.Fatal(e)
		}
	}
	_, a, e := base.describe()
	if e != nil {
		t.Fatal(e)
	}
	c := base
	c.ApprovalRef = "other"
	_, b, e := c.describe()
	if e != nil || a == b {
		t.Fatal("parameters omitted from digest")
	}
}
