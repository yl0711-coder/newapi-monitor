package main

import (
	"context"
	"testing"
)

func TestReferralDefaultRuntimeIsIsolated(t *testing.T) {
	r, e := openReferralRuntime(context.Background(), func(k string) string {
		if k != "MONITOR_REFERRAL_ENABLED" {
			t.Fatal("disabled read other config")
		}
		return ""
	})
	if e != nil || r != nil {
		t.Fatal(r, e)
	}
}
