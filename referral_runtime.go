package main

import (
	"context"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral"
)

func openReferralRuntime(ctx context.Context, get func(string) string) (*referral.Runtime, error) {
	c, e := referral.ConfigFromEnv(get)
	if e != nil {
		return nil, e
	}
	return referral.Open(ctx, c)
}
