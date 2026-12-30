package main

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/financecredit"
)

type creditEvidence struct {
	From                    int64              `json:"from"`
	To                      int64              `json:"to"`
	UsersCreated            int64              `json:"users_created"`
	TopUps                  []creditTopUp      `json:"topups"`
	LogActions              []creditAction     `json:"log_actions"`
	SystemGiftRecords       []creditGift       `json:"system_gift_records"`
	LegacyQuotaAdjustments  []creditAdjustment `json:"legacy_quota_adjustments"`
	LegacyQuotaCohorts      []creditCohort     `json:"legacy_quota_cohorts"`
	LegacyNonQuotaActions   map[string]int64   `json:"legacy_non_quota_actions"`
	LegacyQuotaUnclassified int64              `json:"legacy_quota_unclassified"`
}
type creditTopUp struct {
	Status            string  `json:"status"`
	PaymentProvider   string  `json:"payment_provider"`
	PaymentMethod     string  `json:"payment_method"`
	Rows              int64   `json:"rows"`
	Users             int64   `json:"users"`
	CreditedAmountRaw int64   `json:"credited_amount_raw"`
	PaidMoneyRaw      float64 `json:"paid_money_raw"`
	FirstCreatedAt    int64   `json:"first_created_at"`
	LastCompletedAt   int64   `json:"last_completed_at"`
}
type creditAction struct {
	Type    int    `json:"type"`
	Action  string `json:"action"`
	Rows    int64  `json:"rows"`
	Users   int64  `json:"users"`
	FirstAt int64  `json:"first_at"`
	LastAt  int64  `json:"last_at"`
}
type creditGift struct {
	Content string `json:"content"`
	Rows    int64  `json:"rows"`
	Users   int64  `json:"users"`
	FirstAt int64  `json:"first_at"`
	LastAt  int64  `json:"last_at"`
}
type creditAdjustment struct {
	Action            string  `json:"action"`
	Unit              string  `json:"unit"`
	Rows              int64   `json:"rows"`
	Users             int64   `json:"users"`
	ValueSum          float64 `json:"value_sum,omitempty"`
	OverrideBeforeSum float64 `json:"override_before_sum,omitempty"`
	OverrideAfterSum  float64 `json:"override_after_sum,omitempty"`
	NetChangeSum      float64 `json:"net_change_sum"`
	FirstAt           int64   `json:"first_at"`
	LastAt            int64   `json:"last_at"`
}
type creditCohort struct {
	Cohort       string  `json:"cohort"`
	Rows         int64   `json:"rows"`
	Users        int64   `json:"users"`
	NetChangeSum float64 `json:"net_change_sum"`
}

func validateCreditWindow(from, to int64, now time.Time) error {
	switch {
	case from <= 0 || to <= from:
		return errors.New("finance credit from/to must define a positive half-open range")
	case to-from > 550*24*3600:
		return errors.New("finance credit range must not exceed 550 days")
	case to > now.Add(48*time.Hour).Unix():
		return errors.New("finance credit to is too far in the future")
	}
	return nil
}

const (
	creditUsersSQL = "SELECT COUNT(*) FROM users WHERE created_at>=? AND created_at<?"
	creditTopUpSQL = `SELECT COALESCE(status,''),COALESCE(payment_provider,''),COALESCE(payment_method,''),
 COUNT(*),COUNT(DISTINCT user_id),COALESCE(SUM(amount),0),COALESCE(SUM(money),0),COALESCE(MIN(create_time),0),COALESCE(MAX(complete_time),0)
 FROM top_ups WHERE create_time>=? AND create_time<?
 GROUP BY status,payment_provider,payment_method ORDER BY status,payment_provider,payment_method LIMIT 100`
	creditActionSQL = `SELECT type,CASE WHEN JSON_VALID(other) THEN COALESCE(JSON_UNQUOTE(JSON_EXTRACT(other,'$.op.action')),'') ELSE '' END action,
 COUNT(*),COUNT(DISTINCT user_id),MIN(created_at),MAX(created_at)
 FROM logs FORCE INDEX (idx_created_at_type) WHERE created_at>=? AND created_at<? AND type IN (1,3,4)
 GROUP BY type,action ORDER BY type,COUNT(*) DESC LIMIT 100`
	creditGiftSQL = `SELECT content,COUNT(*),COUNT(DISTINCT user_id),MIN(created_at),MAX(created_at)
 FROM logs FORCE INDEX (idx_created_at_type) WHERE created_at>=? AND created_at<? AND type=4
 AND (content LIKE '新用户注册赠送 %' OR content LIKE '使用邀请码赠送 %' OR content LIKE '邀请用户赠送 %')
 GROUP BY content ORDER BY COUNT(*) DESC,content LIMIT 100`
	creditLegacySQL = `SELECT COALESCE(l.user_id,0),l.created_at,COALESCE(u.created_at,0),COALESCE(l.content,'')
 FROM logs l FORCE INDEX (idx_created_at_type) LEFT JOIN users u ON u.id=l.user_id
 WHERE l.created_at>=? AND l.created_at<? AND l.type=3
 AND (NOT JSON_VALID(l.other) OR COALESCE(JSON_UNQUOTE(JSON_EXTRACT(l.other,'$.op.action')),'')='')
 ORDER BY l.created_at,l.id LIMIT 10001`
	creditLegacyLimit = 10000
)

type scanner interface{ Scan(...any) error }

func (i *inspector) each(ctx context.Context, query string, from, to int64, row func(scanner) error) error {
	rows, e := i.db.QueryContext(ctx, query, from, to)
	if e != nil {
		return e
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if e = row(rows); e != nil {
			return e
		}
	}
	return rows.Err()
}

// credit prints aggregates and the fixed gift texts only: no names, emails,
// trade numbers, addresses, raw metadata or single user IDs.
func (i *inspector) credit(from, to int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	out := creditEvidence{From: from, To: to, TopUps: []creditTopUp{}, LogActions: []creditAction{}, SystemGiftRecords: []creditGift{}}
	legacy := newLegacySum()
	for _, step := range []struct {
		name, query string
		row         func(scanner) error
	}{
		{"users", creditUsersSQL, func(s scanner) error { return s.Scan(&out.UsersCreated) }},
		{"top-ups", creditTopUpSQL, func(s scanner) error {
			var v creditTopUp
			e := s.Scan(&v.Status, &v.PaymentProvider, &v.PaymentMethod, &v.Rows, &v.Users, &v.CreditedAmountRaw, &v.PaidMoneyRaw, &v.FirstCreatedAt, &v.LastCompletedAt)
			out.TopUps = append(out.TopUps, v)
			return e
		}},
		{"actions", creditActionSQL, func(s scanner) error {
			var v creditAction
			e := s.Scan(&v.Type, &v.Action, &v.Rows, &v.Users, &v.FirstAt, &v.LastAt)
			out.LogActions = append(out.LogActions, v)
			return e
		}},
		{"gifts", creditGiftSQL, func(s scanner) error {
			var v creditGift
			e := s.Scan(&v.Content, &v.Rows, &v.Users, &v.FirstAt, &v.LastAt)
			out.SystemGiftRecords = append(out.SystemGiftRecords, v)
			return e
		}},
		{"legacy adjustments", creditLegacySQL, legacy.add},
	} {
		if e := i.each(ctx, step.query, from, to, step.row); e != nil {
			return fmt.Errorf("finance credit %s: %w", step.name, e)
		}
	}
	out.LegacyQuotaAdjustments, out.LegacyQuotaCohorts = legacy.result()
	out.LegacyNonQuotaActions, out.LegacyQuotaUnclassified = legacy.nonQuota, legacy.unclassified
	return i.json(out)
}

// legacySum groups older adjustments, which are recorded only as text.
type legacySum struct {
	scanned, unclassified int64
	nonQuota              map[string]int64
	adjustments           map[string]*creditAdjustment
	cohorts               map[string]*creditCohort
	users                 map[string]map[int64]bool
}

func newLegacySum() *legacySum {
	return &legacySum{nonQuota: map[string]int64{}, adjustments: map[string]*creditAdjustment{}, cohorts: map[string]*creditCohort{}, users: map[string]map[int64]bool{}}
}
func (l *legacySum) user(key string, id int64) int64 {
	if l.users[key] == nil {
		l.users[key] = map[int64]bool{}
	}
	l.users[key][id] = true
	return int64(len(l.users[key]))
}
func (l *legacySum) add(s scanner) error {
	var user, at, userCreated int64
	var content string
	if e := s.Scan(&user, &at, &userCreated, &content); e != nil {
		return e
	}
	if l.scanned++; l.scanned > creditLegacyLimit {
		return fmt.Errorf("more than %d rows", creditLegacyLimit)
	}
	v, ok := financecredit.ParseLegacyAdjustment(content)
	if !ok {
		switch {
		case strings.HasPrefix(content, "admin cleared ") && strings.Contains(content, " binding for user "):
			l.nonQuota["user_binding_clear"]++
		case content == "管理员强制禁用了用户的两步验证":
			l.nonQuota["user_2fa_disable"]++
		default:
			l.unclassified++
		}
		return nil
	}
	const micro = 1_000_000
	key, net := "a:"+v.Action+"\x00"+v.Unit, float64(v.NetChangeMicro())/micro
	a := l.adjustments[key]
	if a == nil {
		a = &creditAdjustment{Action: v.Action, Unit: v.Unit, FirstAt: at}
		l.adjustments[key] = a
	}
	a.Rows++
	a.Users, a.LastAt = l.user(key, user), at
	a.ValueSum += float64(v.ValueMicro) / micro
	a.OverrideBeforeSum += float64(v.BeforeMicro) / micro
	a.OverrideAfterSum += float64(v.AfterMicro) / micro
	a.NetChangeSum += net
	name := financecredit.Cohort(v, userCreated, at)
	c := l.cohorts[name]
	if c == nil {
		c = &creditCohort{Cohort: name}
		l.cohorts[name] = c
	}
	c.Rows++
	c.Users = l.user("c:"+name, user)
	c.NetChangeSum += net
	return nil
}
func (l *legacySum) result() ([]creditAdjustment, []creditCohort) {
	a, c := []creditAdjustment{}, []creditCohort{}
	for _, v := range l.adjustments {
		a = append(a, *v)
	}
	for _, v := range l.cohorts {
		c = append(c, *v)
	}
	sort.Slice(a, func(i, j int) bool { return a[i].Action+"\x00"+a[i].Unit < a[j].Action+"\x00"+a[j].Unit })
	sort.Slice(c, func(i, j int) bool { return c[i].Cohort < c[j].Cohort })
	return a, c
}
