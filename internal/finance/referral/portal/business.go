package portal

import (
	"context"
	"net/url"
	"strconv"
	"time"
)

// Customer contains only granted public fields, never source procurement
// records or internal IDs. Daily cost disclosure has its own reviewed purpose.
type Customer struct {
	Ref            string            `json:"ref"`
	Alias          string            `json:"alias"`
	Month          string            `json:"month"`
	Basis          string            `json:"basis"`
	Coverage       string            `json:"coverage"`
	AsOf           string            `json:"as_of"`
	From           string            `json:"from"`
	Until          string            `json:"until"`
	UsageMicro     *string           `json:"usage_micro,omitempty"`
	EstimateFen    *string           `json:"estimate_fen,omitempty"`
	EstimateStatus string            `json:"estimate_status,omitempty"`
	AmountsOnly    bool              `json:"amounts_only,omitempty"` // The month has no share at all.
	Days           []OrganizationDay `json:"days,omitempty"`
	DailyCostBasis string            `json:"daily_cost_basis,omitempty"`
	Monthly        *MonthlyStatement `json:"monthly,omitempty"`
}

// MonthlyStatement is the partner's monthly summary for one customer. A null
// cost and profit mean "not confirmed yet". How an amount was obtained (rate,
// method, cost source, estimates) is deliberately not part of this DTO.
type MonthlyStatement struct {
	RevenueMicro string  `json:"revenue_micro"`
	CostMicro    *string `json:"cost_micro"`
	ProfitMicro  *string `json:"profit_micro"`
}

// OrganizationDay deliberately has no source account or internal reference.
type OrganizationDay struct {
	Day           string  `json:"day"`
	RevenueMicro  *string `json:"revenue_micro"`
	CostMicro     *string `json:"cost_micro"`
	RevenueStatus string  `json:"revenue_status"`
	CostStatus    string  `json:"cost_status"`
}

// MaxMonths bounds the month selector; older months simply drop off the end.
const MaxMonths = 120

type Months struct {
	Months []string `json:"months"`
}

// MonthTotal is one visible month added up over its customers. A null amount
// means "not confirmed yet"; pending customers are not part of estimate_fen.
type MonthTotal struct {
	Month        string  `json:"month"`
	Basis        string  `json:"basis"`
	AsOf         string  `json:"as_of"`
	RevenueMicro *string `json:"revenue_micro"`
	CostMicro    *string `json:"cost_micro"`
	ProfitMicro  *string `json:"profit_micro"`
	EstimateFen  string  `json:"estimate_fen"`
	Customers    int     `json:"customers"`
	Pending      int     `json:"pending"`
	AmountsOnly  bool    `json:"amounts_only,omitempty"` // No share at all; estimate_fen is "0" and means nothing.
}
type Totals struct {
	Months []MonthTotal `json:"months"`
}
type CustomerQuery struct {
	Month, View, Cursor string
	Limit               int
}
type Customers struct {
	Month      string     `json:"month"`
	View       string     `json:"view"`
	NextCursor string     `json:"next_cursor"`
	Items      []Customer `json:"items"`
	Coverage   string     `json:"coverage"`
}

// Business accepts no browser-selected principal, agency or source namespace.
type Business interface {
	Months(context.Context, string) (Months, error)
	Totals(context.Context, string) (Totals, error)
	Customers(context.Context, string, string, CustomerQuery) (Customers, error)
}

func businessPath(path string) bool {
	return path == "/me/months" || path == "/me/totals" || path == "/me/roster" || path == "/me/usage" || path == "/me/earnings" || path == "/me/daily"
}

func businessPurpose(path string) string {
	if path == "/me/daily" {
		return "daily"
	}
	if path == "/me/earnings" {
		return "estimate"
	}
	if path == "/me/roster" {
		return "roster"
	}
	if path == "/me/usage" {
		return "usage"
	}
	return ""
}
func customerPath(purpose string) string {
	if purpose == "estimate" {
		return "/me/earnings"
	}
	if purpose == "roster" || purpose == "usage" || purpose == "daily" {
		return "/me/" + purpose
	}
	return ""
}
func businessQuery(path, raw string, force bool) (CustomerQuery, error) {
	var out CustomerQuery
	if force {
		return out, ErrInvalid
	}
	if path == "/me/months" || path == "/me/totals" {
		if raw != "" {
			return out, ErrInvalid
		}
		return out, nil
	}
	q, e := url.ParseQuery(raw)
	if e != nil {
		return out, ErrInvalid
	}
	for k, v := range q {
		if (k != "month" && k != "view" && k != "cursor" && k != "limit") || len(v) != 1 {
			return out, ErrInvalid
		}
	}
	out = CustomerQuery{Month: q.Get("month"), View: q.Get("view"), Cursor: q.Get("cursor"), Limit: 25}
	maxLimit := 100
	if path == "/me/daily" {
		out.Limit = 5
		maxLimit = 5
	}
	m, e := time.Parse("2006-01", out.Month)
	if e != nil || m.Format("2006-01") != out.Month || m.Year() < 2000 {
		return out, ErrInvalid
	}
	if out.View != "" && !token(out.View) || out.Cursor != "" && (!token(out.Cursor) || out.View == "") {
		return out, ErrInvalid
	}
	if values, ok := q["limit"]; ok {
		n, e := strconv.Atoi(values[0])
		if e != nil || n < 1 || n > maxLimit || strconv.Itoa(n) != values[0] {
			return out, ErrInvalid
		}
		out.Limit = n
	}
	return out, nil
}
