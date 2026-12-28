//go:build linux || darwin

package portal

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

func uniqueJSON(d *json.Decoder, depth int) error {
	if depth > 12 {
		return ErrInvalid
	}
	value, e := d.Token()
	if e != nil {
		return e
	}
	delim, ok := value.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		keys := map[string]bool{}
		for d.More() {
			k, e := d.Token()
			if e != nil {
				return e
			}
			name, ok := k.(string)
			if !ok || keys[name] {
				return ErrInvalid
			}
			keys[name] = true
			if e = uniqueJSON(d, depth+1); e != nil {
				return e
			}
		}
		end, e := d.Token()
		if e != nil || end != json.Delim('}') {
			return ErrInvalid
		}
	case '[':
		for d.More() {
			if e = uniqueJSON(d, depth+1); e != nil {
				return e
			}
		}
		end, e := d.Token()
		if e != nil || end != json.Delim(']') {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	return nil
}
func strictBusinessJSON(b []byte, out any) error {
	d := json.NewDecoder(strings.NewReader(string(b)))
	if e := uniqueJSON(d, 0); e != nil {
		return e
	}
	if _, e := d.Token(); !errors.Is(e, io.EOF) {
		return ErrInvalid
	}
	d = json.NewDecoder(strings.NewReader(string(b)))
	d.DisallowUnknownFields()
	return d.Decode(out)
}
func (c *Client) businessCall(ctx context.Context, path, session string, out any) error {
	if !token(session) {
		return ErrUnauthenticated
	}
	r, e := http.NewRequestWithContext(ctx, "GET", "http://referral.core"+Prefix+path, nil)
	if e != nil {
		return ErrInvalid
	}
	r.Header.Set("Authorization", "Bearer "+session)
	response, e := c.http.Do(r)
	if e != nil {
		return ErrUnavailable
	}
	defer response.Body.Close()
	b, e := readBody(response.Body, 256<<10)
	if e != nil {
		return ErrUnavailable
	}
	if response.StatusCode != 200 {
		var f failure
		if decodeFlat(b, &f, "code") != nil {
			return ErrUnavailable
		}
		switch {
		case response.StatusCode == 400 && f.Code == "INVALID":
			return ErrInvalid
		case response.StatusCode == 401 && f.Code == "AUTH_REQUIRED":
			return ErrUnauthenticated
		case response.StatusCode == 403 && f.Code == "DENIED":
			return ErrForbidden
		case response.StatusCode == 404 && f.Code == "NOT_FOUND":
			return ErrNotFound
		case response.StatusCode == 429 && f.Code == "RETRY_LATER":
			return ErrBusy
		default:
			return ErrUnavailable
		}
	}
	if strictBusinessJSON(b, out) != nil {
		return ErrUnavailable
	}
	return nil
}
func (c *Client) Months(ctx context.Context, session string) (Months, error) {
	var out Months
	if e := c.businessCall(ctx, "/me/months", session, &out); e != nil {
		return Months{}, e
	}
	if out.Months == nil || len(out.Months) > MaxMonths {
		return Months{}, ErrUnavailable
	}
	seen := map[string]bool{}
	for _, m := range out.Months {
		d, e := time.Parse("2006-01", m)
		if e != nil || d.Format("2006-01") != m || seen[m] {
			return Months{}, ErrUnavailable
		}
		seen[m] = true
	}
	return out, nil
}
func (c *Client) Totals(ctx context.Context, session string) (Totals, error) {
	var out Totals
	if e := c.businessCall(ctx, "/me/totals", session, &out); e != nil {
		return Totals{}, e
	}
	if out.Months == nil || len(out.Months) > MaxMonths {
		return Totals{}, ErrUnavailable
	}
	seen := map[string]bool{}
	for _, v := range out.Months {
		if seen[v.Month] || !validTotal(v) {
			return Totals{}, ErrUnavailable
		}
		seen[v.Month] = true
	}
	return out, nil
}
func (c *Client) Customers(ctx context.Context, session, purpose string, q CustomerQuery) (Customers, error) {
	var out Customers
	path := customerPath(purpose)
	if path == "" {
		return out, ErrInvalid
	}
	values := url.Values{"month": {q.Month}, "limit": {strconv.Itoa(q.Limit)}}
	if q.View != "" {
		values.Set("view", q.View)
	}
	if q.Cursor != "" {
		values.Set("cursor", q.Cursor)
	}
	raw := values.Encode()
	if _, e := businessQuery(path, raw, false); e != nil {
		return out, e
	}
	if e := c.businessCall(ctx, path+"?"+raw, session, &out); e != nil {
		return Customers{}, e
	}
	if out.Month != q.Month || !token(out.View) || out.NextCursor != "" && !token(out.NextCursor) || out.Items == nil || len(out.Items) > q.Limit || out.Coverage == "" {
		return Customers{}, ErrUnavailable
	}
	for _, item := range out.Items {
		aliasLimit := 160
		if purpose == "daily" || purpose == "estimate" {
			aliasLimit = 512
		}
		if len(item.Ref) != 32 || !token(item.Ref+item.Ref) || item.Month != q.Month || len(item.Alias) == 0 || len(item.Alias) > aliasLimit || (item.Basis != "fixed-close" && item.Basis != "current-calculation") || item.Coverage == "" {
			return Customers{}, ErrUnavailable
		}
		if !validAsOf(item.Basis, item.AsOf, item.Month) {
			return Customers{}, ErrUnavailable
		}
		if purpose == "daily" {
			if !validDailyCustomer(item) {
				return Customers{}, ErrUnavailable
			}
		} else if len(item.Days) != 0 || item.DailyCostBasis != "" {
			return Customers{}, ErrUnavailable
		}
		if item.AmountsOnly && (purpose != "estimate" || item.Monthly == nil || item.EstimateFen != nil) {
			return Customers{}, ErrUnavailable
		}
		if item.Monthly != nil && (purpose != "estimate" || !validMonthly(item.Monthly, item.EstimateFen)) {
			return Customers{}, ErrUnavailable
		}
		if purpose == "roster" && (item.UsageMicro != nil || item.EstimateFen != nil || item.EstimateStatus != "") || purpose == "usage" && (item.UsageMicro == nil || item.EstimateFen != nil || item.EstimateStatus != "") || purpose == "estimate" && (item.UsageMicro != nil || item.EstimateFen == nil && item.Monthly == nil || item.EstimateStatus != "estimate_not_payable") {
			return Customers{}, ErrUnavailable
		}
		if item.UsageMicro != nil {
			n, e := strconv.ParseInt(*item.UsageMicro, 10, 64)
			if e != nil || strconv.FormatInt(n, 10) != *item.UsageMicro {
				return Customers{}, ErrUnavailable
			}
		}
		if item.EstimateFen != nil {
			n, e := strconv.ParseInt(*item.EstimateFen, 10, 64)
			if e != nil || n < 0 || strconv.FormatInt(n, 10) != *item.EstimateFen {
				return Customers{}, ErrUnavailable
			}
		}
	}
	return out, nil
}

func validDailyCustomer(item Customer) bool {
	if item.Basis != "current-calculation" || item.UsageMicro != nil || item.EstimateFen != nil || item.EstimateStatus != "" || len(item.Days) < 1 || len(item.Days) > 31 || (item.DailyCostBasis != "before_company_adjustments" && item.DailyCostBasis != "after_company_adjustments") {
		return false
	}
	amount := func(s *string) bool {
		if s == nil {
			return false
		}
		n, e := strconv.ParseInt(*s, 10, 64)
		return e == nil && strconv.FormatInt(n, 10) == *s
	}
	prev := ""
	for _, row := range item.Days {
		day, e := time.Parse("2006-01-02", row.Day)
		if e != nil || day.Format("2006-01-02") != row.Day || day.Format("2006-01") != item.Month || row.Day <= prev || row.Day < item.From || row.Day >= item.Until {
			return false
		}
		prev = row.Day
		switch row.RevenueStatus {
		case "known", "provisional":
			if !amount(row.RevenueMicro) {
				return false
			}
		case "partial", "unavailable":
			if row.RevenueMicro != nil {
				return false
			}
		default:
			return false
		}
		switch row.CostStatus {
		case "allocated", "estimated", "provisional":
			if !amount(row.CostMicro) {
				return false
			}
		case "pending", "not_applicable":
			if row.CostMicro != nil {
				return false
			}
		default:
			return false
		}
	}
	return true
}
