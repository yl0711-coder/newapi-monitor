package monitor

import (
	"encoding/json"
	"errors"
	"gorm.io/gorm"
	"net/mail"
	"slices"
	"strings"
)

var acZoneNames = []string{"troubleshoot", "maintenance", "governance", "token"}
var acZoneTitles = map[string]string{"troubleshoot": "客户排障", "maintenance": "客户维护", "governance": "分组治理", "token": "Token 异常"}

type acCountSettings struct {
	Enabled bool `json:"enabled"`
	Minutes int  `json:"minutes"`
	Count   int  `json:"count"`
}
type acRankSettings struct {
	Enabled bool `json:"enabled"`
	K       int  `json:"topK"`
}
type acTriggers struct {
	Channel  acCountSettings `json:"byChannel"`
	Customer acCountSettings `json:"byCustomer"`
	Page     acRankSettings  `json:"firstPage"`
}
type acMailSettings struct {
	Enabled    bool     `json:"enabled"`
	Recipients []string `json:"recipients,omitempty"`
	Cooldown   int      `json:"cooldownMinutes"`
	Aggregate  int      `json:"aggregateSeconds"`
	Reminder   int      `json:"reminderMinutes"`
	Recovery   bool     `json:"recovery"`
	From       int64    `json:"silentFrom"`
	To         int64    `json:"silentTo"`
}
type acZone struct {
	Version  int64          `json:"version"`
	Enabled  bool           `json:"enabled"`
	Triggers *acTriggers    `json:"triggers,omitempty"`
	Mail     acMailSettings `json:"mail"`
	Legacy   string         `json:"confirmLegacy"`
}

func acZoneKinds(zone string) []string {
	switch zone {
	case "troubleshoot":
		return []string{"errors"}
	case "maintenance":
		return []string{"stability", "spend", "balance"}
	case "governance":
		return []string{"pause"}
	case "token":
		return []string{"token"}
	}
	return nil
}
func acZoneOf(kind string) string {
	for _, z := range acZoneNames {
		if slices.Contains(acZoneKinds(z), kind) {
			return z
		}
	}
	return ""
}
func acPrivate(id string) bool { return strings.HasPrefix(id, "zone:") }
func acValidBinding(r acRule) bool {
	if r.Zone == "" {
		return !acPrivate(r.Receiver) && r.Kind != "stability" && r.Group != "rank"
	}
	return acZoneOf(r.Kind) == r.Zone && r.Receiver == "zone:"+r.Zone && r.Scope == "*" && !r.Inclusive && r.Confirm == 1 && r.Model == "" && r.Severity == "" && r.Channel == "" && r.Category == ""
}
func acLegacyGuard(db *gorm.DB, env, kind string) error {
	var n int64
	if err := db.Table("ac_zone").Where("env=? AND zone=?", env, acZoneOf(kind)).Count(&n).Error; err != nil {
		return err
	}
	if n != 0 {
		return errWBConflict
	}
	return nil
}
func acZoneDefault(zone string) acZone {
	z := acZone{Mail: acMailSettings{Cooldown: 30}}
	if zone == "troubleshoot" {
		z.Triggers = &acTriggers{acCountSettings{true, 5, 5}, acCountSettings{true, 10, 3}, acRankSettings{false, 3}}
	}
	return z
}

func acNormalizeAddresses(list []string) ([]string, error) {
	var result []string
	seen := map[string]bool{}
	for _, s := range list {
		if strings.ContainsAny(s, "\r\x00:<>") {
			return nil, errWBInvalid
		}
		for _, part := range strings.FieldsFunc(s, func(c rune) bool { return strings.ContainsRune(",;，；\n", c) }) {
			a := strings.TrimSpace(part)
			if a == "" {
				continue
			}
			x, err := mail.ParseAddress(a)
			if err != nil || x.Address != a || len(a) > 254 || strings.ContainsAny(a, " \t") {
				return nil, errWBInvalid
			}
			lower := strings.ToLower(a)
			if !seen[lower] {
				seen[lower] = true
				result = append(result, a)
			}
		}
	}
	if len(result) > 0 && !acRecipients(strings.Join(result, ",")) {
		return nil, errWBInvalid
	}
	return result, nil
}
func (z *acZone) validate(zone string) error {
	if z.Mail.To > 253402271999 || z.Mail.From == 0 && z.Mail.To != 0 {
		return errWBInvalid
	}
	if acZoneTitles[zone] == "" || z.Version < 0 || (z.Triggers != nil) != (zone == "troubleshoot") {
		return errWBInvalid
	}
	mail := &z.Mail
	values, err := acNormalizeAddresses(mail.Recipients)
	if err != nil || mail.Enabled && len(values) == 0 {
		return errWBInvalid
	}
	mail.Recipients = values
	if t := z.Triggers; t != nil {
		if z.Enabled && !t.Channel.Enabled && !t.Customer.Enabled && !t.Page.Enabled || t.Page.K < 1 || t.Page.K > logChainRadiusMaxItems {
			return errWBInvalid
		}
	}
	for _, r := range z.rules(zone) {
		if err := validateRule(r); err != nil {
			return err
		}
	}
	return nil
}
func (z acZone) rules(zone string) []acRule {
	var rows []acRule
	add := func(kind, group, name string, on bool, window, n int) {
		p := z.Mail
		rows = append(rows, acRule{Zone: zone, Name: name, Enabled: z.Enabled && on, Receiver: "zone:" + zone, Notify: p.Enabled,
			Cooldown: p.Cooldown, Reminder: p.Reminder, Aggregate: p.Aggregate, Recovery: p.Recovery, SilentFrom: p.From, SilentTo: p.To,
			acCondition: acCondition{Kind: kind, Group: group, Scope: "*", Window: window, Threshold: n, Confirm: 1}})
	}
	if t := z.Triggers; t != nil {
		add("errors", "channel", "同渠道主原因", t.Channel.Enabled, t.Channel.Minutes, t.Channel.Count)
		add("errors", "customer", "同客户主原因", t.Customer.Enabled, t.Customer.Minutes, t.Customer.Count)
		add("errors", "rank", "首屏原因排名", t.Page.Enabled, 1, t.Page.K)
	} else {
		for _, kind := range acZoneKinds(zone) {
			name := map[string]string{"stability": "稳定性标红", "spend": "消耗偏低", "balance": "余额标红", "pause": "建议暂停", "token": "异常候选消费"}[kind]
			add(kind, "", name, true, 0, 0)
		}
	}
	return rows
}

// The zone and its private list have separate versions. Changing a threshold
// must not invalidate an unrelated delivery, nor share a list with legacy rules.
func acStoreList(tx *gorm.DB, env, zone string, recipients []string) (bool, error) {
	var old acReceiver
	id := "zone:" + zone
	if err := tx.Table("ac_receiver_group").Where("env=? AND id=?", env, id).Limit(1).Find(&old).Error; err != nil {
		return false, err
	}
	value := strings.Join(recipients, ",")
	if old.ID != "" && old.Recipients == value {
		return false, nil
	}
	return true, tx.Exec("INSERT OR REPLACE INTO ac_receiver_group VALUES(?,?,?,?,?,1)", env, id, acZoneTitles[zone], old.Version+1, value).Error
}
func acLoadZone(db *gorm.DB, env, zone string, root bool) (acZone, error) {
	var row struct {
		Body    string
		Version int64
	}
	err := db.Table("ac_zone").Where("env=? AND zone=?", env, zone).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return acZoneDefault(zone), nil
	}
	if err != nil {
		return acZone{}, err
	}
	var z acZone
	if json.Unmarshal([]byte(row.Body), &z) != nil || z.Version != row.Version {
		return z, errWBInvalid
	}
	if root {
		rec, err := acReceiverFor(db, env, "zone:"+zone)
		if err != nil {
			return z, err
		}
		z.Mail.Recipients = recipientList(rec.Recipients)
	}
	return z, nil
}

// Reuse compatible values in an unarmed draft only. Never copy global
// recipients, enable email or silently expand a restricted rule.
func acLegacyDraft(db *gorm.DB, env string, z acZone, legacy []acRule) acZone {
	r := legacy[0]
	for _, x := range legacy {
		if x.Receiver != r.Receiver || x.Cooldown != r.Cooldown || x.Reminder != r.Reminder || x.Aggregate != r.Aggregate || x.Recovery != r.Recovery || x.SilentFrom != r.SilentFrom || x.SilentTo != r.SilentTo {
			return z
		}
	}
	z.Mail = acMailSettings{Cooldown: r.Cooldown, Reminder: r.Reminder, Aggregate: r.Aggregate, Recovery: r.Recovery, From: r.SilentFrom, To: r.SilentTo}
	if r.Receiver != "" && r.Receiver != "global" {
		if rec, err := acReceiverFor(db, env, r.Receiver); err == nil {
			z.Mail.Recipients = recipientList(rec.Recipients)
		}
	}
	if t := z.Triggers; t != nil && len(legacy) == 1 && r.Scope == "*" && r.Model == "" && r.Category == "" && r.Channel == "" {
		count := acCountSettings{true, r.Window, r.Threshold}
		if r.Group == "channel" {
			t.Channel = count
			t.Customer.Enabled = false
		}
		if r.Group == "customer" {
			t.Customer = count
			t.Channel.Enabled = false
		}
	}
	return z
}
func acPrevious(zone string, rows []acRule) (map[string]acRule, []acRule, string) {
	prior := map[string]acRule{}
	var legacy []acRule
	for _, r := range rows {
		if r.Zone == zone {
			prior[r.Kind+"/"+r.Group] = r
		} else if r.Zone == "" && acZoneOf(r.Kind) == zone && r.Enabled {
			legacy = append(legacy, r)
		}
	}
	if len(legacy) == 0 {
		return prior, nil, ""
	}
	return prior, legacy, wbDigest("ac/replace", zone, wbJSON(legacy))
}

func (m *Monitor) acStoreZone(tx *gorm.DB, zone, actor string, z acZone, now int64) error {
	if err := z.validate(zone); err != nil {
		return err
	}
	env := m.cfg.AlertCenter.Environment
	current, err := acLoadZone(tx, env, zone, false)
	if err != nil {
		return err
	}
	if current.Version != z.Version {
		return errWBConflict
	}
	all, err := acListRules(tx, env, false)
	if err != nil {
		return err
	}
	old, legacy, key := acPrevious(zone, all)
	if key != z.Legacy {
		return errWBConflict
	}
	for _, r := range legacy {
		r.Enabled = false
		if _, err = m.acSaveRule(tx, env, actor, r, now, m.cfg.UsageFactsHistorySourceEpoch); err != nil {
			return err
		}
	}
	changed, err := acStoreList(tx, env, zone, z.Mail.Recipients)
	if err != nil {
		return err
	}
	for _, r := range z.rules(zone) {
		prev := old[r.Kind+"/"+r.Group]
		r.ID, r.Version = prev.ID, prev.Version
		if changed && prev.ID != "" {
			if err = acSuppressQueue(tx, r.ID); err != nil {
				return err
			}
		}
		if _, err = m.acSaveRule(tx, env, actor, r, now, m.cfg.UsageFactsHistorySourceEpoch); err != nil {
			return err
		}
	}
	z.Version++
	z.Mail.Recipients = nil
	z.Legacy = ""
	if err = tx.Exec("INSERT OR REPLACE INTO ac_zone VALUES(?,?,?,?,?)", env, zone, z.Version, wbJSON(z), now).Error; err != nil {
		return err
	}
	return acAudit(tx, env, actor, "zone", zone, z.Version, now)
}
