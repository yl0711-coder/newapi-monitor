package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"golang.org/x/text/unicode/norm"
)

// These are current management preferences, not independently approved
// financial grants/contracts. Current association changes never reassign an
// issued statement or turn a referenced New API username into portal access.
type ManagementAgency struct {
	ID, Name, Account, Method string
	Logins                    string // Finance logins, only for staff who may manage them.
	LoginState                string // Changes with every login or password change; same readers.
	Enabled                   bool
	RateBPS                   *int64
	Revision, AgencyRevision  int64
}
type ManagementGroup struct {
	DirectoryEpoch, AgencyID string
	GroupID, Revision        int64
}
type ManagementCatalog struct {
	Agencies  []ManagementAgency
	Groups    []ManagementGroup
	CanManage bool
	CanGrant  bool
}
type ManagementAgencySave struct {
	// Method is "" while no commission rule is agreed; RateBPS is 0 then.
	Key, AgencyID, Name, Account, Method string
	RateBPS, ExpectedRevision            int64
	// Login opens the Finance account together with a new agency. When editing it
	// renames the only account; OriginalRecord then optionally replaces its password.
	// ExpectedLoginState is the LoginState the form was opened with.
	Login              string `json:",omitempty"`
	ExpectedLoginState string `json:",omitempty"`
	OriginalRecord     string `json:"-"`
}
type ManagementAgencyEnable struct {
	Key, AgencyID  string
	Enabled        bool
	ExpectedAgency int64
}
type ManagementAssociationSave struct {
	Key, AgencyID, DirectoryEpoch, SnapshotDigest string
	GroupID, ExpectedRevision                     int64
}

// Both are conflicts that the manager can fix by choosing another value.
var (
	ErrNameTaken  = fmt.Errorf("%w: agency name or account in use", ErrConflict)
	ErrLoginTaken = fmt.Errorf("%w: login in use", ErrConflict)
)

func managementText(v string, limit int, empty bool) bool {
	if utf8.RuneCountInString(v) > limit || !utf8.ValidString(v) || strings.TrimSpace(v) != v || (!empty && v == "") {
		return false
	}
	for _, r := range v {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// managementNameKey makes names equal that a person cannot tell apart: letter
// case, full or half width, spaces and invisible characters do not count.
func managementNameKey(name string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) || unicode.Is(unicode.Cf, r) {
			return -1
		}
		return r
	}, strings.ToLower(norm.NFKC.String(name)))
}
func (a *ContractTerms) managementStaff(ctx context.Context, q queryer, token string, p ident.Proof, need ident.Capability) (ident.Session, error) {
	r, e := directorySession(ctx, q, token, p, need)
	if e != nil {
		return r, e
	}
	if r.Subject.SiteID != a.site || r.Subject.SourceEpoch != a.epoch {
		return r, ident.ErrForbidden
	}
	return r, nil
}

// Creator access applies only to this operational catalog. It is deliberately
// not added to ref_scope_agency and cannot be used by financial/portal routes.
func (a *ContractTerms) managementAccess(ctx context.Context, q queryer, row ident.Session, agency string) error {
	var n int
	e := q.QueryRowContext(ctx, `SELECT count(*) FROM ref_agency a WHERE a.id=? AND (
 EXISTS(SELECT 1 FROM ref_scope_agency s WHERE s.scope_ref=? AND s.agency_id=a.id) OR
 EXISTS(SELECT 1 FROM ref_management_agency m WHERE m.agency_id=a.id AND m.site_id=? AND m.source_epoch=? AND m.owner_staff_id=?))`, agency, row.ScopeRef, a.site, a.epoch, row.PrincipalID).Scan(&n)
	if e != nil {
		return e
	}
	if n != 1 {
		return ident.ErrForbidden
	}
	return nil
}
func (a *ContractTerms) ManagementCatalog(ctx context.Context, token string, p ident.Proof) (ManagementCatalog, error) {
	out := ManagementCatalog{Agencies: []ManagementAgency{}, Groups: []ManagementGroup{}}
	e := a.s.Read(ctx, func(tx *sql.Tx) error {
		row, e := a.managementStaff(ctx, tx, token, p, ident.Read)
		if e != nil {
			return e
		}
		out.CanManage, out.CanGrant = row.Capabilities&ident.Manage != 0, row.Capabilities&ident.Grant != 0
		rows, e := tx.QueryContext(ctx, `SELECT a.id,COALESCE(m.name,a.name),COALESCE(m.newapi_account,''),CASE WHEN m.ruled=1 THEN m.method ELSE '' END,CASE WHEN m.ruled=1 THEN m.rate_bps END,COALESCE(m.revision,0),a.revision,a.enabled,
 CASE WHEN ? THEN COALESCE((SELECT group_concat(login_norm,'、') FROM (SELECT login_norm FROM ref_principal WHERE agency_id=a.id ORDER BY id)),'') ELSE '' END,
 CASE WHEN ? THEN `+loginStateSQL+` ELSE '' END
 FROM ref_agency a LEFT JOIN ref_management_agency m ON m.agency_id=a.id AND m.site_id=? AND m.source_epoch=?
 WHERE (m.owner_staff_id=? OR EXISTS(SELECT 1 FROM ref_scope_agency s WHERE s.scope_ref=? AND s.agency_id=a.id))
 ORDER BY a.enabled DESC,COALESCE(m.name,a.name),a.id LIMIT 501`, out.CanGrant, out.CanGrant, a.site, a.epoch, row.PrincipalID, row.ScopeRef)
		if e != nil {
			return e
		}
		for rows.Next() {
			var v ManagementAgency
			var b sql.NullInt64
			if e = rows.Scan(&v.ID, &v.Name, &v.Account, &v.Method, &b, &v.Revision, &v.AgencyRevision, &v.Enabled, &v.Logins, &v.LoginState); e != nil {
				break
			}
			v.LoginState = loginState(v.LoginState)
			if b.Valid {
				v.RateBPS = &b.Int64
			}
			out.Agencies = append(out.Agencies, v)
		}
		if e == nil {
			e = rows.Err()
		}
		_ = rows.Close()
		if e != nil {
			return e
		}
		if len(out.Agencies) > 500 {
			return ErrSourceLimit
		}
		// Approved legacy rules are displayed until explicitly configured here.
		for i := range out.Agencies {
			v := &out.Agencies[i]
			if v.Revision > 0 {
				continue
			}
			var rate int64
			e = tx.QueryRowContext(ctx, `SELECT i.method,i.rate_bps FROM ref_timeline_key k JOIN ref_timeline_head h ON h.scope_id=k.id JOIN ref_timeline_interval i ON i.revision_id=h.revision_id WHERE k.kind='default' AND k.site_id=? AND k.source_epoch=? AND k.agency_id=? AND i.from_at<=? AND i.until_at>?`, a.site, a.epoch, v.ID, a.now().Unix(), a.now().Unix()).Scan(&v.Method, &rate)
			if e == nil {
				v.RateBPS = &rate
			} else if !errors.Is(e, sql.ErrNoRows) {
				return e
			}
		}
		rows, e = tx.QueryContext(ctx, `SELECT g.directory_epoch,g.group_id,COALESCE(g.agency_id,''),g.revision FROM ref_management_group g LEFT JOIN ref_management_agency m ON m.agency_id=g.agency_id AND m.site_id=g.site_id AND m.source_epoch=g.source_epoch JOIN ref_management_change ch ON ch.id=g.change_id WHERE g.site_id=? AND g.source_epoch=? AND ((g.agency_id IS NULL AND (ch.actor=? OR EXISTS(SELECT 1 FROM ref_management_change old WHERE old.site_id=g.site_id AND old.source_epoch=g.source_epoch AND old.kind='association' AND old.resource=g.directory_epoch||':'||g.group_id AND
 (EXISTS(SELECT 1 FROM ref_scope_agency s WHERE s.scope_ref=? AND s.agency_id=json_extract(old.payload,'$.AgencyID')) OR EXISTS(SELECT 1 FROM ref_management_agency x WHERE x.site_id=g.site_id AND x.source_epoch=g.source_epoch AND x.agency_id=json_extract(old.payload,'$.AgencyID') AND x.owner_staff_id=?))))) OR m.owner_staff_id=? OR EXISTS(SELECT 1 FROM ref_scope_agency s WHERE s.scope_ref=? AND s.agency_id=g.agency_id)) ORDER BY g.directory_epoch,g.group_id LIMIT 2001`, a.site, a.epoch, row.PrincipalID, row.ScopeRef, row.PrincipalID, row.PrincipalID, row.ScopeRef)
		if e != nil {
			return e
		}
		for rows.Next() {
			var g ManagementGroup
			if e = rows.Scan(&g.DirectoryEpoch, &g.GroupID, &g.AgencyID, &g.Revision); e != nil {
				return e
			}
			out.Groups = append(out.Groups, g)
		}
		if e = rows.Err(); e != nil {
			_ = rows.Close()
			return e
		}
		_ = rows.Close()
		rows, e = tx.QueryContext(ctx, `SELECT o.directory_epoch,o.source_group_id,i.agency_id FROM ref_timeline_key k JOIN ref_timeline_head h ON h.scope_id=k.id JOIN ref_timeline_interval i ON i.revision_id=h.revision_id JOIN ref_org o ON o.id=k.org_id WHERE k.kind='assignment' AND k.site_id=? AND k.source_epoch=? AND i.from_at<=? AND i.until_at>? AND EXISTS(SELECT 1 FROM ref_scope_agency s WHERE s.scope_ref=? AND s.agency_id=i.agency_id) AND NOT EXISTS(SELECT 1 FROM ref_management_group g WHERE g.site_id=k.site_id AND g.source_epoch=k.source_epoch AND g.directory_epoch=o.directory_epoch AND g.group_id=o.source_group_id) ORDER BY o.directory_epoch,o.source_group_id LIMIT 2001`, a.site, a.epoch, a.now().Unix(), a.now().Unix(), row.ScopeRef)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var g ManagementGroup
			if e = rows.Scan(&g.DirectoryEpoch, &g.GroupID, &g.AgencyID); e != nil {
				return e
			}
			out.Groups = append(out.Groups, g)
		}
		if len(out.Groups) > 2000 {
			return ErrSourceLimit
		}
		return rows.Err()
	})
	if e != nil {
		return ManagementCatalog{}, e
	}
	return out, nil
}
func (a *ContractTerms) SaveManagementAgency(ctx context.Context, token string, p ident.Proof, in ManagementAgencySave) (Outcome, error) {
	if in.AgencyID != "" && !validID(in.AgencyID) || !managementText(in.Name, 128, false) || !managementText(in.Account, 128, true) || (in.Method != "" && in.Method != "profit" && in.Method != "revenue") || in.Method == "" && in.RateBPS != 0 || in.RateBPS < 0 || in.RateBPS > 10000 || in.RateBPS%100 != 0 || in.ExpectedRevision < 0 || in.ExpectedRevision == math.MaxInt64 {
		return Outcome{}, ErrInvalid
	}
	nameKey := managementNameKey(in.Name)
	if nameKey == "" {
		return Outcome{}, ErrInvalid
	}
	need := ident.Manage
	if in.Login != "" || in.OriginalRecord != "" {
		login, e := normalizeLogin(in.Login)
		if e != nil || in.AgencyID == "" && in.OriginalRecord == "" {
			return Outcome{}, ErrInvalid
		}
		in.Login, need = login, ident.Manage|ident.Grant
	}
	return a.s.executeChecked(ctx, adminCommand(p, agencySave, in.Key, "Monitor代理商配置", in), false, func(c *sql.Conn) error {
		row, e := a.managementStaff(ctx, c, token, p, need)
		if e != nil {
			return e
		}
		if in.AgencyID != "" {
			return a.managementAccess(ctx, c, row, in.AgencyID)
		}
		return nil
	}, func(c *sql.Conn) (string, error) {
		id := in.AgencyID
		if id == "" {
			if in.ExpectedRevision != 0 {
				return "", ErrConflict
			}
			var e error
			id, e = newID()
			if e != nil {
				return "", e
			}
			if _, e = c.ExecContext(ctx, "INSERT INTO ref_agency VALUES(?,?,1,1)", id, in.Name); e != nil {
				return "", e
			}
		}
		var revision int64
		var owner string
		e := c.QueryRowContext(ctx, "SELECT revision,owner_staff_id FROM ref_management_agency WHERE agency_id=? AND site_id=? AND source_epoch=?", id, a.site, a.epoch).Scan(&revision, &owner)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return "", e
		}
		if revision != in.ExpectedRevision {
			return "", ErrConflict
		}
		if in.Login != "" { // Another manager may have opened or changed the login meanwhile.
			var state string
			if e = c.QueryRowContext(ctx, "SELECT "+loginStateSQL+" FROM ref_agency a WHERE a.id=?", id).Scan(&state); e != nil {
				return "", e
			}
			if loginState(state) != in.ExpectedLoginState {
				return "", ErrConflict
			}
		}
		if owner == "" {
			owner = p.Principal()
		}
		if e = a.managementNameFree(ctx, c, id, nameKey, in.Account); e != nil {
			return "", e
		}
		_, e = c.ExecContext(ctx, `INSERT INTO ref_management_agency(agency_id,site_id,source_epoch,owner_staff_id,name,name_key,newapi_account,method,rate_bps,revision,ruled) VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(agency_id,site_id,source_epoch) DO UPDATE SET name=excluded.name,name_key=excluded.name_key,newapi_account=excluded.newapi_account,method=excluded.method,rate_bps=excluded.rate_bps,revision=excluded.revision,ruled=excluded.ruled`, id, a.site, a.epoch, owner, in.Name, nameKey, in.Account, storedMethod(in.Method), in.RateBPS, revision+1, in.Method != "")
		if e != nil {
			return "", e
		}
		if e = a.managementChange(ctx, c, p, "agency", id, in); e != nil {
			return "", e
		}
		if in.Login != "" {
			if e = saveAgencyLogin(ctx, c, id, in.Login, in.OriginalRecord); e != nil {
				return "", e
			}
		}
		return id, nil
	})
}

// storedMethod fills the column of a row without a rule (ruled=0). Reads never
// return it: they answer "" for such a row.
func storedMethod(method string) string {
	if method == "" {
		return "profit"
	}
	return method
}

// managementNameFree compares the names themselves, because a stored key may
// come from an earlier version with a narrower rule. Stopped agencies count.
func (a *ContractTerms) managementNameFree(ctx context.Context, c *sql.Conn, id, nameKey, account string) error {
	rows, e := c.QueryContext(ctx, `SELECT COALESCE(m.name,a.name),COALESCE(m.newapi_account,'') FROM ref_agency a LEFT JOIN ref_management_agency m ON m.agency_id=a.id AND m.site_id=? AND m.source_epoch=? WHERE a.id<>?`, a.site, a.epoch, id)
	if e != nil {
		return e
	}
	defer rows.Close()
	for rows.Next() {
		var name, used string
		if e = rows.Scan(&name, &used); e != nil {
			return e
		}
		if managementNameKey(name) == nameKey || account != "" && used == account {
			return ErrNameTaken
		}
	}
	return rows.Err()
}

// Every login of agency a, with the revision that each change of it raises.
const loginStateSQL = "COALESCE((SELECT group_concat(id||':'||credential_revision,',') FROM (SELECT id,credential_revision FROM ref_principal WHERE agency_id=a.id ORDER BY id)),'')"

func loginState(accounts string) string {
	if accounts == "" {
		return ""
	}
	return digest(accounts)
}

// saveAgencyLogin opens the agency's first login, or changes its only one. A new
// login name or password ends the open Finance sessions; the partner's own
// password is kept. The caller has checked that no login changed meanwhile.
func saveAgencyLogin(ctx context.Context, c *sql.Conn, agency, login, original string) error {
	var n int
	var id string
	if e := c.QueryRowContext(ctx, "SELECT count(*),COALESCE(min(id),'') FROM ref_principal WHERE agency_id=?", agency).Scan(&n, &id); e != nil {
		return e
	}
	if n == 0 && original != "" {
		_, e := insertPrincipal(ctx, c, agency, login, original)
		return e
	}
	if n != 1 { // Without a password, or not clear which login is meant.
		return ErrInvalid
	}
	var old string
	var revision int64
	if e := c.QueryRowContext(ctx, "SELECT login_norm,credential_revision FROM ref_principal WHERE id=?", id).Scan(&old, &revision); e != nil {
		return e
	}
	if old == login && original == "" {
		return nil
	}
	if e := loginFree(ctx, c, login, id); e != nil {
		return e
	}
	if revision == math.MaxInt64 {
		return ErrConflict
	}
	if _, e := c.ExecContext(ctx, "UPDATE ref_principal SET login_norm=?,credential_revision=credential_revision+1 WHERE id=?", login, id); e != nil {
		return e
	}
	if original != "" {
		if _, e := c.ExecContext(ctx, "INSERT INTO ref_principal_original VALUES(?,?) ON CONFLICT(principal_id) DO UPDATE SET password_record=excluded.password_record", id, original); e != nil {
			return e
		}
	}
	_, e := c.ExecContext(ctx, "UPDATE ref_activation SET consumed=1 WHERE principal_id=?", id)
	return e
}

// SetManagementAgencyEnabled stops or resumes one agency. Stopping ends every
// Finance session and all new earnings; generated months and customers stay.
func (a *ContractTerms) SetManagementAgencyEnabled(ctx context.Context, token string, p ident.Proof, in ManagementAgencyEnable) (Outcome, error) {
	if !validID(in.AgencyID) || in.ExpectedAgency < 1 || in.ExpectedAgency == math.MaxInt64 {
		return Outcome{}, ErrInvalid
	}
	action, reason := agencyDisable, "停用代理商"
	if in.Enabled {
		action, reason = agencyEnable, "启用代理商"
	}
	return a.s.executeChecked(ctx, adminCommand(p, action, in.Key, reason, in), false, func(c *sql.Conn) error {
		row, e := a.managementStaff(ctx, c, token, p, ident.Manage)
		if e != nil {
			return e
		}
		return a.managementAccess(ctx, c, row, in.AgencyID)
	}, func(c *sql.Conn) (string, error) {
		r, e := c.ExecContext(ctx, "UPDATE ref_agency SET enabled=?,revision=revision+1 WHERE id=? AND revision=? AND enabled<>?", in.Enabled, in.AgencyID, in.ExpectedAgency, in.Enabled)
		if e != nil {
			return "", e
		}
		if n, e := r.RowsAffected(); e != nil || n != 1 {
			return "", errors.Join(ErrConflict, e)
		}
		return in.AgencyID, nil
	})
}

const (
	agencySave, associationSave = "management.agency", "management.association"
	agencyEnable, agencyDisable = "management.agency.enable", "management.agency.disable"
)

func (a *ContractTerms) managementChange(ctx context.Context, c *sql.Conn, p ident.Proof, kind, resource string, v any) error {
	id, e := newID()
	if e != nil {
		return e
	}
	raw, e := json.Marshal(v)
	if e != nil {
		return e
	}
	_, e = c.ExecContext(ctx, "INSERT INTO ref_management_change VALUES(?,?,?,?,?,?,?,?)", id, a.site, a.epoch, kind, resource, string(raw), p.Principal(), a.now().Unix())
	return e
}
func (a *ContractTerms) SaveManagementAssociation(ctx context.Context, token string, p ident.Proof, in ManagementAssociationSave) (Outcome, error) {
	if in.GroupID <= 0 || in.ExpectedRevision < 0 || in.ExpectedRevision == math.MaxInt64 || !managementText(in.DirectoryEpoch, 80, false) || !validDigest(in.SnapshotDigest) || in.AgencyID != "" && !validID(in.AgencyID) {
		return Outcome{}, ErrInvalid
	}
	return a.s.executeChecked(ctx, adminCommand(p, associationSave, in.Key, "Monitor客户关联代理商", in), false, func(c *sql.Conn) error {
		row, e := a.managementStaff(ctx, c, token, p, ident.Manage)
		if e != nil {
			return e
		}
		if in.AgencyID != "" {
			if e = a.managementAccess(ctx, c, row, in.AgencyID); e != nil {
				return e
			}
			var enabled bool
			if e = c.QueryRowContext(ctx, "SELECT enabled FROM ref_agency WHERE id=?", in.AgencyID).Scan(&enabled); e != nil {
				return e
			}
			if !enabled {
				return ident.ErrForbidden
			}
		}
		var old string
		e = c.QueryRowContext(ctx, "SELECT COALESCE(agency_id,'') FROM ref_management_group WHERE site_id=? AND source_epoch=? AND directory_epoch=? AND group_id=?", a.site, a.epoch, in.DirectoryEpoch, in.GroupID).Scan(&old)
		if errors.Is(e, sql.ErrNoRows) {
			e = c.QueryRowContext(ctx, `SELECT COALESCE(i.agency_id,'') FROM ref_timeline_key k JOIN ref_timeline_head h ON h.scope_id=k.id JOIN ref_timeline_interval i ON i.revision_id=h.revision_id JOIN ref_org o ON o.id=k.org_id WHERE k.kind='assignment' AND k.site_id=? AND k.source_epoch=? AND o.directory_epoch=? AND o.source_group_id=? AND i.from_at<=? AND i.until_at>?`, a.site, a.epoch, in.DirectoryEpoch, in.GroupID, a.now().Unix(), a.now().Unix()).Scan(&old)
		}
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		if old != "" {
			return a.managementAccess(ctx, c, row, old)
		}
		return nil
	}, func(c *sql.Conn) (string, error) {
		var revision int64
		e := c.QueryRowContext(ctx, "SELECT revision FROM ref_management_group WHERE site_id=? AND source_epoch=? AND directory_epoch=? AND group_id=?", a.site, a.epoch, in.DirectoryEpoch, in.GroupID).Scan(&revision)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return "", e
		}
		if revision != in.ExpectedRevision {
			return "", ErrConflict
		}
		id, e := newID()
		if e != nil {
			return "", e
		}
		raw, e := json.Marshal(in)
		if e != nil {
			return "", e
		}
		if _, e = c.ExecContext(ctx, "INSERT INTO ref_management_change VALUES(?,?,?,?,?,?,?,?)", id, a.site, a.epoch, "association", in.DirectoryEpoch+":"+strconv.FormatInt(in.GroupID, 10), string(raw), p.Principal(), a.now().Unix()); e != nil {
			return "", e
		}
		var agency any
		if in.AgencyID != "" {
			agency = in.AgencyID
		}
		_, e = c.ExecContext(ctx, `INSERT INTO ref_management_group VALUES(?,?,?,?,?,?,?) ON CONFLICT(site_id,source_epoch,directory_epoch,group_id) DO UPDATE SET agency_id=excluded.agency_id,revision=excluded.revision,change_id=excluded.change_id`, a.site, a.epoch, in.DirectoryEpoch, in.GroupID, agency, revision+1, id)
		return id, e
	})
}
