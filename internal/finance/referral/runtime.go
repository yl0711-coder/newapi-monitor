// Package referral is the Monitor-owned composition boundary. Opening a
// runtime never migrates or enables payment. Manual imports require an explicit
// pinned catalog. The automatic earnings worker adopts finalized Recon months
// only; a read never starts a collection task.
package referral

import (
	"context"
	"errors"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/portal"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/source/recon"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

type Config struct {
	Enabled                                               bool
	Store                                                 store.Options
	AuthorityDSN, SourceSite, SourceEpoch, AuthorityProof string
	PortalSocket                                          *portal.SocketConfig
	DirectoryEpoch                                        string
	ImportCatalogPath, ImportCatalogSHA256                string
	// AutomaticEarnings generates partner earnings from finalized Recon months.
	AutomaticEarnings         bool
	CloseOrigin, CloseArchive string
}
type Runtime struct {
	store          *store.Store
	accounts       *store.AgentAccounts
	staff          *store.StaffSessions
	staffAccess    *store.StaffAccess
	setup          *store.AgencySetup
	contracts      *store.ContractTerms
	directory      source.DirectoryReader
	directoryEpoch string
	authorization  *ident.Service
	site, epoch    string
	authorityDB    *source.AuthoritySQL
	portalServer   *http.Server
	portalDone     chan struct{}
	imports        *reconImportService
	ownedArchive   *recon.Archive
	closes         closeSource
	earnings       *earningsService
}

func (r *Runtime) SyntheticBusiness() bool {
	return r != nil && r.store != nil && r.store.Identity().Environment == "synthetic"
}

func ConfigFromEnv(get func(string) string) (Config, error) {
	switch get("MONITOR_REFERRAL_ENABLED") {
	case "", "false", "0":
		return Config{}, nil
	case "true", "1":
		socket, e := socketConfig(get)
		if e != nil {
			return Config{}, e
		}
		automatic := false
		switch get("MONITOR_REFERRAL_AUTO_EARNINGS") {
		case "", "true", "1":
			automatic = true
		case "false", "0":
		default:
			return Config{}, store.ErrInvalid
		}
		// Staff are checked on the replica Monitor already reads unless a separate
		// source is named, so its credential is not configured twice.
		authority := get("MONITOR_REFERRAL_AUTHORITY_DSN")
		if authority == "" && get("MONITOR_REFERRAL_SOURCE_SITE") != "" {
			authority = get("NEWAPI_LOG_DSN")
		}
		return Config{Enabled: true, AutomaticEarnings: automatic, CloseOrigin: get("MONITOR_REFERRAL_RECON_URL"), CloseArchive: get("MONITOR_REFERRAL_RECON_ARCHIVE"), Store: store.Options{
			Directory:   get("MONITOR_REFERRAL_DIRECTORY"),
			Environment: get("MONITOR_REFERRAL_ENVIRONMENT"),
			DatabaseID:  get("MONITOR_REFERRAL_DATABASE_ID"),
		}, AuthorityDSN: authority, SourceSite: get("MONITOR_REFERRAL_SOURCE_SITE"),
			SourceEpoch: get("MONITOR_REFERRAL_SOURCE_EPOCH"), AuthorityProof: get("MONITOR_REFERRAL_AUTHORITY_PROOF"), PortalSocket: socket, DirectoryEpoch: get("MONITOR_REFERRAL_DIRECTORY_EPOCH"), ImportCatalogPath: get("MONITOR_REFERRAL_IMPORT_CATALOG"), ImportCatalogSHA256: get("MONITOR_REFERRAL_IMPORT_CATALOG_SHA256")}, nil
	default:
		return Config{}, store.ErrInvalid
	}
}
func Open(ctx context.Context, c Config) (*Runtime, error) {
	// No filesystem check or goroutine in the disabled path.
	if !c.Enabled {
		return nil, nil
	}
	s, e := store.Open(ctx, c.Store)
	if e != nil {
		return nil, e
	}
	r := &Runtime{store: s, directoryEpoch: c.DirectoryEpoch}
	r.accounts, e = store.NewAgentAccounts(ctx, s, ident.NewPasswords())
	if e != nil {
		_ = s.Close()
		return nil, e
	}
	if c.AuthorityDSN != "" || c.SourceSite != "" || c.SourceEpoch != "" || c.AuthorityProof != "" {
		a, e := source.OpenAuthority(c.AuthorityDSN, c.SourceSite, c.SourceEpoch, c.AuthorityProof)
		if e != nil {
			_ = s.Close()
			return nil, e
		}
		r.authorityDB = a
		if e = r.ConfigureStaff(a, c.SourceSite, c.SourceEpoch); e != nil {
			_ = a.DB.Close()
			_ = s.Close()
			return nil, e
		}
	}
	if c.PortalSocket != nil {
		socket := *c.PortalSocket
		socket.ServerUID = uint32(os.Geteuid())
		if e := r.startPortal(ctx, socket); e != nil {
			_ = r.Close()
			return nil, e
		}
	}
	if c.ImportCatalogPath != "" || c.ImportCatalogSHA256 != "" {
		if err := r.configureApprovedCatalog(ctx, c.ImportCatalogPath, c.ImportCatalogSHA256); err != nil {
			_ = r.Close()
			return nil, err
		}
	}
	// Without a staff authority there are no agencies to calculate for.
	if c.AutomaticEarnings && r.contracts != nil {
		archive := c.CloseArchive
		if archive == "" {
			archive = filepath.Join(c.Store.Directory, "recon-close")
		}
		if e := r.ConfigureEarnings(c.CloseOrigin, archive); e != nil {
			_ = r.Close()
			return nil, e
		}
	}
	return r, nil
}
func (r *Runtime) Close() error {
	if r == nil {
		return nil
	}
	r.stopEarnings()
	if r.imports != nil {
		r.imports.cancel()
		<-r.imports.done
	}
	if r.portalServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if e := r.portalServer.Shutdown(ctx); e != nil {
			_ = r.portalServer.Close()
		}
		cancel()
		<-r.portalDone
	}
	if r.authorityDB != nil {
		_ = r.authorityDB.DB.Close()
	}
	if r.ownedArchive != nil {
		_ = r.ownedArchive.Close()
	}
	return r.store.Close()
}

// ConfigureStaff is a startup-only composition port, not an HTTP setter.
func (r *Runtime) ConfigureStaff(a ident.Authority, site, epoch string) error {
	if r == nil || r.staff != nil || !(ident.Subject{SiteID: site, SourceEpoch: epoch, UserID: 1}).Valid() {
		return ident.ErrInvalid
	}
	if r.store.Identity().Environment == "real" {
		sqlSource, ok := a.(*source.AuthoritySQL)
		if !ok || sqlSource == nil || sqlSource.Synthetic || sqlSource.Site != site || sqlSource.Epoch != epoch || sqlSource.Proof == "" {
			return ident.ErrInvalid
		}
	}
	s, e := store.NewStaffSessions(r.store, a)
	if e != nil {
		return e
	}
	auth, e := ident.New(r.store, a)
	if e != nil {
		return e
	}
	access, e := store.NewStaffAccess(r.store, a)
	if e != nil {
		return e
	}
	r.staffAccess = access
	setup, e := store.NewAgencySetup(r.store, a)
	if e != nil {
		return e
	}
	r.setup = setup
	contracts, e := store.NewContractTerms(r.store, a, site, epoch)
	if e != nil {
		return e
	}
	r.contracts = contracts
	r.staff, r.authorization, r.site, r.epoch = s, auth, site, epoch
	return nil
}

func (r *Runtime) StaffSubject(uid int64) ident.Subject {
	if r == nil {
		return ident.Subject{}
	}
	return ident.Subject{SiteID: r.site, SourceEpoch: r.epoch, UserID: uid}
}
func (r *Runtime) IssueStaff(ctx context.Context, in store.StaffLogin) (store.SessionDelivery, error) {
	if r == nil || r.staff == nil {
		return store.SessionDelivery{}, ident.ErrAuthorityUnavailable
	}
	return r.staff.Issue(ctx, in)
}

// RenewStaff continues agency access for a verified Monitor login.
func (r *Runtime) RenewStaff(ctx context.Context, in store.StaffRenewal) (store.SessionDelivery, error) {
	if r == nil || r.staff == nil {
		return store.SessionDelivery{}, ident.ErrAuthorityUnavailable
	}
	return r.staff.Renew(ctx, in)
}

// RevokeStaffLogin ends all agency access of one Monitor login.
func (r *Runtime) RevokeStaffLogin(ctx context.Context, monitor string) error {
	if r == nil || r.store == nil {
		return ident.ErrBackendUnavailable
	}
	return r.store.RevokeStaffLogin(ctx, monitor)
}
func (r *Runtime) CheckStaff(ctx context.Context, token, monitor string, need ident.Capability) (ident.Proof, error) {
	if r == nil || r.authorization == nil {
		return ident.Proof{}, ident.ErrAuthorityUnavailable
	}
	p, err := r.authorization.AuthorizeStaff(ctx, token, monitor, need)
	if errors.Is(err, ident.ErrCredentialRevoked) {
		// An observed revocation must not be undone by a later stale source
		// response. Transient authority outages and missing capabilities do
		// not take this destructive identity-only path.
		if e := r.store.InvalidateStaffBound(ctx, monitor, token); e != nil {
			return ident.Proof{}, ident.ErrBackendUnavailable
		}
	}
	return p, err
}
func (r *Runtime) RevokeStaff(ctx context.Context, monitor, token string) error {
	if r == nil || r.store == nil {
		return ident.ErrBackendUnavailable
	}
	return r.store.RevokeStaffBound(ctx, monitor, token)
}
func (r *Runtime) CheckStaffCSRF(ctx context.Context, monitor, token, csrf string) error {
	if r == nil || r.store == nil {
		return ident.ErrBackendUnavailable
	}
	return r.store.CheckStaffCSRF(ctx, monitor, token, csrf)
}
