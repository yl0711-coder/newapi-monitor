// Command referralstore explicitly installs or verifies ONLY the independent
// referral database. It never loads .env, Monitor, New API, or network clients.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/store"
	"io"
	"os"
	"time"
)

func run(ctx context.Context, args []string, w io.Writer) error {
	f := flag.NewFlagSet("referralstore", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	var o store.Options
	var install, inspect, upgrade bool
	var backupDirectory string
	var recoveryStatus, beginRecovery, completeRecovery bool
	var bootstrap bool
	var installSetup bool
	var registerSource, installAdmission, revokeSource, revokeAdmission bool
	var manifestSHA, objectID string
	var manifest string
	var actor, key, reason, expectedIncarnation, evidence, dataProof, accessProof, inFlightProof string
	var expectedEpoch int64
	f.StringVar(&o.Directory, "directory", "", "absolute private directory")
	f.StringVar(&o.Environment, "environment", "", "synthetic or real; never inferred")
	f.StringVar(&o.DatabaseID, "database-id", "", "expected database identity")
	f.BoolVar(&install, "initialize", false, "explicitly install or verify numbered migrations")
	f.BoolVar(&inspect, "inspect", false, "verify identity and installed migration without business writes or migration")
	f.BoolVar(&upgrade, "upgrade", false, "explicit offline upgrade with a newly created consistent backup")
	f.StringVar(&backupDirectory, "backup-directory", "", "absolute private directory for upgrade snapshot and manifest")
	f.BoolVar(&recoveryStatus, "recovery-status", false, "read current recovery fence; runtime must be stopped")
	f.BoolVar(&beginRecovery, "begin-recovery", false, "offline: invalidate old access/work and remain quarantined")
	f.BoolVar(&completeRecovery, "complete-recovery", false, "offline: record explicit data/access/in-flight clearance")
	f.BoolVar(&bootstrap, "bootstrap-staff", false, "offline: seal an explicitly approved first staff roster once")
	f.BoolVar(&installSetup, "install-setup-mandate", false, "offline: accept an independently approved, bounded commissioning mandate")
	f.BoolVar(&registerSource, "register-source-binding", false, "offline: register independently verified real source identity")
	f.BoolVar(&installAdmission, "install-import-admission", false, "offline: install one explicitly approved real INTERNAL daily or monthly import")
	f.BoolVar(&revokeSource, "revoke-source-binding", false, "offline: irreversibly revoke a real source binding")
	f.BoolVar(&revokeAdmission, "revoke-import-admission", false, "offline: irreversibly revoke one internal import consent")
	f.StringVar(&manifestSHA, "manifest-sha256", "", "independently approved raw manifest SHA256")
	f.StringVar(&objectID, "object-id", "", "exact source binding or admission ID to revoke")
	f.StringVar(&manifest, "manifest", "", "absolute private first-roster JSON manifest")
	f.StringVar(&actor, "actor", "", "operator identity, not an account password")
	f.StringVar(&key, "operation-key", "", "idempotent operation key")
	f.StringVar(&reason, "reason", "", "audit reason")
	f.StringVar(&expectedIncarnation, "expected-incarnation", "", "expected recovery fence")
	f.Int64Var(&expectedEpoch, "expected-epoch", 0, "expected recovery epoch")
	f.StringVar(&evidence, "evidence-ref", "", "verified restore evidence reference")
	f.StringVar(&dataProof, "data-proof", "", "data reconciliation reference")
	f.StringVar(&accessProof, "access-proof", "", "access review reference")
	f.StringVar(&inFlightProof, "in-flight-proof", "", "in-flight transactions review reference")
	if e := f.Parse(args); e != nil {
		return store.ErrInvalid
	}
	actions := 0
	for _, v := range []bool{install, inspect, upgrade, recoveryStatus, beginRecovery, completeRecovery, bootstrap, installSetup, registerSource, installAdmission, revokeSource, revokeAdmission} {
		if v {
			actions++
		}
	}
	if f.NArg() != 0 || actions != 1 || (!upgrade && backupDirectory != "") || (!bootstrap && !installSetup && !registerSource && !installAdmission && manifest != "") || (!registerSource && !installAdmission && manifestSHA != "") || (!revokeSource && !revokeAdmission && objectID != "") {
		return store.ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var id store.Identity
	var e error
	proofs := recoveryProofs{expectedIncarnation, expectedEpoch, evidence, dataProof, accessProof, inFlightProof}
	if registerSource || installAdmission || revokeSource || revokeAdmission {
		return sourceCommand(ctx, w, o, operation{actor, key, reason}, manifest, manifestSHA, objectID, evidence, registerSource, installAdmission, revokeSource)
	}
	if installSetup {
		in, e := store.LoadSetupMandate(manifest)
		if e != nil {
			return e
		}
		s, e := store.Open(ctx, o)
		if e != nil {
			return e
		}
		defer s.Close()
		out, e := s.InstallSetupMandate(ctx, actor, key, reason, in)
		if e != nil {
			return e
		}
		return json.NewEncoder(w).Encode(out)
	}
	if bootstrap {
		in, e := store.LoadStaffBootstrap(manifest)
		if e != nil {
			return e
		}
		s, e := store.Open(ctx, o)
		if e != nil {
			return e
		}
		defer s.Close()
		out, e := s.BootstrapStaff(ctx, actor, key, reason, in)
		if e != nil {
			return e
		}
		return json.NewEncoder(w).Encode(out)
	}
	if recoveryStatus || beginRecovery || completeRecovery {
		return recoveryCommand(ctx, w, o, operation{actor, key, reason}, proofs, recoveryStatus, beginRecovery)
	}
	if upgrade {
		r, e := store.Upgrade(ctx, o, backupDirectory)
		if e != nil {
			return e
		}
		return json.NewEncoder(w).Encode(r)
	} else if install {
		id, e = store.Initialize(ctx, o)
	} else {
		var s *store.Store
		s, e = store.Open(ctx, o)
		if e == nil {
			id = s.Identity()
			e = s.Close()
		}
	}
	if e != nil {
		return e
	}
	return json.NewEncoder(w).Encode(id)
}

type operation struct{ actor, key, reason string }
type recoveryProofs struct {
	incarnation                      string
	epoch                            int64
	evidence, data, access, inFlight string
}

func sourceCommand(ctx context.Context, w io.Writer, o store.Options, op operation, manifest, manifestSHA, objectID, evidence string, registerSource, installAdmission, revokeSource bool) error {
	var binding store.SourceBinding
	var admission store.ImportAdmission
	var e error
	if registerSource {
		binding, e = store.LoadSourceBinding(manifest, manifestSHA)
	}
	if installAdmission {
		admission, e = store.LoadImportAdmission(manifest, manifestSHA)
	}
	if e != nil {
		return e
	}
	s, err := store.Open(ctx, o)
	if err != nil {
		return err
	}
	defer s.Close()
	var out store.Outcome
	switch {
	case registerSource:
		out, e = s.RegisterSourceBinding(ctx, op.actor, op.key, op.reason, binding)
	case installAdmission:
		out, e = s.InstallImportAdmission(ctx, op.actor, op.key, op.reason, admission)
	default:
		out, e = s.RevokeSourceAdmission(ctx, op.actor, op.key, op.reason, objectID, evidence, revokeSource)
	}
	if e != nil {
		return e
	}
	return json.NewEncoder(w).Encode(out)
}

func recoveryCommand(ctx context.Context, w io.Writer, o store.Options, op operation, proof recoveryProofs, recoveryStatus, beginRecovery bool) error {
	s, e := store.Open(ctx, o)
	if e != nil {
		return e
	}
	defer s.Close()
	if recoveryStatus {
		r, e := s.Recovery(ctx)
		if e != nil {
			return e
		}
		return json.NewEncoder(w).Encode(r)
	}
	var out store.Outcome
	if beginRecovery {
		if proof.data != "" || proof.access != "" || proof.inFlight != "" {
			return store.ErrInvalid
		}
		out, e = s.BeginRecovery(ctx, op.actor, op.key, op.reason, store.RecoveryRequest{ExpectedIncarnation: proof.incarnation, ExpectedEpoch: proof.epoch, EvidenceRef: proof.evidence})
	} else {
		if proof.evidence != "" {
			return store.ErrInvalid
		}
		out, e = s.CompleteRecovery(ctx, op.actor, op.key, op.reason, store.RecoveryClearance{ExpectedIncarnation: proof.incarnation, ExpectedEpoch: proof.epoch, DataProof: proof.data, AccessProof: proof.access, InFlightProof: proof.inFlight})
	}
	if e != nil {
		return e
	}
	r, e := s.Recovery(ctx)
	if e != nil {
		return e
	}
	return json.NewEncoder(w).Encode(struct {
		Outcome  store.Outcome
		Recovery store.Recovery
	}{out, r})
}

func main() {
	if e := run(context.Background(), os.Args[1:], os.Stdout); e != nil {
		fmt.Fprintln(os.Stderr, e)
		os.Exit(1)
	}
}
