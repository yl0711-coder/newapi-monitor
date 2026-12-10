package monitor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/financecredit"
	"gorm.io/gorm"
)

const simpleOnDemandMaxMembers = 3

const errSimpleOnDemandNotPrepared = MonthlyGenerationFailure("needs_preparation")

// Only a POST in this process can run an attempt. In particular, none of the
// durable production jobs can be started or changed by the debug service.
type simpleOnDemand struct {
	mu     sync.Mutex
	ctx    context.Context
	active chan struct{}
	jobs   map[int64]simpleOnDemandJob
}

type simpleOnDemandJob struct {
	scope   MonthlyGenerationScope
	view    MonthlyGenerationView
	started int64
}

func (d *simpleOnDemand) start(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ctx != nil {
		return errors.New("on-demand monthly generation already started")
	}
	d.ctx = ctx
	return ctx.Err()
}

// WaitOnDemand drains the current manual attempt after the service context
// is cancelled, before the composition root closes the shared databases.
func (g *SimpleMonthlyGeneration) WaitOnDemand() {
	if g.onDemand == nil {
		return
	}
	g.onDemand.mu.Lock()
	active := g.onDemand.active
	g.onDemand.mu.Unlock()
	if active != nil {
		<-active
	}
}

func (job simpleOnDemandJob) matches(scope MonthlyGenerationScope, month string) bool {
	return job.view.Month == month && job.scope.GroupID == scope.GroupID && job.scope.AuthVersion == scope.AuthVersion &&
		job.scope.MemberFingerprint == scope.MemberFingerprint && job.scope.MemberManifest == scope.MemberManifest
}

func (g *SimpleMonthlyGeneration) onDemandWindow(scope MonthlyGenerationScope, month string) (time.Time, time.Time, error) {
	if len(scope.UserIDs) == 0 || month == "" {
		return time.Time{}, time.Time{}, MonthlyGenerationFailure("invalid_request")
	}
	if len(scope.UserIDs) > simpleOnDemandMaxMembers {
		return time.Time{}, time.Time{}, MonthlyGenerationFailure("member_limit")
	}
	start, end, err := monthlyWindow(month, g.now())
	if err != nil {
		err = MonthlyGenerationFailure("invalid_request")
	}
	return start, end, err
}

func (g *SimpleMonthlyGeneration) readOnDemand(scope MonthlyGenerationScope, month string) (MonthlyGenerationView, error) {
	if _, _, err := g.onDemandWindow(scope, month); err != nil {
		return MonthlyGenerationView{}, err
	}
	d := g.onDemand
	d.mu.Lock()
	defer d.mu.Unlock()
	job := d.jobs[scope.GroupID]
	if !job.matches(scope, month) {
		return MonthlyGenerationView{Month: month, State: "not_requested"}, nil
	}
	view := job.view
	if view.State == "processing" {
		view.Progress = &MonthlyGenerationProgress{ElapsedSeconds: max(0, g.now().Unix()-job.started), EstimatedSeconds: simpleTypicalSeconds}
	}
	return view, nil
}

func (g *SimpleMonthlyGeneration) submitOnDemand(ctx context.Context, scope MonthlyGenerationScope, month string) (MonthlyGenerationView, error) {
	start, end, err := g.onDemandWindow(scope, month)
	if err != nil {
		return MonthlyGenerationView{}, err
	}
	d := g.onDemand
	d.mu.Lock()
	defer d.mu.Unlock()
	if ctx.Err() != nil || d.ctx == nil || d.ctx.Err() != nil {
		return MonthlyGenerationView{}, MonthlyGenerationFailure("temporarily_unavailable")
	}
	if d.active != nil {
		job := d.jobs[scope.GroupID]
		if job.view.State == "processing" && job.matches(scope, month) {
			return job.view, nil
		}
		return MonthlyGenerationView{}, MonthlyGenerationFailure("temporarily_busy")
	}
	job := simpleOnDemandJob{scope: scope, view: MonthlyGenerationView{Month: month, State: "processing"}, started: g.now().Unix()}
	d.jobs[scope.GroupID] = job
	d.active = make(chan struct{})
	runCtx := d.ctx
	g.m.goGuarded("monthly_simple_on_demand", func() {
		g.runOnDemand(runCtx, job, start, end)
	})
	return job.view, nil
}

func (g *SimpleMonthlyGeneration) runOnDemand(ctx context.Context, job simpleOnDemandJob, start, end time.Time) {
	ctx, cancel := context.WithTimeout(ctx, simpleJobTimeout)
	defer cancel()
	d := g.onDemand
	job.view.State = "temporarily_unavailable"
	defer func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.jobs[job.scope.GroupID] = job
		close(d.active)
		d.active = nil
	}()
	err := g.generateOnDemand(ctx, job, start, end)
	switch {
	case err == nil:
		job.view.State = "not_requested" // the HTTP layer vouches for a saved bill
	case errors.Is(err, errSimpleOnDemandNotPrepared):
		job.view.State = "needs_preparation"
	case errors.As(err, new(errSimpleReview)), errors.Is(err, ErrMonthlyGenerationUnauthorized):
		job.view.State = "needs_review"
	default:
		job.view.State = "temporarily_unavailable"
	}
	if err != nil {
		slog.Warn("简易月账单按需调试未完成", "group", job.scope.GroupID, "month", job.view.Month, "state", job.view.State, "err", simpleTrim(err.Error()))
	}
}

func (g *SimpleMonthlyGeneration) generateOnDemand(ctx context.Context, job simpleOnDemandJob, start, end time.Time) error {
	scope, err := LoadMonthlyGenerationScope(ctx, g.m.storeDB, job.scope.GroupID, job.scope.AuthVersion)
	if err != nil {
		return err
	}
	if !job.matches(scope, job.view.Month) {
		return ErrMonthlyGenerationUnauthorized
	}
	saved, err := g.m.monthlyGenerationSavedBill(ctx, scope, job.view.Month)
	if err != nil || saved != nil {
		return err
	}
	in, err := g.onDemandInputs(ctx, scope, start, end)
	if err != nil {
		return err
	}
	out, err := simpleBuildOrgMonth(in)
	if err != nil {
		return err
	}
	return g.publish(ctx, scope, PortalMonthlySimpleJob{GroupID: scope.GroupID, Month: job.view.Month}, out, in.SourceRef)
}

func (g *SimpleMonthlyGeneration) onDemandInputs(ctx context.Context, scope MonthlyGenerationScope, start, end time.Time) (simpleOrgInput, error) {
	ids, from, to := scope.UserIDs, start.Unix(), end.Unix()
	reg, err := g.source.Registrations(ctx, ids)
	if err != nil {
		return simpleOrgInput{}, fmt.Errorf("registrations: %w", err)
	}
	frozen, err := g.onDemandBoundaries(ctx, scope, reg, start, end)
	if err != nil {
		return simpleOrgInput{}, err
	}
	days, credits, err := simpleOnDemandFacts(ctx, g.m.usageFactsDB, ids, reg, from, to)
	if err != nil {
		return simpleOrgInput{}, err
	}
	snap, err := readSimpleClosedMonth(ctx, g.m.prodDB, ids, from, to)
	if err != nil {
		return simpleOrgInput{}, err
	}
	snap.Registered = reg
	snap.Events = append(snap.Events, credits...)
	ref := fmt.Sprintf("newapi-replica-month@%d;usage-daily-facts<%d;finance-credit-facts", snap.CapturedAt, to)
	return simpleOrgInput{GroupID: scope.GroupID, Month: start.Format("2006-01"), Members: ids,
		Snapshot: snap, Days: days, Frozen: frozen, SingleMonth: true, Now: g.now(), SourceRef: ref,
		Plans: g.plans, SubOverrides: g.subOverrides}, nil
}

func (g *SimpleMonthlyGeneration) onDemandBoundaries(ctx context.Context, scope MonthlyGenerationScope, reg map[int64]int64, start, end time.Time) (map[simpleBoundaryKey]simpleFrozen, error) {
	months := []string{start.Format("2006-01"), end.Format("2006-01")}
	var rows []PortalMonthlySimpleBoundary
	if err := g.m.storeDB.WithContext(ctx).Where("user_id IN ? AND month IN ?", scope.UserIDs, months).Find(&rows).Error; err != nil {
		return nil, err
	}
	frozen := make(map[simpleBoundaryKey]simpleFrozen, len(rows))
	for _, b := range rows {
		frozen[simpleBoundaryKey{b.UserID, b.Month}] = simpleFrozen{Raw: b.Raw, Cents: b.Cents}
	}
	active := false
	for _, uid := range scope.UserIDs {
		registered := reg[uid]
		if registered <= 0 {
			return nil, errSimpleReview("registration time missing")
		}
		active = active || registered < end.Unix()
		if err := simpleCheckMonthBoundaries(uid, registered, start, end, frozen); err != nil {
			return nil, err
		}
	}
	if !active {
		return nil, errSimpleReview("month before registration")
	}
	return frozen, nil
}

func simpleOnDemandFacts(ctx context.Context, db *gorm.DB, ids []int64, reg map[int64]int64, from, to int64) ([]simpleFactDay, []simpleEvent, error) {
	var days []simpleFactDay
	var credits []simpleEvent
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var users []UsageFactMemberState
		if err := tx.Where("user_id IN ?", ids).Find(&users).Error; err != nil {
			return err
		}
		if len(users) != len(ids) {
			return errSimpleOnDemandNotPrepared
		}
		epoch := users[0].SourceEpoch
		for _, user := range users {
			firstHour := max(from, reg[user.UserID]/3600*3600)
			if epoch == "" || user.SourceEpoch != epoch || !user.Active || user.CoverageStatus != "ready" ||
				user.VerificationStatus != "complete" || user.VerifiedThroughHour == nil || *user.VerifiedThroughHour < to ||
				user.SourceFloorHour == nil || *user.SourceFloorHour <= 0 || *user.SourceFloorHour > firstHour || user.RangeStart > firstHour {
				return errSimpleOnDemandNotPrepared
			}
		}
		var err error
		credits, err = simpleOnDemandAdminCredits(tx, ids, epoch, from, to)
		if err != nil {
			return err
		}
		days, err = (simpleLocalFacts{db: tx}).Days(ctx, ids, from, to)
		return err
	})
	return days, credits, err
}

// Old type-3 adjustments may be written under an operator, not the billed
// account. Use the local finance hour proof and beneficiary-indexed facts.
func simpleOnDemandAdminCredits(db *gorm.DB, ids []int64, epoch string, from, to int64) ([]simpleEvent, error) {
	var states []FinanceCreditHourState
	if err := db.Where("hour_ts >= ? AND hour_ts < ?", from, to).Order("hour_ts").Find(&states).Error; err != nil {
		return nil, err
	}
	if int64(len(states)) != (to-from)/3600 {
		return nil, errSimpleOnDemandNotPrepared
	}
	var expected int64
	for i, state := range states {
		if state.HourTs != from+int64(i)*3600 || state.SourceEpoch != epoch || state.Status != "complete" ||
			state.SemanticsVersion != financeCreditFactSemanticsVersion || state.UnknownRegistrationRows != 0 ||
			state.EventRows < 0 || state.SourceRows != state.IgnoredRows+state.EventRows {
			return nil, errSimpleOnDemandNotPrepared
		}
		expected += state.EventRows
	}
	var total int64
	if err := db.Model(&FinanceCreditEvent{}).Where("event_at >= ? AND event_at < ? AND source_epoch = ?", from, to, epoch).Count(&total).Error; err != nil {
		return nil, err
	}
	if total != expected {
		return nil, errSimpleOnDemandNotPrepared
	}
	var rows []FinanceCreditEvent
	if err := db.Where("target_user_id IN ? AND event_at >= ? AND event_at < ? AND source_epoch = ?", ids, from, to, epoch).Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]simpleEvent, 0, len(rows))
	for _, row := range rows {
		if row.EvidenceHash != financeCreditEventHash(row) {
			return nil, errSimpleReview("local admin credit evidence mismatch")
		}
		var unit int64
		switch row.Unit {
		case financecredit.UnitUSD:
			unit = 2 // 500,000 quota per unit, 2 micro-units per quota
		case financecredit.UnitPoints:
			unit = 1_000_000
		default:
			return nil, errSimpleReview("unsupported local admin credit unit")
		}
		if row.NetChangeMicro%unit != 0 {
			return nil, errSimpleReview("non-integral local admin credit")
		}
		delta := row.NetChangeMicro / unit
		switch {
		case delta > 0:
			out = append(out, simpleEvent{ID: row.SourceLogID, UserID: row.TargetUserID, At: row.EventAt, Delta: delta, Kind: "recharge", Method: "后台充值"})
		case delta < 0:
			out = append(out, simpleEvent{ID: row.SourceLogID, UserID: row.TargetUserID, At: row.EventAt, Delta: delta, Kind: "adjustment", Method: "余额扣减"})
		}
	}
	return out, nil
}
