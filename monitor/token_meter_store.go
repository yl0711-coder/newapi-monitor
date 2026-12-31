package monitor

import "gorm.io/gorm"

// Token metering shares the main store's recovery point, writer and lifecycle.
// JSON columns hold versioned allowlisted numeric/evidence projections only.
type TokenMeterObservation struct {
	ReportGeneration int64  `gorm:"->;not null;default:0" json:"-"`
	SourceEpoch      string `gorm:"primaryKey;size:96"`
	LogID            int64  `gorm:"primaryKey;autoIncrement:false"`
	CreatedAt        int64  `gorm:"autoCreateTime:false;index:idx_tm_obs_time;index:idx_tm_obs_peer,priority:5"`
	ArrivedAt        int64
	UserID           int64 `gorm:"index:idx_tm_obs_peer,priority:1"`
	ChannelID        int64
	Model            string `gorm:"index:idx_tm_obs_peer,priority:2"`
	MappedModel      string
	GroupName        string `gorm:"index:idx_tm_obs_peer,priority:3"`
	Protocol         string `gorm:"index:idx_tm_obs_peer,priority:4"`
	Route            string
	Stream           *bool
	Supplier         string // At request time, or empty when attribution is unknown.
	RequestHMAC      string `gorm:"index:idx_tm_obs_request,priority:2"`
	KeyID            string `gorm:"index:idx_tm_obs_request,priority:1"`
	PreviousHMAC     string `gorm:"index:idx_tm_obs_previous,priority:2"`
	PreviousKeyID    string `gorm:"index:idx_tm_obs_previous,priority:1"`
	InputHash        string
	Quota            *int64
	Unit             string
	Subject          string
	QuotaPerUnit     *int64
	UsageJSON        string
	PriceJSON        string
	LinkStatus       string
	EdgeState        string
	EdgeBytes        *int64
	EdgeRef          string
	EdgeEncoding     string
	EdgeStatus       *int
	EdgeAt           *int64
	NextCheckAt      int64 `gorm:"index:idx_tm_obs_due"`
	CheckedAt        int64
	FirstCheckedAt   int64
	CheckHash        string
	AssessmentJSON   string
	Excluded         bool
	EdgeJSON         string
	VendorJSON       string `json:"-"` // Local receipts are independent from the source projection and its input hash.
	ConfigVersion    string
	NextPhase        int
	// Scheduling metadata is not part of the immutable source digest.
	WorkVersion int64 `gorm:"not null;default:0" json:"-"`
	WakeReasons int64 `gorm:"not null;default:0" json:"-"`
}

// Each revision is immutable except for the current flag. A partial unique
// index guarantees one current contribution per consumption identity.
type TokenMeterFinding struct {
	ReportGeneration int64  `gorm:"->;not null;default:0" json:"-"`
	SourceEpoch      string `gorm:"primaryKey;size:96;uniqueIndex:uidx_tm_current,priority:1,where:current = 1;index:idx_tm_notice_window,priority:1,where:current=1 AND risk=1"`
	LogID            int64  `gorm:"primaryKey;autoIncrement:false;uniqueIndex:uidx_tm_current,priority:2,where:current = 1"`
	Revision         int64  `gorm:"primaryKey;autoIncrement:false"`
	Current          bool
	Risk             bool
	CorrelationScope string
	ResultHash       string
	OccurredAt       int64 `gorm:"index:idx_tm_result_time;index:idx_tm_supplier_time,priority:2;index:idx_tm_notice_window,priority:4"`
	PublishedAt      int64
	UserID           int64
	ChannelID        int64  `gorm:"index:idx_tm_notice_window,priority:2"`
	Model            string `gorm:"index:idx_tm_notice_window,priority:3"`
	GroupName        string
	Supplier         string `gorm:"index:idx_tm_supplier_time,priority:1"`
	EventKey         string `gorm:"index:idx_tm_result_event"`
	RuleVersion      string
	RulesJSON        string
	ReferenceVersion string
	Severity         string
	EvidenceGrade    string
	EvidenceJSON     string
	VendorJSON       string `json:"-"` // Private receipt bindings retained through observation expiry.
	VendorBaseHash   string `json:"-"` // Decision hash before external evidence, for idempotent revisions.
	ActualQuota      *int64
	FormulaDelta     *int64
	EstimateLow      *int64
	EstimateHigh     *int64
	Unit             string
	Subject          string
	QuotaPerUnit     *int64
	LossReason       string
}

type TokenMeterReference struct {
	Version     string `gorm:"primaryKey"`
	BucketKey   string `gorm:"index:idx_tm_ref_bucket,priority:1"`
	CreatedAt   int64  `gorm:"autoCreateTime:false;index:idx_tm_ref_bucket,priority:2"`
	ExpiresAt   int64  `gorm:"index:idx_tm_ref_expiry"`
	Frozen      bool
	SamplesJSON string
}

// Real-time scan, overlap repair and evaluation use separate named streams.
// LeaseGeneration fences a worker that returns after a takeover.
type TokenMeterState struct {
	SourceEpoch       string `gorm:"primaryKey"`
	Task              string `gorm:"primaryKey"`
	CursorAt          int64
	CursorID          int64
	WindowFrom        int64
	WindowTo          int64
	CoverageFrom      int64
	RepairSweepTo     int64 `gorm:"not null;default:0"` // Paired with CoverageFrom for one bounded overlap scan.
	Through           int64
	LeaseOwner        string
	LeaseGeneration   int64
	LeaseUntil        int64
	LastSuccess       int64
	LastFailure       int64
	LastFailureReason string
	Error             string
}

type TokenMeterEvent struct {
	EventKey string `gorm:"primaryKey"`
	// Only notification windows carry these dimensions. Existing detailed
	// events keep their original keys, evidence membership and history.
	SourceEpoch string
	ChannelID   int64
	Model       string
	SingleLogID int64
	Revision    int64
	Severity    string
	Status      string `gorm:"index:idx_tm_dirty,priority:1"`
	FirstSeenAt int64
	LastSeenAt  int64 `gorm:"index:idx_tm_event_seen;index:idx_tm_dirty,priority:2"`
	WindowFrom  int64
	WindowTo    int64
	SummaryJSON string
}

type TokenMeterNotice struct {
	ID          string `gorm:"primaryKey"`
	EventKey    string `gorm:"index:idx_tm_notice_event,priority:1"`
	Revision    int64
	Target      string `gorm:"index:idx_tm_notice_event,priority:2"`
	Kind        string `gorm:"index:idx_tm_notice_event,priority:3"`
	Status      string `gorm:"index:idx_tm_notice_due,priority:1"`
	Severity    string
	Attempts    int
	NextRetryAt int64 `gorm:"index:idx_tm_notice_due,priority:2"`
	LeaseOwner  string
	LeaseUntil  int64
	CreatedAt   int64 `gorm:"autoCreateTime:false"`
	SentAt      int64
	ExpiresAt   int64 `gorm:"index:idx_tm_notice_expiry"`
	LastError   string
	PayloadJSON string // Allowlisted event window and summary frozen for this notification identity.
}

type TokenMeterExport struct {
	ID          string `gorm:"primaryKey"`
	ActorDigest string `gorm:"uniqueIndex:uidx_tm_export_request,priority:1"`
	RequestKey  string `gorm:"uniqueIndex:uidx_tm_export_request,priority:2"`
	BodyHash    string
	Supplier    string
	ScopeJSON   string
	CreatedAt   int64 `gorm:"autoCreateTime:false"`
	ExpiresAt   int64 `gorm:"index:idx_tm_export_expiry"`
	Archive     []byte
	SHA256      string
}

type TokenMeterAudit struct {
	ID          int64 `gorm:"primaryKey"`
	Action      string
	ActorDigest string
	Supplier    string
	RequestRef  string
	Result      string
	CreatedAt   int64 `gorm:"autoCreateTime:false;index:idx_tm_audit_created"`
}

func migrateTokenMeterMain(db *gorm.DB) error {
	return db.Transaction(func(tx *gorm.DB) error {
		if err := tx.AutoMigrate(&TokenMeterObservation{}, &TokenMeterFinding{}, &TokenMeterReference{},
			&TokenMeterState{}, &TokenMeterEvent{}, &TokenMeterNotice{}, &TokenMeterExport{}, &TokenMeterAudit{}, &TokenMeterEvalCase{}); err != nil {
			return err
		}
		if err := tokenMeterVendorIdentityIndex(tx); err != nil {
			return err
		}
		if err := tx.Exec("CREATE INDEX IF NOT EXISTS idx_tm_first_due ON token_meter_observations(source_epoch,created_at,log_id) WHERE COALESCE(first_checked_at,0)=0 AND COALESCE(checked_at,0)=0 AND COALESCE(check_hash,'')=''").Error; err != nil {
			return err
		}
		if err := tx.Exec("CREATE INDEX IF NOT EXISTS idx_tm_epoch_due_order ON token_meter_observations(source_epoch,next_check_at,created_at,log_id)").Error; err != nil {
			return err
		}
		// Keep wide evidence JSON off the health reads and watermark lookups.
		for _, sql := range []string{
			"CREATE INDEX IF NOT EXISTS idx_tm_recheck_due ON token_meter_observations(source_epoch,next_check_at,created_at,log_id) WHERE NOT (COALESCE(first_checked_at,0)=0 AND COALESCE(checked_at,0)=0 AND COALESCE(check_hash,'')='')",
			"CREATE INDEX IF NOT EXISTS idx_tm_wake_through ON token_meter_observations(source_epoch,created_at,log_id) WHERE " + tokenPendingWakeSQL,
			"CREATE INDEX IF NOT EXISTS idx_tm_health ON token_meter_observations(source_epoch,link_status,next_check_at,checked_at)",
			"CREATE INDEX IF NOT EXISTS idx_tm_pending_through ON token_meter_observations(source_epoch,created_at,log_id) WHERE " + tokenPendingReviewSQL,
		} {
			if err := tx.Exec(sql).Error; err != nil {
				return err
			}
		}
		// Both parent schemas have equivalent covering and frontier indexes.
		// The retained frontier also covers legacy NULL checks and wake tickets.
		for _, old := range []string{"idx_tm_assess_pending", "idx_tm_ingest_health_cover"} {
			if err := tx.Exec("DROP INDEX IF EXISTS " + old).Error; err != nil {
				return err
			}
		}
		if err := migrateTokenMeterReport(tx); err != nil {
			return err
		}
		if err := migrateTokenMeterCounts(tx); err != nil {
			return err
		}
		if err := migrateTokenHealthCounts(tx); err != nil {
			return err
		}
		return seedTokenMeterEvalCases(tx)
	})
}
