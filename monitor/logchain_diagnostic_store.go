package monitor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Only administrator diagnoses are published here. This table is independent
// of fault statistics, Token storage and the in-memory investigation task cache.
// 4096 * 8192 bounds retained JSON to 32 MiB; expired rows are deleted in small
// batches. Raw request/attempt IDs and error objects are never persisted here.
type logChainDiagnosticPublication struct {
	Reference   string `gorm:"primaryKey;size:64"`
	InputHash   string `gorm:"size:64"`
	RuleHash    string `gorm:"size:64"`
	KeyID       string `gorm:"size:64"`
	EvaluatedAt int64
	ExpiresAt   int64 `gorm:"index"`
	Strength    int
	Body        string
}

func (logChainDiagnosticPublication) TableName() string { return "logchain_diagnostic_publications_v1" }

type logChainSavedDiagnosis struct {
	Diagnosis              *LogChainDiagnosis                 `json:"diagnosis"`
	Protocol               *LogChainProtocolFacts             `json:"protocol,omitempty"`
	Fault                  string                             `json:"fault"`
	Confidence             string                             `json:"confidence"`
	Fields                 map[string]LogChainDiagnosticField `json:"fields,omitempty"`
	EvidenceRefs           []string                           `json:"evidence_refs"`
	ConflictRefCount       int                                `json:"conflict_ref_count,omitempty"`
	OperandRefs            map[string]string                  `json:"worker_operand_refs,omitempty"`
	ProviderProofs         map[string]logChainProviderProof   `json:"worker_provider_proofs,omitempty"`
	DisputedProviderScopes []string                           `json:"disputed_provider_scopes,omitempty"`
	SavedAt                int64                              `json:"saved_at"`
	Version                string                             `json:"version"`
	Conflict               bool                               `json:"conflict,omitempty"`
	ExpiresAt              int64                              `json:"expires_at"`
}

func logChainDiagnosticRuleHash() string {
	h := sha256.Sum256(append([]byte("customer-acquisition-v14:bound-worker-provider-proof:"+logChainUnifiedRuleVersion+"\x00"), logChainDiagnosticRulesJSON...))
	return hex.EncodeToString(h[:])
}

// HMAC the source namespace and the complete source input, before enrichment.
// A source replay, changed error object or another account cannot reuse a head.
func (m *Monitor) logChainDiagnosticInput(r LogChainRow, other string) string {
	b, _ := json.Marshal([]any{m.cfg.ProdDSN, r.ID, r.CreatedAt, r.Type, r.RequestID,
		r.UserID, r.ChannelID, r.ModelName, r.Group, r.Content, other,
		r.PromptTokens, r.CompletionTokens, r.UseTimeKnown, r.UseTime, r.CostUSD, r.EndReason, r.EndError})
	return m.investigationDigest("logchain-diagnostic-input-v1", string(b))
}

// An incomplete lookup can block a new attribution without disproving a
// previously established one. Only contradictory, bound observations can
// withdraw a published cause for this exact row and source input.
func logChainPublicationConflict(r LogChainRow, f *LogChainDiagnosticFacts, evidence []cloudWatchStructuredEvidence) bool {
	if !r.Diagnosis.CauseKnown && f.CustomerIdentityConflict {
		return true
	}
	if r.Diagnosis.CauseKnown {
		return false
	}
	attempt := f.value("attempt_id")
	if attempt == "" || r.RequestID == "" {
		return false
	}
	if len(r.diagnosticCounterRefs) > 0 || f.retainedProviderConflict {
		return true
	}
	if f.ParseFailed {
		return false
	}
	if f.Truncated || f.RequestIDsTruncated || strings.EqualFold(f.value("error_truncated"), "true") {
		sourceConflict, witnesses := logChainDirectProviderWitnesses(r, f, evidence)
		if sourceConflict || len(witnesses) > 0 || f.explicitPolicyRouteConflict(r) {
			return true
		}
		for _, e := range evidence {
			if e.Source == cwSourceWorkerNewAPI && r.diagnosticBoundRefs[e.EventRef] && e.Diagnostic != nil && e.Diagnostic.explicitPolicyRouteConflict(r) {
				return true
			}
		}
		return false
	}
	if f.explicitAttemptIDConflict() {
		return true
	}
	if channel := parseInt64(f.value("attempt_channel_id")); channel > 0 && r.ChannelID > 0 && channel != r.ChannelID {
		return true
	}
	for _, a := range f.Attempts {
		if a.ID == attempt && a.ChannelID > 0 && r.ChannelID > 0 && a.ChannelID != r.ChannelID {
			return true
		}
	}
	if logChainFaultAttemptConflict(f) || r.diagnosticAttemptAmbiguous {
		return false
	}
	if f.identityConflict() {
		return logChainBoundWorkerIDsConflict(r, evidence)
	}
	if f.SignalConflict || f.transferMilestonesConflict() || logChainConflictingTerminals(f) {
		return true // Contradictory observations within the bound attempt.
	}
	owner := logChainPublishedCancelOwner(f.value("cancel_source"))
	for _, e := range evidence {
		if !r.diagnosticBoundRefs[e.EventRef] || e.Diagnostic == nil || e.Diagnostic.value("attempt_id") != attempt {
			continue
		}
		if other := logChainPublishedCancelOwner(e.Diagnostic.value("cancel_source")); owner != "" && other != "" && owner != other {
			return true
		}
	}
	return false
}

func logChainConflictingTerminals(f *LogChainDiagnosticFacts) bool {
	terminal := ""
	for _, signals := range [][]string{f.ProtocolResults, f.ProtocolEvents} {
		for _, signal := range signals {
			state := strings.TrimPrefix(signal, "response.")
			switch state {
			case "completed", "failed", "incomplete", "cancelled":
			case "error":
				state = "failed"
			default:
				continue
			}
			if terminal != "" && terminal != state {
				return true
			}
			terminal = state
		}
	}
	return false
}

// An ambiguous ID alone cannot withdraw a published cause. Two exact Worker
// records bound to this attempt can positively disagree within a namespace.
func logChainBoundWorkerIDsConflict(r LogChainRow, evidence []cloudWatchStructuredEvidence) bool {
	owners := map[string]string{}
	for _, e := range evidence {
		if e.Source != cwSourceWorkerNewAPI || !r.diagnosticBoundRefs[e.EventRef] || e.Diagnostic == nil {
			continue
		}
		f := logChainCloneDiagnosticFacts(e.Diagnostic)
		policy := len(f.Attempts) > 0
		if policy {
			var ok bool
			if f, ok = logChainWorkerPolicyAttempt(r, f); !ok {
				continue
			}
		}
		f.resolveRequestIDs(r.RequestID)
		for _, id := range f.RequestIDs {
			if id.Owner == "platform" || id.Owner == "unknown" ||
				(id.Status != "bound" && !(policy && f.SignalConflict && id.Status == "ambiguous")) {
				continue
			}
			if prior, ok := owners[id.Owner]; ok && prior != id.Value {
				return true
			}
			owners[id.Owner] = id.Value
		}
	}
	return false
}

func logChainPublishedCancelOwner(value string) string {
	switch value {
	case "client", "downstream", "client_cancel", "client_cancelled", "client_canceled":
		return "client"
	case "platform", "server", "newapi", "server_deadline", "platform_deadline":
		return "platform"
	case "upstream", "provider":
		return "upstream"
	default:
		return ""
	}
}

func logChainCancelOwnersConflict(left, right string) bool {
	a, b := logChainPublishedCancelOwner(left), logChainPublishedCancelOwner(right)
	return a != "" && b != "" && a != b
}

// logChainSanitizeSavedDiagnosisText bounds free text and drops ID-like
// variables. error_source is re-derived from the unredacted original.
func logChainSanitizeSavedDiagnosisText(d *LogChainDiagnosis, original map[string]string) {
	d.Reason, d.Basis, d.Action = logChainDiagnosticSafeText(d.Reason, 600), logChainDiagnosticSafeText(d.Basis, 1000), logChainDiagnosticSafeText(d.Action, 600)
	for i := range d.Missing {
		gap := &d.Missing[i]
		gap.Reason, gap.RecordAt, gap.AvailableFrom = logChainDiagnosticSafeText(gap.Reason, 200), logChainDiagnosticSafeText(gap.RecordAt, 200), logChainDiagnosticSafeText(gap.AvailableFrom, 200)
	}
	for k, v := range d.Variables {
		if strings.Contains(strings.ToLower(k), "id") {
			delete(d.Variables, k)
		} else if k == "error_source" {
			d.Variables[k] = logChainErrorOwner(original[k])
		} else {
			d.Variables[k] = logChainDiagnosticSafeText(v, 160)
		}
	}
}

// logChainRedactedSavedProtocol returns the redacted protocol facts to retain,
// or nil when the row has none.
func logChainRedactedSavedProtocol(r LogChainRow, facts *LogChainDiagnosticFacts, hideID func(string) string, redact func(string, int) string) *LogChainProtocolFacts {
	protocol := logChainProtocolFactsFromDiagnostic(facts)
	if protocol == nil && r.ProtocolFacts != nil {
		protocol = &LogChainProtocolFacts{}
	}
	if protocol == nil {
		return nil
	}
	protocol.UpstreamRequestID = ""
	protocol.UpstreamErrorCode = redact(protocol.UpstreamErrorCode, 96)
	protocol.UpstreamErrorType = redact(protocol.UpstreamErrorType, 96)
	protocol.FailureStage = logChainTransportOperand(protocol.FailureStage)
	protocol.TransportError = logChainTransportOperand(protocol.TransportError)
	protocol.CancelSource = logChainTransportOperand(protocol.CancelSource)
	protocol.StreamEndReason = logChainDiagnosticSafeText(logChainRedactedOperand("stream_end_reason", protocol.StreamEndReason, hideID), 96)
	protocol.LayerStatuses = redact(protocol.LayerStatuses, 128)
	protocol.ResponseStatusSource = redact(protocol.ResponseStatusSource, 128)
	if r.ProtocolFacts != nil {
		protocol.IdentityConflict = protocol.IdentityConflict || r.ProtocolFacts.IdentityConflict
		protocol.Conflict = protocol.Conflict || r.ProtocolFacts.Conflict
		protocol.Partial = r.ProtocolFacts.Partial
		protocol.QueryTruncated = r.ProtocolFacts.QueryTruncated
		protocol.SourceParseIncomplete = r.ProtocolFacts.SourceParseIncomplete
	}
	return protocol
}

func (m *Monitor) compactLogChainDiagnosis(r LogChainRow, evidence []cloudWatchStructuredEvidence, now int64) (logChainSavedDiagnosis, error) {
	if r.Diagnosis == nil {
		return logChainSavedDiagnosis{}, errors.New("diagnosis absent")
	}
	facts := logChainRowDiagnosticFacts(r)
	hideID := logChainInvestigationRedactor(logChainInvestigationResult{Requests: []LogChainRow{r}})
	redact := func(v string, limit int) string { return logChainDiagnosticSafeText(hideID(v), limit) }
	d := *logChainSafeDiagnosis(r.Diagnosis, hideID)
	// Unified fields are part of the page response, but retained diagnoses must
	// keep the existing publication boundary. Request and retry identities are
	// represented only by the redacted evidence references below.
	d.RequestID, d.AttemptID, d.RetryAttempt = "", "", ""
	if r.Diagnosis.ErrorSource != "" {
		d.ErrorSource = logChainErrorOwner(r.Diagnosis.ErrorSource)
	}
	logChainSanitizeSavedDiagnosisText(&d, r.Diagnosis.Variables)
	p := logChainSavedDiagnosis{Diagnosis: &d, Fault: r.Fault, Confidence: r.FaultConfidence, Conflict: logChainPublicationConflict(r, facts, evidence),
		Fields: map[string]LogChainDiagnosticField{}, SavedAt: now, ExpiresAt: now + 86400}
	p.Protocol = logChainRedactedSavedProtocol(r, facts, hideID, redact)
	// Store only small, non-identity evidence operands. Never reintroduce hashed
	// IDs as real upstream identities during the next investigation.
	if source := facts.Fields["error_source"]; source.Scope == "request" {
		if owner := logChainErrorOwner(source.Value); owner != "unknown" {
			// A new generic upstream observation does not erase the more
			// specific owner established for this same source input.
			if prior := facts.savedErrorOwner; !p.Conflict && logChainUpstreamOwnerRefines(owner, prior.Value) {
				owner, source.ObservedAt, source.workerRef = prior.Value, prior.ObservedAt, ""
			}
			p.Fields["error_source"] = LogChainDiagnosticField{Value: owner, Source: "publication:error_source", ObservedAt: source.ObservedAt, Scope: "request", workerRef: source.workerRef}
		}
	}
	for _, key := range []string{"forward_path", "request_path", "request_method", "actual_upstream_host", "actual_upstream_url", "layer_statuses", "entry_layer_statuses", "response_status", "protocol_response_status", "terminal_event_type", "incomplete_reason", "reject_reason", "claude_stop_reason", "stream_end_reason", "failure_stage", "received_response_headers", "received_first_event", "received_first_content", "produced_content", "transport_error", "cancel_source", "connect_ms", "first_byte_ms", "total_ms", "request_length"} {
		if v, ok := facts.Fields[key]; ok && v.Scope == "request" {
			if key == "produced_content" && v.Value != "true" && v.Value != "false" {
				continue
			}
			v.Value, v.Source = logChainDiagnosticSafeText(logChainRedactedOperand(key, v.Value, hideID), 256), redact(v.Source, 128)
			p.Fields[key] = v
		}
	}
	refs := r.diagnosticBoundRefs
	if p.Conflict && len(r.diagnosticCounterRefs) > 0 {
		refs = r.diagnosticCounterRefs
	}
	var providerRefs []string
	if p.Conflict {
		providerRefs = r.providerWitnessRefs(facts, evidence)
		if p.Protocol != nil {
			// A capped aggregate may omit both explicit provider values while
			// their individual bound records still prove an identity conflict.
			source := r.diagnosticSourceFacts
			if source == nil && len(r.diagnosticBoundRefs) == 0 {
				source = facts
			}
			p.Protocol.IdentityConflict = p.Protocol.IdentityConflict || len(providerRefs) > 0 ||
				source != nil && source.explicitProviderDisagreement(facts.value("attempt_id"))
			p.Protocol.AttemptConflict = p.Protocol.AttemptConflict || r.diagnosticAttemptAmbiguous || logChainAttemptChannelConflict(r, facts)
			if p.Protocol.IdentityConflict {
				m.markDisputedWorkerProviders(&p, r, facts, evidence)
			}
		}
		p.prioritizeEvidenceRefs(providerRefs)
		counterRefs := r.diagnosticCounterRefs
		if len(counterRefs) == 0 && len(refs) > 1 {
			// A complete batch already established the conflict. Identify its
			// witnesses before ordinary references exhaust the evidence budget.
			counterRefs = logChainCompleteWorkerCounterRefs(r, evidence)
		}
		for _, e := range evidence {
			if refs[e.EventRef] && (counterRefs[e.EventRef] || r.diagnosticProviderConflictRefs[e.EventRef]) {
				p.EvidenceRefs = appendUniqueBounded(p.EvidenceRefs, e.EventRef, 32)
			}
		}
		p.ConflictRefCount = len(p.EvidenceRefs)
	}
	for _, e := range evidence {
		if e.EventRef != "" && refs[e.EventRef] {
			p.EvidenceRefs = appendUniqueBounded(p.EvidenceRefs, e.EventRef, 32)
		}
	}
	if p.acceptsWorkerProviders() && !r.diagnosticRetainedHead {
		if p.Diagnosis.CauseKnown && !p.Conflict {
			p.retainWorkerOperandRefs()
		}
		p.retainWorkerProviders(r.diagnosticObservedProviders)
		// An independent namespace can carry a valid comparison alongside
		// a dispute. Keep the references that prove the dispute first.
		p.prioritizeEvidenceRefs(providerRefs)
	}
	return p, nil
}

func (m *Monitor) saveLogChainDiagnoses(ctx context.Context, result *logChainInvestigationResult, evaluatedAt int64) error {
	if m.storeDB == nil || len(result.Requests) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	evidence := flattenInvestigationEvidence(result.Evidence)
	rows := slices.Clone(result.Requests)
	var roots map[string]logChainRootRows
	rediagnose := func(r *LogChainRow) {
		if roots == nil {
			roots = logChainIndexRoots(rows)
		}
		m.rediagnoseInvestigationRow(r, rows, roots[r.RequestID], result, evidence)
	}
	accepted := map[int]logChainSavedDiagnosis{}
	err := m.storeDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		now := time.Now().Unix()
		if err := tx.Exec(`DELETE FROM logchain_diagnostic_publications_v1 WHERE reference IN (SELECT reference FROM logchain_diagnostic_publications_v1 WHERE expires_at<=? ORDER BY expires_at LIMIT 64)`, now).Error; err != nil {
			return err
		}
		for i := range rows {
			r := &rows[i]
			ref := m.logChainDiagnosticReference(*r)
			if ref == "" || r.diagnosticInputHash == "" || (r.Diagnosis == nil && len(r.diagnosticBoundRefs) == 0) {
				continue
			}
			next := logChainDiagnosticPublication{Reference: ref, InputHash: r.diagnosticInputHash, RuleHash: logChainDiagnosticRuleHash(), KeyID: m.cfg.CloudWatchEvidenceHMACKeyID, EvaluatedAt: evaluatedAt}
			var old logChainDiagnosticPublication
			found := tx.Where("reference=?", ref).Limit(1).Find(&old)
			if found.Error != nil {
				return found.Error
			}
			var retained logChainSavedDiagnosis
			current := found.RowsAffected > 0 && old.KeyID == next.KeyID && old.InputHash == next.InputHash && old.RuleHash == next.RuleHash && old.ExpiresAt > now
			if current {
				if len(old.Body) > 8192 || json.Unmarshal([]byte(old.Body), &retained) != nil || retained.Diagnosis == nil {
					return errors.New("diagnostic publication invalid")
				}
				versionChanged := r.DiagnosticVersion != retained.Version
				superseded := versionChanged && r.DiagnosticVersion != ""
				updatedProofs := !versionChanged && len(r.diagnosticObservedProviders) > 0 &&
					!maps.Equal(r.diagnosticSavedProviders, retained.restorableWorkerProviders())
				if (versionChanged && len(r.diagnosticBoundRefs) > 0) || updatedProofs {
					// The writer that acquired SQLite first may have published a
					// verdict or supplemented its proofs since this task's read.
					if superseded {
						r.discardSavedDiagnosis()
					}
					applyLogChainSavedDiagnosis(r, retained)
					rediagnose(r)
				}
				if superseded && (r.diagnosticRetainedHead || r.Diagnosis == nil) {
					// A weak supplement read against an obsolete verdict cannot
					// modify its successor. An independent contradiction can.
					accepted[i] = retained
					continue
				}
				next.EvaluatedAt = max(old.EvaluatedAt, evaluatedAt)
			} else {
				if r.DiagnosticVersion != "" {
					// Remove all saved operands before deciding whether the live
					// evidence independently supports a publication.
					r.discardSavedDiagnosis()
					rediagnose(r)
					if r.Diagnosis == nil || (!r.Diagnosis.CauseKnown && !logChainPublicationConflict(*r, r.DiagnosticFacts, evidence)) {
						continue
					}
				}
				if found.RowsAffected > 0 && old.ExpiresAt > now && old.EvaluatedAt > evaluatedAt {
					// A delayed task cannot replace a newer input, key or rule.
					continue
				}
			}
			if r.Diagnosis == nil {
				if current {
					if err := retained.supplementWorkerProviders(tx, &old, r); err != nil {
						return err
					}
					accepted[i] = retained
				}
				continue
			}
			p, err := m.versionedLogChainPublication(*r, evidence, now, &next)
			if err != nil {
				return err
			}
			if current {
				keepRetained, err := m.resolveCurrentPublication(tx, &p, &retained, &old, next.Strength, r, evidence, evaluatedAt)
				if err != nil {
					return err
				}
				if keepRetained {
					accepted[i] = retained
					continue
				}
			}
			if err := writeLogChainPublication(tx, p, &next, found.RowsAffected == 0); err != nil {
				return err
			}
			accepted[i] = p
		}
		return nil
	})
	if err != nil {
		return err
	}
	for i, p := range accepted {
		applyLogChainSavedDiagnosis(&rows[i], p)
	}
	result.Requests = rows
	// The task and the paged list publish the same retained head, even when a
	// late/weak task loses the version fence.
	return nil
}

// versionedLogChainPublication compacts the row into a new publication version
// and stamps its expiry and strength onto the publication row next.
func (m *Monitor) versionedLogChainPublication(r LogChainRow, evidence []cloudWatchStructuredEvidence, now int64, next *logChainDiagnosticPublication) (logChainSavedDiagnosis, error) {
	p, err := m.compactLogChainDiagnosis(r, evidence, now)
	if err != nil {
		return p, err
	}
	p.Version = strconv.FormatInt(time.Now().UnixNano(), 10)
	next.ExpiresAt = p.ExpiresAt
	next.Strength = p.publicationStrength()
	return p, nil
}

// publicationStrength ranks a publication: known cause, then confidence, then
// evidence level and field count.
func (p logChainSavedDiagnosis) publicationStrength() int {
	strength := len(p.Fields) + 64*investigationLinkageRank(p.Diagnosis.EvidenceLevel)
	if p.Diagnosis.CauseKnown {
		strength += 1000
	}
	if p.Confidence == "high" {
		strength += 100
	}
	return strength
}

// writeLogChainPublication serializes p into next and upserts it. A new
// reference is admitted only while capacity remains.
func writeLogChainPublication(tx *gorm.DB, p logChainSavedDiagnosis, next *logChainDiagnosticPublication, isNew bool) error {
	body, err := p.publicationBody(false)
	if err != nil {
		return err
	}
	next.Body = body
	if isNew {
		if err := logChainPublicationCapacityAvailable(tx); err != nil {
			return err
		}
	}
	return tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(next).Error
}

// logChainPublicationCapacityAvailable refuses a new reference once 4096
// publications are retained.
func logChainPublicationCapacityAvailable(tx *gorm.DB) error {
	var count int64
	if err := tx.Model(&logChainDiagnosticPublication{}).Limit(4097).Count(&count).Error; err != nil {
		return err
	}
	if count >= 4096 {
		return errors.New("diagnostic publication capacity reached")
	}
	return nil
}

// resolveCurrentPublication decides between the new publication p and a
// retained head for the same input. It returns true when the retained head
// must stay (after supplementing its worker providers if p is not a conflict);
// otherwise p has absorbed the retained head's operands and should be written.
func (m *Monitor) resolveCurrentPublication(tx *gorm.DB, p *logChainSavedDiagnosis, retained *logChainSavedDiagnosis, old *logChainDiagnosticPublication, strength int, r *LogChainRow, evidence []cloudWatchStructuredEvidence, evaluatedAt int64) (bool, error) {
	var ownerRefs []string
	if p.Conflict {
		ownerRefs = retained.workerOwnerCounterRefs(*r, evidence)
	}
	// A proven contradiction on the same attempt outranks task start time.
	older := old.EvaluatedAt > evaluatedAt && !(p.Conflict && (len(ownerRefs) > 0 || len(r.providerWitnessRefs(r.DiagnosticFacts, evidence)) > 0))
	if older || !p.Conflict && (retained.Conflict || old.Strength > strength || r.diagnosticRetainedHead && retained.Diagnosis.CauseKnown) {
		if !p.Conflict {
			if err := retained.supplementWorkerProviders(tx, old, r); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	retainsSpecificOwner := logChainUpstreamOwnerRefines(logChainErrorOwner(r.DiagnosticFacts.value("error_source")), p.Fields["error_source"].Value)
	if r.DiagnosticVersion == retained.Version {
		m.mergeSameVersionDiagnosis(p, *retained, r, evidence, ownerRefs, retainsSpecificOwner)
	}
	if (p.Conflict || retainsSpecificOwner) && r.DiagnosticVersion == retained.Version {
		for _, ref := range retained.EvidenceRefs {
			p.EvidenceRefs = appendUniqueBounded(p.EvidenceRefs, ref, 32)
		}
	}
	return false, nil
}

// mergeSameVersionDiagnosis folds a retained publication of the same version
// into the new one p: disputed scopes, conflict witnesses, worker operands and
// providers survive the rewrite.
func (m *Monitor) mergeSameVersionDiagnosis(p *logChainSavedDiagnosis, retained logChainSavedDiagnosis, r *LogChainRow, evidence []cloudWatchStructuredEvidence, ownerRefs []string, retainsSpecificOwner bool) {
	if p.Conflict {
		if retained.Conflict && retained.Protocol != nil && p.Protocol != nil {
			if !retained.validDisputedProviderScopes() || retained.Protocol.IdentityConflict && len(retained.DisputedProviderScopes) == 0 {
				// No namespace can be recovered from a legacy identity dispute.
				for _, owner := range logChainProviderOwners {
					p.DisputedProviderScopes = appendUniqueBounded(p.DisputedProviderScopes, m.workerProviderScope(r, r.DiagnosticFacts.value("attempt_id"), owner), 3)
				}
			} else {
				for _, scope := range retained.DisputedProviderScopes {
					p.DisputedProviderScopes = appendUniqueBounded(p.DisputedProviderScopes, scope, 3)
				}
			}
			p.Protocol.IdentityConflict = p.Protocol.IdentityConflict || retained.Protocol.IdentityConflict
			p.Protocol.AttemptConflict = p.Protocol.AttemptConflict || retained.Protocol.AttemptConflict
			witnesses := append(slices.Clone(p.conflictWitnessRefs()), retained.conflictWitnessRefs()...)
			p.prioritizeEvidenceRefs(witnesses)
		}
	} else if p.Diagnosis.CauseKnown && retainsSpecificOwner {
		owner := p.Fields["error_source"]
		owner.workerRef = retained.verifiedWorkerOperandRef("error_source")
		p.Fields["error_source"] = owner
		p.retainWorkerOperandRefs()
	}
	if p.Conflict && retained.Conflict && p.acceptsWorkerProviders() && !r.diagnosticRetainedHead {
		p.retainWorkerProviders(r.diagnosticObservedProviders)
	}
	p.inheritWorkerProviders(retained)
	if p.Conflict {
		p.prioritizeEvidenceRefs(retained.workerOperandRefs())
		p.prioritizeEvidenceRefs(ownerRefs)
		p.prioritizeEvidenceRefs(r.providerWitnessRefs(r.DiagnosticFacts, evidence))
		p.prioritizeProviderConflictRefs(*r, retained)
	}
}

func (p *logChainSavedDiagnosis) supplementWorkerProviders(tx *gorm.DB, head *logChainDiagnosticPublication, r *LogChainRow) error {
	priorWitnesses := p.conflictWitnessRefs()
	if r.DiagnosticVersion != p.Version || !p.addLateWorkerProviders(r.diagnosticObservedProviders) {
		return nil
	}
	for _, ref := range priorWitnesses {
		if !slices.Contains(p.EvidenceRefs, ref) {
			return errors.New("provider supplement exceeds diagnostic evidence reference budget")
		}
	}
	body, err := p.publicationBody(true)
	if err != nil {
		return err
	}
	// Supplementing new comparison operands preserves the published verdict,
	// evaluation time, strength, version and expiration.
	return tx.Model(head).UpdateColumn("body", body).Error
}

func (r *LogChainRow) discardSavedDiagnosis() {
	source := logChainCloneDiagnosticFacts(r.diagnosticSourceFacts)
	source.savedErrorOwner = LogChainDiagnosticField{}
	maps.DeleteFunc(source.Fields, func(_ string, field LogChainDiagnosticField) bool {
		return field.Scope == "saved_diagnosis"
	})
	r.DiagnosticFacts, r.diagnosticSourceFacts = source, source
	r.DiagnosticVersion, r.DiagnosticSavedAt, r.DiagnosticConflict = "", 0, false
	r.diagnosticSavedProviders, r.Diagnosis, r.ProtocolFacts, r.FaultEvidence = nil, nil, nil, nil
}

func (p *logChainSavedDiagnosis) publicationBody(trimSupplementalRefs bool) (string, error) {
	for {
		body, err := json.Marshal(p)
		if err != nil {
			return "", err
		}
		if len(body) <= 8192 {
			return string(body), nil
		}
		// Metadata-only supplements put every retained operand and provider
		// origin first. Reclaim trailing context references only when needed.
		if !trimSupplementalRefs || len(p.EvidenceRefs) <= max(1, len(p.conflictWitnessRefs())) {
			break
		}
		last := p.EvidenceRefs[len(p.EvidenceRefs)-1]
		if p.workerProofReference(last) {
			break
		}
		p.EvidenceRefs = p.EvidenceRefs[:len(p.EvidenceRefs)-1]
	}
	return "", errors.New("diagnostic publication exceeds budget")
}

func applyLogChainSavedDiagnosis(r *LogChainRow, v logChainSavedDiagnosis) {
	r.Diagnosis = v.Diagnosis
	r.FaultEvidence = logChainRedactedFaultEvidence(*r, r.Diagnosis, nil, func(s string) string { return s })
	r.Fault, r.FaultConfidence = v.Fault, v.Confidence
	r.FaultReason, r.FaultWhy = v.Diagnosis.Reason, v.Diagnosis.Basis
	r.DiagnosticSavedAt = v.SavedAt
	r.DiagnosticVersion, r.DiagnosticConflict = v.Version, v.Conflict
	r.diagnosticSavedProviders = v.restorableWorkerProviders()
	f := logChainRowDiagnosticFacts(*r)
	v.restoreOperands(f)
	if r.diagnosticSourceFacts != nil {
		// In-memory prefix refreshes also bind against this source snapshot.
		source := logChainCloneDiagnosticFacts(r.diagnosticSourceFacts)
		v.restoreOperands(source)
		r.diagnosticSourceFacts = source
	}
	r.DiagnosticFacts = f
	r.ProtocolFacts = logChainProtocolFactsFromDiagnostic(f)
	if v.Protocol != nil {
		protocol := *v.Protocol
		if r.ProtocolFacts != nil && !protocol.Conflict && !r.ProtocolFacts.Conflict && !v.Conflict {
			protocol.UpstreamRequestID = r.ProtocolFacts.UpstreamRequestID
			if r.ProtocolFacts.RootEdgeHTTPStatus != "" {
				protocol.RootEdgeHTTPStatus = r.ProtocolFacts.RootEdgeHTTPStatus
				protocol.RootNewAPIHTTPStatus = r.ProtocolFacts.RootNewAPIHTTPStatus
			}
		}
		r.ProtocolFacts = &protocol
	}
}

func (p logChainSavedDiagnosis) restoreOperands(f *LogChainDiagnosticFacts) {
	f.savedErrorOwner = p.Fields["error_source"]
	for key, field := range p.Fields {
		if f.fieldMissing(key) || key == "error_source" && logChainErrorOwner(f.value(key)) == "unknown" {
			// Retained operands can veto a contradiction. value() excludes
			// them when establishing identity or deriving a new cause.
			field.Scope = "saved_diagnosis"
			f.Fields[key] = field
		}
	}
}

// One local IN query per page. Local cache failure must never discard source
// rows. The caller reports the error alongside the existing list.
func (m *Monitor) attachSavedLogChainDiagnoses(ctx context.Context, rows []LogChainRow) error {
	if m.storeDB == nil || len(rows) == 0 || len(m.cfg.CloudWatchEvidenceHMACKey) < 32 {
		return nil
	}
	refs := make([]string, 0, len(rows))
	for _, r := range rows {
		if ref := m.logChainDiagnosticReference(r); ref != "" {
			refs = append(refs, ref)
		}
	}
	if len(refs) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	var saved []logChainDiagnosticPublication
	if err := m.storeDB.WithContext(ctx).Where("reference IN ? AND expires_at>? AND rule_hash=? AND key_id=?", refs, time.Now().Unix(), logChainDiagnosticRuleHash(), m.cfg.CloudWatchEvidenceHMACKeyID).Find(&saved).Error; err != nil {
		return err
	}
	byRef := map[string]logChainDiagnosticPublication{}
	for _, p := range saved {
		byRef[p.Reference] = p
	}
	for i := range rows {
		r := &rows[i]
		p, ok := byRef[m.logChainDiagnosticReference(*r)]
		if !ok || r.diagnosticInputHash == "" || p.InputHash != r.diagnosticInputHash {
			continue
		}
		var v logChainSavedDiagnosis
		if len(p.Body) > 8192 || json.Unmarshal([]byte(p.Body), &v) != nil || v.Diagnosis == nil {
			continue
		}
		if r.Diagnosis != nil && r.Diagnosis.CauseKnown && !v.Diagnosis.CauseKnown && !v.Conflict {
			continue
		}
		// A current source-row refresh can already have produced the versioned
		// shared direct verdict. Do not let a retained pre-unification direct
		// diagnosis put its generic 402 wording back over that result. Richer
		// CloudWatch rules continue to apply because they use their own rule IDs.
		if r.FaultEvidence != nil && r.FaultEvidence.RuleID == logChainUnifiedDirectRuleID &&
			r.FaultEvidence.GovernanceEligible && v.Diagnosis != nil &&
			(strings.HasPrefix(v.Diagnosis.RuleID, "GG-DIRECT") ||
				(v.Diagnosis.RuleID == logChainUnifiedDirectRuleID && v.Diagnosis.Version != logChainUnifiedRuleVersion)) {
			continue
		}
		applyLogChainSavedDiagnosis(r, v)
	}
	return nil
}

// Stable row reference includes the database namespace without exposing a DSN.
func (m *Monitor) diagnosticSourceReference(r LogChainRow) string {
	return m.investigationDigest("logchain-diagnosis-v2", m.cfg.ProdDSN, strconv.FormatInt(r.ID, 10), strconv.FormatInt(r.CreatedAt, 10), r.RequestID)
}
