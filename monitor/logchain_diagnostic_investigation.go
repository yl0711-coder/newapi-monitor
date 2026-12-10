package monitor

import (
	"strconv"
	"strings"

	"github.com/yl0711-coder/newapi-monitor/internal/observability"
)

func (m *Monitor) customerDiagnosticEvidenceParser(allowSensitive bool) (*cloudWatchEvidenceParser, error) {
	p, err := m.cloudWatchEvidenceParser(allowSensitive)
	if err == nil {
		p.customerDiagnostics = true
	}
	return p, err
}

// Administrator-only result projection. Versioned observability responses
// retain no raw SQL rows or request IDs; this reference binds a correction to
// exactly one list row, including its request identity and occurrence time.
type logChainRequestDiagnosis struct {
	Reference       string                   `json:"ref"`
	Diagnosis       *LogChainDiagnosis       `json:"diagnosis"`
	FaultEvidence   *logChainFaultEvidence   `json:"fault_evidence,omitempty"`
	ProtocolFacts   *LogChainProtocolFacts   `json:"protocol_facts,omitempty"`
	DiagnosticFacts *LogChainDiagnosticFacts `json:"diagnostic_facts"`
	Fault           string                   `json:"fault"`
	FaultReason     string                   `json:"fault_reason"`
	FaultConfidence string                   `json:"fault_confidence"`
	FaultWhy        string                   `json:"fault_why"`
	SavedAt         int64                    `json:"diagnostic_saved_at,omitempty"`
	Version         string                   `json:"diagnostic_version,omitempty"`
	Conflict        bool                     `json:"diagnostic_conflict,omitempty"`
}

func logChainRedactedFaultEvidence(r LogChainRow, d *LogChainDiagnosis, e *logChainFaultEvidence, redact func(string) string) *logChainFaultEvidence {
	var out logChainFaultEvidence
	if e != nil {
		out = *e
	} else if d != nil && d.FaultClass != "" {
		out = logChainFaultEvidence{SchemaVersion: d.SchemaVersion, RuleVersion: d.Version,
			FaultClass: observability.FaultClass(d.FaultClass), EvidenceLevel: observability.EvidenceLevel(d.EvidenceLevel),
			Responsibility: IncidentResponsibility(d.ResponsibilityCode), RequestID: d.RequestID,
			Variant:   d.Variant,
			AttemptID: d.AttemptID, RetryAttempt: d.RetryAttempt, ChannelID: d.ChannelID,
			UpstreamStatus: d.UpstreamStatus, ErrorCode: d.ErrorCode, ErrorType: d.ErrorType,
			ErrorSource: d.ErrorSource, FailureStage: d.FailureStage, TransportError: d.TransportError,
			CancelSource: d.CancelSource, EventType: d.EventType, EvidenceSchema: d.EvidenceSchema,
			ErrorOriginalBytes: d.ErrorOriginalBytes, ErrorTruncated: d.ErrorTruncated,
			Conflict: d.Conflict, ConflictReason: d.ConflictReason, RuleID: d.RuleID, Reason: d.Reason, Basis: d.Basis}
		for _, item := range d.Missing {
			out.Missing = append(out.Missing, item.Field)
		}
	} else {
		return nil
	}
	out.RequestID = ""
	out.AttemptID = ""
	out.RetryAttempt = redact(out.RetryAttempt)
	out.UpstreamRequestID = ""
	out.UpstreamHost = redact(out.UpstreamHost)
	out.ForwardPath = redact(out.ForwardPath)
	out.RequestMethod = redact(out.RequestMethod)
	out.ErrorSource = redact(out.ErrorSource)
	out.ErrorCode, out.ErrorType = redact(out.ErrorCode), redact(out.ErrorType)
	out.Source, out.EventType, out.EvidenceSchema = redact(out.Source), redact(out.EventType), redact(out.EvidenceSchema)
	out.FailureStage = logChainTransportOperand(out.FailureStage)
	out.TransportError = logChainTransportOperand(out.TransportError)
	out.CancelSource = logChainTransportOperand(out.CancelSource)
	out.Reason = redact(out.Reason)
	out.Basis = redact(out.Basis)
	out.ConflictReason = redact(out.ConflictReason)
	out.Missing = append([]string(nil), out.Missing...)
	return &out
}

func (m *Monitor) logChainDiagnosticReference(r LogChainRow) string {
	if r.RequestID == "" || len(m.cfg.CloudWatchEvidenceHMACKey) < 32 {
		return ""
	}
	return m.diagnosticSourceReference(r)
}

func (m *Monitor) logChainRequestDiagnoses(rows []LogChainRow, redact func(string) string) []logChainRequestDiagnosis {
	var out []logChainRequestDiagnosis
	for _, r := range rows {
		ref := m.logChainDiagnosticReference(r)
		if ref == "" || r.Diagnosis == nil {
			continue
		}
		d := logChainSafeDiagnosis(r.Diagnosis, redact)
		f := logChainSafeDiagnosticFacts(logChainRowDiagnosticFacts(r), redact)
		var protocol *LogChainProtocolFacts
		if r.ProtocolFacts != nil {
			snapshot := *r.ProtocolFacts
			snapshot.UpstreamRequestID = ""
			snapshot.UpstreamErrorCode, snapshot.UpstreamErrorType = redact(snapshot.UpstreamErrorCode), redact(snapshot.UpstreamErrorType)
			snapshot.ResponseStatusSource, snapshot.LayerStatuses = redact(snapshot.ResponseStatusSource), redact(snapshot.LayerStatuses)
			snapshot.StreamEndReason = logChainRedactedOperand("stream_end_reason", snapshot.StreamEndReason, redact)
			protocol = &snapshot
		}
		out = append(out, logChainRequestDiagnosis{Reference: ref, Diagnosis: d, FaultEvidence: logChainRedactedFaultEvidence(r, d, r.FaultEvidence, redact), ProtocolFacts: protocol,
			DiagnosticFacts: f, Fault: r.Fault, FaultReason: redact(r.FaultReason),
			FaultConfidence: r.FaultConfidence, FaultWhy: redact(r.FaultWhy), SavedAt: r.DiagnosticSavedAt, Version: r.DiagnosticVersion, Conflict: r.DiagnosticConflict})
	}
	return out
}

func logChainDiagnosticNeedsSource(rows []LogChainRow, requestID string, source cloudWatchLogSourceID) bool {
	found := false
	for _, r := range rows {
		if r.RequestID != requestID {
			continue
		}
		found = true
		if r.Diagnosis == nil {
			return true
		}
		for _, missing := range r.Diagnosis.Missing {
			for _, candidate := range logChainDiagnosticFieldSources(missing.Field) {
				if source == candidate {
					return true
				}
			}
		}
	}
	return !found
}

// Request equality is necessary but not sufficient when an ID has retries.
// Only explicit attempt/provider identity may bridge overlapping attempts.
func (m *Monitor) rediagnoseInvestigationRequests(result *logChainInvestigationResult) {
	roots := logChainIndexRoots(result.Requests)
	rows := append([]LogChainRow(nil), result.Requests...)
	evidence := flattenInvestigationEvidence(result.Evidence)
	for i := range rows {
		m.rediagnoseInvestigationRow(&rows[i], rows, roots[rows[i].RequestID], result, evidence)
	}
	result.Requests = rows
}

// logChainPutBoundNginxFields records the request-scoped Nginx operands of an
// access event already bound to this row.
func logChainPutBoundNginxFields(f *LogChainDiagnosticFacts, e cloudWatchStructuredEvidence) {
	f.put("request_path", e.Route, "cloudwatch:nginx", e.EventMS/1000, "request")
	f.put("request_method", e.Method, "cloudwatch:nginx", e.EventMS/1000, "request")
	for key, value := range map[string]*int64{"request_length": e.RequestLength, "connect_ms": e.ConnectMS, "first_byte_ms": e.HeaderMS, "total_ms": e.RequestMS} {
		if value != nil {
			f.put("nginx_"+key, strconv.FormatInt(*value, 10), "cloudwatch:nginx:"+key, e.EventMS/1000, "request")
			if key != "first_byte_ms" {
				f.put(key, strconv.FormatInt(*value, 10), "cloudwatch:nginx:"+key, e.EventMS/1000, "request")
			}
		}
	}
}

// mergeBoundedErrors appends unseen errors, keeping at most 64 and marking
// the facts truncated when more were dropped.
func (f *LogChainDiagnosticFacts) mergeBoundedErrors(extra []LogChainDiagnosticError) {
	seen := map[LogChainDiagnosticError]bool{}
	for _, existing := range f.Errors {
		seen[existing] = true
	}
	for _, next := range extra {
		if seen[next] {
			continue
		}
		if len(f.Errors) >= 64 {
			f.Truncated = true
			break
		}
		f.Errors = append(f.Errors, next)
		seen[next] = true
	}
}

func (m *Monitor) rediagnoseInvestigationRow(r *LogChainRow, rows []LogChainRow, root logChainRootRows, result *logChainInvestigationResult, evidence []cloudWatchStructuredEvidence) {
	r.diagnosticBoundRefs = map[string]bool{}
	r.diagnosticObservedProviders = nil
	r.diagnosticProviderConflictRefs = nil
	r.diagnosticCounterRefs = nil
	r.diagnosticAttemptAmbiguous = result.CandidateTruncated
	for _, peer := range rows {
		if peer.ID == r.ID || peer.RequestID != r.RequestID || peer.ChannelID != r.ChannelID {
			continue
		}
		if peer.CreatedAt-2 <= r.CreatedAt+r.UseTime+2 && r.CreatedAt-2 <= peer.CreatedAt+peer.UseTime+2 {
			a, b := logChainRowDiagnosticFacts(*r).value("attempt_id"), logChainRowDiagnosticFacts(peer).value("attempt_id")
			if a == "" || b == "" || a == b {
				r.diagnosticAttemptAmbiguous = true
			}
		}
	}
	if r.diagnosticInputHash == "" {
		r.diagnosticInputHash = m.logChainDiagnosticInput(*r, "")
	}
	// Prefix publications and the final pass can reuse an already enriched
	// row. Bind each candidate to the original row, including on replay.
	if r.diagnosticSourceFacts == nil {
		r.diagnosticSourceFacts = logChainRowDiagnosticFacts(*r)
	}
	sourceFacts := r.diagnosticSourceFacts
	r.DiagnosticFacts = sourceFacts
	f := logChainCloneDiagnosticFacts(sourceFacts)
	ref := m.investigationDigest("oneapi-request-id", r.RequestID)
	customerConflict := false
	rootConflict := false
	for _, e := range evidence {
		if e.WorkerRootConflict {
			if e.HMACKeyID == m.cfg.CloudWatchEvidenceHMACKeyID && e.conflictingWorkerRootMentions(r.RequestID) &&
				sourceFacts.value("attempt_id") != "" && sourceFacts.value("attempt_id") == e.Diagnostic.value("attempt_id") &&
				!logChainWorkerCustomerMismatch(r.UserID, e, e.Diagnostic) {
				rootConflict = true
			}
			continue
		}
		complete := false
		for _, status := range result.SourceStatus {
			complete = complete || status.Source == e.Source && investigationSourceComplete(status)
		}
		bound, conflict := logChainDiagnosticBinding(*r, sourceFacts, e, evidence, ref, m.cfg.CloudWatchEvidenceHMACKeyID, root.count, complete)
		customerConflict = customerConflict || conflict
		if e.Kind == cwEvidenceNginxAccess && r.RequestID != "" && !root.customerConflict && !logChainWorkerCustomerMismatch(r.UserID, e, e.Diagnostic) && !conflict && !sourceFacts.identityConflict() && complete && e.Status != nil && e.EvidenceLevel == "exact" &&
			e.OneAPIIDHMAC == ref && e.HMACKeyID == m.cfg.CloudWatchEvidenceHMACKeyID && logChainUniqueDiagnosticNginx(evidence, ref, e.HMACKeyID) {
			newAPI := 0
			if len(e.UpstreamStatuses) == 1 {
				newAPI = e.UpstreamStatuses[0]
			}
			logChainRecordRootIngress(f, *e.Status, newAPI, e.EventMS/1000)
			r.RootEdgeEvidence = logChainNginxEventEdge(e, r.RootEdgeEvidence)
			r.EdgeEvidenceMode = "verified"
		}
		if r.RequestID == "" || !bound {
			continue
		}
		if e.EventRef != "" {
			r.diagnosticBoundRefs[e.EventRef] = true
		}
		if e.Kind == cwEvidenceNginxAccess {
			logChainPutBoundNginxFields(f, e)
			logChainApplyDiagnosticEntry(r, f, e)
		}
		extra := logChainBoundAttemptObservation(*r, e)
		if extra == nil {
			continue
		}
		f.SignalConflict = f.SignalConflict || logChainSavedOwnerConflict(sourceFacts, extra)
		if m.observeWorkerProviders(r, e, extra) {
			f.retainedProviderConflict = true
			f.SignalConflict = true
		}
		f.mergeBoundedErrors(extra.Errors)
		f.mergeRequestIDs(extra)
		f.mergeProtocolValues(extra)
		f.Truncated = f.Truncated || extra.Truncated || strings.EqualFold(extra.value("error_truncated"), "true")
		completeWorker := e.Source == cwSourceWorkerNewAPI && e.EvidenceLevel == "exact" && validSHA256Hex(e.EventRef) && !extra.incompleteWorkerObservation()
		for key, v := range extra.Fields {
			if completeWorker && logChainTransferObservation(key) {
				v.workerRef = e.EventRef
			}
			f.mergeField(key, v)
		}
		f.resolveRequestIDs(r.RequestID)
	}
	f.CustomerIdentityConflict = f.CustomerIdentityConflict || customerConflict
	if f.incompleteWorkerObservation() && !r.diagnosticAttemptAmbiguous {
		r.diagnosticCounterRefs = logChainCompleteWorkerCounterRefs(*r, evidence)
		// A parse failure elsewhere in the batch does not invalidate an
		// independently verified source/Worker or within-Worker conflict.
		_, direct := logChainDirectProviderWitnesses(*r, f, evidence)
		for _, ref := range direct {
			if r.diagnosticCounterRefs == nil {
				r.diagnosticCounterRefs = map[string]bool{}
			}
			r.diagnosticCounterRefs[ref] = true
		}
		f.SignalConflict = f.SignalConflict || len(r.diagnosticCounterRefs) > 0
	}
	r.DiagnosticFacts = f
	logChainApplyWorkerInvestigationFault(r, f, rootConflict, evidence)
	logChainDiagnosticAcquisitionResult(r, evidence, result.SourceStatus, ref, m.cfg.CloudWatchEvidenceHMACKeyID, root.count)
}

// Call only after binding the event to the immutable source row.
func logChainBoundAttemptObservation(r LogChainRow, e cloudWatchStructuredEvidence) *LogChainDiagnosticFacts {
	if e.Diagnostic == nil {
		return nil
	}
	extra := logChainCloneDiagnosticFacts(e.Diagnostic)
	phase := extra.value("worker_event_phase")
	if extra.value("diagnostic_log_role") == "upstream_response" {
		extra.put("response_binding", "validated_request_attempt", "monitor:diagnostic_binding:"+e.EventRef, e.EventMS/1000, "request")
	}
	if len(extra.Attempts) > 0 {
		selected, ok := logChainWorkerPolicyAttempt(r, extra)
		if !ok {
			return nil
		}
		// The phase of a root policy applies only to its explicitly named attempt.
		if extra.value("attempt_id") != selected.value("attempt_id") {
			phase = ""
		}
		extra = selected
	}
	extra.retainAttemptObservations(phase)
	extra.resolveRequestIDs(r.RequestID)
	return extra
}

func logChainApplyWorkerInvestigationFault(r *LogChainRow, f *LogChainDiagnosticFacts, rootConflict bool, evidence []cloudWatchStructuredEvidence) {
	next := logChainAttributeFaultWithEvidence(*r, r.AnomalyTags)
	// A later event can disprove a retained cause without repeating the old
	// timeout or supplying enough fields for a new diagnosis of its own.
	if (next.Diagnosis == nil || next.Diagnosis.CauseKnown) && len(r.diagnosticBoundRefs) > 0 &&
		f.value("attempt_id") != "" && (f.SignalConflict || f.transferMilestonesConflict() || f.explicitAttemptIDConflict()) {
		const reason = "同次尝试的诊断证据互相矛盾，当前责任待判"
		d := logChainAttemptOutcome(*r, f, observability.FaultTelemetryGap, "evidence_gap", reason, "同次尝试证据核对", RespInsufficientEvidence, false)
		d.Conflict, d.ConflictReason = true, reason
		next = logChainAttachUnifiedFault(*r, logChainDiagnosisFault(d))
	}
	r.diagnosticRetainedHead = false
	if r.DiagnosticSavedAt > 0 && r.Diagnosis != nil && r.Diagnosis.CauseKnown && (next.Diagnosis == nil || !next.Diagnosis.CauseKnown) {
		keep := !f.identityConflict() && (next.Unified == nil || !next.Unified.Conflict)
		if f.incompleteWorkerObservation() {
			candidate := *r
			candidate.Diagnosis = next.Diagnosis
			keep = next.Diagnosis == nil || !logChainPublicationConflict(candidate, f, evidence)
		}
		if keep {
			next = logChainFault{Fault: r.Fault, Confidence: r.FaultConfidence, Why: r.FaultWhy, Reason: r.FaultReason, Diagnosis: r.Diagnosis, Unified: r.FaultEvidence}
			r.diagnosticRetainedHead = true
		}
	}
	if rootConflict && (next.Diagnosis == nil || !next.Diagnosis.CauseKnown) && !f.CustomerIdentityConflict {
		d := logChainAttemptOutcome(*r, f, observability.FaultTelemetryGap, "evidence_gap", workerRootConflictReason, "Worker 根请求身份校验", RespInsufficientEvidence, false, "consistent_worker_root")
		d.Conflict, d.ConflictReason = true, workerRootConflictReason
		next = logChainAttachUnifiedFault(*r, logChainDiagnosisFault(d))
	}
	logChainApplyFault(r, next)
	if rootConflict && r.Diagnosis != nil && !r.Diagnosis.CauseKnown {
		if r.ProtocolFacts == nil {
			r.ProtocolFacts = &LogChainProtocolFacts{}
		}
		r.ProtocolFacts.IdentityConflict = true
		r.ProtocolFacts.Conflict = true
	}

}

// Used only to explain an excluded event. Neither candidate ID is a join key.
func (e cloudWatchStructuredEvidence) conflictingWorkerRootMentions(root string) bool {
	if !e.WorkerRootConflict || root == "" || e.Diagnostic == nil {
		return false
	}
	for _, id := range e.Diagnostic.RequestIDs {
		if id.Owner == "platform" && id.Value == root {
			return true
		}
	}
	return false
}

// Worker events can refine a row only when the root and attempt both match.
// A root-scoped access event supplies ingress observations, never vendor status.
func logChainDiagnosticEvidenceBound(r LogChainRow, f *LogChainDiagnosticFacts, e cloudWatchStructuredEvidence, evidence []cloudWatchStructuredEvidence, ref, keyID string, requestRows int, sourceComplete bool) bool {
	bound, _ := logChainDiagnosticBinding(r, f, e, evidence, ref, keyID, requestRows, sourceComplete)
	return bound
}

func logChainDiagnosticBinding(r LogChainRow, f *LogChainDiagnosticFacts, e cloudWatchStructuredEvidence, evidence []cloudWatchStructuredEvidence, ref, keyID string, requestRows int, sourceComplete bool) (bound, customerConflict bool) {
	if ref == "" || e.WorkerRootConflict || e.EvidenceLevel != "exact" || e.OneAPIIDHMAC != ref || e.HMACKeyID != keyID || f == nil || f.identityConflict() {
		return false, false
	}
	if e.Kind == cwEvidenceNginxAccess {
		attempt := f.value("attempt_id")
		if attempt == "" || attempt != e.Diagnostic.value("attempt_id") || !sourceComplete || r.diagnosticAttemptAmbiguous ||
			len(e.UpstreamStatuses) > 1 || logChainEvidenceHasMultipleAttempts([]cloudWatchStructuredEvidence{e}, ref) || !logChainUniqueDiagnosticNginx(evidence, ref, keyID) {
			return false, false
		}
		// A root HMAC, an overlapping timestamp and one visible row cannot
		// identify a NewAPI retry. Require the same explicit identity as a
		// Worker event before exposing an access event to attempt attribution.
	}
	if e.Diagnostic == nil {
		return false, false
	}
	extra := logChainCloneDiagnosticFacts(e.Diagnostic)
	if len(extra.Attempts) != 0 {
		r.DiagnosticFacts = f
		var ok bool
		if extra, ok = logChainWorkerPolicyAttempt(r, extra); !ok {
			return false, false
		}
	}
	if channel := extra.value("attempt_channel_id"); r.ChannelID > 0 && channel != "" && channel != strconv.FormatInt(r.ChannelID, 10) {
		return false, false
	}
	if a, b := f.value("retry_attempt"), extra.value("retry_attempt"); a != "" && b != "" && a != b {
		return false, false
	}
	attempt := f.value("attempt_id")
	if attempt == "" || attempt != extra.value("attempt_id") {
		return false, false
	}
	// Missing customer identity adds no linkage. A positive, conflicting
	// identity vetoes even an exact root/attempt pair; discard the event.
	if logChainWorkerCustomerMismatch(r.UserID, e, extra) {
		return false, true
	}
	extra.resolveRequestIDs(r.RequestID)
	if _, conflict := logChainDiagnosticIdentityRelation(f, extra); conflict && !extra.explicitAttemptIDConflict() {
		if e.Source != cwSourceWorkerNewAPI || extra.identityConflict() {
			return false, false
		}
		// The root and attempt agree. An explicit provider mismatch between
		// SQL and the Worker is evidence against attributing this attempt.
		combined := logChainCloneDiagnosticFacts(f)
		combined.mergeRequestIDs(extra)
		combined.resolveRequestIDs(r.RequestID)
		return combined.explicitAttemptIDConflict(), false
	}
	return true, false
}

func logChainWorkerCustomerMismatch(user int64, e cloudWatchStructuredEvidence, attemptFacts *LogChainDiagnosticFacts) bool {
	if user <= 0 {
		return false
	}
	observed := parseInt64(attemptFacts.value("attempt_user_id"))
	return observed > 0 && user != observed || e.UserID != nil && *e.UserID > 0 && user != *e.UserID
}

func logChainEvidenceHasMultipleAttempts(evidence []cloudWatchStructuredEvidence, ref string) bool {
	ids := map[string]bool{}
	providers := map[string]map[string]bool{}
	errors := map[string]bool{}
	channels, statuses := map[string]bool{}, map[int]bool{}
	for _, e := range evidence {
		if e.OneAPIIDHMAC != ref || e.EvidenceLevel != "exact" || e.Diagnostic == nil {
			continue
		}
		f := logChainCloneDiagnosticFacts(e.Diagnostic)
		f.resolveRequestIDs("")
		if f.identityConflict() {
			return true
		}
		if a := f.value("attempt_id"); a != "" {
			ids["attempt:"+a] = true
		}
		if channel := f.value("attempt_channel_id"); channel != "" {
			channels[channel] = true
		}
		if len(f.Attempts) > 1 {
			return true
		}
		for _, id := range f.RequestIDs {
			if id.Status == "bound" && id.Owner != "platform" {
				if providers[id.Owner] == nil {
					providers[id.Owner] = map[string]bool{}
				}
				providers[id.Owner][id.Value] = true
			}
		}
		// Do not count the two identity namespaces as different attempts.
		var messages []string
		for _, er := range e.Diagnostic.Errors {
			if status, wrapper := logChainDiagnosticGenericWrapper(er.Message); wrapper {
				statuses[status] = true
				continue
			}
			if er.Status > 0 {
				statuses[er.Status] = true
			}
			if signature := logChainDiagnosticAttemptError(er); signature != "" {
				messages = append(messages, signature)
			}
		}
		if len(messages) > 0 {
			errors[strings.Join(messages, "\n")] = true
		}
	}
	if len(ids) > 1 || len(channels) > 1 || len(statuses) > 1 {
		return true
	}
	for _, values := range providers {
		if len(values) > 1 {
			return true
		}
	}
	// Without attempt IDs, two distinct error responses cannot safely be
	// collapsed into one retry, even when their timestamps are adjacent.
	return len(ids) == 0 && len(providers) == 0 && len(errors) > 1
}

func logChainUniqueDiagnosticNginx(evidence []cloudWatchStructuredEvidence, ref, keyID string) bool {
	seen := map[string]bool{}
	for _, e := range evidence {
		if e.Kind != cwEvidenceNginxAccess || e.OneAPIIDHMAC != ref || e.HMACKeyID != keyID || e.EvidenceLevel != "exact" {
			continue
		}
		key := e.EventRef
		if key == "" {
			key = strconv.FormatInt(e.EventMS, 10)
			if e.Status != nil {
				key += ":" + strconv.Itoa(*e.Status)
			}
		}
		seen[key] = true
	}
	return len(seen) == 1
}

func logChainDiagnosticInvestigationSummary(rows []LogChainRow, evidence []cloudWatchStructuredEvidence, in logChainInvestigationInput) (logChainInvestigationSummary, bool) {
	var diagnosed []LogChainRow
	for _, r := range rows {
		if in.SourceLogID > 0 && (r.ID != in.SourceLogID || r.DiagnosticRef != "" && r.DiagnosticRef != in.DiagnosticRef) {
			continue
		}
		if in.NewAPIRequestID != "" && r.RequestID != in.NewAPIRequestID {
			continue
		}
		if in.CloudFrontRequestID != "" && in.NewAPIRequestID == "" {
			continue
		}
		if r.Diagnosis != nil {
			diagnosed = append(diagnosed, r)
		}
	}
	if len(diagnosed) == 0 {
		if in.SourceLogID > 0 {
			return logChainInvestigationSummary{Classification: "request_diagnosis", EvidenceLevel: "unavailable", Conclusion: "当前源日志尚无可用的行级错误结论；同根请求的其他尝试仅作上下文", CustomerImpact: "single_request"}, true
		}
		// SQL unavailability must not hide a specific error from an exact
		// application event. Diagnose each event separately, never merge retries.
		seen := map[string]bool{}
		rootConflict := false
		for _, e := range evidence {
			if e.WorkerRootConflict {
				rootConflict = rootConflict || e.conflictingWorkerRootMentions(in.NewAPIRequestID) && !logChainWorkerCustomerMismatch(in.UserID, e, e.Diagnostic)
				continue
			}
			if in.NewAPIRequestID == "" || e.OneAPIRequestID != in.NewAPIRequestID || e.EvidenceLevel != "exact" || e.Diagnostic == nil || len(e.Diagnostic.Errors) == 0 {
				continue
			}
			if logChainWorkerCustomerMismatch(in.UserID, e, e.Diagnostic) {
				continue
			}
			r := LogChainRow{Type: 5, RequestID: in.NewAPIRequestID, CreatedAt: e.EventMS / 1000, DiagnosticFacts: e.Diagnostic}
			if r.Diagnosis = logChainDiagnose(r); r.Diagnosis == nil {
				continue
			}
			key := r.Diagnosis.Reason + "\x00" + r.Diagnosis.Responsibility
			if !seen[key] {
				diagnosed = append(diagnosed, r)
				seen[key] = true
			}
		}
		if len(diagnosed) == 0 {
			if rootConflict {
				return logChainInvestigationSummary{Classification: "request_diagnosis", Conclusion: workerRootConflictReason, EvidenceLevel: "unavailable", CustomerImpact: "single_request"}, true
			}
			return logChainInvestigationSummary{}, false
		}
	}
	s := logChainInvestigationSummary{Classification: "request_diagnosis", EvidenceLevel: "exact", CustomerImpact: "single_request"}
	if len(diagnosed) == 1 {
		s.Diagnosis = diagnosed[0].Diagnosis
		if diagnosed[0].DiagnosticFacts != nil && diagnosed[0].DiagnosticFacts.CustomerIdentityConflict || diagnosed[0].ProtocolFacts != nil && diagnosed[0].ProtocolFacts.IdentityConflict {
			s.EvidenceLevel = "unavailable"
		}
		s.Conclusion = s.Diagnosis.Reason + "；责任方：" + s.Diagnosis.Responsibility
		return s, true
	}
	var notes []string
	for _, r := range diagnosed {
		if len(notes) >= 5 {
			break
		}
		label := "日志 " + strconv.FormatInt(r.ID, 10)
		if r.ID == 0 {
			label = "应用错误事件"
		}
		notes = append(notes, label+"："+r.Diagnosis.Reason+"（"+r.Diagnosis.Responsibility+"）")
	}
	s.Conclusion = "分别诊断各条请求/重试记录：" + strings.Join(notes, "；")
	s.CustomerImpact = "multiple_candidates"
	return s, true
}
