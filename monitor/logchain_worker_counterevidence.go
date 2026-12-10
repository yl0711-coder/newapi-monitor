package monitor

import (
	"maps"
	"slices"
	"strings"
)

// Keep the origins of the actual selected operands ahead of other bound
// events. An owner, timeout and delivery milestone may come from different
// events and each can be contradicted by a later complete observation.
func (p *logChainSavedDiagnosis) retainWorkerOperandRefs() {
	var origins []string
	for _, key := range slices.Sorted(maps.Keys(p.Fields)) {
		field := p.Fields[key]
		if !logChainTransferObservation(key) || field.workerRef == "" {
			continue
		}
		if p.OperandRefs == nil {
			p.OperandRefs = map[string]string{}
		}
		p.OperandRefs[key] = field.workerRef
		origins = append(origins, field.workerRef)
	}
	p.prioritizeEvidenceRefs(origins)
}

func (p logChainSavedDiagnosis) verifiedWorkerOperandRef(key string) string {
	ref := p.OperandRefs[key]
	if !p.Conflict && p.Diagnosis != nil && p.Diagnosis.CauseKnown && logChainTransferObservation(key) &&
		p.Fields[key].Scope == "request" && validSHA256Hex(ref) && slices.Contains(p.EvidenceRefs, ref) {
		return ref
	}
	return ""
}

func (p logChainSavedDiagnosis) workerOperandRefs() []string {
	var origins []string
	for _, key := range slices.Sorted(maps.Keys(p.OperandRefs)) {
		if ref := p.verifiedWorkerOperandRef(key); ref != "" {
			origins = append(origins, ref)
		}
	}
	return origins
}

// Compare the published owner to each complete observation. The source row
// itself can establish that owner when the publication has no Worker origin.
func (p logChainSavedDiagnosis) workerOwnerCounterRefs(r LogChainRow, evidence []cloudWatchStructuredEvidence) []string {
	if p.Conflict || p.Diagnosis == nil || !p.Diagnosis.CauseKnown || r.diagnosticAttemptAmbiguous || r.diagnosticSourceFacts == nil || r.DiagnosticVersion != p.Version {
		return nil
	}
	r.DiagnosticFacts = r.diagnosticSourceFacts
	attempt := r.DiagnosticFacts.value("attempt_id")
	if attempt == "" || r.RequestID == "" {
		return nil
	}
	owner := p.Fields["error_source"]
	prior := p.verifiedWorkerOperandRef("error_source")
	if prior == "" {
		sql := r.diagnosticSourceFacts.Fields["error_source"]
		if owner.Scope != "request" || sql.Scope != "request" || logChainErrorOwner(sql.Value) != owner.Value {
			return nil
		}
	}
	for _, e := range evidence {
		if e.Source != cwSourceWorkerNewAPI || e.EvidenceLevel != "exact" || !validSHA256Hex(e.EventRef) ||
			e.EventRef == prior || !r.diagnosticBoundRefs[e.EventRef] {
			continue
		}
		observation := logChainBoundAttemptObservation(r, e)
		if observation != nil && observation.value("attempt_id") == attempt && !observation.incompleteWorkerObservation() &&
			!observation.identityConflict() && logChainOwnersConflict(owner.Value, observation.value("error_source")) {
			if prior == "" {
				return []string{e.EventRef}
			}
			return []string{prior, e.EventRef}
		}
	}
	return nil
}

func (f *LogChainDiagnosticFacts) incompleteWorkerObservation() bool {
	return f.ParseFailed || f.Truncated || f.RequestIDsTruncated || strings.EqualFold(f.value("error_truncated"), "true")
}

// For a mixed batch, use the same attempt selection and phase normalization
// as the diagnosis, but test contradictions without borrowing a partial
// event's operands. The original source includes comparison-only saved facts.
func logChainCompleteWorkerCounterRefs(r LogChainRow, evidence []cloudWatchStructuredEvidence) map[string]bool {
	base := r.diagnosticSourceFacts
	if base == nil {
		return nil
	}
	r.DiagnosticFacts = base
	if base.incompleteWorkerObservation() {
		saved := &LogChainDiagnosticFacts{Fields: map[string]LogChainDiagnosticField{}, savedErrorOwner: base.savedErrorOwner}
		for key, field := range base.Fields {
			if field.Scope == "saved_diagnosis" {
				saved.Fields[key] = field
			}
		}
		base = saved
	}
	refs := map[string]bool{}
	type observation struct {
		ref   string
		facts *LogChainDiagnosticFacts
	}
	var complete []observation
	peerRefs := r.peerWorkerProviderRefs()
	for _, e := range evidence {
		if e.Source != cwSourceWorkerNewAPI || e.EvidenceLevel != "exact" || !r.diagnosticBoundRefs[e.EventRef] {
			continue
		}
		extra := logChainBoundAttemptObservation(r, e)
		if extra == nil || extra.incompleteWorkerObservation() {
			continue
		}
		if slices.Contains(peerRefs, e.EventRef) || r.diagnosticProviderConflictRefs[e.EventRef] || logChainMergeCounterSignals(logChainCloneDiagnosticFacts(base), extra) {
			refs[e.EventRef] = true
		} else {
			complete = append(complete, observation{e.EventRef, extra})
		}
	}
	if len(refs) > 0 || len(complete) < 2 {
		return refs
	}
	// A conflict can depend on multiple complete observations. Replay in stable
	// order, then discard any reference the conflict does not depend on.
	slices.SortFunc(complete, func(a, b observation) int { return strings.Compare(a.ref, b.ref) })
	combined := logChainCloneDiagnosticFacts(base)
	for i, e := range complete {
		if !logChainMergeCounterSignals(combined, e.facts) {
			continue
		}
		witness := complete[:i+1]
		for j := len(witness) - 2; j >= 0; j-- {
			trial := logChainCloneDiagnosticFacts(base)
			for k, item := range witness {
				if k != j && logChainMergeCounterSignals(trial, item.facts) {
					witness = slices.Delete(witness, j, j+1)
					break
				}
			}
		}
		for _, item := range witness {
			refs[item.ref] = true
		}
		return refs
	}
	return nil
}

func logChainMergeCounterSignals(f, extra *LogChainDiagnosticFacts) bool {
	f.mergeProtocolValues(extra)
	for key, field := range extra.Fields {
		if logChainTransferObservation(key) {
			f.mergeField(key, field)
		}
	}
	return f.SignalConflict || logChainSavedOwnerConflict(f, extra) || f.transferMilestonesConflict() || logChainConflictingTerminals(f)
}
