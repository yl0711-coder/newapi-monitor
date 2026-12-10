package monitor

import (
	"crypto/hmac"
	"encoding/json"
	"maps"
	"slices"
)

// SQLite-only comparison operands. Neither digest is an upstream identity
// or a lookup key. Ref identifies the exact, redacted Worker observation.
type logChainProviderProof struct {
	Digest          string `json:"digest"`
	Ref             string `json:"ref"`
	peerRef         string // another bound value in this batch
	savedCounterRef string // first bound event contradicting the saved value
}

var logChainProviderOwners = [...]string{"model_provider", "upstream_relay", "upstream"}

func (m *Monitor) workerProviderScope(r *LogChainRow, attempt, owner string) string {
	scope, _ := json.Marshal([4]string{r.diagnosticInputHash, r.RequestID, attempt, owner})
	return m.investigationDigest("logchain-worker-provider-scope-v1", string(scope))
}

func (m *Monitor) observeWorkerProviders(r *LogChainRow, e cloudWatchStructuredEvidence, extra *LogChainDiagnosticFacts) bool {
	if e.Source != cwSourceWorkerNewAPI || e.EvidenceLevel != "exact" || !validSHA256Hex(e.EventRef) || !r.diagnosticBoundRefs[e.EventRef] ||
		extra.incompleteWorkerObservation() ||
		r.diagnosticAttemptAmbiguous || r.diagnosticInputHash == "" || len(m.cfg.CloudWatchEvidenceHMACKey) < 32 {
		return false
	}
	attempt := extra.value("attempt_id")
	if attempt == "" || attempt != r.diagnosticSourceFacts.value("attempt_id") || r.RequestID == "" {
		return false
	}
	if logChainFaultAttemptConflict(extra) || logChainAttemptChannelConflict(*r, extra) || e.Diagnostic.explicitPolicyRouteConflict(*r) ||
		extra.identityConflict() && (extra.unscopedWorkerIdentityConflict() || !extra.explicitProviderDisagreement(attempt)) {
		return false
	}
	conflict := false
	for _, id := range extra.RequestIDs {
		if !id.Explicit || id.Status != "bound" || id.AttemptID != attempt || id.Value == "" {
			continue
		}
		if !slices.Contains(logChainProviderOwners[:], id.Owner) {
			continue
		}
		// Encode the components independently even if a source string contains
		// a delimiter. Another input, root, attempt or namespace cannot compare.
		key := m.workerProviderScope(r, attempt, id.Owner)
		value := m.investigationDigest("logchain-worker-provider-value-v1", key, id.Value)
		if r.diagnosticObservedProviders == nil {
			r.diagnosticObservedProviders = map[string]logChainProviderProof{}
		}
		first, seen := r.diagnosticObservedProviders[key]
		if !seen {
			r.diagnosticObservedProviders[key] = logChainProviderProof{Digest: value, Ref: e.EventRef}
		} else if first.Ref != e.EventRef && !hmac.Equal([]byte(first.Digest), []byte(value)) {
			conflict = true
			if first.peerRef == "" {
				first.peerRef = e.EventRef
				r.diagnosticObservedProviders[key] = first
			}
		}
		if old, ok := r.diagnosticSavedProviders[key]; ok && !hmac.Equal([]byte(old.Digest), []byte(value)) {
			conflict = true
			proof := r.diagnosticObservedProviders[key]
			if proof.savedCounterRef != "" {
				continue
			}
			proof.savedCounterRef = e.EventRef
			r.diagnosticObservedProviders[key] = proof
			if r.diagnosticProviderConflictRefs == nil {
				r.diagnosticProviderConflictRefs = map[string]bool{}
			}
			r.diagnosticProviderConflictRefs[old.Ref] = true
			r.diagnosticProviderConflictRefs[e.EventRef] = true
		}
	}
	return conflict
}

// Each pair independently disproves a single provider identity. Keep both
// events even if neutral observations exhausted the ordinary reference budget.
func (r LogChainRow) peerWorkerProviderRefs() []string {
	var refs []string
	for _, scope := range slices.Sorted(maps.Keys(r.diagnosticObservedProviders)) {
		proof := r.diagnosticObservedProviders[scope]
		if proof.peerRef != "" {
			refs = append(refs, proof.Ref, proof.peerRef)
		}
	}
	return refs
}

func (r LogChainRow) currentProviderCounterRefs() []string {
	refs := r.peerWorkerProviderRefs()
	for _, scope := range slices.Sorted(maps.Keys(r.diagnosticObservedProviders)) {
		if ref := r.diagnosticObservedProviders[scope].savedCounterRef; ref != "" {
			refs = append(refs, ref)
		}
	}
	return refs
}

// Use the same witnesses to order stored references and to decide whether
// an earlier-started task disproves a newer verdict on the exact same input.
func (r LogChainRow) providerWitnessRefs(f *LogChainDiagnosticFacts, evidence []cloudWatchStructuredEvidence) []string {
	_, direct := logChainDirectProviderWitnesses(r, f, evidence)
	return append(r.currentProviderCounterRefs(), direct...)
}

// A retained prefix can contain both different values in the same record.
// Comparing different records also requires both records to be complete:
// the merged request-ID list no longer identifies which input was partial.
func logChainDirectProviderWitnesses(r LogChainRow, merged *LogChainDiagnosticFacts, evidence []cloudWatchStructuredEvidence) (sourceConflict bool, refs []string) {
	return logChainDirectProviderWitnessesIn(r, merged, evidence, "")
}

func logChainDirectProviderWitnessesIn(r LogChainRow, merged *LogChainDiagnosticFacts, evidence []cloudWatchStructuredEvidence, owner string) (sourceConflict bool, refs []string) {
	attempt := merged.value("attempt_id")
	// Candidate truncation can discard both operands from the merged list;
	// the original bound Worker still has its own complete observations.
	if attempt == "" || (!merged.RequestIDsTruncated && !merged.explicitProviderDisagreementIn(attempt, owner)) {
		return false, nil
	}
	source := r.diagnosticSourceFacts
	if source == nil && len(r.diagnosticBoundRefs) == 0 {
		source = merged
	}
	sourceConflict = source != nil && source.explicitProviderDisagreementIn(attempt, owner)
	compareSource := source != nil && !sourceConflict && !r.diagnosticAttemptAmbiguous && !source.incompleteWorkerObservation() && source.hasUpstreamIdentity()
	r.DiagnosticFacts = source
	var insideWorker, againstSource string
	for _, e := range evidence {
		if insideWorker != "" && (!compareSource || againstSource != "") {
			break
		}
		if e.Source != cwSourceWorkerNewAPI || e.EvidenceLevel != "exact" || !r.diagnosticBoundRefs[e.EventRef] {
			continue
		}
		extra := logChainBoundAttemptObservation(r, e)
		if extra == nil || extra.ParseFailed {
			continue
		}
		if extra.explicitProviderDisagreementIn(attempt, owner) {
			if insideWorker == "" {
				insideWorker = e.EventRef
			}
			continue
		}
		// The other independent operand may be the source row itself.
		// Complete Worker/Worker pairs were already compared while binding.
		if againstSource != "" || !compareSource || !extra.hasUpstreamIdentity() || extra.incompleteWorkerObservation() {
			continue
		}
		both := logChainCloneDiagnosticFacts(source)
		both.mergeRequestIDs(extra)
		both.resolveRequestIDs(r.RequestID)
		if both.explicitProviderDisagreementIn(attempt, owner) {
			againstSource = e.EventRef
		}
	}
	// One exact event supplies both values inside a policy, or the other
	// value alongside the immutable SQL row. Repeats add no new witness.
	if insideWorker != "" {
		refs = append(refs, insideWorker)
	}
	if againstSource != "" {
		refs = append(refs, againstSource)
	}
	return sourceConflict, refs
}

// Keep disputed namespaces separate. A verified model-provider conflict
// cannot invalidate an independent relay comparison in the same attempt.
func (m *Monitor) markDisputedWorkerProviders(p *logChainSavedDiagnosis, r LogChainRow, facts *LogChainDiagnosticFacts, evidence []cloudWatchStructuredEvidence) {
	attempt := facts.value("attempt_id")
	unscoped := facts.unscopedWorkerIdentityConflict()
	for _, owner := range logChainProviderOwners {
		scope := m.workerProviderScope(&r, attempt, owner)
		proof := r.diagnosticObservedProviders[scope]
		if proof.peerRef == "" && proof.savedCounterRef == "" && !unscoped {
			source, refs := logChainDirectProviderWitnessesIn(r, facts, evidence, owner)
			if !source && len(refs) == 0 {
				continue
			}
		}
		p.DisputedProviderScopes = append(p.DisputedProviderScopes, scope)
	}
}

func (f *LogChainDiagnosticFacts) unscopedWorkerIdentityConflict() bool {
	return f.CustomerIdentityConflict || slices.ContainsFunc(f.RequestIDs, func(id LogChainDiagnosticRequestID) bool {
		return id.Status == "conflict" || id.Status == "retry_conflict"
	})
}

func (p logChainSavedDiagnosis) validDisputedProviderScopes() bool {
	if len(p.DisputedProviderScopes) > len(logChainProviderOwners) {
		return false
	}
	for i, scope := range p.DisputedProviderScopes {
		if !validSHA256Hex(scope) || slices.Contains(p.DisputedProviderScopes[:i], scope) {
			return false
		}
	}
	return true
}

// The provider can be known while the cause is pending. Only restore the
// comparison with its bound origin, under the publication's input fences.
func (p logChainSavedDiagnosis) acceptsWorkerProviders() bool {
	return p.Diagnosis != nil && p.validDisputedProviderScopes() && (!p.Conflict ||
		p.Protocol != nil && !p.Protocol.AttemptConflict && (!p.Protocol.IdentityConflict || len(p.DisputedProviderScopes) > 0))
}

func (p logChainSavedDiagnosis) restorableWorkerProviders() map[string]logChainProviderProof {
	if !p.acceptsWorkerProviders() || len(p.ProviderProofs) > 3 {
		return nil
	}
	var proofs map[string]logChainProviderProof
	for scope, proof := range p.ProviderProofs {
		if slices.Contains(p.DisputedProviderScopes, scope) || !validSHA256Hex(scope) || !validSHA256Hex(proof.Digest) || !validSHA256Hex(proof.Ref) || !slices.Contains(p.EvidenceRefs, proof.Ref) {
			continue
		}
		if proofs == nil {
			proofs = map[string]logChainProviderProof{}
		}
		proofs[scope] = proof
	}
	return proofs
}

func (p logChainSavedDiagnosis) conflictWitnessRefs() []string {
	if !p.Conflict {
		return nil
	}
	if p.ConflictRefCount <= 0 || p.ConflictRefCount > len(p.EvidenceRefs) {
		// Older records do not distinguish witnesses from context.
		return p.EvidenceRefs
	}
	return p.EvidenceRefs[:p.ConflictRefCount]
}

func (p *logChainSavedDiagnosis) prioritizeEvidenceRefs(priority []string) {
	if len(priority) == 0 {
		return
	}
	var refs []string
	for _, ref := range priority {
		refs = appendUniqueBounded(refs, ref, 32)
	}
	if p.Conflict {
		for _, ref := range p.conflictWitnessRefs() {
			refs = appendUniqueBounded(refs, ref, 32)
		}
		p.ConflictRefCount = len(refs)
	}
	for _, ref := range p.EvidenceRefs {
		refs = appendUniqueBounded(refs, ref, 32)
	}
	p.EvidenceRefs = refs
}

func (p *logChainSavedDiagnosis) retainWorkerProviders(proofs map[string]logChainProviderProof) {
	for scope, proof := range proofs {
		if slices.Contains(p.DisputedProviderScopes, scope) {
			continue
		}
		if p.ProviderProofs == nil {
			p.ProviderProofs = map[string]logChainProviderProof{}
		}
		if _, ok := p.ProviderProofs[scope]; !ok {
			p.ProviderProofs[scope] = proof
		}
	}
	var origins []string
	for _, scope := range slices.Sorted(maps.Keys(p.ProviderProofs)) {
		origins = append(origins, p.ProviderProofs[scope].Ref)
	}
	p.prioritizeEvidenceRefs(origins)
}

// Keep the first verified event for a scope across successive verdicts. A
// matching observation may advance the diagnosis without replacing its origin.
func (p *logChainSavedDiagnosis) inheritWorkerProviders(from logChainSavedDiagnosis) {
	if !p.acceptsWorkerProviders() {
		p.ProviderProofs = nil
		return
	}
	for _, scope := range p.DisputedProviderScopes {
		delete(p.ProviderProofs, scope)
	}
	proofs := from.restorableWorkerProviders()
	for scope, old := range proofs {
		if current, ok := p.ProviderProofs[scope]; ok && current.Digest == old.Digest {
			p.ProviderProofs[scope] = old
		}
	}
	p.retainWorkerProviders(proofs)
}

// Extend a retained verdict only with a previously unobserved, exact scope.
// Matching replays are idempotent and a damaged prior proof is never promoted.
func (p *logChainSavedDiagnosis) addLateWorkerProviders(observed map[string]logChainProviderProof) bool {
	if len(observed) == 0 || !p.acceptsWorkerProviders() || len(p.restorableWorkerProviders()) != len(p.ProviderProofs) {
		return false
	}
	for scope := range observed {
		if _, exists := p.ProviderProofs[scope]; !exists && !slices.Contains(p.DisputedProviderScopes, scope) {
			p.prioritizeEvidenceRefs(p.workerOperandRefs())
			p.retainWorkerProviders(observed)
			return true
		}
	}
	return false
}

func (p logChainSavedDiagnosis) workerProofReference(ref string) bool {
	for _, origin := range p.OperandRefs {
		if origin == ref {
			return true
		}
	}
	for _, proof := range p.ProviderProofs {
		if proof.Ref == ref {
			return true
		}
	}
	return false
}

func (p *logChainSavedDiagnosis) prioritizeProviderConflictRefs(r LogChainRow, retained logChainSavedDiagnosis) {
	if len(r.diagnosticProviderConflictRefs) == 0 {
		return
	}
	refs := r.currentProviderCounterRefs()
	proofs := retained.restorableWorkerProviders()
	for _, scope := range slices.Sorted(maps.Keys(proofs)) {
		if ref := proofs[scope].Ref; r.diagnosticProviderConflictRefs[ref] {
			refs = append(refs, ref)
		}
	}
	p.prioritizeEvidenceRefs(refs)
}
