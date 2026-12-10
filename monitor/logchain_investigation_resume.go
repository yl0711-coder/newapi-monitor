package monitor

import "encoding/json"

type logChainFilterProgress struct {
	Token       string
	Complete    bool
	Status      logChainCloudWatchSourceStatus
	Evidence    []cloudWatchStructuredEvidence
	CursorReset bool
}

func logChainMergeFilterEvidence(a, b []cloudWatchStructuredEvidence) []cloudWatchStructuredEvidence {
	out := append([]cloudWatchStructuredEvidence(nil), a...)
	seen := make(map[string]bool, len(a)+len(b))
	for _, e := range a {
		seen[e.EventRef] = true
	}
	for _, e := range b {
		if e.EventRef == "" || !seen[e.EventRef] {
			out = append(out, e)
			seen[e.EventRef] = true
		}
	}
	return out
}

func logChainCompletedSource(s logChainCloudWatchSourceStatus) bool {
	return (s.Status == "found" || s.Status == "empty") && !s.Partial && !s.Truncated && s.ParseFailed == 0
}

func logChainFilterParseFailures(previous logChainFilterProgress, batch cloudWatchEvidenceBatch) ([]cloudWatchEvidenceParseFailure, uint64) {
	// An explicit retry can reread an already seen page. A previously failed
	// event is resolved only by parsing that exact reference successfully.
	const retained = 16
	seen := make(map[string]bool, len(batch.Evidence)+len(batch.Failures))
	for _, e := range batch.Evidence {
		seen[e.EventRef] = true
	}
	untracked := previous.Status.ParseFailed - min(previous.Status.ParseFailed, uint64(len(previous.Status.ParseFailures)))
	var count uint64
	var failures []cloudWatchEvidenceParseFailure
	for index, group := range [][]cloudWatchEvidenceParseFailure{previous.Status.ParseFailures, batch.Failures} {
		var unique uint64
		for _, failure := range group {
			if seen[failure.EventRef] {
				continue
			}
			seen[failure.EventRef] = true
			unique++
			if len(failures) < retained {
				failures = append(failures, failure)
			}
		}
		if index == 1 && previous.Token == "" {
			// The same-scope reread can contain some of the old untracked
			// failures. Report a lower bound without double-counting them.
			untracked -= min(unique, untracked)
		}
		count += unique
	}
	return failures, count + untracked
}
func logChainInvestigationRetryable(r logChainInvestigationResult) bool {
	for _, s := range r.SourceStatus {
		if s.Partial || s.Truncated || s.ParseFailed > 0 {
			return true
		}
		switch s.Status {
		case "timeout", "unavailable", "throttled", "cancelled", "error":
			return true
		}
	}
	return false
}
func cloneLogChainInvestigationResult(r logChainInvestigationResult) logChainInvestigationResult {
	// This is an in-memory copy, never a persisted raw-ID cache. Preserve the
	// private input fence and private association completeness explicitly.
	b, err := json.Marshal(r)
	if err != nil {
		return logChainInvestigationResult{}
	}
	var out logChainInvestigationResult
	if json.Unmarshal(b, &out) != nil {
		return logChainInvestigationResult{}
	}
	for i := range out.Requests {
		out.Requests[i].diagnosticInputHash = r.Requests[i].diagnosticInputHash
		out.Requests[i].diagnosticSourceFacts = r.Requests[i].diagnosticSourceFacts
		out.Requests[i].diagnosticSavedProviders = r.Requests[i].diagnosticSavedProviders
		if facts := out.Requests[i].DiagnosticFacts; facts != nil && r.Requests[i].DiagnosticFacts != nil {
			facts.savedErrorOwner = r.Requests[i].DiagnosticFacts.savedErrorOwner
			facts.retainedProviderConflict = r.Requests[i].DiagnosticFacts.retainedProviderConflict
		}
	}
	out.associationCandidates = r.associationCandidates
	out.associationCandidatesRequired = r.associationCandidatesRequired
	out.associationCandidatesComplete = r.associationCandidatesComplete
	out.associationEdgesComplete = r.associationEdgesComplete
	out.filterProgress = make(map[string]logChainFilterProgress, len(r.filterProgress))
	for key, p := range r.filterProgress {
		p.Evidence = append([]cloudWatchStructuredEvidence(nil), p.Evidence...)
		p.Status.ParseFailures = append([]cloudWatchEvidenceParseFailure(nil), p.Status.ParseFailures...)
		out.filterProgress[key] = p
	}
	return out
}
func (r *logChainInvestigationRunner) seedCompletedSources(seed logChainInvestigationResult) {
	r.reused = map[cloudWatchLogSourceID]bool{}
	r.filterProgress = make(map[string]logChainFilterProgress, len(seed.filterProgress))
	for key, p := range seed.filterProgress {
		r.filterProgress[key] = p
	}
	for _, s := range seed.SourceStatus {
		if !logChainCompletedSource(s) {
			continue
		}
		// CDN's reverse uniqueness query also needs original query rows, which
		// are intentionally not cached. Its dedicated delayed path is unchanged.
		if s.Source == cwSourceCloudFrontAccess || s.Source == cwSourceCloudFrontDiagnostic {
			continue
		}
		r.reused[s.Source] = true
		r.statuses[s.Source] = s
		for _, g := range seed.Evidence {
			if g.Source == s.Source {
				r.evidence[s.Source] = append([]cloudWatchStructuredEvidence(nil), g.Evidence...)
			}
		}
	}
}
