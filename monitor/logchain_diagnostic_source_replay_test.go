package monitor

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// Sanitized exact source capture: the unsupported event is settlement text,
// not a hidden upstream error. The subsequent success used another channel.
func TestCustomerDiagnosticLC148SourceReplay(t *testing.T) {
	var capture struct {
		Events []struct {
			Timestamp int64  `json:"timestamp"`
			Ingested  int64  `json:"ingestionTime"`
			EventID   string `json:"eventId"`
			Stream    string `json:"logStreamName"`
			Message   string `json:"message"`
		} `json:"events"`
	}
	b, err := os.ReadFile("testdata/logchain_lc148_source.json")
	if err != nil || json.Unmarshal(b, &capture) != nil {
		t.Fatal("source capture unavailable", err)
	}
	p := newCloudWatchParserForTest(t, false)
	p.customerDiagnostics = true
	batch := cloudWatchEvidenceBatch{Source: cwSourceWorkerNewAPI}
	for _, e := range capture.Events {
		p.appendEvidence(&batch, cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: e.EventID, LogStream: e.Stream, TimestampMS: e.Timestamp, IngestedMS: e.Ingested, Message: e.Message})
	}
	if batch.Parsed != 6 || batch.ParseFailed != 0 {
		t.Fatalf("capture not completely parsed: %+v", batch)
	}
	settlement := batch.Evidence[3]
	if settlement.Category != "billing_recorded" || settlement.FaultClass != "" || len(settlement.Diagnostic.Errors) != 0 {
		t.Fatal("settlement became an error", settlement)
	}
	if got := batch.Evidence[1].Diagnostic; got == nil || len(got.Errors) == 0 || !strings.Contains(got.Errors[0].Message, "Upstream request failed") {
		t.Fatal("generic upstream failure lost", got)
	}
	// Default continuous collection retains its existing closed parser.
	p.customerDiagnostics = false
	if _, err := p.parse(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, TimestampMS: capture.Events[3].Timestamp, Message: capture.Events[3].Message}); cwParseErrorKind(err) != cwParseUnsupported {
		t.Fatal("shared parser behavior changed", err)
	}
}

func TestCustomerDiagnosticBillingWrapperRetainsNestedError(t *testing.T) {
	p := newCloudWatchParserForTest(t, false)
	p.customerDiagnostics = true
	message := `[INFO] 2026/11/12 - 13:52:23 | 20261112000000000000000000000000 | record consume log: userId=900, params={"channel_id":97,"other":{"attempt_id":"a","stream_status":{"end_error":{"code":"upstream_http2_stream_error","message":"stream reset"},"end_reason":"scanner_error"}}}`
	e, err := p.parse(cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, TimestampMS: 1794462743251, Message: message, Fields: map[string]string{"unused": ""}})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, x := range e.Diagnostic.Errors {
		found = found || x.Code == "upstream_http2_stream_error"
	}
	if !found {
		t.Fatal("nested error discarded", e.Diagnostic)
	}
}

func TestCustomerDiagnosticPreConsumedQuotaUnchanged(t *testing.T) {
	const header = "[INFO] 2026/11/29 - 17:48:00 | syntheticrequest00001 | "
	const unchanged = "Pre-consumed quota matches the actual quota, no adjustment (request billing)"
	p := newCloudWatchParserForTest(t, false)
	input := cloudWatchEvidenceInput{Source: cwSourceWorkerNewAPI, EventID: "billing-event", TimestampMS: 1795946499519, Message: header + unchanged}
	// This is an administrative request fact, not a shared quota/error signal.
	if _, err := p.parse(input); cwParseErrorKind(err) != cwParseUnsupported {
		t.Fatal("shared source unexpectedly changed")
	}
	p.customerDiagnostics = true
	e, err := p.parse(input)
	if err != nil || e.Category != "billing_recorded" || e.FaultClass != "" || e.Diagnostic == nil ||
		e.OneAPIRequestID != "syntheticrequest00001" || e.Diagnostic.value("attempt_id") != "" || len(e.Diagnostic.Errors) != 0 {
		t.Fatalf("administrative billing fact: category=%s error=%v", e.Category, err)
	}
	for _, text := range []string{unchanged, header + "upstream response quoted: " + unchanged, header + "Pre-consumed quota differs from the actual quota, no adjustment"} {
		input.Message = text
		e, _ = p.parse(input)
		if e.Category == "billing_recorded" {
			t.Fatal("unverified or quoted text classified as a billing record")
		}
	}
}
