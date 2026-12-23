package pgstore

import (
	"errors"
	"strings"
	"testing"
)

func TestAccessApprovalUsesSameContractAsAuth(t *testing.T) {
	for _, ref := range []string{"", "\u3000", "review\n42", "a\t1", "a\x00b", "a\x7fb", "a\u0085b", string([]byte{0xff}), strings.Repeat("x", 257), "审批-123", strings.Repeat("x", 256)} {
		spec := testAccessSpec()
		spec.ApprovalRef = ref
		if valid := spec.validate() == nil; valid != approval(ref) {
			t.Fatalf("approval agreement=%t wanted=%t", valid, approval(ref))
		}
		if !approval(ref) && !errors.Is(spec.validate(), ErrAccessSpec) {
			t.Fatal("wrong error")
		}
	}
}
