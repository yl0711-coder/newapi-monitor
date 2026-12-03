package monitor

import (
	"testing"
	"time"
)

// A stuck stage used to make Close wait without limit (investigation tasks)
// or for the sum of all stage timeouts, past the container stop grace.
func TestCloseStaysWithinOneBudgetWhenAStageHangs(t *testing.T) {
	m := newTestMonitor(t)
	prev := monitorCloseBudget
	monitorCloseBudget = 300 * time.Millisecond
	t.Cleanup(func() { monitorCloseBudget = prev })
	m.investigationWG.Add(1)
	t.Cleanup(m.investigationWG.Done)
	done := make(chan struct{})
	go func() {
		m.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close must give up at its budget instead of waiting for a stuck investigation task")
	}
}

func TestCloseStageContextUsesTheEarlierDeadline(t *testing.T) {
	deadline := time.Now().Add(time.Second)
	ctx, cancel := closeStageContext(deadline, time.Hour)
	defer cancel()
	if d, _ := ctx.Deadline(); !d.Equal(deadline) {
		t.Fatalf("stage deadline %v, want shared deadline %v", d, deadline)
	}
	ctx2, cancel2 := closeStageContext(time.Now().Add(time.Hour), time.Second)
	defer cancel2()
	if d, _ := ctx2.Deadline(); time.Until(d) > 2*time.Second {
		t.Fatal("a stage keeps its own shorter limit")
	}
}
