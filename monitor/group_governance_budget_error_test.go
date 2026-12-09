package monitor

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
)

func TestGGReadBudgetErrorNamesExhaustedBudgetForReadAndPublish(t *testing.T) {
	parent := context.Background()
	expired, cancel := context.WithCancel(parent)
	cancel()
	if err := ggReadBudgetError(parent, expired, nil); err != nil {
		t.Fatalf("a finished pass must stay successful, got %v", err)
	}
	err := ggReadBudgetError(parent, expired, sql.ErrTxDone)
	if err == nil || !strings.Contains(err.Error(), "预算") || !errors.Is(err, context.Canceled) {
		t.Fatalf("budget exhaustion hidden behind ErrTxDone: %v", err)
	}
	stopped, stop := context.WithCancel(parent)
	stop()
	if err := ggReadBudgetError(stopped, expired, sql.ErrTxDone); !errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("shutdown must keep the original error, got %v", err)
	}
	live, keep := context.WithCancel(parent)
	defer keep()
	if err := ggReadBudgetError(parent, live, sql.ErrTxDone); !errors.Is(err, sql.ErrTxDone) {
		t.Fatalf("an unrelated error must pass through, got %v", err)
	}
}
