package monitor

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

func (m *Monitor) slowFixtureTask() error {
	return m.runLocalWrite(context.Background(), localWriteBackground, func(*gorm.DB) error {
		time.Sleep(550 * time.Millisecond)
		return nil
	})
}

func TestSlowLocalWriteNamesItsTask(t *testing.T) {
	m := newTestMonitor(t)
	var out bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
	err := m.slowFixtureTask()
	slog.SetDefault(old)
	if err != nil || !strings.Contains(out.String(), "slowFixtureTask") {
		t.Fatalf("slow write has no task name: %v %s", err, out.String())
	}
}
