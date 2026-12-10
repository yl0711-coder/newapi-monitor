package monitor

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

const (
	modelStatisticsQueryTimeout = 5 * time.Second
	modelReportQueueWait        = 350 * time.Millisecond
)

var errModelReportBusy = errors.New("model report read slot busy")

type modelReportReadGate struct {
	once    sync.Once
	active  chan struct{}
	waiting chan struct{}
}

func (g *modelReportReadGate) acquire(ctx context.Context, wait time.Duration) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	g.once.Do(func() {
		g.active = make(chan struct{}, 1)
		g.waiting = make(chan struct{}, 1)
	})
	select {
	case g.active <- struct{}{}:
	default:
		select {
		case g.waiting <- struct{}{}:
			defer func() { <-g.waiting }()
		default:
			return nil, errModelReportBusy
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case g.active <- struct{}{}:
		case <-timer.C:
			return nil, errModelReportBusy
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	release := func() { <-g.active }
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	return release, nil
}

func serveModelReport[T any](c *gin.Context, gate *modelReportReadGate, failure string, build func(context.Context) (T, error)) {
	c.Header("Cache-Control", "private, no-store")
	ctx, cancel := context.WithTimeout(c.Request.Context(), modelStatisticsQueryTimeout)
	defer cancel()
	started := time.Now()
	payload, compressed, timing, err := prepareModelReportTimed(ctx, gate, groupGovernanceAcceptsGzip(c.GetHeader("Accept-Encoding")), build)
	if err == nil {
		err = ctx.Err()
	}
	// The report itself is read from the local facts store, so expose the
	// bounded read stages to the browser without adding fields to the report
	// contract.  This makes gate contention and JSON/gzip work distinguishable
	// from the underlying SQLite read in normal browser traces.
	if timing != nil {
		writeReportServerTiming(c, time.Since(started),
			reportStageTiming{Name: "gate", Duration: timing.gateWait},
			reportStageTiming{Name: "build", Duration: timing.build},
			reportStageTiming{Name: "encode", Duration: timing.encode},
			reportStageTiming{Name: "compress", Duration: timing.compress},
		)
	}
	if elapsed := time.Since(started); elapsed >= 2*time.Second {
		slog.Info("模型报表读取及编码耗时", "route", c.FullPath(), "elapsed_ms", elapsed.Milliseconds(), "deadline", errors.Is(err, context.DeadlineExceeded), "canceled", isCanceledUsageRequest(c, err))
	}
	if err != nil {
		writeModelReportError(c, err, failure)
		return
	}
	// The slot protects local reads and encoding, not network backpressure
	// from a slow browser. net/http bounds the write separately.
	c.Header("X-Accel-Buffering", "no")
	c.Header("Vary", "Accept-Encoding")
	if compressed {
		c.Header("Content-Encoding", "gzip")
	}
	c.Data(http.StatusOK, "application/json; charset=utf-8", payload)
}

var errModelReportEncode = errors.New("model report encoding failed")

func prepareModelReport[T any](ctx context.Context, gate *modelReportReadGate, compress bool, build func(context.Context) (T, error)) ([]byte, bool, error) {
	payload, compressed, _, err := prepareModelReportTimed(ctx, gate, compress, build)
	return payload, compressed, err
}

type modelReportReadTiming struct {
	gateWait time.Duration
	build    time.Duration
	encode   time.Duration
	compress time.Duration
}

func prepareModelReportTimed[T any](ctx context.Context, gate *modelReportReadGate, compress bool, build func(context.Context) (T, error)) ([]byte, bool, *modelReportReadTiming, error) {
	timing := &modelReportReadTiming{}
	gateStarted := time.Now()
	release, err := gate.acquire(ctx, modelReportQueueWait)
	timing.gateWait = time.Since(gateStarted)
	if err != nil {
		return nil, false, timing, err
	}
	defer release()
	buildStarted := time.Now()
	report, err := build(ctx)
	timing.build = time.Since(buildStarted)
	if err != nil {
		return nil, false, timing, err
	}
	if err := ctx.Err(); err != nil {
		return nil, false, timing, err
	}
	encodeStarted := time.Now()
	encoded, err := json.Marshal(report)
	timing.encode = time.Since(encodeStarted)
	if err != nil {
		return nil, false, timing, errModelReportEncode
	}
	if err := ctx.Err(); err != nil || !compress {
		return encoded, false, timing, err
	}
	compressStarted := time.Now()
	var compressed bytes.Buffer
	w, _ := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
	if _, err = w.Write(encoded); err == nil {
		err = w.Close()
	}
	timing.compress = time.Since(compressStarted)
	if err != nil {
		return nil, false, timing, errModelReportEncode
	}
	return compressed.Bytes(), true, timing, ctx.Err()
}

func writeModelReportError(c *gin.Context, err error, failure string) {
	if abortCanceledUsageRequest(c, err) {
		return
	}
	var input *modelFRTInputError
	switch {
	case errors.As(err, &input):
		c.JSON(http.StatusBadRequest, gin.H{"error": input.Error()})
	case errors.Is(err, errModelReportBusy):
		c.Header("Retry-After", "1")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "正在处理另一份模型报表，请稍后刷新"})
	case errors.Is(err, errModelFRTLimit):
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "所选范围的模型维度过多，请按渠道、分组或模型筛选后重试"})
	case errors.Is(err, errModelReportEncode):
		c.JSON(http.StatusInternalServerError, gin.H{"error": "生成本地报告失败"})
	default:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": failure})
	}
}
