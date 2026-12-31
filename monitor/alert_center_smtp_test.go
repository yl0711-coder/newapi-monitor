package monitor

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"github.com/wneessen/go-mail"
	"net"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Exercise the production SMTP client against an ephemeral loopback TLS
// server. Trust only the in-process fixture certificate.
func acSMTPFixture(t *testing.T, mode string) (AlertConfig, mail.Option, <-chan string) {
	t.Helper()
	fixture := httptest.NewTLSServer(nil)
	roots := x509.NewCertPool()
	roots.AddCert(fixture.Certificate())
	cert := fixture.TLS.Certificates[0]
	fixture.Close()
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	rvCheck(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	cfg := defaultAlertConfig()
	cfg.SMTPSSL = true
	cfg.SMTPHost = "127.0.0.1"
	cfg.SMTPPort, _ = strconv.Atoi(port)
	cfg.SMTPUser = "operator@example.invalid"
	cfg.SMTPPassword = wbID()
	cfg.SMTPFrom = cfg.SMTPUser
	cfg.Recipients = "ops@example.invalid"
	data := make(chan string, 1)
	go func() {
		defer close(data)
		conn, e := listener.Accept()
		if e != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_ = conn.SetDeadline(time.Now().Add(6 * time.Second))
		reply := func(line string) { _, _ = fmt.Fprint(conn, line+"\r\n") }
		reply("220 fixture ESMTP")
		scanner := bufio.NewScanner(conn)
		for scanner.Scan() {
			line := scanner.Text()
			switch {
			case strings.HasPrefix(line, "EHLO"):
				reply("250-fixture\r\n250 AUTH PLAIN")
			case strings.HasPrefix(line, "AUTH"):
				if mode == "auth" {
					reply("535 5.7.8 rejected")
					return
				}
				reply("235 authenticated")
			case strings.HasPrefix(line, "MAIL") && mode == "before":
				return
			case strings.HasPrefix(line, "RCPT") && mode == "deny":
				reply("550 5.1.1 denied")
			case line == "DATA":
				reply("354 continue")
				var msg strings.Builder
				for scanner.Scan() && scanner.Text() != "." {
					msg.WriteString(scanner.Text() + "\n")
				}
				data <- msg.String()
				switch mode {
				case "no-ack":
					return
				case "timeout":
					time.Sleep(500 * time.Millisecond)
					return
				case "busy":
					reply("451 4.3.0 deferred")
				default:
					reply("250 2.0.0 accepted")
					if mode == "accepted-close" {
						return
					}
				}
			case line == "QUIT":
				reply("221 bye")
				return
			default:
				reply("250 ok")
			}
		}
	}()
	return cfg, mail.WithTLSConfig(&tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}), data
}
func TestAlertCenterSMTPWire(t *testing.T) {
	t.Run("ReviewZoneBudget", checkReviewZoneBudget)
	t.Run("ReviewZoneCredential", checkReviewZoneCredential)
	t.Run("ReviewZoneTestVersion", checkReviewZoneTestVersion)
	t.Run("ZoneMail", checkZoneWire)
	for _, tc := range []struct {
		mode    string
		want    error
		unknown bool
	}{
		{"auth", errACRejected, false}, {"before", errACBeforeSend, false}, {"deny", errACRejected, false}, {"busy", errACRetryRejected, false}, {"accepted-close", nil, false}, {"success", nil, false}, {"no-ack", nil, true}, {"timeout", nil, true},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			cfg, opt, data := acSMTPFixture(t, tc.mode)
			delay := 4 * time.Second
			if tc.mode == "timeout" {
				delay = 300 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), delay)
			defer cancel()
			err := sendSMTP(ctx, cfg, "fixture", "proof", "local@monitor.invalid", opt)
			if tc.unknown {
				if err == nil || errors.Is(err, errACBeforeSend) || errors.Is(err, errACRejected) || errors.Is(err, errACRetryRejected) {
					t.Fatal("ambiguous result reclassified", err)
				}
			} else if !errors.Is(err, tc.want) {
				t.Fatalf("wanted %v, got %v", tc.want, err)
			}
			if tc.want == nil || tc.mode == "busy" {
				if msg := <-data; !strings.Contains(msg, "local@monitor.invalid") || !strings.Contains(msg, "proof") {
					t.Fatal("missing body or message id")
				}
			}
		})
	}
}

func TestAlertCenterGroupIsolationAndDeferral(t *testing.T) {
	m, _ := wbFixture(t)
	ts := acMinute(time.Now().Unix())
	r := rvMail(t, m, "errors", ts, 465)
	r.Aggregate = 15
	r = rvSave(t, m, r, ts-30)
	hits := 0
	m.acSender = func(_ context.Context, _ AlertConfig, _, body, _ string) error {
		hits++
		if strings.Contains(body, "用户 ") || !strings.Contains(body, "阈值 5") || !strings.Contains(body, "/#tab=alert-center") {
			t.Error("incomplete or raw notification")
		}
		return nil
	}
	b := acBatch{Status: "ok", Through: ts}
	for _, subject := range []string{"用户 7 / A", "用户 7 / B", "用户 8 / A"} {
		b.Facts = append(b.Facts, acFact{Stamp: ts, Through: ts, Subject: subject, Hit: true, Evidence: "10 分钟 7 条正式错误日志，阈值 5"})
	}
	rvPub(t, m, r, b, ts)
	rvPub(t, m, r, acBatch{Status: "gap"}, ts+10)
	m.sendDelivery(t.Context(), ts+16)
	if hits != 0 {
		t.Fatal("unverified delivery")
	}
	b.Through += 60
	for i := range b.Facts {
		b.Facts[i].Stamp += 60
		b.Facts[i].Through += 60
	}
	rvPub(t, m, r, b, ts+60)
	for range 4 {
		m.sendDelivery(t.Context(), ts+61)
	}
	if hits != 2 {
		t.Fatal("cross-customer grouping or abandoned delivery", hits)
	}
}
