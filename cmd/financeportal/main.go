//go:build linux || darwin

// financeportal serves only the agent portal. It never opens a database or
// loads Monitor/New API credentials, .env files, jobs or sample financial data.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/portal"
	"io"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	if e := run(os.Args[1:], os.Stderr); e != nil {
		fmt.Fprintln(os.Stderr, "Finance 门户未启动或已停止")
		os.Exit(1)
	}
}
func run(args []string, stderr io.Writer) error {
	fs := flag.NewFlagSet("financeportal", flag.ContinueOnError)
	fs.SetOutput(stderr)
	origin := fs.String("origin", "", "exact public HTTPS origin")
	address := fs.String("listen", "127.0.0.1:8091", "portal listener, never a core TCP endpoint")
	path := fs.String("socket", "", "private Unix socket path")
	uid := fs.String("server-uid", "", "Monitor UID")
	gid := fs.String("socket-gid", "", "shared socket GID")
	proxy := fs.String("trusted-proxies", "", "explicit proxy CIDRs, comma separated")
	cert := fs.String("tls-cert", "", "optional HTTPS certificate path")
	key := fs.String("tls-key", "", "optional HTTPS key path")
	legacy := fs.Bool("legacy-sections", false, "local regression only: earlier multi-section page")
	// The monthly page is now the only formal page. These two flags stay
	// accepted so existing local preview commands keep starting.
	_ = fs.Bool("monthly-demo", true, "no effect; the monthly page is the default")
	_ = fs.String("data-nature", "", "no effect; kept for existing local commands")
	if e := fs.Parse(args); e != nil {
		return e
	}
	if fs.NArg() != 0 {
		return portal.ErrInvalid
	}
	server, e := strconv.ParseUint(*uid, 10, 32)
	if e != nil || strconv.FormatUint(server, 10) != *uid {
		return portal.ErrInvalid
	}
	group, e := strconv.ParseUint(*gid, 10, 32)
	if e != nil || strconv.FormatUint(group, 10) != *gid {
		return portal.ErrInvalid
	}
	c := portal.WebConfig{Origin: *origin, LegacySections: *legacy}
	if *proxy != "" {
		for _, v := range strings.Split(*proxy, ",") {
			p, e := netip.ParsePrefix(v)
			if e != nil {
				return portal.ErrInvalid
			}
			c.TrustedProxies = append(c.TrustedProxies, p)
		}
	}
	if (*cert == "") != (*key == "") || *cert == "" && len(c.TrustedProxies) == 0 {
		return portal.ErrInvalid
	}
	client, e := portal.NewClient(portal.SocketConfig{Path: *path, ServerUID: uint32(server), PortalUID: uint32(os.Geteuid()), SharedGID: uint32(group)})
	if e != nil {
		return e
	}
	defer client.Close()
	handler, e := portal.NewWeb(client, c)
	if e != nil {
		return e
	}
	srv := &http.Server{Addr: *address, Handler: handler, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 6 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 8192}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)
	go func() {
		if *cert != "" {
			done <- srv.ListenAndServeTLS(*cert, *key)
		} else {
			done <- srv.ListenAndServe()
		}
	}()
	select {
	case e = <-done:
		if errors.Is(e, http.ErrServerClosed) {
			return nil
		}
		return portal.ErrUnavailable
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if e = srv.Shutdown(shutdown); e != nil {
		_ = srv.Close()
		return portal.ErrUnavailable
	}
	<-done
	return nil
}
