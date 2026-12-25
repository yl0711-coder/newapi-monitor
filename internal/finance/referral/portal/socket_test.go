//go:build linux || darwin

package portal

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func socketFixture(t *testing.T) SocketConfig {
	t.Helper()
	temp, e := os.MkdirTemp("/tmp", "referral-uds-")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = os.RemoveAll(temp) })
	dir, e := filepath.EvalSymlinks(temp)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.Chmod(dir, 0710); e != nil {
		t.Fatal(e)
	}
	if e = os.Chown(dir, -1, os.Getegid()); e != nil {
		t.Fatal(e)
	}
	return SocketConfig{Path: filepath.Join(dir, "core.sock"), ServerUID: uint32(os.Geteuid()), PortalUID: uint32(os.Geteuid() + 1), SharedGID: uint32(os.Getegid())}
}
func TestSocketConfigurationAndNoStaleRemoval(t *testing.T) {
	for _, name := range []string{"same-uid", "relative", "dirty-path", "too-long", "missing-parent", "writable-dir", "world-dir", "wrong-owner", "wrong-group", "symlink"} {
		t.Run(name, func(t *testing.T) {
			c := socketFixture(t)
			switch name {
			case "same-uid":
				c.PortalUID = c.ServerUID
			case "relative":
				c.Path = "relative.sock"
			case "dirty-path":
				c.Path = filepath.Dir(c.Path) + "/../core.sock"
			case "too-long":
				c.Path = filepath.Dir(c.Path) + "/" + string(make([]byte, 101))
			case "missing-parent":
				c.Path = filepath.Join(filepath.Dir(c.Path), "missing", "core.sock")
			case "writable-dir":
				if e := os.Chmod(filepath.Dir(c.Path), 0770); e != nil {
					t.Fatal(e)
				}
			case "world-dir":
				if e := os.Chmod(filepath.Dir(c.Path), 0711); e != nil {
					t.Fatal(e)
				}
			case "wrong-owner":
				c.ServerUID++
			case "wrong-group":
				c.SharedGID++
			case "symlink":
				link := filepath.Dir(c.Path) + "-link"
				if e := os.Symlink(filepath.Dir(c.Path), link); e != nil {
					t.Fatal(e)
				}
				t.Cleanup(func() { _ = os.Remove(link) })
				c.Path = filepath.Join(link, "core.sock")
			}
			if l, e := Listen(c); e == nil {
				_ = l.Close()
				t.Fatal("unsafe socket accepted")
			}
		})
	}
	c := socketFixture(t)
	if e := os.WriteFile(c.Path, []byte("unrelated evidence"), 0600); e != nil {
		t.Fatal(e)
	}
	if l, e := Listen(c); e == nil {
		_ = l.Close()
		t.Fatal("stale file removed")
	}
	b, e := os.ReadFile(c.Path)
	if e != nil || string(b) != "unrelated evidence" {
		t.Fatal("overwrote unknown path")
	}
}

// A killed Monitor leaves its socket behind; the next start must recover, while
// a second server never takes the path of a running one.
func TestSocketRestartAfterKillButNotOverLiveServer(t *testing.T) {
	c := socketFixture(t)
	dead, e := net.ListenUnix("unix", &net.UnixAddr{Name: c.Path, Net: "unix"})
	if e != nil {
		t.Fatal(e)
	}
	dead.SetUnlinkOnClose(false)
	if e = dead.Close(); e != nil {
		t.Fatal(e)
	}
	l, e := Listen(c)
	if e != nil {
		t.Fatal("leftover socket blocks restart", e)
	}
	defer l.Close()
	before, e := os.Lstat(c.Path)
	if e != nil {
		t.Fatal(e)
	}
	if second, e := Listen(c); e == nil {
		_ = second.Close()
		t.Fatal("took over a live server")
	}
	if after, e := os.Lstat(c.Path); e != nil || !os.SameFile(before, after) {
		t.Fatal("live socket removed", e)
	}
}

func TestSocketRejectsWrongPeerAndClosePreservesReplacement(t *testing.T) {
	c := socketFixture(t)
	l, e := Listen(c)
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	done := make(chan error, 1)
	go func() { _, e := l.Accept(); done <- e }()
	conn, e := net.DialTimeout("unix", c.Path, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	if e = conn.SetReadDeadline(time.Now().Add(time.Second)); e != nil {
		t.Fatal(e)
	}
	var b [1]byte
	if _, e = conn.Read(b[:]); e == nil {
		t.Fatal("unauthorized peer accepted")
	}
	if e = os.Remove(c.Path); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(c.Path, []byte("replacement"), 0600); e != nil {
		t.Fatal(e)
	}
	if e = l.Close(); e != nil {
		t.Fatal(e)
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("close left accept blocked")
	}
	if b, e := os.ReadFile(c.Path); e != nil || string(b) != "replacement" {
		t.Fatal("deleted replacement")
	}
}
func TestSocketClientCannotBypassOwnUIDOrFallback(t *testing.T) {
	c := socketFixture(t)
	client, e := NewClient(c)
	if e != nil {
		t.Fatal(e)
	}
	defer client.Close()
	if _, e = client.Me(t.Context(), sampleToken); !errors.Is(e, ErrUnavailable) {
		t.Fatal(e)
	}
	l, e := Listen(c)
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	if _, e = dial(context.Background(), c); !errors.Is(e, ErrUnavailable) {
		t.Fatal("wrong local UID connected", e)
	}
}
func TestNativePeerCredentials(t *testing.T) {
	c := socketFixture(t)
	l, e := net.ListenUnix("unix", &net.UnixAddr{Name: c.Path, Net: "unix"})
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	done := make(chan error, 1)
	go func() {
		peer, e := l.AcceptUnix()
		if e != nil {
			done <- e
			return
		}
		defer peer.Close()
		uid, e := peerUID(peer)
		if e == nil && uid != uint32(os.Geteuid()) {
			e = ErrForbidden
		}
		done <- e
	}()
	conn, e := net.DialUnix("unix", nil, &net.UnixAddr{Name: c.Path, Net: "unix"})
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	uid, e := peerUID(conn)
	if e != nil || uid != uint32(os.Geteuid()) {
		t.Fatal(uid, e)
	}
	select {
	case e = <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("peer query blocked")
	}
}
