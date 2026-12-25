//go:build linux

package portal

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// These tests run only in the task-owned Linux container with SETUID/SETGID
// and CHOWN. They change child credentials, never the host or production.
func childCommand(t *testing.T, mode, path string, uid uint32) *exec.Cmd {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSocketProcessHelper$", "-test.v")
	cmd.Env = append(os.Environ(), "REFERRAL_SOCKET_HELPER="+mode, "REFERRAL_SOCKET_PATH="+path)
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: 10001}}
	return cmd
}
func linuxSocket(t *testing.T) SocketConfig {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("distinct UID check requires isolated Linux root")
	}
	base, e := os.MkdirTemp("/tmp", "referral-linux-uds-")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if e := os.Chmod(base, 0755); e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(base, "ipc")
	if e := os.Mkdir(dir, 0710); e != nil {
		t.Fatal(e)
	}
	if e := os.Chown(dir, 0, 10001); e != nil {
		t.Fatal(e)
	}
	return SocketConfig{Path: filepath.Join(dir, "core.sock"), ServerUID: 0, PortalUID: 10001, SharedGID: 10001}
}
func TestLinuxTwoUIDProtocolAndWrongUIDDenied(t *testing.T) {
	c := linuxSocket(t)
	l, e := Listen(c)
	if e != nil {
		t.Fatal(e)
	}
	f := &fakeAuth{}
	srv := &http.Server{Handler: CoreHandler(f), ReadHeaderTimeout: time.Second, WriteTimeout: time.Second}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(l) }()
	defer func() { _ = srv.Close(); <-done }()
	cmd := childCommand(t, "protocol", c.Path, 10001)
	if out, e := cmd.CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	f.mu.Lock()
	n := f.calls
	f.mu.Unlock()
	if n != 5 {
		t.Fatal("protocol bypass or missing calls", n)
	}
	cmd = childCommand(t, "denied", c.Path, 10002)
	if out, e := cmd.CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls != 5 {
		t.Fatal("wrong UID reached handler")
	}
}
func TestLinuxClientRejectsForgedSocketOwner(t *testing.T) {
	c := linuxSocket(t)
	if e := os.Chmod(filepath.Dir(c.Path), 0770); e != nil {
		t.Fatal(e)
	}
	fake := childCommand(t, "fake-server", c.Path, 10002)
	stdout, e := fake.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	if e = fake.Start(); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if fake.ProcessState == nil {
			_ = fake.Process.Kill()
			_ = fake.Wait()
		}
	})
	reader := bufio.NewReader(stdout)
	ready := false
	for i := 0; i < 3; i++ {
		line, e := reader.ReadString('\n')
		if e != nil {
			t.Fatal(e)
		}
		if line == "READY\n" {
			ready = true
			break
		}
	}
	if !ready {
		t.Fatal("fake not ready")
	}
	if e = os.Chown(c.Path, 0, 10001); e != nil {
		t.Fatal(e)
	}
	if e = os.Chmod(c.Path, 0660); e != nil {
		t.Fatal(e)
	}
	if e = os.Chmod(filepath.Dir(c.Path), 0710); e != nil {
		t.Fatal(e)
	}
	client := childCommand(t, "wrong-server", c.Path, 10001)
	if out, e := client.CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	if e = fake.Wait(); e != nil {
		t.Fatal(e)
	}
}
func TestSocketProcessHelper(t *testing.T) {
	mode := os.Getenv("REFERRAL_SOCKET_HELPER")
	if mode == "" {
		t.Skip("subprocess entry executed by parent Linux tests")
	}
	path := os.Getenv("REFERRAL_SOCKET_PATH")
	if mode == "fake-server" {
		l, e := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
		if e != nil {
			t.Fatal(e)
		}
		l.SetUnlinkOnClose(false)
		defer l.Close()
		fmt.Println("READY")
		c, e := l.AcceptUnix()
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		if e = c.SetReadDeadline(time.Now().Add(2 * time.Second)); e != nil {
			t.Fatal(e)
		}
		var b [1]byte
		if n, _ := c.Read(b[:]); n != 0 {
			t.Fatal("client sent data to wrong server UID")
		}
		return
	}
	c := SocketConfig{Path: path, ServerUID: 0, PortalUID: 10001, SharedGID: 10001}
	if mode == "denied" {
		c.PortalUID = uint32(os.Geteuid())
	}
	client, e := NewClient(c)
	if e != nil {
		t.Fatal(e)
	}
	defer client.Close()
	if mode == "denied" || mode == "wrong-server" {
		if _, e = client.Me(t.Context(), sampleToken); !errors.Is(e, ErrUnavailable) {
			t.Fatal("unexpected access", strconv.Itoa(os.Geteuid()), e)
		}
		return
	}
	if mode != "protocol" {
		t.Fatal("unknown helper")
	}
	if e = client.Activate(t.Context(), Activation{sampleToken, "synthetic-password"}); e != nil {
		t.Fatal(e)
	}
	out, e := client.Login(t.Context(), Login{"agent", "synthetic-password"})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = client.Me(t.Context(), out.Token); e != nil {
		t.Fatal(e)
	}
	if e = client.Password(t.Context(), out.Token, out.CSRF, Password{"synthetic-password", "synthetic-new-password"}); e != nil {
		t.Fatal(e)
	}
	if e = client.Logout(t.Context(), out.Token, out.CSRF); e != nil {
		t.Fatal(e)
	}
}
