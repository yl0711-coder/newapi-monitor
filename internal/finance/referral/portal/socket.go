//go:build linux || darwin

package portal

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// SocketConfig requires a pre-provisioned, server-owned, non-writable-to-peer
// directory. UID/GID must be explicit; zero is a real UID, not a wildcard.
type SocketConfig struct {
	Path                            string
	ServerUID, PortalUID, SharedGID uint32
}

func (c SocketConfig) validate() error {
	if !filepath.IsAbs(c.Path) || filepath.Clean(c.Path) != c.Path || len(c.Path) > 100 || c.ServerUID == c.PortalUID {
		return ErrInvalid
	}
	dir := filepath.Dir(c.Path)
	resolved, e := filepath.EvalSymlinks(dir)
	if e != nil || resolved != dir {
		return ErrInvalid
	}
	info, e := os.Lstat(dir)
	if e != nil || !info.IsDir() || info.Mode().Perm()&0027 != 0 || info.Mode().Perm()&0710 != 0710 {
		return ErrInvalid
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != c.ServerUID || st.Gid != c.SharedGID {
		return ErrInvalid
	}
	return nil
}

type socketListener struct {
	*net.UnixListener
	config     SocketConfig
	file       os.FileInfo
	once       sync.Once
	closeError error
	slots      chan struct{}
}

type countedConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *countedConn) Close() error { e := c.Conn.Close(); c.once.Do(c.release); return e }

// clearStale removes only this server's own dead socket, left by a killed
// process. Any other file, a foreign owner or a live listener stays untouched.
func clearStale(c SocketConfig) error {
	info, e := os.Lstat(c.Path)
	if errors.Is(e, os.ErrNotExist) {
		return nil
	}
	if e != nil || info.Mode()&os.ModeSocket == 0 {
		return ErrInvalid
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != c.ServerUID {
		return ErrInvalid
	}
	conn, e := net.DialTimeout("unix", c.Path, time.Second)
	if e == nil {
		_ = conn.Close()
		return ErrInvalid
	}
	if !errors.Is(e, syscall.ECONNREFUSED) {
		return ErrInvalid
	}
	now, e := os.Lstat(c.Path)
	if e != nil || !os.SameFile(info, now) || os.Remove(c.Path) != nil {
		return ErrInvalid
	}
	return nil
}

// Listen never removes an unknown file or creates a public TCP fallback.
func Listen(c SocketConfig) (net.Listener, error) {
	if e := c.validate(); e != nil || uint32(os.Geteuid()) != c.ServerUID {
		return nil, ErrInvalid
	}
	if e := clearStale(c); e != nil {
		return nil, e
	}
	l, e := net.ListenUnix("unix", &net.UnixAddr{Name: c.Path, Net: "unix"})
	if e != nil {
		return nil, ErrUnavailable
	}
	l.SetUnlinkOnClose(false)
	info, e := os.Lstat(c.Path)
	if e != nil {
		_ = l.Close()
		return nil, ErrUnavailable
	}
	wrapped := &socketListener{UnixListener: l, config: c, file: info, slots: make(chan struct{}, 8)}
	if e = os.Chown(c.Path, int(c.ServerUID), int(c.SharedGID)); e == nil {
		e = os.Chmod(c.Path, 0660)
	}
	if e != nil {
		_ = wrapped.Close()
		return nil, ErrInvalid
	}
	return wrapped, nil
}
func (l *socketListener) Accept() (net.Conn, error) {
	for {
		c, e := l.AcceptUnix()
		if e != nil {
			return nil, e
		}
		uid, e := peerUID(c)
		if e == nil && uid == l.config.PortalUID {
			select {
			case l.slots <- struct{}{}:
				return &countedConn{Conn: c, release: func() { <-l.slots }}, nil
			default:
			}
		}
		_ = c.Close()
	}
}
func (l *socketListener) Close() error {
	l.once.Do(func() {
		l.closeError = l.UnixListener.Close()
		// Never delete a replacement pathname created by another process.
		if now, e := os.Lstat(l.config.Path); e == nil && os.SameFile(l.file, now) {
			_ = os.Remove(l.config.Path)
		}
	})
	return l.closeError
}

func dial(ctx context.Context, c SocketConfig) (net.Conn, error) {
	if e := c.validate(); e != nil || uint32(os.Geteuid()) != c.PortalUID {
		return nil, ErrUnavailable
	}
	info, e := os.Lstat(c.Path)
	if e != nil || info.Mode()&os.ModeSocket == 0 || info.Mode().Perm() != 0660 {
		return nil, ErrUnavailable
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != c.ServerUID || st.Gid != c.SharedGID {
		return nil, ErrUnavailable
	}
	conn, e := (&net.Dialer{}).DialContext(ctx, "unix", c.Path)
	if e != nil {
		return nil, ErrUnavailable
	}
	u, ok := conn.(*net.UnixConn)
	if !ok {
		_ = conn.Close()
		return nil, ErrUnavailable
	}
	uid, e := peerUID(u)
	if e != nil || uid != c.ServerUID {
		_ = u.Close()
		return nil, ErrUnavailable
	}
	return u, nil
}
