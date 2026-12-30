//go:build !linux && !darwin

package portal

import "net"

func peerUID(*net.UnixConn) (uint32, error) { return 0, ErrUnavailable }
