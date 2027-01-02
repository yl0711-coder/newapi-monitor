package monitor

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"time"
)

func sdPublicTarget(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() || !ip.Is4() {
		return false
	}
	for _, cidr := range []string{"0.0.0.0/8", "100.64.0.0/10", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "240.0.0.0/4"} {
		if netip.MustParsePrefix(cidr).Contains(ip) {
			return false
		}
	}
	return true
}
func sdArkClient() *http.Client {
	return sdHostClient("ark.cn-beijing.volces.com")
}
func sdHostClient(host string) *http.Client {
	dial := func(ctx context.Context, _, addr string) (net.Conn, error) {
		if addr != host+":443" {
			return nil, errWBForbidden
		}
		ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip4", host)
		if err != nil {
			return nil, err
		}
		if len(ips) == 0 {
			return nil, errWBForbidden
		}
		for _, ip := range ips {
			if !sdPublicTarget(ip) {
				return nil, errWBForbidden
			}
		}
		dst := netip.AddrPortFrom(ips[0].Unmap(), 443)
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", dst.String())
		if err != nil {
			return nil, err
		}
		if conn.RemoteAddr().String() != dst.String() {
			_ = conn.Close()
			return nil, errWBForbidden
		}
		return conn, nil
	}
	return &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DialContext: dial, DisableKeepAlives: true, MaxResponseHeaderBytes: 16384}}
}

func sdNetworkFailure(err error) string {
	var dns *net.DNSError
	var cert x509.UnknownAuthorityError
	var trust *tls.CertificateVerificationError
	var timeout net.Error
	switch {
	case errors.As(err, &dns):
		return "DNSFailure"
	case errors.As(err, &cert) || errors.As(err, &trust):
		return "TLSFailure"
	case errors.As(err, &timeout) && timeout.Timeout():
		return "NetworkTimeout"
	default:
		return "TransportFailure"
	}
}
