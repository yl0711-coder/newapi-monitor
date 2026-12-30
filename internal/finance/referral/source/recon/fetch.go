//go:build unix

package recon

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ErrUnavailable is a transport/incomplete-read failure, not a bad original.
// No URL, response body, upstream error or redirect target leaves this adapter.
var ErrUnavailable = errors.New("Recon source unavailable")

// FetchLocal is for an explicitly authorized internal job only. The trusted
// runner must verify the local Recon endpoint (or authenticated tunnel), the
// producer and the independent permit before calling. Never expose it to a
// portal request. One attempt; no fallback to latest, other host or month.
func (a *Archive) FetchLocal(ctx context.Context, p Permit) (Receipt, bool, error) {
	return a.fetch(ctx, p, closeTransport())
}
func closeTransport() *http.Transport {
	return &http.Transport{
		DialContext:       (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
		DisableKeepAlives: true, DisableCompression: true, MaxResponseHeaderBytes: 32 << 10,
	}
}

func (a *Archive) fetch(ctx context.Context, p Permit, t http.RoundTripper) (Receipt, bool, error) {
	return a.fetchFrom(ctx, localOrigin, p, t)
}

const localOrigin = "http://127.0.0.1:8095"

// ErrNoClose is the provider's explicit "this month is not finalized" answer.
var ErrNoClose = errors.New("Recon month not finalized")

// CloseClient reads finalized months from one operator-configured private Recon
// address. It has no proxy, credentials, redirects or public-network fallback.
type CloseClient struct {
	archive *Archive
	origin  string
	t       http.RoundTripper
}

func NewCloseClient(a *Archive, origin string) (*CloseClient, error) {
	if origin == "" {
		origin = localOrigin
	}
	u, err := url.Parse(origin)
	if a == nil || err != nil || u.Scheme != "http" || u.Host == "" || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.Opaque != "" {
		return nil, ErrInvalid
	}
	// Plain HTTP is acceptable only on this host or a private container network:
	// a private address, or a single-label service name.
	if ip := net.ParseIP(u.Hostname()); ip != nil && !ip.IsLoopback() && !ip.IsPrivate() || ip == nil && strings.Contains(u.Hostname(), ".") {
		return nil, ErrInvalid
	}
	return &CloseClient{archive: a, origin: origin, t: closeTransport()}, nil
}
func (c *CloseClient) Archive() *Archive { return c.archive }

// Latest returns the newest finalized version and its fingerprint. The body is
// drained but not used; the pinned original is read separately by Fetch.
func (c *CloseClient) Latest(ctx context.Context, month string) (int64, string, error) {
	part, err := fetchPart(ctx, c.t, c.origin, "/close.csv?m="+url.QueryEscape(month), "text/csv")
	if err != nil {
		return 0, "", err
	}
	seq, err := strconv.ParseInt(single(part.Header, "X-Recon-Close-Seq"), 10, 64)
	facts := single(part.Header, "X-Recon-Facts-SHA256")
	if err != nil || seq < 1 || !validDigest(facts) {
		return 0, "", ErrInvalid
	}
	return seq, facts, nil
}
func (c *CloseClient) Fetch(ctx context.Context, p Permit) (Receipt, error) {
	if p.Sequence < 1 {
		return Receipt{}, ErrInvalid
	}
	r, _, err := c.archive.fetchFrom(ctx, c.origin, p, c.t)
	return r, err
}

// Current reads one matching audit/export pair of a month that is not finalized
// yet. It is verified like an archived original but kept in memory only: it
// changes every hour and is never evidence for a finalized amount.
func (c *CloseClient) Current(ctx context.Context, p Permit) (Batch, error) {
	if _, _, err := bounds(p); err != nil || p.Sequence != 0 || p.FactsSHA256 != "" {
		return Batch{}, ErrInvalid
	}
	// Recon can recalculate between the two reads. One more pair settles that; a
	// pair that still disagrees is a real problem.
	b, err := c.currentPair(ctx, p)
	if errors.Is(err, ErrInvalid) && ctx.Err() == nil {
		b, err = c.currentPair(ctx, p)
	}
	return b, err
}
func (c *CloseClient) currentPair(ctx context.Context, p Permit) (Batch, error) {
	evidence, err := fetchAudit(ctx, c.t, c.origin, p)
	if err != nil {
		return Batch{}, err
	}
	facts, err := fetchPart(ctx, c.t, c.origin, "/export.csv?m="+p.Month, "text/csv")
	if err != nil {
		return Batch{}, err
	}
	return Current(ctx, p, facts, evidence)
}

func fetchAudit(ctx context.Context, t http.RoundTripper, origin string, p Permit) (Artifact, error) {
	audit, err := fetchPart(ctx, t, origin, "/audit.json?m="+p.Month, "application/json")
	if err != nil {
		return Artifact{}, err
	}
	h := audit.Header
	hash := single(h, "X-Recon-Facts-SHA256")
	if single(h, "X-Recon-Audit-Schema") != "1" || single(h, "X-Recon-Basis") != "current-calculation" ||
		!validDigest(hash) || p.FactsSHA256 != "" && p.FactsSHA256 != hash {
		return Artifact{}, ErrInvalid
	}
	return audit, nil
}

func (a *Archive) fetchFrom(ctx context.Context, origin string, p Permit, t http.RoundTripper) (Receipt, bool, error) {
	if _, _, err := bounds(p); err != nil || (p.Sequence > 0 || p.FactsSHA256 != "") && !validDigest(p.FactsSHA256) {
		return Receipt{}, false, ErrInvalid
	}
	return a.withReceiver(func() (Receipt, bool, error) {
		path := "/close.csv?m=" + p.Month + "&seq=" + strconv.FormatInt(p.Sequence, 10) + "&detail=1"
		var evidence *Artifact
		if p.Sequence == 0 {
			audit, err := fetchAudit(ctx, t, origin, p)
			if err != nil {
				return Receipt{}, false, err
			}
			evidence = &audit
			path = "/export.csv?m=" + p.Month
		}
		facts, err := fetchPart(ctx, t, origin, path, "text/csv")
		if err != nil {
			return Receipt{}, false, err
		}
		// Receive is the only publication path: it checks the actual bytes,
		// namespace, headers, and cross-file controls before atomic publication.
		r, replay, err := a.receive(ctx, p, facts, evidence)
		if errors.Is(err, ErrInvalid) && ctx.Err() != nil {
			return Receipt{}, false, ctx.Err()
		}
		return r, replay, err
	})
}

// Read sequentially before touching storage. Even an interrupted chunked
// transfer must stay distinct from malformed CSV. RoundTrip does not follow
// redirects; the production transport uses no proxy, cookie jar or credentials.
func fetchPart(parent context.Context, t http.RoundTripper, origin, path, media string) (Artifact, error) {
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return Artifact{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+path, nil)
	if err != nil {
		return Artifact{}, ErrInvalid
	}
	req.Header.Set("Accept", media)
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("Cache-Control", "no-store")
	res, err := t.RoundTrip(req)
	if err != nil {
		if ctx.Err() != nil {
			return Artifact{}, ctx.Err()
		}
		return Artifact{}, ErrUnavailable
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNotFound {
		// A wrong address or a Recon without this interface also answers 404. Only
		// Recon's own plain-text answer means that the month is still open.
		text, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		if !strings.HasPrefix(res.Header.Get("Content-Type"), "text/plain") || len(bytes.TrimSpace(text)) == 0 || bytes.HasPrefix(text, []byte("404 page not found")) {
			return Artifact{}, ErrUnavailable
		}
		return Artifact{}, errors.Join(ErrUnavailable, ErrNoClose)
	}
	if res.StatusCode != http.StatusOK {
		return Artifact{}, ErrUnavailable
	}
	if res.ContentLength > maxBytes || res.Uncompressed || len(res.Header.Values("Content-Encoding")) != 0 ||
		len(res.Header.Values("Content-Range")) != 0 {
		return Artifact{}, ErrInvalid
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxBytes+1))
	if ctx.Err() != nil {
		return Artifact{}, ctx.Err()
	}
	if err != nil || res.ContentLength >= 0 && int64(len(data)) < res.ContentLength {
		return Artifact{}, ErrUnavailable
	}
	if len(data) > maxBytes || res.ContentLength >= 0 && int64(len(data)) != res.ContentLength {
		return Artifact{}, ErrInvalid
	}
	return Artifact{Body: bytes.NewReader(data), Header: res.Header}, nil
}
