package exportcenter

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"
)

func testKey(t *testing.T, bits int) (*rsa.PrivateKey, []byte) {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, bits)
	if err != nil {
		t.Fatal(err)
	}
	return k, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(k)})
}

// accepts checks an address as CloudFront does, without the signing library:
// the signature covers the address before the signing parameters, and the time.
func accepts(pub *rsa.PublicKey, link string, now time.Time) bool {
	base, rest, _ := strings.Cut(link, "?")
	q, err := url.ParseQuery(rest)
	if err != nil {
		return false
	}
	var own []string
	for _, p := range strings.Split(rest, "&") {
		if k, _, _ := strings.Cut(p, "="); k != "Expires" && k != "Signature" && k != "Key-Pair-Id" && k != "Hash-Algorithm" {
			own = append(own, p)
		}
	}
	if len(own) > 0 {
		base += "?" + strings.Join(own, "&")
	}
	until, err := strconv.ParseInt(q.Get("Expires"), 10, 64)
	if err != nil || now.Unix() >= until || q.Get("Key-Pair-Id") != "KTEST" || q.Get("Hash-Algorithm") != "SHA256" {
		return false
	}
	sig, err := base64.StdEncoding.DecodeString(strings.NewReplacer("-", "+", "_", "=", "~", "/").Replace(q.Get("Signature")))
	if err != nil {
		return false
	}
	sum := sha256.Sum256(fmt.Appendf(nil, `{"Statement":[{"Resource":"%s","Condition":{"DateLessThan":{"AWS:EpochTime":%d}}}]}`, base, until))
	return rsa.VerifyPKCS1v15(pub, crypto.SHA256, sum[:], sig) == nil
}

func TestLinkOpensOneFileForALimitedTime(t *testing.T) {
	key, pemKey := testKey(t, 2048)
	l, err := NewLinks("https://dl.example.com", "KTEST", pemKey)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	link, err := l.Link("files/a/0123abcd.zip", 30*time.Minute)
	if err != nil || !strings.HasPrefix(link, "https://dl.example.com/a/0123abcd.zip?Expires=") {
		t.Fatal(link, err)
	}
	for _, after := range []time.Duration{0, 15 * time.Minute, 30*time.Minute - 2*time.Second} {
		if !accepts(&key.PublicKey, link, now.Add(after)) {
			t.Fatal("refused before its time", after)
		}
	}
	for _, after := range []time.Duration{30*time.Minute + 2*time.Second, 24 * time.Hour} {
		if accepts(&key.PublicKey, link, now.Add(after)) {
			t.Fatal("accepted after its time", after)
		}
	}
	other, _ := l.Link("files/a/4567ef01.zip", 30*time.Minute)
	_, otherSign, _ := strings.Cut(other, "?")
	u, _ := url.Parse(link)
	until := u.Query().Get("Expires")
	later := strconv.FormatInt(now.Add(99*time.Hour).Unix(), 10)
	for name, x := range map[string]string{
		"another file":        strings.Replace(link, "0123abcd", "4567ef01", 1),
		"another folder":      strings.Replace(link, "/a/", "/b/", 1),
		"the folder":          strings.Replace(link, "0123abcd.zip", "", 1),
		"a wildcard":          strings.Replace(link, "0123abcd.zip", "*", 1),
		"another type":        strings.Replace(link, ".zip", ".csv", 1),
		"going up":            strings.Replace(link, "/a/0123abcd.zip", "/a/../../chunks/1/0", 1),
		"another domain":      strings.Replace(link, "dl.example", "dx.example", 1),
		"another parameter":   strings.Replace(link, "?", "?versionId=1&", 1),
		"more time":           strings.Replace(link, until, later, 1),
		"no signature":        strings.Split(link, "?")[0],
		"a signature swapped": strings.Split(link, "?")[0] + "?" + otherSign,
	} {
		if x == link || accepts(&key.PublicKey, x, now) {
			t.Error("accepted:", name, x)
		}
	}
	stranger, _ := testKey(t, 2048)
	if accepts(&stranger.PublicKey, link, now) {
		t.Error("accepted with another key")
	}
	for _, k := range []string{"chunks/1/0", "files/", "files/a/*", "files/a/?.zip", "files/../chunks/1/0", "x", "", "/files/a/1.zip", "files/a/1.zip#x", "files/a/%2e.zip"} {
		if x, err := l.Link(k, time.Minute); err == nil {
			t.Error("signed", k, x)
		}
	}
}

func TestLinksRefuseAWrongConfiguration(t *testing.T) {
	key, pemKey := testKey(t, 2048)
	_, small := testKey(t, 1024)
	pkcs8, _ := x509.MarshalPKCS8PrivateKey(key)
	if _, err := NewLinks("https://dl.example.com/", "K", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})); err != nil {
		t.Fatal("PKCS #8 is a common form of the key", err)
	}
	if _, err := NewLinks("http://dl.localhost:1", "K", pemKey); err != nil {
		t.Fatal("local tests", err)
	}
	ec, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ecRaw, _ := x509.MarshalPKCS8PrivateKey(ec)
	public := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: x509.MarshalPKCS1PublicKey(&key.PublicKey)})
	for name, x := range map[string]struct {
		base, id string
		key      []byte
	}{
		"plain http": {"http://dl.example.com", "K", pemKey}, "a path": {"https://dl.example.com/x", "K", pemKey}, "a query": {"https://dl.example.com?x=1", "K", pemKey},
		"no scheme": {"dl.example.com", "K", pemKey}, "no key id": {"https://dl.example.com", "", pemKey}, "a strange key id": {"https://dl.example.com", "K&x=1", pemKey},
		"no key": {"https://dl.example.com", "K", nil}, "not a key": {"https://dl.example.com", "K", []byte("secret-text")}, "a small key": {"https://dl.example.com", "K", small},
		"the public key": {"https://dl.example.com", "K", public}, "another kind of key": {"https://dl.example.com", "K", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: ecRaw})},
	} {
		if _, err := NewLinks(x.base, x.id, x.key); err == nil || strings.Contains(err.Error(), "secret-text") {
			t.Error(name, err)
		}
	}
}
