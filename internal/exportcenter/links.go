package exportcenter

import (
	"bytes"
	"crypto/rsa"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/cloudfront/sign"
)

// filesRoot holds the finished files. CloudFront has it as its origin path, so
// no address reaches the chunks or anything else in the bucket.
const filesRoot = "files/"

// Links signs download addresses of a CloudFront domain. Each is good for one
// file until it expires; CloudFront checks both, nothing is stored here.
type Links struct {
	base   string
	signer *sign.URLSigner
}

func NewLinks(base, keyID string, privateKey []byte) (*Links, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || strings.Trim(u.Path, "/") != "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil ||
		u.Scheme != "https" && (u.Scheme != "http" || !strings.HasSuffix(u.Hostname(), "localhost")) {
		return nil, errors.New("the download address must be https://<domain>")
	}
	if keyID == "" || url.QueryEscape(keyID) != keyID {
		return nil, errors.New("invalid download key id")
	}
	key, err := sign.LoadPEMPrivKeyPKCS8AsSigner(bytes.NewReader(privateKey))
	if err != nil { // the other common form of the same key
		key, err = sign.LoadPEMPrivKey(bytes.NewReader(privateKey))
	}
	if err != nil { // not quoted: it may contain the key
		return nil, errors.New("invalid download private key")
	}
	if k, ok := key.(*rsa.PrivateKey); !ok || k.N.BitLen() != 2048 { // what CloudFront accepts
		return nil, errors.New("the download private key must be RSA 2048")
	}
	s := sign.NewURLSigner(keyID, key)
	s.HashAlg = sign.HashSHA256
	return &Links{u.Scheme + "://" + u.Host + "/", s}, nil
}

// Link is the address of a finished file.
func (l *Links) Link(key string, valid time.Duration) (string, error) {
	path, ok := strings.CutPrefix(key, filesRoot)
	if !ok || path == "" || strings.ContainsAny(path, "?*#%\\ ") || strings.Contains(path, "..") { // wildcards would sign more than one file
		return "", errors.New("not a finished file")
	}
	return l.signer.Sign(l.base+path, time.Now().Add(valid))
}
