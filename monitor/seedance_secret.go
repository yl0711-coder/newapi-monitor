package monitor

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"strconv"
)

func (m *Monitor) sdSecure() bool {
	s := m.cfg.Seedance
	return len(s.Secret) >= 32 && s.Secret != m.cfg.SessionSecret && s.Secret != m.cfg.UpstreamCredentialSecret && sdLabel.MatchString(s.KeyVersion)
}
func (m *Monitor) sdCipher(d sdDelivery, purpose string) (cipher.AEAD, []byte, error) {
	if !m.sdSecure() {
		return nil, nil, errWBForbidden
	}
	key := sha256.Sum256([]byte("sd/1/" + m.cfg.Seedance.Secret))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, nil, err
	}
	a, err := cipher.NewGCM(block)
	aad := []byte(wbJSON([]string{m.cfg.Seedance.Environment, d.Customer, d.ID, purpose, strconv.FormatInt(d.Version, 10), m.cfg.Seedance.KeyVersion, d.Provider, d.Account, d.Project, d.Origin, d.Model, d.Protocol}))
	return a, aad, err
}
func (m *Monitor) sdSeal(d sdDelivery, purpose, raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	a, aad, err := m.sdCipher(d, purpose)
	if err != nil {
		return "", err
	}
	b := make([]byte, a.NonceSize())
	if _, err = rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawStdEncoding.EncodeToString(a.Seal(b, b, []byte(raw), aad)), nil
}
func (m *Monitor) sdOpen(d sdDelivery, purpose, sealed string) (string, error) {
	a, aad, err := m.sdCipher(d, purpose)
	if err != nil {
		return "", err
	}
	b, err := base64.RawStdEncoding.DecodeString(sealed)
	if err != nil || len(b) < a.NonceSize() {
		return "", errWBForbidden
	}
	plain, err := a.Open(nil, b[:a.NonceSize()], b[a.NonceSize():], aad)
	if err != nil {
		return "", errWBForbidden
	}
	return string(plain), nil
}
func (m *Monitor) sdIdentifier(d sdDelivery) string {
	s := m.cfg.Seedance
	if d.Identifier != "server" || len(s.IdentifierSecret) < 32 || s.Secret == s.IdentifierSecret || s.IdentifierSecret == m.cfg.SessionSecret {
		return ""
	}
	return wbDigest(s.IdentifierSecret, "sd-identifier-v1", s.Environment, d.Project, d.Customer)
}
