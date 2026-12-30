package identity

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"golang.org/x/crypto/argon2"
	"strings"
)

const passwordPrefix = "$argon2id$v=19$m=19456,t=2,p=1$"

// Passwords is allocated ONCE per composition root. Admission is nonblocking;
// two concurrent hashes bound Argon2 memory, not two workers per HTTP request.
type Passwords struct{ slots chan struct{} }

func NewPasswords() *Passwords { return &Passwords{slots: make(chan struct{}, 2)} }
func (p *Passwords) admit(ctx context.Context) (func(), error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	select {
	case p.slots <- struct{}{}:
		return func() { <-p.slots }, nil
	default:
		return nil, ErrBusy
	}
}
func (p *Passwords) Hash(ctx context.Context, password string) (string, error) {
	if len(password) < 12 || len(password) > 1024 {
		return "", ErrInvalid
	}
	release, e := p.admit(ctx)
	if e != nil {
		return "", e
	}
	defer release()
	salt := make([]byte, 16)
	if _, e = rand.Read(salt); e != nil {
		return "", e
	}
	secret := []byte(password)
	defer clear(secret)
	key := argon2.IDKey(secret, salt, 2, 19456, 1, 32)
	defer clear(key)
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	return passwordPrefix + base64.RawStdEncoding.EncodeToString(salt) + "$" + base64.RawStdEncoding.EncodeToString(key), nil
}
func (p *Passwords) Verify(ctx context.Context, record, password string) error {
	if len(record) > 256 || len(password) > 1024 || !strings.HasPrefix(record, passwordPrefix) {
		return ErrUnauthenticated
	}
	parts := strings.Split(strings.TrimPrefix(record, passwordPrefix), "$")
	if len(parts) != 2 {
		return ErrUnauthenticated
	}
	salt, e := base64.RawStdEncoding.DecodeString(parts[0])
	if e != nil || len(salt) != 16 {
		return ErrUnauthenticated
	}
	want, e := base64.RawStdEncoding.DecodeString(parts[1])
	if e != nil || len(want) != 32 {
		return ErrUnauthenticated
	}
	defer clear(want)
	release, e := p.admit(ctx)
	if e != nil {
		return e
	}
	defer release()
	secret := []byte(password)
	defer clear(secret)
	got := argon2.IDKey(secret, salt, 2, 19456, 1, 32)
	defer clear(got)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if subtle.ConstantTimeCompare(got, want) != 1 {
		return ErrUnauthenticated
	}
	return nil
}
