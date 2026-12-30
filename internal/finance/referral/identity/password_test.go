package identity

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestPasswordsSaltMatchAndMismatch(t *testing.T) {
	p := NewPasswords()
	ctx := context.Background()
	first, e := p.Hash(ctx, "fixture-secret-password")
	if e != nil {
		t.Fatal(e)
	}
	second, e := p.Hash(ctx, "fixture-secret-password")
	if e != nil {
		t.Fatal(e)
	}
	if first == second || strings.Contains(first, "fixture") {
		t.Fatal("salt or plaintext")
	}
	if e = p.Verify(ctx, first, "fixture-secret-password"); e != nil {
		t.Fatal(e)
	}
	if e = p.Verify(ctx, first, "wrong-fixture-password"); !errors.Is(e, ErrUnauthenticated) {
		t.Fatal(e)
	}
}
func TestPasswordsRejectUnboundedWorkAndInput(t *testing.T) {
	p := NewPasswords()
	ctx := context.Background()
	for _, v := range []string{"short", strings.Repeat("x", 1025)} {
		if _, e := p.Hash(ctx, v); !errors.Is(e, ErrInvalid) {
			t.Fatal(e)
		}
	}
	for _, record := range []string{"", "$argon2id$v=19$m=999999999,t=2,p=1$aaa$bbb", passwordPrefix + "bad$bad", strings.Repeat("x", 257)} {
		if e := p.Verify(ctx, record, "fixture-secret-password"); !errors.Is(e, ErrUnauthenticated) {
			t.Fatal(e)
		}
	}
}
func TestPasswordsAdmissionAndCancelledWork(t *testing.T) {
	p := NewPasswords()
	p.slots <- struct{}{}
	p.slots <- struct{}{}
	if _, e := p.Hash(context.Background(), "fixture-secret-password"); !errors.Is(e, ErrBusy) {
		t.Fatal(e)
	}
	<-p.slots
	<-p.slots
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e := p.Hash(ctx, "fixture-secret-password"); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
}
