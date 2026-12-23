package pgstore

import (
	"errors"
	"github.com/jackc/pgx/v5/pgconn"
	"testing"
)

func TestPolicyEpochConstantsKeepPrecisionAndType(t *testing.T) {
	for _, tc := range []struct {
		epoch    int64
		expected string
	}{
		{1, "1"}, {2147483647, "2147483647"}, {2147483648, "'2147483648'::bigint"},
		{9007199254740993, "'9007199254740993'::bigint"}, {9223372036854775807, "'9223372036854775807'::bigint"},
	} {
		if got := policyEpochLiteral(tc.epoch); got != tc.expected {
			t.Fatal(got, tc.expected)
		}
	}
	if expectedPolicyExpression("accounts", 2147483648) != "((site_id = 'aliyun-hk'::text) AND (source_epoch = '2147483648'::bigint))" {
		t.Fatal("unexpected typed expression")
	}
	other := migrationError(6, &pgconn.PgError{Code: "55000", Message: "unrelated maintenance condition"})
	if errors.Is(other, ErrDirectoryHistoryUnverified) {
		t.Fatal("unrelated same-state failure mislabeled", other)
	}
}

func TestDirectoryGateErrorIsSpecificAndPreservesCause(t *testing.T) {
	blocked := &pgconn.PgError{Code: "55000", Message: "legacy directory publication requires verification"}
	err := migrationError(6, blocked)
	var cause *pgconn.PgError
	if !errors.Is(err, ErrDirectoryHistoryUnverified) || !errors.As(err, &cause) || cause != blocked {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		version int
		code    string
	}{{5, "55000"}, {6, "55P03"}, {7, "55000"}} {
		if e := migrationError(tc.version, &pgconn.PgError{Code: tc.code}); errors.Is(e, ErrDirectoryHistoryUnverified) {
			t.Fatal("unrelated failure mislabeled", e)
		}
	}
}
