package monitor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func newChannelUpstreamTestMonitor(t *testing.T) *Monitor {
	t.Helper()
	m := newStabilityTestMonitor(t)
	m.cfg.SessionSecret = "fixed-channel-upstream-test-secret"
	m.cfg.UpstreamSyncTimeoutSec = 3
	m.upstreamAICodeWithInterval = time.Millisecond
	m.upstreamCredentialPersistent = true
	guard := newUpstreamHostGuard(m.storeDB, upstreamHostGuardOptions{
		Clock: realUpstreamGuardClock{}, Jitter: func() time.Duration { return 0 }, MinInterval: 0,
	})
	m.upstreamClient = installUpstreamHostGuardForTest(newUpstreamHTTPClient(upstreamSyncTimeout(m.cfg)), m.storeDB, guard)
	t.Cleanup(m.upstreamClient.CloseIdleConnections)
	return m
}

func TestChannelUpstreamCredentialEncryptionAndURLValidation(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	const token = "secret-token-that-must-not-appear"
	sealed, err := m.sealUpstreamCredential("last-api.ai", upstreamProviderNewAPI, newAPICredential{AccessToken: token})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(sealed, token) {
		t.Fatal("credential ciphertext contains plaintext token")
	}
	row := ChannelUpstreamAccount{Domain: "last-api.ai", Provider: upstreamProviderNewAPI, Credential: sealed, CredentialVersion: upstreamCredentialVersion}
	var decoded newAPICredential
	if err := m.openUpstreamCredential(row, &decoded); err != nil || decoded.AccessToken != token {
		t.Fatalf("decrypt credential: token=%q err=%v", decoded.AccessToken, err)
	}
	row.Domain = "other.example"
	if err := m.openUpstreamCredential(row, &decoded); err == nil {
		t.Fatal("ciphertext must be bound to domain/provider through AEAD AAD")
	}

	valid := channelUpstreamSaveInput{Domain: "last-api.ai", Provider: upstreamProviderNewAPI, BaseURL: "https://panel.last-api.ai/", UserID: 7}
	if err := validateChannelUpstreamInput(&valid); err != nil || valid.BaseURL != "https://panel.last-api.ai" {
		t.Fatalf("valid upstream URL rejected or not normalized: base=%q err=%v", valid.BaseURL, err)
	}
	for _, input := range []channelUpstreamSaveInput{
		{Domain: "last-api.ai", Provider: upstreamProviderNewAPI, BaseURL: "http://panel.last-api.ai", UserID: 7},
		{Domain: "last-api.ai", Provider: upstreamProviderNewAPI, BaseURL: "https://evil.example", UserID: 7},
		{Domain: "last-api.ai", Provider: upstreamProviderNewAPI, BaseURL: "https://panel.last-api.ai?token=x", UserID: 7},
	} {
		if err := validateChannelUpstreamInput(&input); err == nil {
			t.Fatalf("unsafe/mismatched upstream URL accepted: %+v", input)
		}
	}
}

func TestLegacyUpstreamCredentialsAreTransactionallyRotatedToDedicatedSecret(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	const (
		domain    = "legacy-upstream.example"
		oldSecret = "legacy-session-secret-for-upstream"
		newSecret = "dedicated-upstream-secret-after-upgrade"
		token     = "legacy-access-token"
	)
	m.cfg.SessionSecret = oldSecret
	m.cfg.UpstreamCredentialSecret = ""
	sealed, err := m.sealUpstreamCredential(domain, upstreamProviderNewAPI, newAPICredential{AccessToken: token})
	if err != nil {
		t.Fatal(err)
	}
	row := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderNewAPI, Credential: sealed,
		CredentialVersion: upstreamCredentialVersion,
	}
	if err := m.storeDB.Create(&row).Error; err != nil {
		t.Fatal(err)
	}

	m.cfg.UpstreamCredentialSecret = newSecret
	if err := m.migrateLegacyUpstreamCredentialEncryption(); err != nil {
		t.Fatal(err)
	}
	var rotated ChannelUpstreamAccount
	if err := m.storeDB.First(&rotated, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if rotated.Credential == sealed {
		t.Fatal("legacy credential was not re-sealed with the dedicated secret")
	}
	var decoded newAPICredential
	if err := m.openUpstreamCredential(rotated, &decoded); err != nil || decoded.AccessToken != token {
		t.Fatalf("dedicated secret cannot open rotated credential: token=%q err=%v", decoded.AccessToken, err)
	}

	legacy := &Monitor{cfg: m.cfg}
	legacy.cfg.UpstreamCredentialSecret = ""
	decoded = newAPICredential{}
	if err := legacy.openUpstreamCredential(rotated, &decoded); err == nil {
		t.Fatal("legacy session secret must not open a credential after rotation")
	}

	firstRotation := rotated.Credential
	if err := m.migrateLegacyUpstreamCredentialEncryption(); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.First(&rotated, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if rotated.Credential != firstRotation {
		t.Fatal("idempotent migration unexpectedly re-encrypted an already rotated credential")
	}
}

func TestLegacyUpstreamCredentialRotationRollsBackAllRowsOnCorruption(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	const (
		oldSecret = "legacy-session-secret-for-rollback"
		newSecret = "dedicated-upstream-secret-for-rollback"
	)
	m.cfg.SessionSecret = oldSecret
	m.cfg.UpstreamCredentialSecret = ""
	sealed, err := m.sealUpstreamCredential("a-valid.example", upstreamProviderNewAPI, newAPICredential{AccessToken: "valid-token"})
	if err != nil {
		t.Fatal(err)
	}
	rows := []ChannelUpstreamAccount{
		{Domain: "a-valid.example", Provider: upstreamProviderNewAPI, Credential: sealed, CredentialVersion: upstreamCredentialVersion},
		{Domain: "z-corrupt.example", Provider: upstreamProviderNewAPI, Credential: "not-valid-base64!", CredentialVersion: upstreamCredentialVersion},
	}
	if err := m.storeDB.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	m.cfg.UpstreamCredentialSecret = newSecret
	if err := m.migrateLegacyUpstreamCredentialEncryption(); err == nil {
		t.Fatal("corrupt credential must abort startup key rotation")
	}
	var after ChannelUpstreamAccount
	if err := m.storeDB.First(&after, "domain = ?", "a-valid.example").Error; err != nil {
		t.Fatal(err)
	}
	if after.Credential != sealed {
		t.Fatal("transaction committed a partial key rotation before encountering corruption")
	}
	legacy := &Monitor{cfg: m.cfg}
	legacy.cfg.UpstreamCredentialSecret = ""
	var decoded newAPICredential
	if err := legacy.openUpstreamCredential(after, &decoded); err != nil || decoded.AccessToken != "valid-token" {
		t.Fatalf("rollback did not preserve the legacy credential: token=%q err=%v", decoded.AccessToken, err)
	}
}

func TestOpenStoreAutomaticallyRotatesLegacyUpstreamCredentials(t *testing.T) {
	const (
		oldSecret = "legacy-session-secret-used-by-old-release"
		newSecret = "dedicated-upstream-secret-used-by-candidate"
		domain    = "startup-rotation.example"
	)
	dir := t.TempDir()
	mainPath := dir + "/nexus_monitor.db"
	factsPath := dir + "/usage-facts.db"
	legacy := &Monitor{cfg: Settings{
		StorePath: mainPath, UsageFactsStorePath: factsPath, SessionSecret: oldSecret,
	}}
	if err := legacy.openStore(mainPath); err != nil {
		t.Fatal(err)
	}
	sealed, err := legacy.sealUpstreamCredential(domain, upstreamProviderNewAPI, newAPICredential{AccessToken: "startup-token"})
	if err != nil {
		t.Fatal(err)
	}
	if err := legacy.storeDB.Create(&ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderNewAPI, Credential: sealed,
		CredentialVersion: upstreamCredentialVersion,
	}).Error; err != nil {
		t.Fatal(err)
	}
	legacyMainSQL, err := legacy.storeDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	legacyFactsSQL, err := legacy.usageFactsDB.DB()
	if err != nil {
		t.Fatal(err)
	}
	if err := legacyMainSQL.Close(); err != nil {
		t.Fatal(err)
	}
	if err := legacyFactsSQL.Close(); err != nil {
		t.Fatal(err)
	}

	upgraded := &Monitor{cfg: Settings{
		StorePath: mainPath, UsageFactsStorePath: factsPath,
		SessionSecret: oldSecret, UpstreamCredentialSecret: newSecret,
	}}
	if err := upgraded.openStore(mainPath); err != nil {
		t.Fatalf("candidate startup did not rotate legacy credentials: %v", err)
	}
	t.Cleanup(func() {
		if db, err := upgraded.storeDB.DB(); err == nil {
			_ = db.Close()
		}
		if db, err := upgraded.usageFactsDB.DB(); err == nil {
			_ = db.Close()
		}
	})
	var row ChannelUpstreamAccount
	if err := upgraded.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if row.Credential == sealed {
		t.Fatal("openStore returned without rotating the legacy ciphertext")
	}
	var credential newAPICredential
	if err := upgraded.openUpstreamCredential(row, &credential); err != nil || credential.AccessToken != "startup-token" {
		t.Fatalf("rotated startup credential is unavailable: token=%q err=%v", credential.AccessToken, err)
	}
}

func TestSyncNewAPIBalanceUsesUserTokenAndPublishedUnit(t *testing.T) {
	const token = "newapi-access"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/user/self":
			if r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("New-Api-User") != "23" {
				http.Error(w, `{"message":"bad auth"}`, http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota":"1230000"}}`))
		case "/api/status":
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota_per_unit":600000}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	row := ChannelUpstreamAccount{Provider: upstreamProviderNewAPI, BaseURL: server.URL, UserID: 23}
	result, _, err := syncNewAPIBalance(context.Background(), newUpstreamHTTPClient(3*time.Second), row, newAPICredential{AccessToken: token})
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(result.BalanceUSD-2.05) > 1e-12 || result.BalanceRaw != 1230000 || result.BalanceUnit != 600000 || result.UnitAssumed {
		t.Fatalf("unexpected NewAPI balance result: %+v", result)
	}
}

func TestSyncNewAPIBalancePreservesVerifiedUnitWhenStatusTemporarilyFails(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/user/self" {
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota":900000}}`))
			return
		}
		http.Error(w, `{"message":"temporary"}`, http.StatusServiceUnavailable)
	}))
	defer server.Close()

	row := ChannelUpstreamAccount{Provider: upstreamProviderNewAPI, BaseURL: server.URL, UserID: 23, BalanceUnit: 600000, UnitAssumed: false}
	result, _, err := syncNewAPIBalance(context.Background(), newUpstreamHTTPClient(3*time.Second), row, newAPICredential{AccessToken: "token"})
	if err != nil {
		t.Fatal(err)
	}
	if result.BalanceUSD != 1.5 || result.BalanceUnit != 600000 || result.UnitAssumed {
		t.Fatalf("temporary status failure replaced the verified unit: %+v", result)
	}
}

func TestSyncNewAPIBalanceRefreshesShortLivedBrowserSession(t *testing.T) {
	var refreshCalls atomic.Int64
	expiresAt := time.Now().Add(time.Hour).Unix()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/user/self":
			if r.Header.Get("New-Api-User") != "23" {
				http.Error(w, `{"message":"bad user"}`, http.StatusUnauthorized)
				return
			}
			if r.Header.Get("Authorization") != "Bearer access-new" {
				http.Error(w, `{"message":"expired"}`, http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota":1000000}}`))
		case "/api/user/auth/refresh":
			refreshCalls.Add(1)
			if r.Method != http.MethodPost || r.Header.Get("X-Auth-Session") != "sid-old" {
				http.Error(w, `{"message":"bad session"}`, http.StatusUnauthorized)
				return
			}
			_, _ = fmt.Fprintf(w, `{"success":true,"data":{"access_token":"access-new","access_expires_at":%d,"session":{"sid":"sid-new"}}}`, expiresAt*1000)
		case "/api/status":
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota_per_unit":500000}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	row := ChannelUpstreamAccount{Provider: upstreamProviderNewAPI, BaseURL: server.URL, UserID: 23}
	result, credential, err := syncNewAPIBalance(context.Background(), newUpstreamHTTPClient(3*time.Second), row, newAPICredential{AccessToken: "access-old", SessionID: "sid-old"})
	if err != nil {
		t.Fatal(err)
	}
	if result.BalanceUSD != 2 || credential.AccessToken != "access-new" || credential.SessionID != "sid-new" || credential.ExpiresAt != expiresAt || refreshCalls.Load() != 1 {
		t.Fatalf("browser session refresh mismatch: result=%+v credential=%+v refreshes=%d", result, credential, refreshCalls.Load())
	}
	protected := upstreamCredentialSecrets(credential)
	if len(protected) != 2 || protected[0] != "access-new" || protected[1] != "sid-new" {
		t.Fatalf("rotated credential secrets are not protected: %+v", protected)
	}
}

func TestNormalizeNewAPISessionIDAcceptsSIDOrSessionJSON(t *testing.T) {
	for input, want := range map[string]string{
		"sid-direct":           "sid-direct",
		`{"sid":"sid-json"}`:   "sid-json",
		`{"session_id":"sid"}`: "sid",
	} {
		got, err := normalizeNewAPISessionID(input)
		if err != nil || got != want {
			t.Fatalf("normalize session %q = %q, %v; want %q", input, got, err, want)
		}
	}
	for _, input := range []string{"{}", "{bad", "sid\nnewline"} {
		if _, err := normalizeNewAPISessionID(input); err == nil {
			t.Fatalf("invalid session accepted: %q", input)
		}
	}
}

func TestSyncAICodeWithBalanceUsesAPIKeyAndUSDResponse(t *testing.T) {
	const apiKey = "sk-acw-balance-test-secret"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/balance" || r.Header.Get("Authorization") != "Bearer "+apiKey {
			http.Error(w, `{"error":{"type":"UNAUTHORIZED","message":"bad key `+apiKey+`"}}`, http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"balance":"123.4567","currency":"USD"}}`))
	}))
	defer server.Close()
	client := newUpstreamHTTPClient(3 * time.Second)
	defer client.CloseIdleConnections()
	result, _, err := syncAICodeWithBalance(context.Background(), client, ChannelUpstreamAccount{
		Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
	}, aiCodeWithCredential{APIKey: apiKey})
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(result.BalanceUSD-123.4567) > 1e-12 || result.BalanceRaw != result.BalanceUSD || result.BalanceUnit != 1 || result.UnitAssumed {
		t.Fatalf("unexpected AICodeWith balance: %+v", result)
	}
	if got := aiCodeWithKeyIdentity([]string{apiKey}); strings.Contains(got, apiKey) || !strings.HasPrefix(got, "keys:1:") {
		t.Fatalf("API key identity is not a safe fingerprint: %q", got)
	}
}

func TestSyncAICodeWithBalanceKeepsCNYLedgerAtContractOneToOne(t *testing.T) {
	const apiKey = "sk-acw-cny-balance-test"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+apiKey {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"data":{"balance":"700.00","currency":"CNY"}}`))
	}))
	defer server.Close()

	result, _, err := syncAICodeWithBalance(context.Background(), newUpstreamHTTPClient(3*time.Second), ChannelUpstreamAccount{
		Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
	}, aiCodeWithCredential{APIKey: apiKey})
	if err != nil {
		t.Fatal(err)
	}
	if result.BalanceRaw != 700 || result.BalanceUnit != 1 || math.Abs(result.BalanceUSD-700) > 1e-12 {
		t.Fatalf("unexpected 1:1 CNY balance: %+v", result)
	}
}

func TestAICodeWithSaveValidationOnlyChecksChangedKeysAndOneBaseline(t *testing.T) {
	keys := make([]string, 60)
	for i := range keys {
		keys[i] = fmt.Sprintf("sk-acw-existing-%02d", i)
	}
	existing, err := normalizeAICodeWithCredential(aiCodeWithCredential{APIKeys: keys})
	if err != nil {
		t.Fatal(err)
	}
	next, err := applyAICodeWithSlotChanges(existing, []aicodeWithKeyAdditionInput{{Name: "new", APIKey: "sk-acw-new-60"}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	validation, count, err := aicodeWithSaveValidationCredential(&existing, next)
	if err != nil {
		t.Fatal(err)
	}
	validationKeys, err := aiCodeWithCredentialKeys(validation)
	if err != nil {
		t.Fatal(err)
	}
	keySet := make(map[string]struct{}, len(validationKeys))
	for _, key := range validationKeys {
		keySet[key] = struct{}{}
	}
	_, hasNewKey := keySet["sk-acw-new-60"]
	if count != 2 || len(validationKeys) != 2 || !hasNewKey {
		t.Fatalf("validation count=%d keys=%v, want one baseline plus the new key", count, validationKeys)
	}
	if _, count, err = aicodeWithSaveValidationCredential(&existing, existing); err != nil || count != 0 {
		t.Fatalf("unchanged credential should not call upstream: count=%d err=%v", count, err)
	}
	next = existing
	next.Slots = append([]aiCodeWithKeyCredential(nil), existing.Slots...)
	for i := 0; i < 5; i++ {
		next.Slots[i].Secret = fmt.Sprintf("sk-acw-replaced-%d", i)
	}
	if _, _, err = aicodeWithSaveValidationCredential(&existing, next); err == nil || !strings.Contains(err.Error(), "每次最多") {
		t.Fatalf("more than four changed keys must be rejected: %v", err)
	}
}

func TestAICodeWithSaveValidationPacesRequests(t *testing.T) {
	var mu sync.Mutex
	var calls []time.Time
	var firstResponse time.Time
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, time.Now())
		first := len(calls) == 1
		mu.Unlock()
		if first {
			// Simulate a first response slower than the configured gap.
			time.Sleep(25 * time.Millisecond)
			mu.Lock()
			firstResponse = time.Now()
			mu.Unlock()
		}
		_, _ = w.Write([]byte(`{"data":{"balance":"25","currency":"USD"}}`))
	}))
	defer server.Close()
	credential, err := normalizeAICodeWithCredential(aiCodeWithCredential{APIKeys: []string{"sk-acw-pace-1", "sk-acw-pace-2", "sk-acw-pace-3"}})
	if err != nil {
		t.Fatal(err)
	}
	const interval = 20 * time.Millisecond
	result, _, err := syncAICodeWithBalanceWithPacer(context.Background(), newUpstreamHTTPClient(time.Second), ChannelUpstreamAccount{
		Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
	}, credential, newUpstreamUsageRequestPacer(3, interval))
	if err != nil {
		t.Fatal(err)
	}
	if result.BalanceUSD != 25 {
		t.Fatalf("balance=%v", result.BalanceUSD)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 3 {
		t.Fatalf("calls=%d", len(calls))
	}
	if calls[1].Sub(firstResponse) < interval*3/4 {
		t.Fatal("slow first response collapsed the next request interval")
	}
	for i := 1; i < len(calls); i++ {
		if gap := calls[i].Sub(calls[i-1]); gap < interval-5*time.Millisecond {
			t.Fatalf("request %d gap=%v, want paced near %v", i+1, gap, interval)
		}
	}
}

func TestMigrateAICodeWithContractLedgerUnitIsAtomicAndIdempotent(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	row := ChannelUpstreamAccount{
		Domain: "aicodewith.com", Provider: upstreamProviderAICodeWith,
		BalanceKnown: true, BalanceRaw: 700, BalanceUSD: 100, BalanceUnit: 7,
	}
	if err := m.storeDB.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&ChannelUpstreamUsageHour{Domain: row.Domain, HourTs: 1, CostUSD: 10, Quota: 70, UnitPerUSD: 7}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&AICodeWithUsageStage{Domain: row.Domain, RoundID: "r1", SlotID: "acw_1", HourTs: 1, CostUSD: 5, Quota: 35}).Error; err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 2; pass++ {
		if err := m.migrateAICodeWithContractLedgerUnit(); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.storeDB.First(&row, "domain = ?", row.Domain).Error; err != nil {
		t.Fatal(err)
	}
	var usage ChannelUpstreamUsageHour
	var stage AICodeWithUsageStage
	if err := m.storeDB.First(&usage, "domain = ?", row.Domain).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.First(&stage, "domain = ?", row.Domain).Error; err != nil {
		t.Fatal(err)
	}
	if row.BalanceUSD != 700 || row.BalanceUnit != 1 || usage.CostUSD != 70 || usage.UnitPerUSD != 1 || stage.CostUSD != 35 {
		t.Fatalf("unexpected migrated 1:1 ledger: row=%+v usage=%+v stage=%+v", row, usage, stage)
	}
}

func TestAICodeWithNestedErrorMessageIsParsedWithoutLeakingKey(t *testing.T) {
	const apiKey = "sk-acw-reflected-secret"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		http.Error(w, `{"error":{"type":"UNAUTHORIZED","message":"invalid `+apiKey+`"}}`, http.StatusUnauthorized)
	}))
	defer server.Close()
	_, _, err := syncAICodeWithBalance(context.Background(), newUpstreamHTTPClient(3*time.Second), ChannelUpstreamAccount{
		Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
	}, aiCodeWithCredential{APIKey: apiKey})
	if err == nil {
		t.Fatal("unauthorized response unexpectedly succeeded")
	}
	message := sanitizeUpstreamErrorWithSecrets(err, apiKey)
	if strings.Contains(message, apiKey) || !strings.Contains(message, "[REDACTED]") {
		t.Fatalf("nested upstream error leaked API key: %q", message)
	}
}

func TestSyncAICodeWithBalanceRejectsKeysFromDifferentAccounts(t *testing.T) {
	keys := []string{"sk-acw-account-a", "sk-acw-account-b"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		balance := "10.00"
		if r.Header.Get("Authorization") == "Bearer "+keys[1] {
			balance = "20.00"
		}
		_, _ = fmt.Fprintf(w, `{"data":{"balance":%q,"currency":"USD"}}`, balance)
	}))
	defer server.Close()
	_, _, err := syncAICodeWithBalance(context.Background(), newUpstreamHTTPClient(3*time.Second), ChannelUpstreamAccount{
		Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
	}, aiCodeWithCredential{APIKeys: keys})
	if err == nil || !strings.Contains(err.Error(), "余额不一致") {
		t.Fatalf("keys from different balance accounts must not be merged: %v", err)
	}
}

func TestAICodeWithDynamicKeyListSafetyBoundaryAndMaskedCount(t *testing.T) {
	keys := make([]string, maxAICodeWithAPIKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("sk-acw-dynamic-%03d", i)
	}
	normalized, err := normalizeAICodeWithAPIKeys("", keys)
	if err != nil || len(normalized) != maxAICodeWithAPIKeys {
		t.Fatalf("dynamic key list rejected: count=%d err=%v", len(normalized), err)
	}
	tooMany := append(append([]string(nil), keys...), "sk-acw-over-limit")
	if _, err := normalizeAICodeWithAPIKeys("", tooMany); err == nil {
		t.Fatal("oversized key list must retain a bounded request/credential safety limit")
	}
	view := upstreamAccountView(ChannelUpstreamAccount{
		Provider: upstreamProviderAICodeWith,
		Account:  aiCodeWithKeyIdentity(keys),
	})
	if view.APIKeyCount != len(keys) || view.AccountMasked != fmt.Sprintf("%d 把 API Key", len(keys)) {
		t.Fatalf("masked key count = %+v", view)
	}
}

func TestStoredAICodeWithBalanceRefreshDoesNotGrowWithKeyCount(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/api/v1/balance" || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer sk-acw-") {
			http.Error(w, `{"message":"bad request"}`, http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"balance":"19.25","currency":"USD"}`))
	}))
	defer server.Close()
	m := newChannelUpstreamTestMonitor(t)
	domain := normalizeChannelBaseDomain(server.URL)
	keys := []string{"sk-acw-one", "sk-acw-two", "sk-acw-three", "sk-acw-four"}
	row := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
		Account: aiCodeWithKeyIdentity(keys), Enabled: true, Status: upstreamStatusPending,
	}
	if err := m.persistSyncedUpstreamAccount(context.Background(), &row, aiCodeWithCredential{APIKeys: keys}); err != nil {
		t.Fatal(err)
	}
	synced, err := m.syncStoredUpstreamAccount(context.Background(), domain)
	if err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 1 || !synced.BalanceKnown || synced.BalanceUSD != 19.25 {
		t.Fatalf("periodic account snapshot should use one verified key: requests=%d row=%+v", requests.Load(), synced)
	}
	var stored aiCodeWithCredential
	if err := m.openUpstreamCredential(synced, &stored); err != nil {
		t.Fatal(err)
	}
	storedKeys, err := aiCodeWithCredentialKeys(stored)
	if err != nil || len(storedKeys) != len(keys) {
		t.Fatalf("periodic balance refresh lost configured keys: keys=%v err=%v", storedKeys, err)
	}
}

func TestStoredAICodeWithBalanceFallsBackOnlyAfterExpiredKey(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		switch r.Header.Get("Authorization") {
		case "Bearer sk-acw-expired":
			http.Error(w, `{"message":"expired"}`, http.StatusUnauthorized)
		case "Bearer sk-acw-healthy":
			_, _ = w.Write([]byte(`{"balance":"27.50","currency":"USD"}`))
		default:
			http.Error(w, `{"message":"unexpected"}`, http.StatusForbidden)
		}
	}))
	defer server.Close()
	result, normalized, err := syncAICodeWithBalanceSnapshot(context.Background(), newUpstreamHTTPClient(3*time.Second), ChannelUpstreamAccount{
		Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
	}, aiCodeWithCredential{Slots: []aiCodeWithKeyCredential{
		{SlotID: "acw_slot_01", Secret: "sk-acw-expired"},
		{SlotID: "acw_slot_02", Secret: "sk-acw-healthy"},
		{SlotID: "acw_slot_03", Secret: "sk-acw-unused"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	keys, keyErr := aiCodeWithCredentialKeys(normalized)
	if keyErr != nil || len(keys) != 3 || result.BalanceUSD != 27.5 || requests.Load() != 2 {
		t.Fatalf("expired-key fallback result=%+v keys=%d requests=%d err=%v", result, len(keys), requests.Load(), keyErr)
	}
}

func TestFetchNewAPIUsageWindowAggregatesLocallyAndKeepsZeroHours(t *testing.T) {
	const token = "usage-access"
	from := time.Date(2026, 8, 10, 0, 0, 0, 0, time.UTC).Unix()
	to := from + 3*3600
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/log/self" || r.Header.Get("Authorization") != "Bearer "+token || r.Header.Get("New-Api-User") != "31" {
			http.Error(w, `{"message":"bad request"}`, http.StatusUnauthorized)
			return
		}
		if r.URL.Query().Get("type") != "2" || r.URL.Query().Get("p") != "1" || r.URL.Query().Get("page_size") != "100" || r.URL.Query().Get("cursor") != "" || r.URL.Query().Get("start_timestamp") != strconv.FormatInt(from, 10) || r.URL.Query().Get("end_timestamp") != strconv.FormatInt(to-1, 10) || r.URL.Query().Get("before_id") != "" || r.URL.Query().Get("skip_total") != "" {
			http.Error(w, `{"message":"bad range"}`, http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(fmt.Sprintf(`{"success":true,"data":{"total":2,"items":[{"id":1,"created_at":%d,"quota":500000,"prompt_tokens":10,"completion_tokens":2},{"id":2,"created_at":%d,"quota":"250000","prompt_tokens":"3","completion_tokens":"1"}]}}`, from+30, from+3700)))
	}))
	defer server.Close()

	result, err := fetchNewAPIUsageWindow(context.Background(), newUpstreamHTTPClient(3*time.Second), ChannelUpstreamAccount{
		Domain: "example.com", Provider: upstreamProviderNewAPI, BaseURL: server.URL, UserID: 31, BalanceUnit: 500000,
	}, newAPICredential{AccessToken: token}, from, to)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Hours) != 3 { // 包括无消费的第三个完整小时。
		t.Fatalf("hours=%d, want 3", len(result.Hours))
	}
	if result.Hours[0].Requests != 1 || result.Hours[0].Tokens != 12 || result.Hours[0].CostUSD != 1 {
		t.Fatalf("first hour=%+v", result.Hours[0])
	}
	if result.Hours[1].Requests != 1 || result.Hours[1].Tokens != 4 || result.Hours[1].CostUSD != .5 {
		t.Fatalf("second hour=%+v", result.Hours[1])
	}
	if result.Hours[2].Requests != 0 || result.Hours[2].Quota != 0 || result.Hours[2].CostUSD != 0 {
		t.Fatalf("zero hour=%+v", result.Hours[2])
	}
}

func TestSub2APILoginRefreshAndBalance(t *testing.T) {
	var refreshCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/auth/login":
			var input map[string]string
			_ = json.NewDecoder(r.Body).Decode(&input)
			if input["email"] != "ops@example.com" || input["password"] != "one-time-password" {
				http.Error(w, `{"message":"bad login"}`, http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"access-1","refresh_token":"refresh-1","expires_in":3600}}`))
		case "/api/v1/auth/refresh":
			refreshCalls.Add(1)
			var input map[string]string
			_ = json.NewDecoder(r.Body).Decode(&input)
			if input["refresh_token"] != "refresh-1" {
				http.Error(w, `{"message":"bad refresh"}`, http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"access-2","refresh_token":"refresh-2","expires_in":3600}}`))
		case "/api/v1/user/profile":
			if r.Header.Get("Authorization") != "Bearer access-1" && r.Header.Get("Authorization") != "Bearer access-2" {
				http.Error(w, `{"message":"bad bearer"}`, http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"balance":"42.75"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client := newUpstreamHTTPClient(3 * time.Second)
	defer client.CloseIdleConnections()
	row := ChannelUpstreamAccount{Provider: upstreamProviderSub2API, BaseURL: server.URL, Account: "ops@example.com"}

	credential, err := loginSub2API(context.Background(), client, row, "one-time-password")
	if err != nil {
		t.Fatal(err)
	}
	result, credential, err := syncSub2APIBalance(context.Background(), client, row, credential)
	if err != nil || math.Abs(result.BalanceUSD-42.75) > 1e-12 || refreshCalls.Load() != 0 {
		t.Fatalf("initial Sub2API sync result=%+v credential=%+v refreshes=%d err=%v", result, credential, refreshCalls.Load(), err)
	}
	credential.ExpiresAt = time.Now().Add(-time.Minute).Unix()
	result, credential, err = syncSub2APIBalance(context.Background(), client, row, credential)
	if err != nil || credential.AccessToken != "access-2" || credential.RefreshToken != "refresh-2" || refreshCalls.Load() != 1 {
		t.Fatalf("rotating refresh failed: result=%+v credential=%+v refreshes=%d err=%v", result, credential, refreshCalls.Load(), err)
	}
}

func upstreamRouteRequest(t *testing.T, m *Monitor, router http.Handler, role int, method, target string, payload any) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	if payload != nil {
		if err := json.NewEncoder(&body).Encode(payload); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, target, &body)
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.AddCookie(&http.Cookie{Name: sessionCookie, Value: m.signSession("tester", role, time.Now().Unix())})
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w
}

func TestChannelUpstreamNewAPIHandlersProtectSecretsAndPreserveLastBalance(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var fail atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if fail.Load() {
			reflected := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			http.Error(w, `{"message":"temporary failure `+reflected+`"}`, http.StatusBadGateway)
			return
		}
		switch r.URL.Path {
		case "/api/user/self":
			if r.Header.Get("Authorization") != "Bearer handler-secret-token" || r.Header.Get("New-Api-User") != "9" {
				http.Error(w, `{"message":"bad auth"}`, http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota":2500000}}`))
		case "/api/status":
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota_per_unit":500000}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 1, Name: "mock", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.GET("/channels/upstream", m.requireRole(roleRoot), m.getChannelUpstreamHandler)
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	router.POST("/channels/upstream/sync", m.requireRole(roleRoot), m.syncChannelUpstreamHandler)
	payload := channelUpstreamSaveInput{Domain: domain, Provider: upstreamProviderNewAPI, BaseURL: server.URL, UserID: 9, AccessToken: "handler-secret-token", SessionID: `{"sid":"handler-session"}`}

	if w := upstreamRouteRequest(t, m, router, roleAdmin, http.MethodPost, "/channels/upstream", payload); w.Code != http.StatusForbidden {
		t.Fatalf("admin must not edit upstream credentials: status=%d body=%s", w.Code, w.Body.String())
	}
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", payload)
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), "handler-secret-token") || strings.Contains(w.Body.String(), "handler-session") || !strings.Contains(w.Body.String(), `"balance_usd":5`) {
		t.Fatalf("save response leaked secret or has wrong balance: status=%d body=%s", w.Code, w.Body.String())
	}
	var row ChannelUpstreamAccount
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if strings.Contains(row.Credential, "handler-secret-token") || strings.Contains(row.Credential, "handler-session") || !row.BalanceKnown || row.BalanceUSD != 5 {
		t.Fatalf("invalid stored upstream state: %+v", row)
	}
	var credential newAPICredential
	if err := m.openUpstreamCredential(row, &credential); err != nil || credential.AccessToken != "handler-secret-token" || credential.SessionID != "handler-session" {
		t.Fatalf("stored token not recoverable: credential=%+v err=%v", credential, err)
	}

	get := upstreamRouteRequest(t, m, router, roleRoot, http.MethodGet, "/channels/upstream?domain="+domain, nil)
	if get.Code != http.StatusOK || strings.Contains(get.Body.String(), "handler-secret-token") || strings.Contains(get.Body.String(), "handler-session") || !strings.Contains(get.Body.String(), `"user_id":9`) {
		t.Fatalf("config GET leaked secret or omitted account: status=%d body=%s", get.Code, get.Body.String())
	}
	if get.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("config GET may retain stale worker state: Cache-Control=%q", get.Header().Get("Cache-Control"))
	}

	fail.Store(true)
	w = upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream/sync", channelUpstreamSyncInput{Domain: domain})
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"sync_error"`) || strings.Contains(w.Body.String(), "handler-secret-token") {
		t.Fatalf("transient sync failure must be represented without erasing state: status=%d body=%s", w.Code, w.Body.String())
	}
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if !row.BalanceKnown || row.BalanceUSD != 5 || row.Status != upstreamStatusError || strings.Contains(row.LastError, "handler-secret-token") {
		t.Fatalf("last known balance was not preserved: %+v", row)
	}

	sealedBeforeWrongKey := row.Credential
	m.cfg.UpstreamCredentialSecret = "temporarily-wrong-key"
	w = upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream/sync", channelUpstreamSyncInput{Domain: domain})
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"sync_error"`) {
		t.Fatalf("wrong key must mark reconnect without destructive overwrite: status=%d body=%s", w.Code, w.Body.String())
	}
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if row.Credential != sealedBeforeWrongKey || row.BalanceUSD != 5 || row.Status != upstreamStatusReconnect {
		t.Fatalf("decrypt failure overwrote recoverable state: %+v", row)
	}

	// A replacement credential for the same account is an explicit recovery
	// action for both balance and usage auth isolation. Existing usage facts and
	// history cursor remain intact; only the retry gates are reopened.
	m.cfg.UpstreamCredentialSecret = ""
	fail.Store(false)
	if err := m.storeDB.Model(&ChannelUpstreamAccount{}).Where("domain = ?", domain).Updates(map[string]any{
		"usage_sync_enabled":               true,
		"usage_status":                     upstreamStatusReconnect,
		"usage_next_sync_at":               upstreamAccountIsolatedUntil,
		"usage_backfill_next_sync_at":      upstreamAccountIsolatedUntil,
		"usage_consecutive_fails":          3,
		"usage_backfill_consecutive_fails": 2,
		"usage_last_error":                 "authorization failed",
		"usage_backfill_last_error":        "authorization failed",
		"usage_backfill_cursor":            int64(123456),
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&UpstreamErrorLogSyncState{
		Domain: domain, Status: upstreamStatusReconnect,
		CoverageFrom: 600, SyncedUntil: 777, WindowFrom: 700, WindowTo: 800,
		NextSyncAt: upstreamAccountIsolatedUntil, ConsecutiveFails: 4,
		LastError: "authorization failed",
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&ChannelUpstreamErrorLog{
		Domain: domain, EventKey: "existing-error-evidence", UpstreamID: 9,
		CreatedAt: 750, Content: "old request evidence",
	}).Error; err != nil {
		t.Fatal(err)
	}
	// 停用时更换凭据也必须解除认证隔离；启用开关只控制调度，
	// 不能把管理员的显式恢复动作吞掉。
	usageEnabled := false
	payload.UsageSyncEnabled = &usageEnabled
	w = upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", payload)
	if w.Code != http.StatusOK {
		t.Fatalf("replacement credential did not recover account: status=%d body=%s", w.Code, w.Body.String())
	}
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if row.UsageStatus != upstreamStatusDisabled || row.UsageNextSyncAt != 0 || row.UsageBackfillNextSyncAt != 0 ||
		row.UsageConsecutiveFails != 0 || row.UsageBackfillConsecutiveFails != 0 || row.UsageBackfillCursor != 123456 {
		t.Fatalf("replacement credential while disabled did not clear usage isolation without losing progress: %+v", row)
	}
	var errorLogState UpstreamErrorLogSyncState
	if err := m.storeDB.First(&errorLogState, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if errorLogState.Status != upstreamStatusPending || errorLogState.NextSyncAt != 0 ||
		errorLogState.ConsecutiveFails != 0 || errorLogState.LastError != "" ||
		errorLogState.CoverageFrom != 600 || errorLogState.SyncedUntil != 777 ||
		errorLogState.WindowFrom != 700 || errorLogState.WindowTo != 800 {
		t.Fatalf("replacement credential did not reopen error-log sync without losing its cursor: %+v", errorLogState)
	}
	var evidenceCount int64
	if err := m.storeDB.Model(&ChannelUpstreamErrorLog{}).Where("domain = ?", domain).Count(&evidenceCount).Error; err != nil || evidenceCount != 1 {
		t.Fatalf("same-identity credential recovery must preserve evidence: count=%d err=%v", evidenceCount, err)
	}
	usageEnabled = true
	payload.UsageSyncEnabled = &usageEnabled
	payload.AccessToken = ""
	w = upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", payload)
	if w.Code != http.StatusOK {
		t.Fatalf("re-enabling usage without resubmitting the key failed: status=%d body=%s", w.Code, w.Body.String())
	}
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if !row.UsageSyncEnabled || row.UsageNextSyncAt != 0 || row.UsageBackfillNextSyncAt != 0 ||
		row.UsageConsecutiveFails != 0 || row.UsageBackfillConsecutiveFails != 0 {
		t.Fatalf("re-enabled usage inherited stale auth isolation: %+v", row)
	}
	legacyUsage := ChannelUpstreamUsageHour{
		Domain: domain, HourTs: 3600, BucketSeconds: 3600, Requests: 3,
		CostUSD: 1.25, Provider: upstreamProviderNewAPI,
	}
	if err := m.storeDB.Create(&legacyUsage).Error; err != nil {
		t.Fatal(err)
	}

	// 改成另一个账户后，即使首次同步失败，也绝不能继续展示前一个账户的余额。
	fail.Store(true)
	switched := channelUpstreamSaveInput{
		Domain: domain, Provider: upstreamProviderNewAPI, BaseURL: server.URL,
		UserID: 10, AccessToken: "new-account-token",
	}
	w = upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", switched)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"sync_error"`) || strings.Contains(w.Body.String(), "new-account-token") {
		t.Fatalf("new identity transient failure must persist unknown state: status=%d body=%s", w.Code, w.Body.String())
	}
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if row.UserID != 10 || row.BalanceKnown || row.BalanceUSD != 0 || row.LastSuccessAt != 0 || strings.Contains(row.LastError, "new-account-token") {
		t.Fatalf("new account inherited stale balance from previous identity: %+v", row)
	}
	var stateCount int64
	if err := m.storeDB.Model(&UpstreamErrorLogSyncState{}).Where("domain = ?", domain).Count(&stateCount).Error; err != nil || stateCount != 0 {
		t.Fatalf("new account inherited old error-log scheduler state: count=%d err=%v", stateCount, err)
	}
	if err := m.storeDB.Model(&ChannelUpstreamErrorLog{}).Where("domain = ?", domain).Count(&evidenceCount).Error; err != nil || evidenceCount != 0 {
		t.Fatalf("new account inherited old error-log evidence: count=%d err=%v", evidenceCount, err)
	}
	var usageCount, usageArchiveCount, errorArchiveCount int64
	// The domain's earlier spend stays in its ledger, but only as rows marked
	// as coming from the previous account.
	if err := m.storeDB.Model(&ChannelUpstreamUsageHour{}).Where("domain = ?", domain).Count(&usageCount).Error; err != nil || usageCount != 1 {
		t.Fatalf("previous account bill was not carried exactly once: count=%d err=%v", usageCount, err)
	}
	var carriedUsage ChannelUpstreamUsageHour
	if err := m.storeDB.First(&carriedUsage, "domain = ?", domain).Error; err != nil || carriedUsage.SourceKind != upstreamUsageSourcePreviousAccount || carriedUsage.CostUSD != legacyUsage.CostUSD {
		t.Fatalf("carried bill is unmarked or changed: %+v err=%v", carriedUsage, err)
	}
	if err := m.storeDB.Model(&ChannelUpstreamUsageArchive{}).Where("domain = ?", domain).Count(&usageArchiveCount).Error; err != nil || usageArchiveCount != 1 {
		t.Fatalf("old account usage was not archived exactly once: count=%d err=%v", usageArchiveCount, err)
	}
	if err := m.storeDB.Model(&ChannelUpstreamErrorLogArchive{}).Where("domain = ?", domain).Count(&errorArchiveCount).Error; err != nil || errorArchiveCount != 1 {
		t.Fatalf("old account error evidence was not archived exactly once: count=%d err=%v", errorArchiveCount, err)
	}
	var archivedUsage ChannelUpstreamUsageArchive
	if err := m.storeDB.First(&archivedUsage, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if archivedUsage.AccountEpoch == "" || archivedUsage.HourTs != legacyUsage.HourTs || archivedUsage.Requests != legacyUsage.Requests || archivedUsage.CostUSD != legacyUsage.CostUSD || archivedUsage.Provider != legacyUsage.Provider {
		t.Fatalf("archived usage changed historical values: %+v", archivedUsage)
	}
	var archivedError ChannelUpstreamErrorLogArchive
	if err := m.storeDB.First(&archivedError, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if archivedError.AccountEpoch == "" || archivedError.EventKey != "existing-error-evidence" || archivedError.PayloadJSON == "" || len(archivedError.PayloadHash) != 64 {
		t.Fatalf("archived error evidence is incomplete: %+v", archivedError)
	}
	// The archive is an audit boundary, not another mutable cache. Exercise raw
	// SQL so this verifies the database trigger rather than only GORM hooks.
	if err := m.storeDB.Exec("UPDATE channel_upstream_usage_archives SET cost_usd = ? WHERE id = ?", 999, archivedUsage.ID).Error; err == nil {
		t.Fatal("raw SQL unexpectedly rewrote archived usage")
	}
	if err := m.storeDB.Exec("DELETE FROM channel_upstream_error_log_archives WHERE id = ?", archivedError.ID).Error; err == nil {
		t.Fatal("raw SQL unexpectedly deleted archived error evidence")
	}
	var preservedUsage ChannelUpstreamUsageArchive
	if err := m.storeDB.First(&preservedUsage, archivedUsage.ID).Error; err != nil || preservedUsage.CostUSD != legacyUsage.CostUSD {
		t.Fatalf("immutable archived usage changed: row=%+v err=%v", preservedUsage, err)
	}
	if err := m.storeDB.Model(&ChannelUpstreamErrorLogArchive{}).Where("id = ?", archivedError.ID).Count(&errorArchiveCount).Error; err != nil || errorArchiveCount != 1 {
		t.Fatalf("immutable archived error evidence changed: count=%d err=%v", errorArchiveCount, err)
	}
}

func TestChannelUpstreamAICodeWithHandlerEncryptsKeyAndEnablesUsage(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const apiKey = "sk-acw-handler-secret"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/balance" || r.Header.Get("Authorization") != "Bearer "+apiKey {
			http.Error(w, `{"error":{"type":"UNAUTHORIZED","message":"invalid `+apiKey+`"}}`, http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"balance":"9.75","currency":"USD"}`))
	}))
	defer server.Close()
	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 77, Name: "aicodewith", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	usageEnabled := true
	payload := channelUpstreamSaveInput{
		Domain: domain, Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
		AddAPIKeySlots: []aicodeWithKeyAdditionInput{{Name: "主账号", APIKey: apiKey}}, UsageSyncEnabled: &usageEnabled,
	}
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", payload)
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), apiKey) || !strings.Contains(w.Body.String(), `"balance_usd":9.75`) || !strings.Contains(w.Body.String(), `"name":"主账号"`) {
		t.Fatalf("save response invalid or leaked API key: status=%d body=%s", w.Code, w.Body.String())
	}
	var row ChannelUpstreamAccount
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if row.Provider != upstreamProviderAICodeWith || !row.UsageSyncEnabled || row.Account != aiCodeWithKeyIdentity([]string{apiKey}) || strings.Contains(row.Credential, apiKey) {
		t.Fatalf("invalid stored AICodeWith account: %+v", row)
	}
	var credential aiCodeWithCredential
	if err := m.openUpstreamCredential(row, &credential); err != nil {
		t.Fatalf("encrypted AICodeWith key cannot be recovered: credential=%+v err=%v", credential, err)
	}
	keys, keysErr := aiCodeWithCredentialKeys(credential)
	if keysErr != nil || len(keys) != 1 || keys[0] != apiKey {
		t.Fatalf("encrypted AICodeWith key cannot be recovered: credential=%+v err=%v", credential, keysErr)
	}
	if len(credential.Slots) != 1 || credential.Slots[0].Name != "主账号" {
		t.Fatalf("AICodeWith key name was not stored with the encrypted slot: %+v", credential.Slots)
	}
}

func TestChannelUpstreamAICodeWithExistingSixtyKeysCanAddOne(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte(`{"balance":"40","currency":"USD"}`))
	}))
	defer server.Close()
	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 188, Name: "aicodewith-sixty", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 60)
	for i := range keys {
		keys[i] = fmt.Sprintf("sk-acw-seeded-%02d", i)
	}
	credential, err := normalizeAICodeWithCredential(aiCodeWithCredential{APIKeys: keys})
	if err != nil {
		t.Fatal(err)
	}
	row := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
		Account: aiCodeWithKeyIdentity(keys), Enabled: true, Status: upstreamStatusOK,
		BalanceKnown: true, BalanceUSD: 40, BalanceRaw: 40, BalanceUnit: 1,
	}
	if err := m.sealUpstreamAccountCredential(&row, credential); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	usageEnabled := true
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", channelUpstreamSaveInput{
		Domain: domain, Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
		AddAPIKeySlots: []aicodeWithKeyAdditionInput{{Name: "new", APIKey: "sk-acw-seeded-60"}}, UsageSyncEnabled: &usageEnabled,
	})
	if w.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("upstream balance calls=%d, want one old baseline plus one new key", got)
	}
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	var saved aiCodeWithCredential
	if err := m.openUpstreamCredential(row, &saved); err != nil {
		t.Fatal(err)
	}
	savedKeys, err := aiCodeWithCredentialKeys(saved)
	if err != nil || len(savedKeys) != 61 {
		t.Fatalf("saved keys=%d err=%v", len(savedKeys), err)
	}
}

func TestChannelUpstreamAICodeWithFourKeySaveIsNotBlockedByOtherAccount(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/balance" || !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer sk-acw-") {
			http.Error(w, `{"error":{"message":"invalid key"}}`, http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"balance":"12.5","currency":"USD"}`))
	}))
	defer server.Close()
	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 177, Name: "aicodewith-four", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	// Simulate a dense history scan on an unrelated provider. This used to
	// hold the process-wide mutex and make the four-key admin save time out.
	releaseBusy, err := m.tryAcquireUpstreamAccountBackground("dense-other.example")
	if err != nil {
		t.Fatal(err)
	}
	defer releaseBusy()

	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	usageEnabled := true
	additions := []aicodeWithKeyAdditionInput{
		{Name: "Codex 主线路", APIKey: "sk-acw-four-1"},
		{Name: "Claude 主线路", APIKey: "sk-acw-four-2"},
		{Name: "备用一", APIKey: "sk-acw-four-3"},
		{Name: "备用二", APIKey: "sk-acw-four-4"},
	}
	payload := channelUpstreamSaveInput{
		Domain: domain, Provider: upstreamProviderAICodeWith, BaseURL: server.URL,
		AddAPIKeySlots: additions, UsageSyncEnabled: &usageEnabled,
	}
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", payload)
	if w.Code != http.StatusOK {
		t.Fatalf("four-key save status=%d body=%s", w.Code, w.Body.String())
	}
	for _, addition := range additions {
		if !strings.Contains(w.Body.String(), addition.Name) || strings.Contains(w.Body.String(), addition.APIKey) {
			t.Fatalf("key name missing or secret leaked: body=%s", w.Body.String())
		}
	}
	var row ChannelUpstreamAccount
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	var credential aiCodeWithCredential
	if err := m.openUpstreamCredential(row, &credential); err != nil {
		t.Fatal(err)
	}
	if len(credential.Slots) != 4 {
		t.Fatalf("stored slots=%d, want 4", len(credential.Slots))
	}
	wantSecrets := make(map[string]string, len(additions))
	for _, addition := range additions {
		wantSecrets[addition.Name] = addition.APIKey
	}
	for _, slot := range credential.Slots {
		if wantSecrets[slot.Name] != slot.Secret {
			t.Fatalf("slot mismatch: name=%q", slot.Name)
		}
	}
	first := credential.Slots[0]
	if err := m.storeDB.Model(&AICodeWithKeySyncState{}).
		Where("domain = ? AND slot_id = ?", domain, first.SlotID).
		Updates(map[string]any{
			"status": upstreamStatusOK, "last_success_at": time.Now().Unix(),
			"backfill_last_error":   "temporary upstream timeout",
			"backfill_next_sync_at": time.Now().Add(time.Minute).Unix(), "backfill_consecutive_fails": 1,
		}).Error; err != nil {
		t.Fatal(err)
	}
	views, err := m.loadChannelUpstreamViews(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	view := views[domain]
	if len(view.APIKeySlots) != 4 || view.APIKeySlots[0].Label != first.Name || view.APIKeySlots[0].BackfillLastError == "" {
		t.Fatalf("unified sync projection lost per-key state: %+v", view.APIKeySlots)
	}
	encoded, err := json.Marshal(view)
	if err != nil {
		t.Fatal(err)
	}
	for _, addition := range additions {
		if bytes.Contains(encoded, []byte(addition.APIKey)) {
			t.Fatalf("unified sync projection leaked AICodeWith secret: %s", encoded)
		}
	}
}

func TestAICodeWithSlotViewsUsePublishedAccountBackfillCompletion(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	credential, err := normalizeAICodeWithCredential(aiCodeWithCredential{Slots: []aiCodeWithKeyCredential{
		{SlotID: "acw_primary", Name: "主账号", Secret: "sk-acw-primary-secret"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	row := ChannelUpstreamAccount{
		Domain: "aicodewith.example", Provider: upstreamProviderAICodeWith,
		UsageBackfillDone: true,
	}
	if err := m.sealUpstreamAccountCredential(&row, credential); err != nil {
		t.Fatal(err)
	}
	states := []AICodeWithKeySyncState{{
		Domain: row.Domain, SlotID: "acw_primary", Status: upstreamStatusOK,
		BackfillDone: false, BackfillLastError: "legacy timeout",
		BackfillNextSyncAt: 99, BackfillConsecutiveFails: 2,
	}}

	views := m.aicodeWithSlotViewsFromStates(row, states)
	if len(views) != 1 || !views[0].BackfillDone {
		t.Fatalf("published account history must complete legacy per-key view: %+v", views)
	}
	if views[0].BackfillLastError != "" || views[0].BackfillNextSyncAt != 0 || views[0].BackfillConsecutiveFails != 0 {
		t.Fatalf("published account history retained stale per-key retry state: %+v", views[0])
	}

	row.UsageBackfillDone = false
	views = m.aicodeWithSlotViewsFromStates(row, states)
	if len(views) != 1 || views[0].BackfillDone || views[0].BackfillLastError != "legacy timeout" || views[0].BackfillNextSyncAt != 99 || views[0].BackfillConsecutiveFails != 2 {
		t.Fatalf("genuinely incomplete credential set was hidden by compatibility projection: %+v", views)
	}
	if views[0].BackfillPaused {
		t.Fatal("scheduled per-key retry must not be presented as paused")
	}
	states[0].BackfillNextSyncAt = upstreamAccountIsolatedUntil
	views = m.aicodeWithSlotViewsFromStates(row, states)
	if !views[0].BackfillPaused || views[0].BackfillDone {
		t.Fatal("isolated per-key history must be presented as paused")
	}
	row.UsageBackfillDone = true
	views = m.aicodeWithSlotViewsFromStates(row, states)
	if views[0].BackfillPaused || !views[0].BackfillDone {
		t.Fatal("published completion must supersede a legacy per-key pause")
	}
}

func TestReconcileAICodeWithPublishedBackfillStatesOnlyRepairsCurrentCredentialSet(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	credential, err := normalizeAICodeWithCredential(aiCodeWithCredential{Slots: []aiCodeWithKeyCredential{
		{SlotID: "acw_primary", Name: "主账号", Secret: "sk-acw-primary-secret"},
		{SlotID: "acw_backup", Name: "备用", Secret: "sk-acw-backup-secret"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	row := ChannelUpstreamAccount{
		Domain: "aicodewith.example", Provider: upstreamProviderAICodeWith,
		UsageBackfillDone: true, UsageBackfillCursor: 12345, UsageBackfillLastSuccessAt: 12340,
	}
	if err := m.sealUpstreamAccountCredential(&row, credential); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&row).Error; err != nil {
		t.Fatal(err)
	}
	version, err := aiCodeWithCredentialSetVersion(credential)
	if err != nil {
		t.Fatal(err)
	}
	states := []AICodeWithKeySyncState{
		{Domain: row.Domain, SlotID: "acw_primary", CredentialSetVersion: version, Status: upstreamStatusOK, BackfillLastError: "legacy timeout", BackfillNextSyncAt: 999, BackfillConsecutiveFails: 2},
		{Domain: row.Domain, SlotID: "acw_backup", CredentialSetVersion: version, Status: upstreamStatusOK, BackfillRoundID: "legacy-round"},
		{Domain: row.Domain, SlotID: "acw_removed", CredentialSetVersion: "obsolete-version", Status: upstreamStatusOK, BackfillLastError: "must remain"},
	}
	if err := m.storeDB.Create(&states).Error; err != nil {
		t.Fatal(err)
	}

	if err := m.reconcileAICodeWithPublishedBackfillStates(); err != nil {
		t.Fatal(err)
	}
	var repaired []AICodeWithKeySyncState
	if err := m.storeDB.Where("domain = ?", row.Domain).Order("slot_id").Find(&repaired).Error; err != nil {
		t.Fatal(err)
	}
	if len(repaired) != 3 {
		t.Fatalf("state count=%d want 3", len(repaired))
	}
	for _, state := range repaired {
		if state.SlotID == "acw_removed" {
			if state.BackfillDone || state.BackfillLastError != "must remain" {
				t.Fatalf("过期凭据集被误修复: %+v", state)
			}
			continue
		}
		if !state.BackfillDone || state.BackfillCursor != row.UsageBackfillCursor || state.BackfillLastSuccessAt != row.UsageBackfillLastSuccessAt || state.BackfillRoundID != "" || state.BackfillLastError != "" || state.BackfillNextSyncAt != 0 || state.BackfillConsecutiveFails != 0 {
			t.Fatalf("当前 Key 历史完成状态未完整修复: %+v", state)
		}
	}
	// 迁移可重入，第二次执行不应改变已闭合的状态。
	if err := m.reconcileAICodeWithPublishedBackfillStates(); err != nil {
		t.Fatal(err)
	}
}

func TestChannelUpstreamAICodeWithRenameDoesNotCallUpstreamOrResetProgress(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = w.Write([]byte(`{"balance":"99","currency":"USD"}`))
	}))
	defer server.Close()
	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 79, Name: "aicodewith-label", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	cred, err := normalizeAICodeWithCredential(aiCodeWithCredential{Slots: []aiCodeWithKeyCredential{{SlotID: "acw_primary", Secret: "sk-acw-existing-valid"}}})
	if err != nil {
		t.Fatal(err)
	}
	identity, err := aiCodeWithCredentialIdentity(cred)
	if err != nil {
		t.Fatal(err)
	}
	row := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderAICodeWith, BaseURL: server.URL, Account: identity,
		Enabled: true, BalanceUSD: 88.5, BalanceRaw: 88.5, BalanceUnit: 1, BalanceKnown: true,
		Status: upstreamStatusOK, LastAttemptAt: 101, LastSuccessAt: 100, NextSyncAt: 999,
		UsageSyncEnabled: true, UsageStatus: upstreamStatusOK, UsageLastSuccessAt: 90,
		CreatedAt: 1, UpdatedAt: 2,
	}
	if err := m.sealUpstreamAccountCredential(&row, cred); err != nil {
		t.Fatal(err)
	}
	if err := m.persistAICodeWithAccountChange(context.Background(), &row, cred, false, false); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Model(&AICodeWithKeySyncState{}).Where("domain = ? AND slot_id = ?", domain, "acw_primary").Updates(map[string]any{
		"status": upstreamStatusOK, "last_success_at": int64(77), "backfill_cursor": int64(66), "backfill_done": true,
	}).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	usageEnabled, enabled := true, true
	payload := channelUpstreamSaveInput{
		Domain: domain, Provider: upstreamProviderAICodeWith, BaseURL: server.URL, Enabled: &enabled, UsageSyncEnabled: &usageEnabled,
		RenameAPIKeySlots: []aicodeWithKeyRenameInput{{SlotID: "acw_primary", Name: "  Claude 主线路  "}},
	}
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", payload)
	if w.Code != http.StatusOK || requests.Load() != 0 || strings.Contains(w.Body.String(), "sk-acw-") || !strings.Contains(w.Body.String(), "Claude 主线路") {
		t.Fatalf("rename response=%d requests=%d body=%s", w.Code, requests.Load(), w.Body.String())
	}
	var stored ChannelUpstreamAccount
	if err := m.storeDB.First(&stored, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if stored.BalanceUSD != 88.5 || stored.Status != upstreamStatusOK || stored.LastSuccessAt != 100 || stored.NextSyncAt != 999 {
		t.Fatalf("rename changed account sync state: %+v", stored)
	}
	var opened aiCodeWithCredential
	if err := m.openUpstreamCredential(stored, &opened); err != nil {
		t.Fatal(err)
	}
	if len(opened.Slots) != 1 || opened.Slots[0].SlotID != "acw_primary" || opened.Slots[0].Name != "Claude 主线路" || opened.Slots[0].Secret != "sk-acw-existing-valid" {
		t.Fatalf("renamed credential=%+v", opened.Slots)
	}
	var state AICodeWithKeySyncState
	if err := m.storeDB.First(&state, "domain = ? AND slot_id = ?", domain, "acw_primary").Error; err != nil {
		t.Fatal(err)
	}
	if state.LastSuccessAt != 77 || state.BackfillCursor != 66 || !state.BackfillDone {
		t.Fatalf("rename reset key progress: %+v", state)
	}
}

func TestChannelUpstreamAICodeWithRejectedKeyChangeKeepsPublishedConfiguration(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const oldKey = "sk-acw-existing-valid"
	const badKey = "sk-acw-rejected-secret"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/balance" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") == "Bearer "+badKey {
			http.Error(w, `{"error":{"message":"invalid `+badKey+`"}}`, http.StatusUnauthorized)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+oldKey {
			http.Error(w, `{"error":{"message":"unknown key"}}`, http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"balance":"9.75","currency":"USD"}`))
	}))
	defer server.Close()
	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 78, Name: "aicodewith", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	usageEnabled := true
	initial := channelUpstreamSaveInput{Domain: domain, Provider: upstreamProviderAICodeWith, BaseURL: server.URL, APIKeys: []string{oldKey}, UsageSyncEnabled: &usageEnabled}
	if w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", initial); w.Code != http.StatusOK {
		t.Fatalf("initial save=%d %s", w.Code, w.Body.String())
	}
	var before ChannelUpstreamAccount
	if err := m.storeDB.First(&before, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	usage := ChannelUpstreamUsageHour{Domain: domain, HourTs: 123456, BucketSeconds: 86400, CostUSD: 7, Provider: upstreamProviderAICodeWith}
	if err := m.storeDB.Create(&usage).Error; err != nil {
		t.Fatal(err)
	}
	change := channelUpstreamSaveInput{Domain: domain, Provider: upstreamProviderAICodeWith, BaseURL: server.URL, AddAPIKeys: []string{badKey}, UsageSyncEnabled: &usageEnabled}
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", change)
	if w.Code == http.StatusOK || strings.Contains(w.Body.String(), badKey) || !strings.Contains(w.Body.String(), "原配置未修改") {
		t.Fatalf("failed key change was not rejected safely: status=%d body=%s", w.Code, w.Body.String())
	}
	var after ChannelUpstreamAccount
	if err := m.storeDB.First(&after, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if after.Credential != before.Credential || after.Account != before.Account || after.BalanceUSD != before.BalanceUSD || after.Status != before.Status {
		t.Fatalf("rejected key change modified the published account: before=%+v after=%+v", before, after)
	}
	var credential aiCodeWithCredential
	if err := m.openUpstreamCredential(after, &credential); err != nil {
		t.Fatal(err)
	}
	keys, err := aiCodeWithCredentialKeys(credential)
	if err != nil || len(keys) != 1 || keys[0] != oldKey {
		t.Fatalf("rejected key entered encrypted set: keys=%v err=%v", keys, err)
	}
	var usageCount int64
	if err := m.storeDB.Model(&ChannelUpstreamUsageHour{}).Where("domain = ? AND hour_ts = ?", domain, usage.HourTs).Count(&usageCount).Error; err != nil || usageCount != 1 {
		t.Fatalf("rejected key change modified published usage: count=%d err=%v", usageCount, err)
	}
}

func TestUpstreamIdentityAndUsageNamespaceChangeCommitAtomically(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	domain := "identity-atomic.example"
	existing := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderNewAPI, BaseURL: "https://" + domain,
		Account: "7", UserID: 7, Enabled: true, Status: upstreamStatusOK,
	}
	if err := m.persistSyncedUpstreamAccount(context.Background(), &existing, newAPICredential{AccessToken: "old-token"}); err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Create(&ChannelUpstreamUsageHour{
		Domain: domain, HourTs: 123456, BucketSeconds: 3600, Requests: 9,
		Provider: upstreamProviderNewAPI,
	}).Error; err != nil {
		t.Fatal(err)
	}
	// Force the second half of the account+namespace transaction to fail. The
	// account upsert must roll back with it; otherwise the new identity would be
	// shown with the previous identity's local usage rows.
	if err := m.storeDB.Exec(`CREATE TRIGGER reject_identity_usage_reset
		BEFORE DELETE ON channel_upstream_usage_hours
		WHEN OLD.domain = 'identity-atomic.example'
		BEGIN SELECT RAISE(ABORT, 'injected usage reset failure'); END`).Error; err != nil {
		t.Fatal(err)
	}
	replacement := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderAICodeWith, BaseURL: "https://" + domain,
		Account: aiCodeWithKeyIdentity([]string{"sk-acw-new-identity"}), Enabled: true, Status: upstreamStatusOK,
		UpdatedAt: time.Now().Unix(),
	}
	if err := m.sealUpstreamAccountCredential(&replacement, aiCodeWithCredential{APIKeys: []string{"sk-acw-new-identity"}}); err != nil {
		t.Fatal(err)
	}
	if err := m.persistUpstreamAccountIdentityChange(context.Background(), &replacement, true, false); err == nil {
		t.Fatal("injected usage reset failure unexpectedly committed identity change")
	}
	var stored ChannelUpstreamAccount
	if err := m.storeDB.First(&stored, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Provider != upstreamProviderNewAPI || stored.UserID != 7 || stored.Account != "7" {
		t.Fatalf("account identity committed without its usage reset: %+v", stored)
	}
	var usageRows int64
	if err := m.storeDB.Model(&ChannelUpstreamUsageHour{}).Where("domain = ?", domain).Count(&usageRows).Error; err != nil {
		t.Fatal(err)
	}
	if usageRows != 1 {
		t.Fatalf("failed identity transaction changed usage rows: count=%d", usageRows)
	}
	var archivedRows int64
	if err := m.storeDB.Model(&ChannelUpstreamUsageArchive{}).Where("domain = ?", domain).Count(&archivedRows).Error; err != nil || archivedRows != 0 {
		t.Fatalf("failed identity transaction leaked archive rows: count=%d err=%v", archivedRows, err)
	}
}

func TestUpstreamEconomicUnitChangePreservesHistoricalUsageAndFunds(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	const domain = "unit-change.example"
	account := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderNewAPI, BaseURL: "https://" + domain,
		Account: "7", UserID: 7, Enabled: true, Status: upstreamStatusOK,
		BalanceUnit: 500000, BalanceRaw: 2500000, BalanceUSD: 5, BalanceKnown: true,
	}
	if err := m.persistSyncedUpstreamAccount(context.Background(), &account, newAPICredential{AccessToken: "old-token"}); err != nil {
		t.Fatal(err)
	}
	epoch := newAPIUpstreamAccountEpoch(account)
	usage := ChannelUpstreamUsageHour{
		Domain: domain, HourTs: 3600, BucketSeconds: 3600, Provider: upstreamProviderNewAPI,
		Requests: 3, Quota: 1000000, CostUSD: 2, UnitPerUSD: 500000,
	}
	if err := m.storeDB.Create(&usage).Error; err != nil {
		t.Fatal(err)
	}
	const rawEvidence = `{"type":1,"created_at":3600,"content":"充值 1000000 额度"}`
	fund := ChannelUpstreamFundEvent{
		Domain: domain, AccountEpoch: epoch, EventKey: "fund-1", Provider: upstreamProviderNewAPI,
		OccurredAt: 3600, ParserVersion: upstreamFundParserVersion, Kind: upstreamFundKindTopup,
		Direction: "credit", AmountUSD: 2, AmountKnown: true, BeforeUSD: 1, BeforeKnown: true,
		AfterUSD: 3, AfterKnown: true, RawJSON: rawEvidence, ObservedCount: 1,
	}
	if err := m.storeDB.Create(&fund).Error; err != nil {
		t.Fatal(err)
	}

	updated := account
	updated.BalanceUnit, updated.BalanceUSD = 1000000, 2.5
	if err := m.persistSyncedUpstreamAccount(context.Background(), &updated, newAPICredential{AccessToken: "old-token"}); err != nil {
		t.Fatal(err)
	}
	var gotUsage ChannelUpstreamUsageHour
	if err := m.storeDB.First(&gotUsage, "domain = ? AND hour_ts = ?", domain, usage.HourTs).Error; err != nil {
		t.Fatal(err)
	}
	if math.Abs(gotUsage.CostUSD-2) > 1e-12 || gotUsage.UnitPerUSD != 500000 || gotUsage.Quota != usage.Quota {
		t.Fatalf("historical usage evidence was rewritten: %+v", gotUsage)
	}
	var gotFund ChannelUpstreamFundEvent
	if err := m.storeDB.First(&gotFund, "domain = ? AND account_epoch = ? AND event_key = ?", domain, epoch, fund.EventKey).Error; err != nil {
		t.Fatal(err)
	}
	if gotFund.RawJSON != rawEvidence || gotFund.ParserVersion != upstreamFundParserVersion || !gotFund.AmountKnown || !gotFund.BeforeKnown || !gotFund.AfterKnown || gotFund.ReparseError != "" {
		t.Fatalf("historical fund evidence was rewritten: %+v", gotFund)
	}
	var gotAccount ChannelUpstreamAccount
	if err := m.storeDB.First(&gotAccount, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if gotAccount.BalanceUnit != updated.BalanceUnit {
		t.Fatalf("account unit not committed with repricing: got=%v want=%v", gotAccount.BalanceUnit, updated.BalanceUnit)
	}
}

func TestUpstreamUsageRefreshCannotRewriteHistoricalUnitEvidence(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	const domain = "immutable-unit.example"
	old := ChannelUpstreamUsageHour{Domain: domain, HourTs: 3600, BucketSeconds: 3600, Provider: upstreamProviderTokenForce, Requests: 2, Quota: 72, CostUSD: 10, UnitPerUSD: 7.2}
	if err := m.storeDB.Create(&old).Error; err != nil {
		t.Fatal(err)
	}
	incoming := []ChannelUpstreamUsageHour{{Domain: domain, HourTs: 3600, BucketSeconds: 3600, Provider: upstreamProviderTokenForce, Requests: 3, Quota: 72, CostUSD: 9, UnitPerUSD: 8}}
	if err := m.persistUpstreamUsageWindow(t.Context(), domain, 3600, 7200, incoming, 9999); err != nil {
		t.Fatal(err)
	}
	var got ChannelUpstreamUsageHour
	if err := m.storeDB.First(&got, "domain = ? AND hour_ts = ?", domain, int64(3600)).Error; err != nil {
		t.Fatal(err)
	}
	if got.CostUSD != old.CostUSD || got.UnitPerUSD != old.UnitPerUSD || got.Requests != incoming[0].Requests {
		t.Fatalf("refresh must preserve the historical unit without dropping newer facts: got=%+v old=%+v incoming=%+v", got, old, incoming[0])
	}
}

func TestUpstreamEconomicUnitChangePinsOpenHourBeforeFirstUsageSample(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	const domain = "open-hour-unit.example"
	const changedAt int64 = 7200 + 17
	previous := ChannelUpstreamAccount{Domain: domain, Provider: upstreamProviderNewAPI, BalanceUnit: 7.2}
	next := previous
	next.BalanceUnit, next.UpdatedAt = 8, changedAt
	if err := m.storeDB.Create(&previous).Error; err != nil {
		t.Fatal(err)
	}
	if err := reconcileUpstreamEconomicUnitTx(m.storeDB, previous, &next); err != nil {
		t.Fatal(err)
	}
	incoming := []ChannelUpstreamUsageHour{{Domain: domain, HourTs: 7200, BucketSeconds: 3600, Provider: upstreamProviderNewAPI, Requests: 4, Quota: 72, CostUSD: 9, UnitPerUSD: 8}}
	if err := m.persistUpstreamUsageWindow(t.Context(), domain, 7200, 10800, incoming, changedAt+60); err != nil {
		t.Fatal(err)
	}
	var got ChannelUpstreamUsageHour
	if err := m.storeDB.First(&got, "domain = ? AND hour_ts = ?", domain, int64(7200)).Error; err != nil {
		t.Fatal(err)
	}
	if got.UnitPerUSD != 7.2 || got.CostUSD != 10 || got.Requests != 4 {
		t.Fatalf("open hour must retain old unit and all refreshed facts: %+v", got)
	}
}

func TestUpstreamEconomicUnitMultipleEditsKeepOriginallyEffectiveOpenHourUnit(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	const domain = "multi-edit-unit.example"
	first := ChannelUpstreamAccount{Domain: domain, Provider: upstreamProviderNewAPI, BalanceUnit: 7.2}
	second := first
	second.BalanceUnit, second.UpdatedAt = 8, 7200+10
	if err := reconcileUpstreamEconomicUnitTx(m.storeDB, first, &second); err != nil {
		t.Fatal(err)
	}
	third := second
	third.BalanceUnit, third.UpdatedAt = 9, 7200+20
	if err := reconcileUpstreamEconomicUnitTx(m.storeDB, second, &third); err != nil {
		t.Fatal(err)
	}
	if third.BalanceUnitPrevious != 7.2 || third.BalanceUnitEffectiveAt != 10800 {
		t.Fatalf("second edit inside open hour changed the effective predecessor: %+v", third)
	}
	if unit, ok := upstreamEconomicUnitAt(third, 7200+30); !ok || unit != 7.2 {
		t.Fatalf("open-hour event used non-effective intermediate unit: unit=%v ok=%v", unit, ok)
	}
}

func TestMigrateLegacyUpstreamEconomicUnitEvidenceUsesPublishedFacts(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	rows := []ChannelUpstreamUsageHour{
		{Domain: "legacy.example", HourTs: 3600, Provider: upstreamProviderNewAPI, Quota: 1000000, CostUSD: 2},
		{Domain: "ambiguous.example", HourTs: 3600, Provider: upstreamProviderNewAPI, Quota: 1000000, CostUSD: 0},
	}
	if err := m.storeDB.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	// AutoMigrate adds the column as NULL to historical SQLite rows. Exercise
	// that real legacy shape rather than only Go's float zero value.
	if err := m.storeDB.Exec(`UPDATE channel_upstream_usage_hours SET unit_per_usd = NULL WHERE domain = ?`, "legacy.example").Error; err != nil {
		t.Fatal(err)
	}
	if err := migrateLegacyUpstreamEconomicUnitEvidence(m.storeDB); err != nil {
		t.Fatal(err)
	}
	var migrated, ambiguous ChannelUpstreamUsageHour
	if err := m.storeDB.First(&migrated, "domain = ?", "legacy.example").Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.First(&ambiguous, "domain = ?", "ambiguous.example").Error; err != nil {
		t.Fatal(err)
	}
	if migrated.UnitPerUSD != 500000 || migrated.CostUSD != 2 {
		t.Fatalf("legacy conversion evidence was not recovered exactly: %+v", migrated)
	}
	if ambiguous.UnitPerUSD != 0 {
		t.Fatalf("ambiguous legacy row must remain fail-closed: %+v", ambiguous)
	}
}

func TestUpstreamEconomicUnitBoundaryFailureRollsBackAtomically(t *testing.T) {
	m := newChannelUpstreamTestMonitor(t)
	const domain = "unit-rollback.example"
	account := ChannelUpstreamAccount{
		Domain: domain, Provider: upstreamProviderNewAPI, BaseURL: "https://" + domain,
		Account: "9", UserID: 9, Enabled: true, BalanceUnit: 500000,
	}
	if err := m.persistSyncedUpstreamAccount(context.Background(), &account, newAPICredential{AccessToken: "token"}); err != nil {
		t.Fatal(err)
	}
	usage := ChannelUpstreamUsageHour{Domain: domain, HourTs: 3600, Provider: upstreamProviderNewAPI, Quota: 1000000, CostUSD: 2, UnitPerUSD: 0}
	if err := m.storeDB.Create(&usage).Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.Exec(`CREATE TRIGGER reject_unit_boundary_marker
		BEFORE INSERT ON channel_upstream_usage_hours
		WHEN NEW.domain = 'unit-rollback.example'
		BEGIN SELECT RAISE(ABORT, 'injected unit boundary failure'); END`).Error; err != nil {
		t.Fatal(err)
	}
	updated := account
	updated.BalanceUnit = 1000000
	if err := m.persistSyncedUpstreamAccount(context.Background(), &updated, newAPICredential{AccessToken: "token"}); err == nil {
		t.Fatal("injected unit boundary failure unexpectedly committed unit change")
	}
	var gotAccount ChannelUpstreamAccount
	if err := m.storeDB.First(&gotAccount, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	var gotUsage ChannelUpstreamUsageHour
	if err := m.storeDB.First(&gotUsage, "domain = ? AND hour_ts = ?", domain, usage.HourTs).Error; err != nil {
		t.Fatal(err)
	}
	if gotAccount.BalanceUnit != 500000 || gotUsage.CostUSD != 2 || gotUsage.UnitPerUSD != 0 {
		t.Fatalf("economic unit transaction was only partly committed: account=%+v usage=%+v", gotAccount, gotUsage)
	}
}

func TestChannelUpstreamSub2APILoginErrorRedactsReflectedPassword(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const password = "password-that-must-never-leak"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/api/v1/auth/login" {
			http.NotFound(w, r)
			return
		}
		var input map[string]string
		_ = json.NewDecoder(r.Body).Decode(&input)
		http.Error(w, `{"message":"invalid password: `+input["password"]+`"}`, http.StatusUnauthorized)
	}))
	defer server.Close()

	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 3, Name: "sub2-error", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	payload := channelUpstreamSaveInput{
		Domain: domain, Provider: upstreamProviderSub2API, BaseURL: server.URL,
		Email: "finance@example.com", Password: password,
	}
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", payload)
	if w.Code != http.StatusBadRequest || strings.Contains(w.Body.String(), password) || !strings.Contains(w.Body.String(), "[REDACTED]") {
		t.Fatalf("reflected password was not redacted: status=%d body=%s", w.Code, w.Body.String())
	}
	var count int64
	if err := m.storeDB.Model(&ChannelUpstreamAccount{}).Where("domain = ?", domain).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("failed login must not persist an account: count=%d err=%v", count, err)
	}
}

func TestChannelUpstreamSub2APISaveNeverPersistsPassword(t *testing.T) {
	gin.SetMode(gin.TestMode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/auth/login":
			var input map[string]string
			_ = json.NewDecoder(r.Body).Decode(&input)
			if input["email"] != "finance@example.com" || input["password"] != "never-store-this-password" {
				http.Error(w, `{"message":"bad login"}`, http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"sub-access","refresh_token":"sub-refresh","expires_in":3600}}`))
		case "/api/v1/user/profile":
			_, _ = w.Write([]byte(`{"code":0,"data":{"balance":88.5}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 2, Name: "sub2", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	payload := channelUpstreamSaveInput{Domain: domain, Provider: upstreamProviderSub2API, BaseURL: server.URL, Email: "finance@example.com", Password: "never-store-this-password"}
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", payload)
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), "never-store-this-password") || strings.Contains(w.Body.String(), "sub-access") {
		t.Fatalf("Sub2API response leaked credentials: status=%d body=%s", w.Code, w.Body.String())
	}
	var row ChannelUpstreamAccount
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if strings.Contains(row.Credential, "never-store-this-password") || strings.Contains(row.Credential, "sub-access") {
		t.Fatalf("Sub2API credential is not encrypted: %q", row.Credential)
	}
	var credential sub2APICredential
	if err := m.openUpstreamCredential(row, &credential); err != nil {
		t.Fatal(err)
	}
	if credential.AccessToken != "sub-access" || credential.RefreshToken != "sub-refresh" {
		t.Fatalf("wrong stored Sub2API token pair: %+v", credential)
	}
	encoded, _ := json.Marshal(credential)
	if strings.Contains(string(encoded), "never-store-this-password") {
		t.Fatal("Sub2API password persisted in encrypted credential payload")
	}
}

func TestChannelUpstreamSub2APIImportsAndRotatesBrowserRefreshToken(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const importedToken = "browser-refresh-token-that-must-never-leak"
	var loginCalls, refreshCalls, profileCalls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/auth/login":
			loginCalls.Add(1)
			http.Error(w, `{"message":"interactive login must not be used"}`, http.StatusBadRequest)
		case "/api/v1/auth/refresh":
			refreshCalls.Add(1)
			var input map[string]string
			_ = json.NewDecoder(r.Body).Decode(&input)
			if input["refresh_token"] != importedToken {
				http.Error(w, `{"message":"wrong refresh token"}`, http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"access_token":"rotated-access","refresh_token":"rotated-refresh","expires_in":3600}}`))
		case "/api/v1/user/profile":
			profileCalls.Add(1)
			if r.Header.Get("Authorization") != "Bearer rotated-access" {
				http.Error(w, `{"message":"wrong access token"}`, http.StatusUnauthorized)
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"data":{"balance":123.5}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 21, Name: "sub2-turnstile", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	payload := channelUpstreamSaveInput{
		Domain: domain, Provider: upstreamProviderSub2API, BaseURL: server.URL,
		Email: "finance@example.com", RefreshToken: importedToken,
	}
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", payload)
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), importedToken) || strings.Contains(w.Body.String(), "rotated-access") || strings.Contains(w.Body.String(), "rotated-refresh") {
		t.Fatalf("Sub2API session import leaked credentials or failed: status=%d body=%s", w.Code, w.Body.String())
	}
	if loginCalls.Load() != 0 || refreshCalls.Load() != 1 || profileCalls.Load() != 1 {
		t.Fatalf("unexpected authentication flow: login=%d refresh=%d profile=%d", loginCalls.Load(), refreshCalls.Load(), profileCalls.Load())
	}
	var row ChannelUpstreamAccount
	if err := m.storeDB.First(&row, "domain = ?", domain).Error; err != nil {
		t.Fatal(err)
	}
	if !row.BalanceKnown || row.BalanceUSD != 123.5 || strings.Contains(row.Credential, importedToken) || strings.Contains(row.Credential, "rotated-refresh") {
		t.Fatalf("session import was not atomically validated and encrypted: %+v", row)
	}
	var credential sub2APICredential
	if err := m.openUpstreamCredential(row, &credential); err != nil {
		t.Fatal(err)
	}
	if credential.AccessToken != "rotated-access" || credential.RefreshToken != "rotated-refresh" || credential.ExpiresAt <= time.Now().Unix() {
		t.Fatalf("wrong rotated credential stored: %+v", credential)
	}
}

func TestChannelUpstreamSub2APIRefreshTokenErrorIsRedactedAndNotPersisted(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const importedToken = "reflected-refresh-token-that-must-never-leak"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/api/v1/auth/refresh" {
			http.NotFound(w, r)
			return
		}
		http.Error(w, `{"message":"invalid refresh token: `+importedToken+`"}`, http.StatusUnauthorized)
	}))
	defer server.Close()
	domain := normalizeChannelBaseDomain(server.URL)
	m := newChannelUpstreamTestMonitor(t)
	if err := m.storeDB.Create(&ChannelSnap{ID: 22, Name: "sub2-refresh-error", BaseDomain: domain, BaseHost: normalizeChannelBaseHost(server.URL), Status: 1}).Error; err != nil {
		t.Fatal(err)
	}
	router := gin.New()
	router.POST("/channels/upstream", m.requireRole(roleRoot), m.saveChannelUpstreamHandler)
	w := upstreamRouteRequest(t, m, router, roleRoot, http.MethodPost, "/channels/upstream", channelUpstreamSaveInput{
		Domain: domain, Provider: upstreamProviderSub2API, BaseURL: server.URL,
		Email: "finance@example.com", RefreshToken: importedToken,
	})
	if w.Code != http.StatusBadRequest || strings.Contains(w.Body.String(), importedToken) || !strings.Contains(w.Body.String(), "[REDACTED]") {
		t.Fatalf("reflected refresh token was not redacted: status=%d body=%s", w.Code, w.Body.String())
	}
	var count int64
	if err := m.storeDB.Model(&ChannelUpstreamAccount{}).Where("domain = ?", domain).Count(&count).Error; err != nil || count != 0 {
		t.Fatalf("failed session import persisted account: rows=%d err=%v", count, err)
	}
}

func TestUpstreamHTTPClientDoesNotForwardTokenAcrossRedirect(t *testing.T) {
	var targetHits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	client := newUpstreamHTTPClient(3 * time.Second)
	defer client.CloseIdleConnections()
	_, err := doUpstreamJSON(context.Background(), client, http.MethodGet, redirect.URL, map[string]string{"Authorization": "Bearer must-not-forward"}, nil)
	if err == nil || targetHits.Load() != 0 {
		t.Fatalf("redirect was followed with credential-bearing request: hits=%d err=%v", targetHits.Load(), err)
	}
}

func TestAICodeWithEndpointMigratesOnlyLegacyOfficialHost(t *testing.T) {
	tests := []struct {
		name string
		base string
		want string
	}{
		{name: "legacy root", base: "https://aicodewith.com", want: "https://aicodewith.ai/api/v1/balance"},
		{name: "legacy path", base: "https://aicodewith.com/console", want: "https://aicodewith.ai/console/api/v1/balance"},
		{name: "current root", base: "https://aicodewith.ai", want: "https://aicodewith.ai/api/v1/balance"},
		{name: "unrelated host", base: "https://example.com", want: "https://example.com/api/v1/balance"},
		{name: "lookalike subdomain", base: "https://api.aicodewith.com", want: "https://api.aicodewith.com/api/v1/balance"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := aicodeWithEndpoint(tt.base, "/api/v1/balance"); got != tt.want {
				t.Fatalf("aicodeWithEndpoint(%q) = %q, want %q", tt.base, got, tt.want)
			}
		})
	}
}

func TestSyncDueUpstreamAccountsOnlyRunsDueEnabledRows(t *testing.T) {
	var hits atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/user/self":
			hits.Add(1)
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota":500000}}`))
		case "/api/status":
			_, _ = w.Write([]byte(`{"success":true,"data":{"quota_per_unit":500000}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	m := newChannelUpstreamTestMonitor(t)
	now := time.Now().Unix()
	rows := []ChannelUpstreamAccount{
		{Domain: "due.example", Provider: upstreamProviderNewAPI, BaseURL: server.URL, UserID: 1, Enabled: true, NextSyncAt: 0},
		{Domain: "future.example", Provider: upstreamProviderNewAPI, BaseURL: server.URL, UserID: 2, Enabled: true, NextSyncAt: now + 3600},
		{Domain: "disabled.example", Provider: upstreamProviderNewAPI, BaseURL: server.URL, UserID: 3, Enabled: false, NextSyncAt: 0},
	}
	for i := range rows {
		sealed, err := m.sealUpstreamCredential(rows[i].Domain, rows[i].Provider, newAPICredential{AccessToken: "token"})
		if err != nil {
			t.Fatal(err)
		}
		rows[i].Credential = sealed
		rows[i].CredentialVersion = upstreamCredentialVersion
	}
	if err := m.storeDB.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}

	m.syncDueUpstreamAccounts(context.Background())
	if hits.Load() != 1 {
		t.Fatalf("后台同步只应请求到期且启用的一个账户，实际 %d", hits.Load())
	}
	var due, future, disabled ChannelUpstreamAccount
	if err := m.storeDB.First(&due, "domain = ?", "due.example").Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.First(&future, "domain = ?", "future.example").Error; err != nil {
		t.Fatal(err)
	}
	if err := m.storeDB.First(&disabled, "domain = ?", "disabled.example").Error; err != nil {
		t.Fatal(err)
	}
	if due.Status != upstreamStatusOK || !due.BalanceKnown || due.BalanceUSD != 1 || due.NextSyncAt <= now {
		t.Fatalf("到期账户未正常同步: %+v", due)
	}
	if future.LastAttemptAt != 0 || disabled.LastAttemptAt != 0 {
		t.Fatalf("未到期或停用账户不应被请求: future=%+v disabled=%+v", future, disabled)
	}
}

func TestUpstreamSchedulesNeverShortenConfiguredInterval(t *testing.T) {
	now := time.Date(2026, 8, 16, 12, 0, 0, 0, time.UTC).Unix()
	for i := 0; i < 512; i++ {
		domain := fmt.Sprintf("upstream-%d.example", i)
		balanceDue := nextUpstreamSyncAt(Settings{UpstreamSyncMinutes: 5}, domain, now, 0)
		if balanceDue < now+5*60 || balanceDue > now+5*60+30 {
			t.Fatalf("balance schedule shortened/exceeded jitter: domain=%s due=%d", domain, balanceDue-now)
		}
		usageDue := nextUpstreamUsageSyncAt(Settings{UpstreamUsageSyncMinutes: 30}, domain, now, 0)
		if usageDue < now+30*60 || usageDue > now+30*60+45 {
			t.Fatalf("usage schedule shortened/exceeded jitter: domain=%s due=%d", domain, usageDue-now)
		}
		backfillDue := nextUpstreamUsageBackfillAt(Settings{UpstreamUsageSyncMinutes: 30}, domain, now, 0)
		if backfillDue < now+30*60 || backfillDue > now+30*60+45 {
			t.Fatalf("backfill schedule shortened/exceeded jitter: domain=%s due=%d", domain, backfillDue-now)
		}
	}
}
