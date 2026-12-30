package main

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

const testPassword = `p@ss:w)rd/"x&1`

func testDSN(edit func(*mysql.Config)) string {
	c := mysql.NewConfig()
	c.User, c.Passwd, c.Net, c.Addr, c.DBName = requiredUser, testPassword, "tcp", dockerHost+":"+defaultPort, requiredDatabase
	if edit != nil {
		edit(c)
	}
	return c.FormatDSN()
}

// fakeDB answers every query from reply and records what was sent.
type fakeDB struct {
	reply   func(query string, args []driver.Value) ([][]driver.Value, error)
	queries []string
	args    [][]driver.Value
	opened  int
	pauses  []time.Duration
}

func (f *fakeDB) Connect(context.Context) (driver.Conn, error) { return fakeConn{f}, nil }
func (f *fakeDB) Driver() driver.Driver                        { return nil }

type fakeConn struct{ f *fakeDB }

func (fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not used") }
func (fakeConn) Close() error                        { return nil }
func (fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("read-only transactions only") }
func (fakeConn) BeginTx(_ context.Context, o driver.TxOptions) (driver.Tx, error) {
	if !o.ReadOnly {
		return nil, errors.New("read-only transactions only")
	}
	return fakeConn{}, nil
}
func (fakeConn) Commit() error   { return nil }
func (fakeConn) Rollback() error { return nil }
func (c fakeConn) QueryContext(_ context.Context, q string, named []driver.NamedValue) (driver.Rows, error) {
	args := []driver.Value{}
	for _, v := range named {
		args = append(args, v.Value)
	}
	c.f.queries, c.f.args = append(c.f.queries, q), append(c.f.args, args)
	rows, e := c.f.reply(q, args)
	if e != nil {
		return nil, e
	}
	return &fakeRows{rows}, nil
}

type fakeRows struct{ rows [][]driver.Value }

func (r *fakeRows) Columns() []string {
	if len(r.rows) == 0 {
		return []string{"empty"}
	}
	return make([]string, len(r.rows[0]))
}
func (r *fakeRows) Close() error { return nil }
func (r *fakeRows) Next(out []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(out, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}
func (f *fakeDB) run(dsn string, args ...string) (code int, stdout, stderr string) {
	var out, log bytes.Buffer
	env := func(k string) string {
		if k == "NEWAPI_LOG_DSN" {
			return dsn
		}
		return ""
	}
	open := func(*mysql.Config) (*sql.DB, error) { f.opened++; return sql.OpenDB(f), nil }
	wait := func(_ context.Context, d time.Duration) error { f.pauses = append(f.pauses, d); return nil }
	code = run(args, env, open, wait, &out, &log)
	return code, out.String(), log.String()
}
func empty(string, []driver.Value) ([][]driver.Value, error) { return nil, nil }

func TestArgumentsOfTheFiveLookups(t *testing.T) {
	now := time.Now().Unix()
	n := func(v int64) string { return strconv.FormatInt(v, 10) }
	ids := func(count int) string { return strings.TrimSuffix(strings.Repeat("1,", count), ",") }
	many := func(count int) string {
		s := []string{}
		for i := range count {
			s = append(s, strconv.Itoa(i+1))
		}
		return strings.Join(s, ",")
	}
	request := func(count int) string {
		s := []string{}
		for i := range count {
			s = append(s, fmt.Sprintf("request-id-%08d", i))
		}
		return strings.Join(s, ",")
	}
	for name, c := range map[string]struct {
		ok   bool
		args []string
	}{
		"channels":            {true, []string{"-channels", "9, 2,9"}},
		"channels limit":      {true, []string{"-channels", many(100)}},
		"channels repeated":   {true, []string{"-channels", ids(150)}},
		"channels too many":   {false, []string{"-channels", many(101)}},
		"channels empty":      {false, []string{"-channels", ""}},
		"channels zero":       {false, []string{"-channels", "0"}},
		"channels SQL":        {false, []string{"-channels", "1) OR (1=1"}},
		"requests":            {true, []string{"-requests", request(100)}},
		"requests too many":   {false, []string{"-requests", request(101)}},
		"requests short":      {false, []string{"-requests", "short"}},
		"requests quote":      {false, []string{"-requests", "abcdefghijklmnop'"}},
		"requests empty":      {false, []string{"-requests", ""}},
		"requests is a key":   {false, []string{"-requests", "sk-abcdefghijklmnopqrstuvwx"}},
		"usage":               {true, []string{"-usage-users", "7", "-usage-from", "3600", "-usage-to", "90000"}},
		"usage too long":      {false, []string{"-usage-users", "7", "-usage-from", "3600", "-usage-to", "93600"}},
		"usage unaligned":     {false, []string{"-usage-users", "7", "-usage-from", "3601", "-usage-to", "7200"}},
		"usage reversed":      {false, []string{"-usage-users", "7", "-usage-from", "7200", "-usage-to", "3600"}},
		"usage without users": {false, []string{"-usage-from", "3600", "-usage-to", "7200"}},
		"usage without time":  {false, []string{"-usage-users", "7"}},
		"usage users":         {false, []string{"-usage-users", many(201), "-usage-from", "3600", "-usage-to", "7200"}},
		"raw user":            {true, []string{"-raw-page-user", "7", "-raw-page-hour", "3600"}},
		"raw email":           {true, []string{"-raw-page-email", "a@example.com", "-raw-page-hour", "3600"}},
		"raw both":            {false, []string{"-raw-page-user", "7", "-raw-page-email", "a@example.com", "-raw-page-hour", "3600"}},
		"raw none":            {false, []string{"-raw-page-hour", "3600"}},
		"raw unaligned":       {false, []string{"-raw-page-user", "7", "-raw-page-hour", "3601"}},
		"raw negative":        {false, []string{"-raw-page-user", "-7", "-raw-page-email", "a@example.com", "-raw-page-hour", "3600"}},
		"raw long email":      {false, []string{"-raw-page-email", strings.Repeat("a", 321), "-raw-page-hour", "3600"}},
		"credit":              {true, []string{"-finance-credit-from", n(now - 86400), "-finance-credit-to", n(now)}},
		"credit half":         {false, []string{"-finance-credit-from", n(now)}},
		"credit too long":     {false, []string{"-finance-credit-from", n(now - 551*86400), "-finance-credit-to", n(now)}},
		"credit future":       {false, []string{"-finance-credit-from", n(now), "-finance-credit-to", n(now + 49*3600)}},
		"nothing":             {false, nil},
		"two lookups":         {false, []string{"-channels", "1", "-requests", request(1)}},
		"extra word":          {false, []string{"-channels", "1", "extra"}},
		"key export":          {false, []string{"-write-channel-keys", "1", "-write-channel-keys-file", "x.json"}},
		"token logs":          {false, []string{"-test-token-logs", "x"}},
		"channel config":      {false, []string{"-channel-config", "1"}},
		"system options":      {false, []string{"-system-options"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeDB{reply: empty}
			code, out, log := f.run(testDSN(nil), c.args...)
			if c.ok != (f.opened == 1) {
				t.Fatal("opened", f.opened, code, log)
			}
			if !c.ok && (code == 0 || out != "" || len(f.queries) != 0) {
				t.Fatal("rejected arguments reached the database", code, out)
			}
			for _, v := range c.args {
				if !c.ok && len(v) >= 16 && !strings.HasPrefix(v, "-") && strings.Contains(log, v) {
					t.Fatal("rejected value repeated", log)
				}
			}
		})
	}
}

func TestRefusesEveryOtherConnection(t *testing.T) {
	for name, dsn := range map[string]string{
		"missing":          "",
		"malformed":        requiredUser + ":" + testPassword + "@tcp(127.0.0.1:13316",
		"other user":       testDSN(func(c *mysql.Config) { c.User = "root" }),
		"similar user":     testDSN(func(c *mysql.Config) { c.User = "monitor_rw" }),
		"no user":          testDSN(func(c *mysql.Config) { c.User = "" }),
		"remote address":   testDSN(func(c *mysql.Config) { c.Addr = "db.example.com:13316" }),
		"other loopback":   testDSN(func(c *mysql.Config) { c.Addr = "127.0.0.2:13316" }),
		"all interfaces":   testDSN(func(c *mysql.Config) { c.Addr = "0.0.0.0:13316" }),
		"address prefix":   testDSN(func(c *mysql.Config) { c.Addr = "127.0.0.1.example.com:13316" }),
		"direct port":      testDSN(func(c *mysql.Config) { c.Addr = "127.0.0.1:3306" }),
		"no port":          testDSN(func(c *mysql.Config) { c.Addr = "127.0.0.1" }),
		"unix socket":      testDSN(func(c *mysql.Config) { c.Net, c.Addr = "unix", "/tmp/mysql.sock" }),
		"other database":   testDSN(func(c *mysql.Config) { c.DBName = "mysql" }),
		"no database":      testDSN(func(c *mysql.Config) { c.DBName = "" }),
		"similar database": testDSN(func(c *mysql.Config) { c.DBName = "nexusapi2" }),
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeDB{reply: empty}
			code, out, log := f.run(dsn, "-channels", "1")
			if code == 0 || f.opened != 0 || out != "" || log == "" {
				t.Fatal("not refused", code, f.opened, out, log)
			}
			for _, secret := range []string{testPassword, "w)rd", "p@ss"} {
				if strings.Contains(log, secret) {
					t.Fatal("password shown", log)
				}
			}
		})
	}
	for _, port := range []string{"3306", "13317"} {
		if _, e := tunnelConfig(testDSN(nil), port); e == nil {
			t.Fatal("other port accepted", port)
		}
	}
	for _, port := range []string{"80", "x", "70000", "+13316", "013316"} {
		if _, e := tunnelConfig(testDSN(func(c *mysql.Config) { c.Addr = "127.0.0.1:" + port }), port); e == nil {
			t.Fatal("invalid port accepted", port)
		}
	}
}

func TestConnectionAlwaysUsesTheLoopbackTunnel(t *testing.T) {
	for _, host := range []string{dockerHost, loopback} {
		c, e := tunnelConfig(testDSN(func(c *mysql.Config) {
			c.Addr = host + ":13320"
			c.MultiStatements, c.AllowAllFiles, c.InterpolateParams, c.AllowCleartextPasswords = true, true, true, true
			c.Params = map[string]string{"max_execution_time": "0", "transaction_read_only": "0"}
		}), "13320")
		if e != nil {
			t.Fatal(e)
		}
		if c.User != requiredUser || c.Passwd != testPassword || c.Addr != "127.0.0.1:13320" || c.DBName != requiredDatabase {
			t.Fatal("wrong destination")
		}
		if c.MultiStatements || c.AllowAllFiles || c.InterpolateParams || c.AllowCleartextPasswords || c.Params["transaction_read_only"] != "1" || c.Params["max_execution_time"] != "5000" {
			t.Fatal("DSN options weakened the read-only connection")
		}
	}
}

func TestChannelsHideCredentials(t *testing.T) {
	f := &fakeDB{reply: func(string, []driver.Value) ([][]driver.Value, error) {
		return [][]driver.Value{{int64(9), "name\twith key sk-abcdefghijkl1234", int64(1), int64(1), "https://user:basepass@up.example.com/v1?key=urlsecret1#x", `{"gpt-5.6":"claude-sonnet-4-5-20250929"}`, "claude-3-5-haiku-20241022", `{"proxy":"socks5://puser:proxypass@10.0.0.1:1080?x=1","token":"settingsecret"}`, int64(1), "default", int64(3), int64(4)},
			{int64(10), "x", int64(1), int64(1), "user:schemeless@up.example.com", "", "", `{"proxy":"puser:proxypass@10.0.0.1:1080"}`, int64(0), "", int64(0), int64(0)}}, nil
	}}
	code, out, log := f.run(testDSN(nil), "-channels", "10,9")
	if code != 0 || log != "" {
		t.Fatal(code, log)
	}
	for _, secret := range []string{"sk-abcdefghijkl1234", "basepass", "urlsecret1", "proxypass", "puser", "settingsecret", "schemeless"} {
		if strings.Contains(out, secret) {
			t.Fatal("credential shown", secret, out)
		}
	}
	for _, want := range []string{"https://up.example.com/v1", "socks5://10.0.0.1:1080", "claude-sonnet-4-5-20250929", "claude-3-5-haiku-20241022", "\ttrue\t", "configured (unparseable)"} {
		if !strings.Contains(out, want) {
			t.Fatal("missing", want, out)
		}
	}
	if len(f.queries) != 1 || fmt.Sprint(f.args[0]) != "[9 10]" || strings.Contains(strings.ReplaceAll(f.queries[0], "`", ""), "key") {
		t.Fatal("unexpected query", f.queries, f.args)
	}
}

func TestRequestsHideCredentialsInContent(t *testing.T) {
	id := "abcdef1234567890ABCDEF"
	content := `request ` + id + ` failed: Bearer abcdefgh12345678 key=plainsecret9 {"api_key":"jsonsecret77"} 6f1ed002-ab59-4a1e-9f57-0123456789ab Zx9Yw8Vu7Ts6Rq5Po4Nm ` + testPassword
	other := `{"request_path":"/v1/messages?key=pathsecret1","request_conversion":["a"],"admin_info":{"use_channel":["7"]},"private":"othersecret"}`
	f := &fakeDB{reply: func(string, []driver.Value) ([][]driver.Value, error) {
		return [][]driver.Value{{id, int64(1), int64(5), int64(7), "gpt-5.6", "default", int64(1), content, other}}, nil
	}}
	code, out, log := f.run(testDSN(nil), "-requests", id)
	if code != 0 {
		t.Fatal(log)
	}
	for _, secret := range []string{"abcdefgh12345678", "plainsecret9", "jsonsecret77", "0123456789ab", "Zx9Yw8Vu7Ts6Rq5Po4Nm", testPassword, "pathsecret1", "othersecret"} {
		if strings.Contains(out, secret) {
			t.Fatal("credential shown", secret, out)
		}
	}
	if strings.Count(out, id) != 2 || !strings.Contains(out, "/v1/messages\t") || !strings.Contains(out, `["7"]`) {
		t.Fatal("useful fields lost", out)
	}
}

func TestDatabaseErrorsHideThePassword(t *testing.T) {
	for _, args := range [][]string{{"-channels", "1"}, {"-requests", "request-id-00000001"}, {"-usage-users", "1", "-usage-from", "3600", "-usage-to", "7200"},
		{"-raw-page-user", "1", "-raw-page-hour", "3600"}, {"-raw-page-email", "a@example.com", "-raw-page-hour", "3600"}, {"-finance-credit-from", "3600", "-finance-credit-to", "7200"}} {
		f := &fakeDB{reply: func(string, []driver.Value) ([][]driver.Value, error) {
			return nil, errors.New("denied using " + testPassword + " or " + testDSN(nil) + " with sk-abcdefghijkl1234")
		}}
		code, out, log := f.run(testDSN(nil), args...)
		if code == 0 || !strings.Contains(log, "denied") || strings.Contains(out+log, testPassword) || strings.Contains(out+log, "sk-abcdefghijkl1234") {
			t.Fatal(args, code, out, log)
		}
	}
}

func TestUsageAddsHoursWithPauses(t *testing.T) {
	f := &fakeDB{reply: func(string, []driver.Value) ([][]driver.Value, error) {
		return [][]driver.Value{{int64(2), int64(1), int64(10), int64(20), int64(300), int64(40)}, {int64(1), int64(0), int64(1), int64(2), int64(3), int64(0)}}, nil
	}}
	code, out, log := f.run(testDSN(nil), "-usage-users", "8,7", "-usage-from", "3600", "-usage-to", "14400")
	want := `{"from":3600,"to":14400,"users":2,"queries":3,"requests":9,"refund_records":3,"prompt_tokens":33,"completion_tokens":66,"consume_quota":909,"refund_quota":120}`
	if code != 0 || strings.TrimSpace(out) != want || !strings.Contains(log, "3/3 hours") {
		t.Fatal(code, out, log)
	}
	if fmt.Sprint(f.args) != "[[3600 7200 7 8] [7200 10800 7 8] [10800 14400 7 8]]" || fmt.Sprint(f.pauses) != "[15s 15s]" {
		t.Fatal(f.args, f.pauses)
	}
	big := make([][]driver.Value, usageRowLimit+1)
	for i := range big {
		big[i] = []driver.Value{int64(1), int64(0), int64(0), int64(0), int64(0), int64(0)}
	}
	f = &fakeDB{reply: func(string, []driver.Value) ([][]driver.Value, error) { return big, nil }}
	if code, out, _ = f.run(testDSN(nil), "-usage-users", "7", "-usage-from", "3600", "-usage-to", "7200"); code == 0 || out != "" {
		t.Fatal("truncated result reported as complete", out)
	}
}

func rawRow(id int64) []driver.Value {
	return []driver.Value{id, int64(3700), int64(2), int64(7), int64(1), "g", "m", int64(1), "private token name", int64(1), int64(1), int64(1)}
}

func TestRawPagesAreBoundedAndCompared(t *testing.T) {
	// More rows than three pages: stops there and says so.
	f := &fakeDB{reply: func(_ string, args []driver.Value) ([][]driver.Value, error) {
		rows, after := [][]driver.Value{}, args[len(args)-1].(int64)
		for i := range int64(rawPageLimit) {
			rows = append(rows, rawRow(after+i+1))
		}
		return rows, nil
	}}
	code, out, log := f.run(testDSN(nil), "-raw-page-user", "7", "-raw-page-hour", "3600")
	if code != 0 || len(f.queries) != 6 || len(f.pauses) != 5 || !strings.Contains(out, `"consistent":true`) || strings.Contains(out, `"complete":true`) || !strings.Contains(out, `"last_id":3000`) {
		t.Fatal(code, len(f.queries), f.pauses, out, log)
	}
	if strings.Contains(out, "private token name") {
		t.Fatal("row content shown")
	}
	// The hour changed between both passes.
	calls := int64(0)
	f = &fakeDB{reply: func(string, []driver.Value) ([][]driver.Value, error) {
		calls++
		return [][]driver.Value{rawRow(calls)}, nil
	}}
	if code, out, _ = f.run(testDSN(nil), "-raw-page-user", "7", "-raw-page-hour", "3600"); code != 0 || !strings.Contains(out, `"consistent":false`) {
		t.Fatal(out)
	}
	for _, ids := range [][][]driver.Value{nil, {{int64(1)}, {int64(2)}}} {
		f = &fakeDB{reply: func(string, []driver.Value) ([][]driver.Value, error) { return ids, nil }}
		if code, _, log = f.run(testDSN(nil), "-raw-page-email", "a@example.com", "-raw-page-hour", "3600"); code == 0 || len(f.queries) != 1 || strings.Contains(log, "a@example.com") {
			t.Fatal("ambiguous email used", code, log)
		}
	}
}

func TestCreditPrintsAggregatesOnly(t *testing.T) {
	f := &fakeDB{reply: func(q string, _ []driver.Value) ([][]driver.Value, error) {
		switch q {
		case creditUsersSQL:
			return [][]driver.Value{{int64(5)}}, nil
		case creditTopUpSQL:
			return [][]driver.Value{{"success", "stripe", "card", int64(1), int64(1), int64(100), 7.5, int64(3601), int64(3602)}}, nil
		case creditLegacySQL:
			return [][]driver.Value{{int64(777123), int64(3700), int64(3600), "管理员强制禁用了用户的两步验证"}, {int64(777123), int64(3701), int64(3600), "private free text"}}, nil
		}
		return nil, nil
	}}
	code, out, log := f.run(testDSN(nil), "-finance-credit-from", "3600", "-finance-credit-to", "7200")
	if code != 0 || len(f.queries) != 5 || !strings.Contains(out, `"users_created":5`) || !strings.Contains(out, `"paid_money_raw":7.5`) || !strings.Contains(out, `"user_2fa_disable":1`) || !strings.Contains(out, `"legacy_quota_unclassified":1`) {
		t.Fatal(code, out, log)
	}
	if strings.Contains(out, "private free text") || strings.Contains(out, "777123") {
		t.Fatal("individual record shown", out)
	}
	big := make([][]driver.Value, creditLegacyLimit+1)
	for i := range big {
		big[i] = []driver.Value{int64(1), int64(3700), int64(3600), "x"}
	}
	f = &fakeDB{reply: func(q string, _ []driver.Value) ([][]driver.Value, error) {
		if q == creditLegacySQL {
			return big, nil
		}
		return nil, nil
	}}
	if code, out, _ = f.run(testDSN(nil), "-finance-credit-from", "3600", "-finance-credit-to", "7200"); code == 0 || out != "" {
		t.Fatal("truncated result reported as complete")
	}
}

// The tool stays limited to reading: no write statement, no key column and
// nothing that identifies the real servers.
func TestSourceStaysReadOnly(t *testing.T) {
	forbidden := map[string]*regexp.Regexp{
		"write":     regexp.MustCompile(`"\s*(?:INSERT|UPDATE|DELETE|REPLACE|ALTER|DROP|CREATE|TRUNCATE|GRANT|LOCK)\b|ExecContext|\.Exec\(`),
		"key":       regexp.MustCompile("(?i)select[^\"]*`key`|write-channel-keys|test-token"),
		"file":      regexp.MustCompile(`os\.(?:Create|OpenFile|WriteFile)`),
		"public IP": regexp.MustCompile(`\b(?:3|13|18|32|34|35|44|52|54)\.\d{1,3}\.\d{1,3}\.\d{1,3}\b`),
	}
	files, e := os.ReadDir(".")
	if e != nil {
		t.Fatal(e)
	}
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".go") || strings.HasSuffix(f.Name(), "_test.go") {
			continue
		}
		b, e := os.ReadFile(f.Name())
		if e != nil {
			t.Fatal(e)
		}
		for name, re := range forbidden {
			if m := re.Find(b); m != nil {
				t.Fatalf("%s: %s: %s", f.Name(), name, m)
			}
		}
	}
}
