package monitor

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"

	sqlite "github.com/glebarez/go-sqlite"
	"github.com/go-sql-driver/mysql"
)

// A detail page can end at a row, byte, time or capacity boundary. None
// of these boundaries is a source version. Bind the final projected
// replay to the same ordered wire inputs in one consistent SELECT.
// Persist the uncombined nodes of a 16-way hash tree, highest level
// first. The digits of Rows in base 16 give the node counts at each
// level. There are at most 15 hashes per level, irrespective of page
// boundaries. No raw source fields or open transaction survive a read.
type tokenGapWire struct {
	Rows   int64
	Digest string
	Tree   bool `json:",omitempty"`
}

const tokenGapHashWidth = 64

func (w *tokenGapWire) add(d string) {
	for n := w.Rows; n%tokenGapGroupSize == tokenGapGroupSize-1; n /= tokenGapGroupSize {
		start := len(w.Digest) - (tokenGapGroupSize-1)*tokenGapHashWidth
		d = tokenMeterHash([]byte(w.Digest[start:] + d))
		w.Digest = w.Digest[:start]
	}
	w.Digest += d
	w.Rows++
	w.Tree = true
}

// Complete just the right edge. The source returns the same ordered
// top nodes, including a hash of a short group at every reduction.
func (w tokenGapWire) top() string {
	var tail string
	for n := w.Rows; n >= tokenGapGroupSize; n /= tokenGapGroupSize {
		start := len(w.Digest) - int(n%tokenGapGroupSize)*tokenGapHashWidth
		if start < len(w.Digest) || tail != "" {
			tail = tokenMeterHash([]byte(w.Digest[start:] + tail))
			w.Digest = w.Digest[:start]
		}
	}
	return w.Digest + tail
}

func (w tokenGapWire) valid() bool {
	size := 0
	for n := w.Rows; n > 0; n /= tokenGapGroupSize {
		size += int(n%tokenGapGroupSize) * tokenGapHashWidth
	}
	return w.Rows >= 0 && len(w.Digest) == size && (w.Rows == 0 || w.Tree)
}

func (w *tokenGapWire) append(page []tokenMeterSourceRow) {
	for _, row := range page {
		w.add(tokenGapRowDigest(row))
	}
}

func tokenGapHex(v string) string { return hex.EncodeToString([]byte(v)) }

// Each value is lower-case hex, with '-' reserved for NULL. The raw
// request field is absent from BOTH reads unless evidence keys are set.
// Keep the original decimal lexemes for token counters.
func tokenGapRowDigest(r tokenMeterSourceRow) string {
	number := func(n int64, valid bool) string {
		if !valid {
			return "-"
		}
		return tokenGapHex(strconv.FormatInt(n, 10))
	}
	str := func(v sql.NullString) string {
		if !v.Valid {
			return "-"
		}
		return tokenGapHex(v.String)
	}
	quota, stream := "-", "-"
	if r.quota != nil {
		quota = number(*r.quota, true)
	}
	if r.stream != nil {
		stream = tokenGapHex("0")
		if *r.stream {
			stream = tokenGapHex("1")
		}
	}
	oversized := tokenGapHex("0")
	other := "-"
	if r.other != nil {
		other = hex.EncodeToString(r.other)
	}
	if r.oversize {
		oversized = tokenGapHex("1")
	}
	return tokenMeterHash([]byte(strings.Join([]string{
		number(r.id, true), number(r.at, true), number(r.user.Int64, r.user.Valid), number(r.channel.Int64, r.channel.Valid),
		str(r.model), str(r.group), str(r.prompt), str(r.output), quota, stream, str(r.request),
		other, oversized,
	}, ":")))
}

// One group fits MySQL's default GROUP_CONCAT limit. Reserve three
// output slots for the leading node, interior and trailing witness.
const tokenGapGroupSize = 16

func tokenGapFitsManifest(bound int, n int64) bool {
	return n > 0 && bound >= 2 && (n <= 2 || bound >= 3)
}

func (m *Monitor) tokenGapHashSQL(local bool) string {
	request := tokenMeterSourceRequest
	if len(m.cfg.NginxEvidenceHMACKey) < 32 && len(m.cfg.NginxEvidencePreviousHMACKey) < 32 {
		request = "NULL"
	}
	fields := []string{"id", "created_at", "user_id", "channel_id", "model_name", "`group`", "prompt_tokens", "completion_tokens", "quota", "is_stream", request,
		"CASE WHEN LENGTH(other)<=65536 THEN other END", "CASE WHEN LENGTH(other)>65536 THEN 1 ELSE 0 END"}
	for i, col := range fields {
		if local {
			fields[i] = "CASE WHEN (" + col + ") IS NULL THEN '-' ELSE lower(hex(CAST(" + col + " AS BLOB))) END"
		} else {
			fields[i] = "COALESCE(LOWER(HEX(CAST(" + col + " AS BINARY))),'-')"
		}
	}
	if local {
		return "token_gap_sha(" + strings.Join(fields, " || ':' || ") + ")"
	}
	return "LOWER(SHA2(CONCAT_WS(':'," + strings.Join(fields, ",") + "),256))"
}

// MySQL 8+ derives the ordered manifest from a single nonlocking
// consistent read. Fail closed on unknown engines, weak isolation,
// missing functions, silent aggregate truncation or an extra identity.
// The SQLite adapter uses an ordered subquery and the same encoding.
// All identifiers and expressions are constants, never selector input.
func (m *Monitor) tokenGapManifestSQL(expected ...int64) string {
	_, local := m.prodDB.Driver().(*sqlite.Driver)
	group := "GROUP_CONCAT(d ORDER BY rn SEPARATOR '')"
	stable := `(@@session.autocommit=1 AND @@session.transaction_isolation IN ('READ-COMMITTED','REPEATABLE-READ','SERIALIZABLE')
      AND (SELECT ENGINE FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='logs')='InnoDB')`
	if local {
		group = "group_concat(d,'')"
		stable = "(SELECT read_uncommitted=0 FROM pragma_read_uncommitted)"
	} else {
		switch m.prodDB.Driver().(type) {
		case *mysql.MySQLDriver, mysql.MySQLDriver:
		default:
			return ""
		}
	}
	rows := `SELECT ROW_NUMBER() OVER (ORDER BY created_at,id) AS rn,1 AS span,d FROM
        (SELECT created_at,id,` + m.tokenGapHashSQL(local) + ` AS d FROM logs
          WHERE type=2 AND created_at>=? AND created_at<? ORDER BY created_at,id LIMIT ?) AS bounded_rows
        ORDER BY created_at,id`
	// Each derived table covers disjoint subtrees in the SAME statement.
	// NULL at any level propagates to the outer validity check. Checking
	// length before hashing detects silent GROUP_CONCAT truncation.
	stride := int64(1)
	var n int64
	if len(expected) > 0 {
		n = expected[0]
	}
	for ; n >= tokenGapGroupSize; n /= tokenGapGroupSize {
		stride *= tokenGapGroupSize
		bucket := tokenGapBucket(local, "(rn-1)", stride)
		hash := "LOWER(SHA2(" + group + ",256))"
		if local {
			hash = "token_gap_sha(" + group + ")"
		}
		rows = `SELECT MIN(rn) AS rn,SUM(span) AS span,
                CASE WHEN COUNT(d)=COUNT(*) AND LENGTH(` + group + `)=64*COUNT(*)
                    THEN ` + hash + ` END AS d
                FROM (` + rows + `) AS children GROUP BY ` + bucket + ` ORDER BY MIN(rn)`
	}
	// The last bucket also covers the lookahead identity. A change in
	// cardinality must never be hidden by the outer LIMIT.
	// A raw (zero reduction) query can also return 16 hashes per
	// interior block. Use integer division at every depth: rounding
	// just before a power-of-16 boundary would change the tree.
	interior := "1+" + tokenGapBucket(local, tokenGapBucket(local, "(rn-2)", stride), tokenGapGroupSize)
	return `SELECT /*+ MAX_EXECUTION_TIME(1000) */ MIN(rn),SUM(span),
         CASE WHEN COUNT(*)=COUNT(d) THEN COUNT(d) ELSE -1 END,` + group + ", " + stable + `
        FROM (` + rows + `) AS nodes
        GROUP BY CASE WHEN rn=1 THEN 0 WHEN rn+span-1>=? THEN ? ELSE ` + interior + ` END
        ORDER BY MIN(rn) LIMIT ?`
}

func tokenGapBucket(local bool, ordinal string, stride int64) string {
	op := " DIV "
	if local {
		op = "/"
	}
	return "(" + ordinal + op + strconv.FormatInt(stride, 10) + ")"
}

var errTokenGapUnproven = errors.New("source cannot attest a gap snapshot")

func tokenGapDecodeManifest(rs *sql.Rows, bound int, phase *backgroundSourceReadTiming, wire *tokenGapWire) (int, error) {
	blocks := 0
	for rs.Next() {
		var first, n, hashed int64
		var chunk string
		var stable bool
		if err := rs.Scan(&first, &n, &hashed, &chunk, &stable); err != nil {
			return blocks, err
		}
		blocks++
		phase.PayloadBytes += len(chunk) + 64
		if !stable || first != wire.Rows+1 || hashed < 1 || hashed > tokenGapGroupSize || n < hashed ||
			int64(len(chunk)) != tokenGapHashWidth*hashed || blocks > bound || phase.PayloadBytes > tokenMeterPageBytes {
			return blocks, errTokenGapUnproven
		}
		wire.Rows += n
		wire.Digest += chunk
	}
	return blocks, rs.Err()
}

func (m *Monitor) tokenGapManifest(ctx context.Context, s TokenMeterState, p tokenGapProof, sample *tokenMeterTaskTiming) (tokenGapRead, error) {
	r := tokenGapRead{window: s}
	bound, n := m.tokenGapSnapshotLimit(), p.Verified.Rows
	if !tokenGapFitsManifest(bound, n) {
		r.failure = "repair_snapshot_limit"
		return r, nil
	}
	query := m.tokenGapManifestSQL(n)
	if query == "" {
		r.failure = "repair_snapshot_unavailable"
		return r, nil
	}
	var phase backgroundSourceReadTiming
	var blocks int
	timing, err := m.withBackgroundSourceLowRead(ctx, backgroundSourceLowWaitTimeout, time.Second, func(qctx context.Context) error {
		before := m.prodDB.Stats()
		phase.PoolIdle, phase.PoolInUse, phase.PoolLimit = before.Idle, before.InUse, before.MaxOpenConnections
		phase.Stage = "connection"
		start := time.Now()
		conn, err := m.prodDB.Conn(qctx)
		phase.Connection = time.Since(start)
		after := m.prodDB.Stats()
		phase.PoolWaits, phase.PoolWait = after.WaitCount-before.WaitCount, after.WaitDuration-before.WaitDuration
		if err != nil {
			return err
		}
		defer conn.Close()
		if m.tokenMeterLifecycle.backupPhase.Load() != 0 {
			return errTokenGapUnproven
		}
		phase.Stage = "execute"
		start = time.Now()
		rs, err := conn.QueryContext(qctx, query, s.WindowFrom, s.WindowTo, n+1, n, n, bound)
		phase.Execute = time.Since(start)
		if err != nil {
			return err
		}
		phase.Stage = "receive"
		start = time.Now()
		blocks, err = tokenGapDecodeManifest(rs, bound, &phase, &r.wire)
		err = errors.Join(err, rs.Close(), qctx.Err())
		phase.Receive = time.Since(start)
		return err
	})
	phase.Wait, phase.Query = timing.Wait, timing.Query
	*sample = tokenSourceTiming(phase, sample.ClaimUS, blocks, bound)
	if err != nil {
		sample.FailureType = tokenMeterReadFailure(phase, err)
		sample.FailureStage = "source_" + phase.Stage
		if ctx.Err() != nil || phase.Stage == "" || phase.Stage == "connection" {
			sample.Failure = sample.FailureType
			return r, err
		}
		r.failure = "repair_snapshot_unavailable"
		if strings.HasSuffix(sample.FailureType, "_timeout") {
			r.failure = "repair_snapshot_timeout"
		}
		return r, nil
	}
	r.complete = true
	return r, nil
}
