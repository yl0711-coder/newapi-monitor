package monitor

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestCustomerHealthMoneyRetryRealWALSnapshot(t *testing.T) {
	for _, mode := range []string{"local minute proof", "collected amount", "collected balance"} {
		t.Run(mode, func(t *testing.T) {
			m := newTestMonitor(t)
			// Exercise deferred transactions after a queued handle open failure.
			m.queuedWriteRetryAt = time.Now().Add(time.Minute)
			source := customerMoneyTestSource(t, m)
			customerMoneyTestMember(t, m, "fixture", 101)
			day := customerHealthDayStart(time.Now().Unix())
			now := time.Unix(day+3600+120, 0)
			if _, err := source.Exec("INSERT INTO users(id,quota) VALUES(101,1234)"); err != nil {
				t.Fatal(err)
			}
			if _, err := source.Exec("INSERT INTO logs(created_at,type,user_id,quota) VALUES(?,2,101,1234)", day+60); err != nil {
				t.Fatal(err)
			}
			if mode == "local minute proof" {
				if err := publishCustomerMoneyMinutes(m.storeDB, day, day+3600); err != nil {
					t.Fatal(err)
				}
				if err := m.saveCustomerHealthSourceCursor(day, day+3600); err != nil {
					t.Fatal(err)
				}
				if err := m.storeDB.Create(&CapacityUserMinuteSample{BucketTs: day + 60, UserID: 101, ChannelID: 1, Quota: 1234}).Error; err != nil {
					t.Fatal(err)
				}
			}
			writer, err := sql.Open("sqlite", m.cfg.StorePath+"?_pragma=busy_timeout(3000)&_pragma=journal_mode(WAL)")
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			var writes, busy int
			stage := m.storeDB.Callback().Delete()
			name, table := "gorm:delete", "customer_health_money_buckets"
			if mode == "collected balance" {
				stage = m.storeDB.Callback().Create()
				name, table = "gorm:create", "customer_health_balances"
			}
			if err = stage.Before(name).Register("test:interleave_wal_writer", func(tx *gorm.DB) {
				if tx.Statement.Table != table {
					return
				}
				writes++
				if writes != 1 {
					return
				}
				// Observe the state inside the transaction before another WAL connection
				// commits. The upgrade at the actual write then returns SQLITE_BUSY_SNAPSHOT.
				var n int
				if err := tx.Session(&gorm.Session{NewDB: true}).Raw("SELECT COUNT(*) FROM customer_health_members").Scan(&n).Error; err != nil {
					t.Fatal(err)
				}
				if mode == "local minute proof" {
					_, err = writer.Exec("UPDATE capacity_user_minute_samples SET quota=6789 WHERE user_id=101")
				} else {
					_, err = writer.Exec("UPDATE customer_health_members SET note='concurrent local writer' WHERE user_id=101")
					if err == nil {
						_, err = source.Exec("UPDATE logs SET quota=6789 WHERE user_id=101")
					}
					if err == nil {
						_, err = source.Exec("UPDATE users SET quota=6789 WHERE id=101")
					}
				}
				if err != nil {
					t.Fatal(err)
				}
			}); err != nil {
				t.Fatal(err)
			}
			if err = stage.After(name).Register("test:count_real_busy", func(tx *gorm.DB) {
				if tx.Statement.Table == table && isUpstreamUsageLocalStoreBusy(tx.Error) {
					busy++
				}
			}); err != nil {
				t.Fatal(err)
			}
			if mode == "collected balance" {
				if err = m.runCustomerHealthBalanceTurn(context.Background(), now); err != nil {
					t.Fatal(err)
				}
				var b CustomerHealthBalance
				if err = m.storeDB.Where("user_id=101").Take(&b).Error; err != nil || b.Quota == nil || *b.Quota != 1234 || b.CapturedAt != now.Unix() {
					t.Fatalf("retried stale or repeated source observation: %+v %v", b, err)
				}
			} else {
				worked, err := m.runCustomerHealthMoneyTurn(context.Background(), now)
				if err != nil || !worked {
					t.Fatal("turn failed", worked, err)
				}
				var d CustomerHealthMoneyDay
				var b CustomerHealthMoneyBucket
				if err = m.storeDB.Where("user_id=101 AND day_ts=?", day).Take(&d).Error; err != nil || d.ThroughTs != day+3600 {
					t.Fatal("invalid prefix after retry", d.ThroughTs, err)
				}
				want := int64(1234)
				if mode == "local minute proof" {
					want = 6789
				}
				if err = m.storeDB.Where("user_id=101 AND bucket_ts=?", day).Take(&b).Error; err != nil || b.SpendQuota != want {
					t.Fatal("retried wrong source snapshot", b.SpendQuota, want, err)
				}
			}
			if busy != 1 || writes < 2 {
				t.Fatalf("failed to exercise actual busy-snapshot retry: busy=%d writes=%d", busy, writes)
			}
			t.Logf("shared SQLite WAL busy attempts=%d write callbacks=%d; final persisted watermark/amount verified", busy, writes)
		})
	}
}
