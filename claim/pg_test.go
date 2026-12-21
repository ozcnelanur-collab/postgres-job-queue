package claim

// Entegrasyon testleri: GERÇEK Postgres'e bağlanır.
// DATABASE_URL ortam değişkeni yoksa atlanır (skip).
// Docker ile:  docker compose run --rm tests

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("DATABASE_URL tanımlı değil; Postgres testleri atlandı")
	}
	ctx := context.Background()
	pool, err := Connect(ctx, 16)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := EnsureSchema(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if err := Reset(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return pool
}

func TestPG_SkipLocked_NoDoubleClaims(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	if err := SeedJobs(ctx, pool, 300); err != nil {
		t.Fatal(err)
	}

	res, err := Run(ctx, SkipLockedClaimer{Pool: pool}, Options{Workers: 10, StopWhenEmpty: true})
	if err != nil {
		t.Fatal(err)
	}
	doubled, _, err := DoubleClaimsInDB(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	if res.DoubleClaims != 0 || doubled != 0 {
		t.Fatalf("Sürüm B'de çift alım olmamalı: go=%d db=%d", res.DoubleClaims, doubled)
	}
	if res.TotalClaims != 300 {
		t.Fatalf("300 alım bekleniyordu, %d", res.TotalClaims)
	}
	var notDone int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status <> 'done'`).Scan(&notDone); err != nil {
		t.Fatal(err)
	}
	if notDone != 0 {
		t.Fatalf("bitmemiş iş kalmamalı: %d", notDone)
	}
}

func TestPG_Naive_DoubleClaims(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	if err := SeedJobs(ctx, pool, 100); err != nil {
		t.Fatal(err)
	}

	res, err := Run(ctx, NaiveClaimer{Pool: pool, Gap: 5 * time.Millisecond}, Options{Workers: 10, StopWhenEmpty: true})
	if err != nil {
		t.Fatal(err)
	}
	doubled, extra, err := DoubleClaimsInDB(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Sürüm A: çift alınan iş=%d, fazladan alım=%d", doubled, extra)
	if res.DoubleClaims == 0 || doubled == 0 {
		t.Fatal("Sürüm A'da çift alım görmeyi bekliyorduk")
	}
}

func TestPG_Aging_OldLowPriorityJobWins(t *testing.T) {
	pool := testPool(t)
	ctx := context.Background()
	// 10 sn önce gelmiş öncelik-1 iş + yeni gelmiş 5 adet öncelik-10 iş.
	if _, err := pool.Exec(ctx, `INSERT INTO jobs (priority, created_at) VALUES (1, now() - interval '10 seconds')`); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := InsertJob(ctx, pool, 10); err != nil {
			t.Fatal(err)
		}
	}

	// Aging kapalı: yüksek öncelikli iş kazanır.
	j, ok, err := AgingClaimer{Pool: pool, RatePerSec: 0}.Claim(ctx, "t")
	if err != nil || !ok || j.Priority != 10 {
		t.Fatalf("aging kapalıyken öncelik-10 bekleniyordu: %+v ok=%v err=%v", j, ok, err)
	}
	// Aging açık (2/sn): 1 + 10*2 = 21 > 10, eski düşük öncelikli iş kazanır.
	j, ok, err = AgingClaimer{Pool: pool, RatePerSec: 2}.Claim(ctx, "t")
	if err != nil || !ok || j.Priority != 1 {
		t.Fatalf("aging açıkken eski öncelik-1 iş bekleniyordu: %+v ok=%v err=%v", j, ok, err)
	}
}
