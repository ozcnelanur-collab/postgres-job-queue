package lease

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// newStore Postgres'e bağlanır ve tabloları boşaltır. DATABASE_URL yoksa test atlanır.
func newStore(t *testing.T, lease time.Duration) (*Store, *pgxpool.Pool) {
	t.Helper()
	if _, err := DatabaseURL(); err != nil {
		t.Skip("DATABASE_URL yok; README'deki docker compose adımıyla çalıştır")
	}
	ctx := context.Background()
	pool, err := Connect(ctx, 20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := Reset(ctx, pool); err != nil {
		t.Fatal(err)
	}
	return &Store{Pool: pool, Lease: lease, HeartbeatEvery: lease / 3}, pool
}

func mustJob(t *testing.T, pool *pgxpool.Pool) int64 {
	t.Helper()
	ids, err := InsertJobs(context.Background(), pool, 1)
	if err != nil {
		t.Fatal(err)
	}
	return ids[0]
}

func mustClaim(t *testing.T, s *Store, runner string) Attempt {
	t.Helper()
	a, ok, err := s.Claim(context.Background(), runner)
	if err != nil || !ok {
		t.Fatalf("claim(%s): ok=%v err=%v", runner, ok, err)
	}
	return a
}

func outcomes(t *testing.T, pool *pgxpool.Pool, jobID int64) string {
	t.Helper()
	rows, err := Attempts(context.Background(), pool, jobID)
	if err != nil {
		t.Fatal(err)
	}
	s := ""
	for _, r := range rows {
		o := "canlı"
		if r.Outcome != nil {
			o = *r.Outcome
		}
		s += fmt.Sprintf("[%d %s %s]", r.Number, r.RunnerID, o)
	}
	return s
}

// Bitti maddesi 1: çalışırken öldürülen runner'ın işi lease dolunca queued'a döner,
// attempt_count artar.
func TestKilledRunner_JobRequeuedAfterLease(t *testing.T) {
	ctx := context.Background()
	lease := time.Second
	s, pool := newStore(t, lease)
	jobID := mustJob(t, pool)

	a := mustClaim(t, s, "A")
	// Claim cevabı süreleri taşır; runner onları buradan okur.
	if a.Lease != lease || a.HeartbeatEvery != lease/3 {
		t.Fatalf("claim cevabı: lease=%v heartbeat=%v, %v ve %v bekleniyordu", a.Lease, a.HeartbeatEvery, lease, lease/3)
	}
	if err := s.Heartbeat(ctx, a.ID); err != nil {
		t.Fatal(err)
	}
	// Runner A burada ölüyor: bir daha heartbeat ya da finish yok.

	if got, _ := s.Reap(ctx); len(got) != 0 {
		t.Fatalf("lease dolmadan iş geri alındı: %v", got)
	}
	time.Sleep(lease + 200*time.Millisecond)

	got, err := s.Reap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].JobID != jobID || got[0].Status != "queued" {
		t.Fatalf("Reap = %v, iş %d queued bekleniyordu", got, jobID)
	}

	b := mustClaim(t, s, "B")
	job, _ := GetJob(ctx, pool, jobID)
	if b.JobID != jobID || b.Number != 2 || job.AttemptCount != 2 || job.Status != "running" {
		t.Fatalf("B: %+v, iş: %+v", b, job)
	}
	if o := outcomes(t, pool, jobID); o != "[1 A lost][2 B canlı]" {
		t.Fatalf("denemeler = %s", o)
	}
}

// Bitti maddesi 2: üç kez kaybolan iş failed + lost olur ve bir daha alınmaz.
func TestLostThreeTimes_JobFailedLost(t *testing.T) {
	ctx := context.Background()
	lease := time.Second
	s, pool := newStore(t, lease)
	jobID := mustJob(t, pool)

	want := []string{"queued", "queued", "failed"}
	for i, w := range want {
		a := mustClaim(t, s, fmt.Sprintf("R%d", i+1))
		if err := SetHeartbeatAge(ctx, pool, a.ID, lease+time.Second); err != nil {
			t.Fatal(err)
		}
		got, err := s.Reap(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || got[0].Status != w {
			t.Fatalf("%d. kayıp: Reap = %v, %s bekleniyordu", i+1, got, w)
		}
	}

	job, _ := GetJob(ctx, pool, jobID)
	if job.Status != "failed" || job.FailureReason == nil || *job.FailureReason != "lost" || job.AttemptCount != 3 {
		t.Fatalf("iş = %+v", job)
	}
	if _, ok, _ := s.Claim(ctx, "R4"); ok {
		t.Fatal("failed iş yeniden alındı")
	}
}

// Bitti maddesi 3: hortlak runner. A donar (kill -STOP gibi), lease dolar, iş B'ye gider.
// A uyanınca gönderdiği heartbeat ve finish 409 alır; sonuç B'den gelir.
func TestZombieRunner_FinishRejected(t *testing.T) {
	ctx := context.Background()
	lease := time.Second
	s, pool := newStore(t, lease)
	jobID := mustJob(t, pool)

	a := mustClaim(t, s, "A")
	if err := SetHeartbeatAge(ctx, pool, a.ID, lease+100*time.Millisecond); err != nil {
		t.Fatal(err)
	}

	// Uzlaştırma döngüsü daha çalışmadı ama lease doldu: A yine de reddedilir.
	if err := s.Heartbeat(ctx, a.ID); !errors.Is(err, ErrStale) {
		t.Fatalf("lease'i dolan heartbeat: err = %v, ErrStale bekleniyordu", err)
	}
	if err := s.Finish(ctx, a.ID, "A'nın sonucu"); !errors.Is(err, ErrStale) {
		t.Fatalf("lease'i dolan finish: err = %v, ErrStale bekleniyordu", err)
	}

	if _, err := s.Reap(ctx); err != nil {
		t.Fatal(err)
	}
	b := mustClaim(t, s, "B")
	if err := s.Finish(ctx, b.ID, "B'nin sonucu"); err != nil {
		t.Fatal(err)
	}

	// A uyandı ve bitirdiğini söylüyor.
	if err := s.Finish(ctx, a.ID, "A'nın sonucu"); !errors.Is(err, ErrStale) {
		t.Fatalf("hortlak finish: err = %v, ErrStale (409) bekleniyordu", err)
	}

	job, _ := GetJob(ctx, pool, jobID)
	if job.Status != "succeeded" || job.Result == nil || *job.Result != "B'nin sonucu" {
		t.Fatalf("iş = %+v", job)
	}
	if o := outcomes(t, pool, jobID); o != "[1 A lost][2 B succeeded]" {
		t.Fatalf("denemeler = %s", o)
	}
}

// Bitti maddesi 4: heartbeat ile uzlaştırma döngüsü tam lease sınırında aynı anda
// çalışır. Hiçbir deneme hem canlı (heartbeat kabul edildi) hem kayıp sayılmamalı.
func TestHeartbeatVsReaper_NeverBothAliveAndLost(t *testing.T) {
	ctx := context.Background()
	lease := time.Second
	s, pool := newStore(t, lease)

	const rounds = 200
	var alive, lost, rejected int
	for i := range rounds {
		mustJob(t, pool)
		a := mustClaim(t, s, fmt.Sprintf("R%d", i))
		// Son heartbeat'i lease sınırının hemen önüne koy: birkaç ms sonra lease dolar.
		edge := lease - time.Duration(rand.IntN(6000))*time.Microsecond
		if err := SetHeartbeatAge(ctx, pool, a.ID, edge); err != nil {
			t.Fatal(err)
		}

		var hbErr, reapErr error
		var wg sync.WaitGroup
		startGate := make(chan struct{})
		wg.Add(2)
		go func() { defer wg.Done(); <-startGate; hbErr = s.Heartbeat(ctx, a.ID) }()
		go func() { defer wg.Done(); <-startGate; _, reapErr = s.Reap(ctx) }()
		close(startGate)
		wg.Wait()
		if reapErr != nil {
			t.Fatal(reapErr)
		}
		if hbErr != nil && !errors.Is(hbErr, ErrStale) {
			t.Fatal(hbErr)
		}

		// Önceki turlardan geri alınan bir iş de alınmış olabilir; bu turun denemesini id ile bul.
		rows, _ := Attempts(ctx, pool, a.JobID)
		isLost := false
		for _, r := range rows {
			if r.ID == a.ID {
				isLost = r.Outcome != nil && *r.Outcome == "lost"
			}
		}
		switch {
		case hbErr == nil && isLost:
			t.Fatalf("tur %d: heartbeat kabul edildi ama deneme lost", i)
		case hbErr == nil:
			alive++
			if err := s.Finish(ctx, a.ID, "ok"); err != nil {
				t.Fatalf("tur %d: canlı denemenin finish'i: %v", i, err)
			}
		case isLost:
			lost++
		default:
			// Heartbeat reddedildi ama Reap kendi anında lease'i dolmamış gördü.
			// Deneme kayıp sayılmadı, sadece runner durur; bir sonraki tur onu lost yapar.
			rejected++
		}
	}
	t.Logf("%d tur: heartbeat kazandı=%d, reaper kazandı=%d, heartbeat reddedildi (reaper sonraki turda alır)=%d",
		rounds, alive, lost, rejected)
}

// Uçtan uca: gerçek runner'lar ve uzlaştırma döngüsü. A işi alınca "ölür"
// (heartbeat ve finish durur); iş lease + döngü aralığı içinde B'ye geçer.
// Geri alma süresini de ölçer.
func TestRunners_KilledRunnersJobCompletedByOther(t *testing.T) {
	const (
		lease = 1 * time.Second
		hb    = 200 * time.Millisecond
		reap  = 200 * time.Millisecond
	)
	s, pool := newStore(t, lease)
	s.HeartbeatEvery = hb
	ctx, cancelAll := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelAll()
	ids, err := InsertJobs(ctx, pool, 3)
	if err != nil {
		t.Fatal(err)
	}

	reclaimedAt := make(chan time.Time, 10)
	go s.RunReaper(ctx, reap, func(Reclaimed) { reclaimedAt <- time.Now() }) //nolint:errcheck

	// A: ilk işi alır, bir heartbeat gönderir, sonra süreci ölür.
	aCtx, killA := context.WithCancel(ctx)
	claimedByA := make(chan Attempt, 1)
	a := &Runner{ID: "A", API: s, SafetyMargin: hb,
		Work: blockUntilDone, OnClaim: func(at Attempt) { claimedByA <- at }}
	go a.RunOne(aCtx) //nolint:errcheck
	aAttempt := <-claimedByA
	time.Sleep(hb + 50*time.Millisecond) // en az bir heartbeat gitsin
	killedAt := time.Now()
	killA()

	b := &Runner{ID: "B", API: s, SafetyMargin: hb, Idle: 50 * time.Millisecond,
		Work: func(ctx context.Context, at Attempt) (string, error) {
			time.Sleep(50 * time.Millisecond)
			return fmt.Sprintf("B:%d", at.JobID), nil
		}}
	go b.Run(ctx) //nolint:errcheck

	var took time.Duration
	select {
	case at := <-reclaimedAt:
		took = at.Sub(killedAt)
	case <-ctx.Done():
		t.Fatal("A'nın işi geri alınmadı")
	}

	for _, id := range ids {
		for {
			job, err := GetJob(ctx, pool, id)
			if err != nil {
				t.Fatal(err)
			}
			if job.Status == "succeeded" {
				if job.Result == nil || *job.Result != fmt.Sprintf("B:%d", id) {
					t.Fatalf("iş %d sonucu = %v", id, job.Result)
				}
				break
			}
			if ctx.Err() != nil {
				t.Fatalf("iş %d bitmedi: %+v", id, job)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	job, _ := GetJob(ctx, pool, aAttempt.JobID)
	if job.AttemptCount != 2 {
		t.Fatalf("A'nın işi: attempt_count = %d, 2 bekleniyordu", job.AttemptCount)
	}
	// Son heartbeat ölümden en fazla bir aralık önceydi. Beklenen: lease − hb ile lease + reap arası.
	// Alt sınır kural: iş lease dolmadan geri alınmamalı. Üst sınır yalnız "takılı kalmadı"
	// kontrolü; yavaş makinede (-race, Docker) ölçüm uzayabildiği için geniş tutuldu.
	if took < lease-hb {
		t.Fatalf("iş lease dolmadan geri alındı: %v (en az %v bekleniyordu)", took, lease-hb)
	}
	if took > 3*lease {
		t.Fatalf("geri alma %v sürdü; beklenen yaklaşık %v–%v", took, lease-hb, lease+reap)
	}
	t.Logf("ölümden geri almaya: %v (lease=%v, heartbeat=%v, döngü=%v)", took.Round(time.Millisecond), lease, hb, reap)
}

// Kontrol deneyi (claim paketindeki Sürüm A gibi): "önce bak, sonra yaz" yapan saf bir reaper.
// Lease'i dolmuş denemeleri SELECT ile bulur, sonra koşulsuz UPDATE eder. Arada gelen
// heartbeat kabul edilir ama deneme yine de lost olur. Yukarıdaki testin bu hatayı
// gerçekten yakalayabildiğini gösterir.
func TestNaiveReaper_HeartbeatAcceptedButLost(t *testing.T) {
	ctx := context.Background()
	lease := time.Second
	s, pool := newStore(t, lease)

	naiveReap := func() error {
		rows, _ := pool.Query(ctx, `SELECT id FROM attempts
			WHERE outcome IS NULL AND heartbeat_at <= now() - ($1::float8 * interval '1 second')`, lease.Seconds())
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			return err
		}
		time.Sleep(5 * time.Millisecond) // "bak" ile "yaz" arası
		for _, id := range ids {
			if _, err := pool.Exec(ctx, `UPDATE attempts SET outcome = 'lost' WHERE id = $1`, id); err != nil {
				return err
			}
		}
		return nil
	}

	const rounds = 20
	both := 0
	for i := range rounds {
		mustJob(t, pool)
		a := mustClaim(t, s, fmt.Sprintf("R%d", i))
		if err := SetHeartbeatAge(ctx, pool, a.ID, lease+100*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var hbErr error
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(time.Millisecond) // reaper SELECT'ini yaptıktan sonra
			// Saf heartbeat: lease kontrolü yok, yalnız "deneme açık mı".
			tag, err := pool.Exec(ctx, `UPDATE attempts SET heartbeat_at = now() WHERE id = $1 AND outcome IS NULL`, a.ID)
			if err == nil && tag.RowsAffected() == 0 {
				err = ErrStale
			}
			hbErr = err
		}()
		if err := naiveReap(); err != nil {
			t.Fatal(err)
		}
		wg.Wait()

		var outcome *string
		if err := pool.QueryRow(ctx, `SELECT outcome FROM attempts WHERE id = $1`, a.ID).Scan(&outcome); err != nil {
			t.Fatal(err)
		}
		if hbErr == nil && outcome != nil && *outcome == "lost" {
			both++
		}
	}
	t.Logf("saf reaper: %d turun %d'inde heartbeat kabul edildi ama deneme lost oldu", rounds, both)
	if both == 0 {
		t.Fatal("saf reaper'da hata beklenirdi; zamanlama değiştiyse aradaki beklemeyi artır")
	}
}
