package claim

// Bu testler veritabanı GEREKTİRMEZ. Kuyruğu bellekte (memory) taklit ederiz.
// Amaç: işçi havuzunun kendisinde (goroutine'ler, map, mutex) veri yarışı
// olmadığını `go test -race` ile kanıtlamak.

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

type memJob struct {
	Job
	status string
}

// memQueue: doğru çalışan bellek içi kuyruk. Bulma + sahiplenme TEK kilit altında
// yapılır (Sürüm B'nin bellekteki karşılığı).
type memQueue struct {
	mu   sync.Mutex
	jobs []*memJob
}

func newMemQueue(n int) *memQueue {
	q := &memQueue{}
	for i := 0; i < n; i++ {
		q.jobs = append(q.jobs, &memJob{Job: Job{ID: int64(i + 1), Priority: i % 10}, status: "pending"})
	}
	return q
}

func (q *memQueue) best() *memJob {
	var b *memJob
	for _, j := range q.jobs {
		if j.status == "pending" && (b == nil || j.Priority > b.Priority) {
			b = j
		}
	}
	return b
}

func (q *memQueue) Claim(ctx context.Context, worker string) (Job, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	j := q.best()
	if j == nil {
		return Job{}, false, nil
	}
	j.status = "claimed"
	return j.Job, true, nil
}

func (q *memQueue) Complete(ctx context.Context, id int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.jobs[id-1].status = "done"
	return nil
}

func (q *memQueue) countStatus(s string) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for _, j := range q.jobs {
		if j.status == s {
			n++
		}
	}
	return n
}

// naiveMemQueue: Sürüm A'nın bellekteki karşılığı. Bulma ve sahiplenme AYRI
// kilitler altında. Her bellek erişimi mutex ile korunduğu için VERİ YARIŞI YOK,
// ama MANTIKSAL yarış (check-then-act) VAR.
type naiveMemQueue struct {
	*memQueue
	gap time.Duration
}

func (q naiveMemQueue) Claim(ctx context.Context, worker string) (Job, bool, error) {
	q.mu.Lock()
	j := q.best() // 1) bul
	q.mu.Unlock()
	if j == nil {
		return Job{}, false, nil
	}
	time.Sleep(q.gap) // yarış penceresi
	q.mu.Lock()
	j.status = "claimed" // 2) sahiplen (durumu tekrar kontrol ETMEDEN)
	job := j.Job
	q.mu.Unlock()
	return job, true, nil
}

func TestRun_CorrectQueue_EachJobExactlyOnce(t *testing.T) {
	q := newMemQueue(500)
	res, err := Run(context.Background(), q, Options{Workers: 10, StopWhenEmpty: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.TotalClaims != 500 || res.UniqueJobs != 500 {
		t.Fatalf("500 alım bekleniyordu, toplam=%d benzersiz=%d", res.TotalClaims, res.UniqueJobs)
	}
	if res.DoubleClaims != 0 {
		t.Fatalf("çift alım olmamalıydı: %d", res.DoubleClaims)
	}
	if n := q.countStatus("done"); n != 500 {
		t.Fatalf("tüm işler done olmalıydı, done=%d", n)
	}
	if len(res.PerWorker) < 2 {
		t.Logf("not: sadece %d işçi iş aldı", len(res.PerWorker))
	}
}

// Bu test -race ile de GEÇER, ama çift alım olur. Ders:
// race dedektörü bellekteki yarışları bulur, mantıksal (veritabanı/check-then-act)
// yarışları BULAMAZ.
func TestRun_NaiveQueue_LogicRaceIsInvisibleToRaceDetector(t *testing.T) {
	q := naiveMemQueue{memQueue: newMemQueue(100), gap: 2 * time.Millisecond}
	res, err := Run(context.Background(), q, Options{Workers: 10, StopWhenEmpty: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("saf kuyruk: toplam alım=%d, benzersiz=%d, çift alınan iş=%d", res.TotalClaims, res.UniqueJobs, res.DoubleClaims)
	if res.DoubleClaims == 0 {
		t.Fatal("saf kuyrukta çift alım görmeyi bekliyorduk")
	}
}

func TestRun_StopsWhenContextEnds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := Run(ctx, newMemQueue(0), Options{Workers: 5}) // boş kuyruk, StopWhenEmpty=false
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("işçiler ctx bitince durmalıydı")
	}
}

type failingClaimer struct{}

func (failingClaimer) Claim(context.Context, string) (Job, bool, error) {
	return Job{}, false, errors.New("bozuk")
}
func (failingClaimer) Complete(context.Context, int64) error { return nil }

func TestRun_ReturnsWorkerErrors(t *testing.T) {
	if _, err := Run(context.Background(), failingClaimer{}, Options{Workers: 3}); err == nil {
		t.Fatal("hata bekleniyordu")
	}
}

// race dedektörünü İŞ BAŞINDA görmek için:
//
//	RACE_DEMO=1 go test -race -run TestRaceDetectorDemo ./claim
//
// Normalde atlanır, çünkü bilerek hatalı.
func TestRaceDetectorDemo(t *testing.T) {
	if os.Getenv("RACE_DEMO") == "" {
		t.Skip("RACE_DEMO=1 ile çalıştır")
	}
	counter := 0
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			counter++ // mutex YOK -> veri yarışı
		}()
	}
	wg.Wait()
	t.Log("counter =", counter)
}
