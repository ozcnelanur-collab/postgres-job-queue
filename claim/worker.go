// Package claim: aynı iş kuyruğundan aynı anda iş alan çok sayıda işçi (worker).
//
// Bu dosya veritabanından BAĞIMSIZDIR. İşçi havuzu sadece Claimer arayüzünü
// bilir; "işi nasıl sahipleniyoruz" sorusunun cevabı (Sürüm A, Sürüm B, Aging)
// pg.go içindeki farklı Claimer türlerindedir. Böylece aynı işçi kodunu farklı
// stratejilerle çalıştırıp karşılaştırabiliyoruz.
package claim

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// Job kuyruktaki bir iştir.
type Job struct {
	ID        int64
	Priority  int
	CreatedAt time.Time
}

// ErrRetry: sahiplenme bir çakışma yüzünden olmadı, işçi tekrar denemeli.
// (Sadece Sürüm A'yı REPEATABLE READ / SERIALIZABLE işlem içinde çalıştırınca görülür.)
var ErrRetry = errors.New("claim: eşzamanlı çakışma, tekrar dene")

// Claimer bir kuyruktan iş sahiplenmeyi bilen her şeydir.
type Claimer interface {
	// Claim sıradaki işi "worker" adına sahiplenir.
	// ok=false ise kuyrukta alınacak iş yoktur.
	Claim(ctx context.Context, worker string) (job Job, ok bool, err error)
	// Complete işi bitti olarak işaretler.
	Complete(ctx context.Context, jobID int64) error
}

// Options işçi havuzunun ayarlarıdır.
type Options struct {
	Workers       int           // kaç goroutine (işçi) çalışacak
	Work          time.Duration // bir işi "yapmak" ne kadar sürsün (simülasyon)
	StopWhenEmpty bool          // kuyruk boşalınca işçiler dursun mu? (false: ctx bitene kadar bekle)
	IdlePoll      time.Duration // kuyruk boşken tekrar bakmadan önce bekleme
}

// Result bir çalıştırmanın özetidir. Sayılar Go tarafında, işçilerin
// "ben aldım" dediği anlar sayılarak hesaplanır.
type Result struct {
	TotalClaims  int            // toplam başarılı alım sayısı
	UniqueJobs   int            // en az bir kez alınan farklı iş sayısı
	DoubleClaims int            // birden fazla işçiye giden iş sayısı  <-- ölçmek istediğimiz şey
	ExtraClaims  int            // fazladan alım = TotalClaims - UniqueJobs
	Retries      int            // ErrRetry ile tekrar denenen alım sayısı
	PerWorker    map[string]int // işçi başına alım sayısı
}

// recorder birden çok goroutine'in aynı anda yazdığı sayaçları tutar.
// Paylaşılan map'e mutex olmadan yazmak bir VERİ YARIŞIDIR (data race) ve
// `go test -race` bunu yakalar. Mutex ile koruyoruz.
type recorder struct {
	mu        sync.Mutex
	perJob    map[int64]int
	perWorker map[string]int
	retries   int
}

func (r *recorder) claimed(worker string, jobID int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.perJob[jobID]++
	r.perWorker[worker]++
}

func (r *recorder) retry() {
	r.mu.Lock()
	r.retries++
	r.mu.Unlock()
}

func (r *recorder) result() Result {
	r.mu.Lock()
	defer r.mu.Unlock()
	res := Result{PerWorker: map[string]int{}, Retries: r.retries}
	for _, n := range r.perJob {
		res.TotalClaims += n
		res.UniqueJobs++
		if n > 1 {
			res.DoubleClaims++
		}
	}
	res.ExtraClaims = res.TotalClaims - res.UniqueJobs
	for w, n := range r.perWorker {
		res.PerWorker[w] = n
	}
	return res
}

// Run opt.Workers kadar goroutine başlatır, hepsi bitene kadar bekler.
// Her işçi boşta kaldığı anda kuyruktan yeni iş ister.
func Run(ctx context.Context, c Claimer, opt Options) (Result, error) {
	if opt.Workers <= 0 {
		opt.Workers = 1
	}
	if opt.IdlePoll <= 0 {
		opt.IdlePoll = 5 * time.Millisecond
	}
	rec := &recorder{perJob: map[int64]int{}, perWorker: map[string]int{}}

	var wg sync.WaitGroup                  // "kaç goroutine hâlâ çalışıyor" sayacı
	errCh := make(chan error, opt.Workers) // goroutine'lerden hataları toplamak için kanal

	for i := 0; i < opt.Workers; i++ {
		name := fmt.Sprintf("worker-%02d", i+1)
		wg.Add(1)
		go func() { // <-- "go" anahtar kelimesi: bu fonksiyon ayrı bir goroutine'de çalışır
			defer wg.Done()
			if err := workerLoop(ctx, c, name, opt, rec); err != nil {
				errCh <- fmt.Errorf("%s: %w", name, err)
			}
		}()
	}

	wg.Wait() // tüm işçiler dönene kadar bekle
	close(errCh)
	var errs []error
	for err := range errCh {
		errs = append(errs, err)
	}
	return rec.result(), errors.Join(errs...)
}

// workerLoop tek bir işçinin hayatı: iş al -> işle -> bitir -> tekrar.
func workerLoop(ctx context.Context, c Claimer, name string, opt Options, rec *recorder) error {
	for {
		if ctx.Err() != nil {
			return nil // süre doldu / iptal edildi: sessizce çık
		}

		job, ok, err := c.Claim(ctx, name)
		switch {
		case ctx.Err() != nil:
			return nil
		case errors.Is(err, ErrRetry):
			rec.retry()
			continue
		case err != nil:
			return err
		case !ok: // kuyruk boş
			if opt.StopWhenEmpty {
				return nil
			}
			if !sleepCtx(ctx, opt.IdlePoll) {
				return nil
			}
			continue
		}

		rec.claimed(name, job.ID)

		// İşi "yap". Gerçek hayatta burada model eğitimi, e-posta gönderimi vb. olurdu.
		if !sleepCtx(ctx, opt.Work) {
			return nil
		}
		if err := c.Complete(ctx, job.ID); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

// sleepCtx d kadar bekler; ctx daha önce biterse false döner.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
