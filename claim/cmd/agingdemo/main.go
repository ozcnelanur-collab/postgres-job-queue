// agingdemo: açlık (starvation) senaryosu ve yaşlanma (aging) ile çözümü.
//
// Senaryo:
//
//   - Kuyrukta HER ZAMAN en az -backlog kadar öncelik-10 iş bekliyor (sürekli yenisi geliyor).
//
//   - Her -low-every sürede bir öncelik-1 iş geliyor.
//
//   - Aging kapalıyken işçiler hep öncelik-10 işleri seçer; öncelik-1 işler HİÇ sıra alamaz.
//
//   - Aging açıkken öncelik-1 iş bekledikçe "yaşlanır", en geç ≈ 9/rate saniyede sıra alır.
//
//     go run ./claim/cmd/agingdemo                  # önce aging kapalı, sonra açık
//     go run ./claim/cmd/agingdemo -rate=4          # daha hızlı yaşlanma -> daha kısa sınır
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/ozcnelanur-collab/postgres-job-queue/claim"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	highPrio = 10
	lowPrio  = 1
)

type config struct {
	duration time.Duration
	workers  int
	work     time.Duration
	backlog  int
	lowEvery time.Duration
}

func main() {
	mode := flag.String("mode", "both", "off, on veya both")
	rate := flag.Float64("rate", 2, "aging hızı: saniye başına eklenen öncelik puanı")
	var cfg config
	flag.DurationVar(&cfg.duration, "duration", 15*time.Second, "her senaryonun süresi")
	flag.IntVar(&cfg.workers, "workers", 4, "işçi sayısı")
	flag.DurationVar(&cfg.work, "work", 10*time.Millisecond, "her işin işlenme süresi")
	flag.IntVar(&cfg.backlog, "backlog", 20, "kuyrukta hep bekleyen yüksek öncelikli iş sayısı")
	flag.DurationVar(&cfg.lowEvery, "low-every", time.Second, "ne sıklıkla düşük öncelikli iş gelsin")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	pool, err := claim.Connect(ctx, cfg.workers+4)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	if err := claim.EnsureSchema(ctx, pool); err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Senaryo: %d işçi, iş başı %s, hep %d adet öncelik-%d iş, her %s'de bir öncelik-%d iş, süre %s\n\n",
		cfg.workers, cfg.work, cfg.backlog, highPrio, cfg.lowEvery, lowPrio, cfg.duration)

	if *mode == "off" || *mode == "both" {
		runScenario(ctx, pool, 0, cfg)
	}
	if *mode == "on" || *mode == "both" {
		runScenario(ctx, pool, *rate, cfg)
	}
}

func runScenario(ctx context.Context, pool *pgxpool.Pool, rate float64, cfg config) {
	if err := claim.Reset(ctx, pool); err != nil {
		log.Fatal(err)
	}
	// İşçiler başlamadan önce yüksek öncelikli kuyruğu doldur; yoksa ilk anda
	// kuyruk boşken düşük öncelikli iş "şans eseri" hemen alınabilir.
	if err := claim.TopUp(ctx, pool, highPrio, cfg.backlog); err != nil {
		log.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(ctx, cfg.duration)
	defer cancel()

	var wg sync.WaitGroup

	// Üretici 1: yüksek öncelikli işleri sürekli tamamla.
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-tick.C:
				if err := claim.TopUp(runCtx, pool, highPrio, cfg.backlog); err != nil && runCtx.Err() == nil {
					log.Println("topup:", err)
				}
			}
		}
	}()

	// Üretici 2: arada bir düşük öncelikli iş ekle.
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(cfg.lowEvery)
		defer tick.Stop()
		for {
			if err := claim.InsertJob(runCtx, pool, lowPrio); err != nil && runCtx.Err() == nil {
				log.Println("low insert:", err)
			}
			select {
			case <-runCtx.Done():
				return
			case <-tick.C:
			}
		}
	}()

	// İşçiler: süre dolana kadar çalışır (kuyruk boşalsa da durmaz).
	res, err := claim.Run(runCtx, claim.AgingClaimer{Pool: pool, RatePerSec: rate}, claim.Options{
		Workers: cfg.workers,
		Work:    cfg.work,
	})
	wg.Wait()
	if err != nil {
		log.Fatal(err)
	}

	lowTotal, lowClaimed, lowMax, err := claim.WaitStats(ctx, pool, lowPrio)
	if err != nil {
		log.Fatal(err)
	}
	_, highClaimed, highMax, err := claim.WaitStats(ctx, pool, highPrio)
	if err != nil {
		log.Fatal(err)
	}

	title := "AGING KAPALI"
	if rate > 0 {
		title = fmt.Sprintf("AGING AÇIK (rate=%.1f/sn, beklenen sınır ≈ %.1f sn)",
			rate, float64(highPrio-lowPrio)/rate)
	}
	fmt.Println("== " + title + " ==")
	fmt.Printf("  toplam alım                    : %d (çift alım: %d)\n", res.TotalClaims, res.DoubleClaims)
	fmt.Printf("  öncelik-%-2d işler: %3d geldi, %3d alındı, en uzun bekleme %6.2f sn\n",
		lowPrio, lowTotal, lowClaimed, lowMax)
	fmt.Printf("  öncelik-%-2d işler:      %5d alındı, en uzun bekleme %6.2f sn\n",
		highPrio, highClaimed, highMax)
	fmt.Println()
}
