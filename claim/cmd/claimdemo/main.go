// claimdemo: Sürüm A ve Sürüm B'yi AYNI yük altında çalıştırıp çift alımları sayar.
//
//	go run ./claim/cmd/claimdemo                    # A ve B, 10 işçi, 1000 iş
//	go run ./claim/cmd/claimdemo -gap=2ms           # A'nın yarış penceresini büyüt
//	go run ./claim/cmd/claimdemo -version=A -iso=rr # A'yı REPEATABLE READ işlem içinde dene
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/ozcnelanur-collab/postgres-job-queue/claim"

	"github.com/jackc/pgx/v5"
)

func main() {
	version := flag.String("version", "both", "A, B veya both")
	workers := flag.Int("workers", 10, "işçi (goroutine) sayısı")
	jobs := flag.Int("jobs", 1000, "kuyruğa konacak iş sayısı")
	work := flag.Duration("work", 0, "her işin işlenme süresi (ör. 1ms)")
	gap := flag.Duration("gap", 0, "Sürüm A: SELECT ile UPDATE arasına yapay bekleme (ör. 2ms)")
	iso := flag.String("iso", "", "Sürüm A: işlem izolasyonu: (boş)=işlem yok, rc, rr, serializable")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	pool, err := claim.Connect(ctx, *workers+2)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	if err := claim.EnsureSchema(ctx, pool); err != nil {
		log.Fatal(err)
	}

	isoLevel := map[string]pgx.TxIsoLevel{
		"": "", "rc": pgx.ReadCommitted, "rr": pgx.RepeatableRead, "serializable": pgx.Serializable,
	}[strings.ToLower(*iso)]

	type variant struct {
		label   string
		claimer claim.Claimer
	}
	labelA := "A (SELECT sonra UPDATE)"
	if isoLevel != "" {
		labelA += " [" + string(isoLevel) + "]"
	}
	var variants []variant
	if *version == "A" || *version == "both" {
		variants = append(variants, variant{labelA, claim.NaiveClaimer{Pool: pool, Gap: *gap, Isolation: isoLevel}})
	}
	if *version == "B" || *version == "both" {
		variants = append(variants, variant{"B (SKIP LOCKED)", claim.SkipLockedClaimer{Pool: pool}})
	}

	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(tw, "Sürüm\tişçi\tiş\ttoplam alım\tçift alınan iş\tfazladan alım (DB)\ttekrar\tsüre\n")

	for _, v := range variants {
		if err := claim.Reset(ctx, pool); err != nil {
			log.Fatal(err)
		}
		if err := claim.SeedJobs(ctx, pool, *jobs); err != nil {
			log.Fatal(err)
		}

		start := time.Now()
		res, err := claim.Run(ctx, v.claimer, claim.Options{
			Workers:       *workers,
			Work:          *work,
			StopWhenEmpty: true, // kuyruk bitince dur
		})
		elapsed := time.Since(start)
		if err != nil {
			log.Fatalf("%s: %v", v.label, err)
		}

		dbDoubled, dbExtra, err := claim.DoubleClaimsInDB(ctx, pool)
		if err != nil {
			log.Fatal(err)
		}
		if int64(res.DoubleClaims) != dbDoubled {
			log.Printf("uyarı: Go tarafı %d, DB tarafı %d çift alım sayıyor", res.DoubleClaims, dbDoubled)
		}

		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t%d\t%d\t%s\n",
			v.label, *workers, *jobs, res.TotalClaims, res.DoubleClaims, dbExtra, res.Retries,
			elapsed.Round(time.Millisecond))
	}
	tw.Flush()
}
