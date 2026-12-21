// Package lease: işi alan runner ölünce işin kuyruğa dönmesi
// (lease + heartbeat + uzlaştırma döngüsü) ve geç uyanan runner'ın reddedilmesi (fencing).
//
// Bu paketteki Store, API'nin Postgres tarafını temsil eder. Gerçek sistemde
// runner bu fonksiyonlara HTTP uçlarından ulaşır; ErrStale orada 409 olur.
package lease

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

// ErrStale: deneme artık bu runner'ın değil (lease doldu ya da deneme kapandı). API'de 409.
var ErrStale = errors.New("deneme artık bu runner'ın değil (409)")

// Attempt bir "iş al"ın sonucu: hangi işin kaçıncı denemesi, hangi runner'da.
// Lease ve HeartbeatEvery Claim ile birlikte döner: süreleri sunucu belirler,
// runner kendi değerini uydurmaz. Böylece süreyi değiştirmek için runner'ları
// yeniden dağıtmak gerekmez.
type Attempt struct {
	ID             int64
	JobID          int64
	Number         int
	RunnerID       string
	Lease          time.Duration
	HeartbeatEvery time.Duration
}

// Reclaimed uzlaştırma döngüsünün geri aldığı bir iş: yeni durumu queued ya da failed.
type Reclaimed struct {
	JobID  int64
	Status string
}

// Store işlerin ve denemelerin Postgres tarafı. Lease, heartbeat gelmeden geçebilecek en uzun
// süre; HeartbeatEvery runner'a söylenen heartbeat aralığı (en fazla Lease / 3).
type Store struct {
	Pool           *pgxpool.Pool
	Lease          time.Duration
	HeartbeatEvery time.Duration
}

// DatabaseURL bağlantı adresini yalnız DATABASE_URL ortam değişkeninden okur.
func DatabaseURL() (string, error) {
	v := os.Getenv("DATABASE_URL")
	if v == "" {
		return "", errors.New("DATABASE_URL tanımlı değil; repo kökündeki .env.example'a bak")
	}
	return v, nil
}

// Connect bir bağlantı havuzu açar ve şemayı kurar.
func Connect(ctx context.Context, maxConns int32) (*pgxpool.Pool, error) {
	url, err := DatabaseURL()
	if err != nil {
		return nil, err
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres'e bağlanılamadı (docker compose up -d db çalıştı mı?): %w", err)
	}
	// Argümansız Exec basit protokolle gider; birden çok ifade tek seferde çalışır.
	if _, err := pool.Exec(ctx, schemaSQL); err != nil {
		pool.Close()
		return nil, fmt.Errorf("şema: %w", err)
	}
	return pool, nil
}

// Reset her deneyden önce tabloları boşaltır.
func Reset(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `TRUNCATE jobs, attempts RESTART IDENTITY`)
	return err
}

// InsertJobs n tane queued iş ekler ve id'lerini döner.
func InsertJobs(ctx context.Context, pool *pgxpool.Pool, n int) ([]int64, error) {
	rows, _ := pool.Query(ctx,
		`INSERT INTO jobs (status) SELECT 'queued' FROM generate_series(1, $1::int) RETURNING id`, n)
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

// leaseSQL lease süresini Postgres interval'ine çevirir. Zaman hep Postgres'in now()'ından
// gelir; runner'ın saati hiçbir karara girmez.
const leaseSQL = `($2::float8 * interval '1 second')`

// Claim tek işlemde bir işi seçer, sahiplenir ve deneme kaydı açar.
// Burada sıralama yalnız id'ye göre; öncelik ve aging claim paketinde.
func (s *Store) Claim(ctx context.Context, runnerID string) (Attempt, bool, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return Attempt{}, false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	if s.HeartbeatEvery <= 0 || s.HeartbeatEvery*3 > s.Lease {
		return Attempt{}, false, fmt.Errorf("heartbeat aralığı (%v) lease'in (%v) en fazla üçte biri olmalı", s.HeartbeatEvery, s.Lease)
	}
	a := Attempt{RunnerID: runnerID, Lease: s.Lease, HeartbeatEvery: s.HeartbeatEvery}
	err = tx.QueryRow(ctx, `
		UPDATE jobs SET status = 'running', attempt_count = attempt_count + 1
		WHERE id = (
			SELECT id FROM jobs WHERE status = 'queued'
			ORDER BY id LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		RETURNING id, attempt_count`).Scan(&a.JobID, &a.Number)
	if errors.Is(err, pgx.ErrNoRows) {
		return Attempt{}, false, nil
	}
	if err != nil {
		return Attempt{}, false, err
	}
	if err := tx.QueryRow(ctx, `
		INSERT INTO attempts (job_id, number, runner_id) VALUES ($1, $2, $3) RETURNING id`,
		a.JobID, a.Number, runnerID).Scan(&a.ID); err != nil {
		return Attempt{}, false, err
	}
	return a, true, tx.Commit(ctx)
}

// Heartbeat denemenin lease'ini yeniler. Tek koşullu UPDATE: deneme hâlâ canlıysa ve
// lease henüz dolmadıysa. Lease dolmuşsa uzlaştırma döngüsü daha çalışmamış olsa bile
// heartbeat reddedilir; yoksa geç kalan runner kendini "kurtarabilirdi".
func (s *Store) Heartbeat(ctx context.Context, attemptID int64) error {
	tag, err := s.Pool.Exec(ctx, `
		UPDATE attempts SET heartbeat_at = now()
		WHERE id = $1 AND outcome IS NULL AND heartbeat_at > now() - `+leaseSQL,
		attemptID, s.Lease.Seconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrStale
	}
	return nil
}

// Finish denemeyi ve işi başarıyla kapatır. Heartbeat ile aynı koşul: canlı ve lease dolmamış.
// Hortlak runner'ın geç gelen finish'i burada ErrStale (409) alır.
// Kilit sırası uzlaştırma döngüsüyle aynı (önce attempts, sonra jobs); deadlock olmaz.
func (s *Store) Finish(ctx context.Context, attemptID int64, result string) error {
	tag, err := s.Pool.Exec(ctx, `
		WITH a AS (
			UPDATE attempts SET outcome = 'succeeded', finished_at = now()
			WHERE id = $1 AND outcome IS NULL AND heartbeat_at > now() - `+leaseSQL+`
			RETURNING job_id
		)
		UPDATE jobs SET status = 'succeeded', result = $3, finished_at = now()
		FROM a WHERE jobs.id = a.job_id`,
		attemptID, s.Lease.Seconds(), result)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrStale
	}
	return nil
}

// Reap uzlaştırma döngüsünün bir turu. Lease'i dolan canlı denemeleri lost yapar;
// işin deneme hakkı varsa queued'a döner, yoksa failed + lost olur.
// İki UPDATE tek ifadede: deneme lost olup iş running'de kalamaz.
//
// Heartbeat ile yarışı satır kilidi çözer: hangisi önce kilidi alırsa o kazanır,
// ikincisi koşulunu güncel satıra göre yeniden değerlendirir (READ COMMITTED).
// Heartbeat önceyse heartbeat_at yenidir ve Reap bu denemeyi atlar; Reap önceyse
// outcome artık boş değildir ve heartbeat ErrStale alır.
func (s *Store) Reap(ctx context.Context) ([]Reclaimed, error) {
	rows, _ := s.Pool.Query(ctx, `
		WITH lost AS (
			UPDATE attempts SET outcome = 'lost', finished_at = now()
			WHERE outcome IS NULL AND heartbeat_at <= now() - ($1::float8 * interval '1 second')
			RETURNING job_id
		)
		UPDATE jobs SET
			status         = CASE WHEN attempt_count < max_attempts THEN 'queued' ELSE 'failed' END,
			failure_reason = CASE WHEN attempt_count < max_attempts THEN NULL ELSE 'lost' END,
			finished_at    = CASE WHEN attempt_count < max_attempts THEN NULL ELSE now() END
		FROM lost WHERE jobs.id = lost.job_id
		RETURNING jobs.id, jobs.status`, s.Lease.Seconds())
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Reclaimed])
}

// RunReaper uzlaştırma döngüsünü ctx bitene kadar her "every"de bir çalıştırır.
// Bir işin geri alınması en geç lease + every sürer.
func (s *Store) RunReaper(ctx context.Context, every time.Duration, onReclaim func(Reclaimed)) error {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			got, err := s.Reap(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			if onReclaim != nil {
				for _, r := range got {
					onReclaim(r)
				}
			}
		}
	}
}
