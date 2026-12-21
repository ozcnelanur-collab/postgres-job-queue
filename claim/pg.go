package claim

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

// DatabaseURL bağlantı adresini yalnızca DATABASE_URL ortam değişkeninden okur.
// Parola kodda tutulmaz; tanımlı değilse varsayılana düşmek yerine açık hata döner.
func DatabaseURL() (string, error) {
	v := os.Getenv("DATABASE_URL")
	if v == "" {
		return "", errors.New("DATABASE_URL tanımlı değil; repo kökündeki .env.example'a bak")
	}
	return v, nil
}

// Connect bir bağlantı havuzu (pool) açar. Her işçi aynı anda bir bağlantı
// kullanacağı için maxConns >= işçi sayısı olmalı.
func Connect(ctx context.Context, maxConns int) (*pgxpool.Pool, error) {
	url, err := DatabaseURL()
	if err != nil {
		return nil, err
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = int32(maxConns)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres'e bağlanılamadı (docker compose up -d db çalıştı mı?): %w", err)
	}
	return pool, nil
}

// EnsureSchema tabloları yoksa oluşturur.
func EnsureSchema(ctx context.Context, pool *pgxpool.Pool) error {
	var lines []string
	for _, l := range strings.Split(schemaSQL, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(l), "--") {
			lines = append(lines, l)
		}
	}
	for _, stmt := range strings.Split(strings.Join(lines, "\n"), ";") {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if _, err := pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("şema: %w", err)
		}
	}
	return nil
}

// Reset her deneyden önce tabloları boşaltır.
func Reset(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `TRUNCATE jobs, claim_log RESTART IDENTITY`)
	return err
}

// SeedJobs 1..10 arası rastgele öncelikli n iş ekler.
func SeedJobs(ctx context.Context, pool *pgxpool.Pool, n int) error {
	_, err := pool.Exec(ctx,
		`INSERT INTO jobs (priority)
		 SELECT 1 + floor(random() * 10)::int FROM generate_series(1, $1::int)`, n)
	return err
}

// InsertJob tek bir iş ekler.
func InsertJob(ctx context.Context, pool *pgxpool.Pool, priority int) error {
	_, err := pool.Exec(ctx, `INSERT INTO jobs (priority) VALUES ($1)`, priority)
	return err
}

// TopUp bekleyen "priority" öncelikli iş sayısını en az "backlog" olacak şekilde tamamlar.
// Aging deneyinde "sürekli yüksek öncelikli iş geliyor" durumunu böyle kuruyoruz.
func TopUp(ctx context.Context, pool *pgxpool.Pool, priority, backlog int) error {
	_, err := pool.Exec(ctx,
		`INSERT INTO jobs (priority)
		 SELECT $1::int FROM generate_series(1, GREATEST(0,
		     $2::int - (SELECT count(*) FROM jobs WHERE status = 'pending' AND priority = $1::int))::int)`,
		priority, backlog)
	return err
}

// DoubleClaimsInDB claim_log'a bakarak çift alımı VERİTABANI tarafında sayar.
// doubled: birden fazla kez alınan iş sayısı, extra: fazladan alım sayısı.
func DoubleClaimsInDB(ctx context.Context, pool *pgxpool.Pool) (doubled, extra int64, err error) {
	err = pool.QueryRow(ctx, `
		SELECT count(*), COALESCE(sum(c - 1), 0)::bigint
		FROM (SELECT job_id, count(*) AS c FROM claim_log GROUP BY job_id HAVING count(*) > 1) t
	`).Scan(&doubled, &extra)
	return
}

// WaitStats belirli öncelikteki işler için: toplam, alınan, en uzun bekleme (saniye).
// Hâlâ alınmamış bir iş için bekleme = şimdi - oluşturulma (yani hâlâ büyüyor).
func WaitStats(ctx context.Context, pool *pgxpool.Pool, priority int) (total, claimed int64, maxWaitSec float64, err error) {
	err = pool.QueryRow(ctx, `
		SELECT count(*),
		       count(claimed_at),
		       COALESCE(max(EXTRACT(EPOCH FROM (COALESCE(claimed_at, now()) - created_at))), 0)::float8
		FROM jobs WHERE priority = $1::int
	`, priority).Scan(&total, &claimed, &maxWaitSec)
	return
}

// querier: hem *pgxpool.Pool hem pgx.Tx bu iki metoda sahip. Böylece aynı kodu
// işlem (transaction) içinde ya da dışında çalıştırabiliyoruz.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func complete(ctx context.Context, pool *pgxpool.Pool, id int64) error {
	_, err := pool.Exec(ctx, `UPDATE jobs SET status = 'done' WHERE id = $1`, id)
	return err
}

func logClaim(ctx context.Context, pool *pgxpool.Pool, id int64, worker string) error {
	_, err := pool.Exec(ctx, `INSERT INTO claim_log (job_id, worker) VALUES ($1, $2)`, id, worker)
	return err
}

// =====================================================================
// SÜRÜM A — SAF (naive): önce SELECT ile bul, sonra UPDATE ile sahiplen.
// =====================================================================
//
// Sorun: SELECT ile UPDATE arasında bir "boşluk" var. İki işçi aynı anda
// SELECT yaparsa ikisi de aynı işi "en öncelikli bekleyen iş" olarak görür,
// sonra ikisi de UPDATE yapar ve ikisi de "bu iş benim" sanar. Buna
// "check-then-act" (önce kontrol et, sonra yap) yarışı denir.

const naiveSelect = `
SELECT id, priority, created_at
FROM jobs
WHERE status = 'pending'
ORDER BY priority DESC, created_at, id
LIMIT 1`

const naiveUpdate = `
UPDATE jobs
SET status = 'claimed', claimed_by = $1, claimed_at = now()
WHERE id = $2`

// NaiveClaimer Sürüm A'dır.
type NaiveClaimer struct {
	Pool *pgxpool.Pool
	// Gap: SELECT ile UPDATE arasına yapay bekleme. Yarış penceresini büyütür,
	// hatayı görünür kılar. Gerçek sistemde bu boşluk ağ gecikmesi, GC duraklaması vb.
	Gap time.Duration
	// Isolation boşsa her sorgu kendi başına (autocommit) çalışır.
	// Doluysa SELECT+UPDATE tek bir işlem (transaction) içinde bu seviyede çalışır.
	// ("İzolasyon seviyesini değiştirmek A'yı düzeltir mi?" sorusu için.)
	Isolation pgx.TxIsoLevel
}

func (c NaiveClaimer) Claim(ctx context.Context, worker string) (Job, bool, error) {
	if c.Isolation == "" {
		j, ok, err := naiveSteps(ctx, c.Pool, worker, c.Gap)
		if err != nil || !ok {
			return j, ok, err
		}
		return j, true, logClaim(ctx, c.Pool, j.ID, worker)
	}

	tx, err := c.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: c.Isolation})
	if err != nil {
		return Job{}, false, err
	}
	defer tx.Rollback(ctx) // Commit'ten sonra çağrılırsa zararsızdır

	j, ok, err := naiveSteps(ctx, tx, worker, c.Gap)
	if err == nil {
		err = tx.Commit(ctx)
	}
	if isRetryable(err) {
		return Job{}, false, ErrRetry
	}
	if err != nil || !ok {
		return Job{}, ok, err
	}
	return j, true, logClaim(ctx, c.Pool, j.ID, worker)
}

func naiveSteps(ctx context.Context, q querier, worker string, gap time.Duration) (Job, bool, error) {
	var j Job
	err := q.QueryRow(ctx, naiveSelect).Scan(&j.ID, &j.Priority, &j.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, false, nil
	}
	if err != nil {
		return Job{}, false, err
	}

	sleepCtx(ctx, gap) // <-- yarış penceresi: bu sırada başka işçi de aynı satırı seçebilir

	if _, err := q.Exec(ctx, naiveUpdate, worker, j.ID); err != nil {
		return Job{}, false, err
	}
	return j, true, nil
}

func (c NaiveClaimer) Complete(ctx context.Context, id int64) error {
	return complete(ctx, c.Pool, id)
}

// isRetryable: 40001 = serialization_failure, 40P01 = deadlock_detected.
func isRetryable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")
}

// =====================================================================
// SÜRÜM B — seçme ve sahiplenme TEK sorguda, FOR UPDATE SKIP LOCKED ile.
// =====================================================================
//
// FOR UPDATE   : seçilen satırı kilitle; başka bir işlem bu satırı kilitleyemez/güncelleyemez.
// SKIP LOCKED  : başkasının kilitlediği satırı BEKLEME, atla ve bir sonrakine geç.
// RETURNING    : güncellediğin satırı geri döndür (ayrı bir SELECT'e gerek yok).
//
// Tek ifade = tek işlem. Satır kilitlendiği andan işlem bitene kadar başka
// kimse onu alamaz; işlem bittiğinde status artık 'pending' değildir.

const skipLockedClaim = `
UPDATE jobs
SET status = 'claimed', claimed_by = $1, claimed_at = now()
WHERE id = (
    SELECT id
    FROM jobs
    WHERE status = 'pending'
    ORDER BY priority DESC, created_at, id
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING id, priority, created_at`

// SkipLockedClaimer Sürüm B'dir.
type SkipLockedClaimer struct {
	Pool *pgxpool.Pool
}

func (c SkipLockedClaimer) Claim(ctx context.Context, worker string) (Job, bool, error) {
	return claimOne(ctx, c.Pool, worker, skipLockedClaim)
}

func (c SkipLockedClaimer) Complete(ctx context.Context, id int64) error {
	return complete(ctx, c.Pool, id)
}

func claimOne(ctx context.Context, pool *pgxpool.Pool, worker, sql string, args ...any) (Job, bool, error) {
	var j Job
	err := pool.QueryRow(ctx, sql, append([]any{worker}, args...)...).Scan(&j.ID, &j.Priority, &j.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, false, nil // alınacak (kilitsiz) iş yok
	}
	if err != nil {
		return Job{}, false, err
	}
	return j, true, logClaim(ctx, pool, j.ID, worker)
}

// =====================================================================
// AGING (yaşlanma) — bekledikçe önceliği artan sıralama.
// =====================================================================
//
// Etkin öncelik = priority + (bekleme saniyesi * RatePerSec)
//
// Örnek: RatePerSec = 2 ise, öncelik 1 olan bir iş 4.5 saniye bekledikten sonra
// etkin önceliği 1 + 9 = 10 olur ve yeni gelen öncelik-10 işlerle yarışabilir.
// Yani en uzun bekleme ≈ (yüksek - düşük) / RatePerSec ile SINIRLANIR.
// RatePerSec = 0 ise bu, Sürüm B ile aynıdır (aging kapalı).

const agingClaim = `
UPDATE jobs
SET status = 'claimed', claimed_by = $1, claimed_at = now()
WHERE id = (
    SELECT id
    FROM jobs
    WHERE status = 'pending'
    ORDER BY priority + EXTRACT(EPOCH FROM (now() - created_at))::float8 * $2::float8 DESC,
             created_at, id
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
RETURNING id, priority, created_at`

// AgingClaimer Sürüm B + yaşlanma.
type AgingClaimer struct {
	Pool       *pgxpool.Pool
	RatePerSec float64 // saniye başına eklenen öncelik puanı (0 = kapalı)
}

func (c AgingClaimer) Claim(ctx context.Context, worker string) (Job, bool, error) {
	return claimOne(ctx, c.Pool, worker, agingClaim, c.RatePerSec)
}

func (c AgingClaimer) Complete(ctx context.Context, id int64) error {
	return complete(ctx, c.Pool, id)
}
