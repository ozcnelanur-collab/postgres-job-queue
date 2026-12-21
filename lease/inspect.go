package lease

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Job testlerin ve demonun okuduğu iş satırı.
type Job struct {
	ID            int64
	Status        string
	AttemptCount  int
	FailureReason *string
	Result        *string
}

// AttemptRow testlerin ve demonun okuduğu deneme satırı. Outcome boşsa deneme canlı.
type AttemptRow struct {
	ID       int64
	Number   int
	RunnerID string
	Outcome  *string
}

// GetJob bir işi okur.
func GetJob(ctx context.Context, pool *pgxpool.Pool, id int64) (Job, error) {
	rows, _ := pool.Query(ctx,
		`SELECT id, status, attempt_count, failure_reason, result FROM jobs WHERE id = $1`, id)
	return pgx.CollectOneRow(rows, pgx.RowToStructByPos[Job])
}

// Attempts bir işin denemelerini numara sırasıyla okur.
func Attempts(ctx context.Context, pool *pgxpool.Pool, jobID int64) ([]AttemptRow, error) {
	rows, _ := pool.Query(ctx,
		`SELECT id, number, runner_id, outcome FROM attempts WHERE job_id = $1 ORDER BY number`, jobID)
	return pgx.CollectRows(rows, pgx.RowToStructByPos[AttemptRow])
}

// SetHeartbeatAge son heartbeat'i "age" kadar geçmişe çeker. Testlerde lease'in
// dolmasını beklemek yerine kullanılır (kill -STOP edilmiş runner'ın sessizliği gibi).
func SetHeartbeatAge(ctx context.Context, pool *pgxpool.Pool, attemptID int64, age time.Duration) error {
	_, err := pool.Exec(ctx,
		`UPDATE attempts SET heartbeat_at = now() - ($2::float8 * interval '1 second') WHERE id = $1`,
		attemptID, age.Seconds())
	return err
}
