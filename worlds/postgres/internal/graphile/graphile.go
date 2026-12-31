// Package graphile is the part of Graphile Worker (https://worker.graphile.org)
// the Postgres World's queue runs on, the one the Workflow SDK's Postgres
// World uses: its tables and add_job function, and its statements to claim,
// complete and fail jobs.
package graphile

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// DefaultSchema is the schema Graphile Worker's tables live in.
	DefaultSchema = "graphile_worker"
	// Channel is the channel notified of jobs a worker may take.
	Channel = "jobs:insert"

	// maxPipelined is the most jobs AddMany sends before it reads what became
	// of them.
	maxPipelined = 500

	addJob = `SELECT id, payload::text FROM graphile_worker.add_job(identifier => $1, payload => $2::text::json,
		run_at => now() + make_interval(secs => $3), max_attempts => $4, job_key => $5, job_key_mode => $6, priority => $7)`
)

// Queue is the jobs of one schema.
type Queue struct {
	pool *pgxpool.Pool
	q    func(string) string
}

// New returns the queue in schema, which Migrate has migrated.
func New(pool *pgxpool.Pool, schema string) *Queue {
	return &Queue{pool: pool, q: qualify(schema)}
}

// qualify returns a function that rewrites the "graphile_worker." of a
// statement to schema.
func qualify(schema string) func(string) string {
	name := pgx.Identifier{schema}.Sanitize() + "."
	return func(statement string) string {
		return strings.ReplaceAll(statement, DefaultSchema+".", name)
	}
}

// Mode is what adding a job does when another holds its key.
type Mode string

const (
	// PreserveRunAt replaces a job no worker holds, and keeps when it is due.
	// A job a worker holds runs to its end beside the new one.
	PreserveRunAt Mode = "preserve_run_at"
	// UnsafeDedupe adds nothing, whether or not a worker holds the other job.
	UnsafeDedupe Mode = "unsafe_dedupe"
)

// NewJob is a job to add.
type NewJob struct {
	Task        string
	Key         string
	Payload     []byte
	Delay       time.Duration
	Mode        Mode
	Priority    int
	MaxAttempts int
}

// delay returns the seconds until the job is due, or nil for one that is due
// now, so that its time is the database's.
func (j NewJob) delay() *float64 {
	if j.Delay <= 0 {
		return nil
	}
	return new(j.Delay.Seconds())
}

// textArgs returns the arguments of addJob in Postgres's text format.
func (j NewJob) textArgs() [][]byte {
	var delay []byte
	if seconds := j.delay(); seconds != nil {
		delay = strconv.AppendFloat(nil, *seconds, 'g', -1, 64)
	}
	return [][]byte{[]byte(j.Task), j.Payload, delay, []byte(strconv.Itoa(j.MaxAttempts)), []byte(j.Key), []byte(j.Mode), []byte(strconv.Itoa(j.Priority))}
}

// Querier is a pool or a transaction.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Add adds job and returns the ID and payload of the job that holds its key,
// which is another's when UnsafeDedupe found one.
func (q *Queue) Add(ctx context.Context, db Querier, job NewJob) (id int64, payload []byte, err error) {
	var held string
	err = db.QueryRow(ctx, q.q(addJob), job.Task, string(job.Payload), job.delay(), job.MaxAttempts, job.Key, string(job.Mode), job.Priority).Scan(&id, &held)
	if err != nil {
		return 0, nil, fmt.Errorf("graphile: add job: %w", err)
	}
	return id, []byte(held), nil
}

// Added is the outcome of a job AddMany was given: the payload of the job
// that holds its key, or why it was not added.
type Added struct {
	Payload []byte
	Err     error
}

// AddMany adds jobs in order, each as Add does and in its own transaction,
// and returns the outcome of each. It makes one round trip for up to
// maxPipelined jobs. The jobs a lost connection left unanswered are added
// again one by one: they may have been added before, which their keys allow.
func (q *Queue) AddMany(ctx context.Context, jobs []NewJob) []Added {
	added := make([]Added, 0, len(jobs))
	for batch := range slices.Chunk(jobs, maxPipelined) {
		// One job alone goes without a pipeline, on its prepared statement.
		var answered []Added
		if len(batch) > 1 {
			answered = q.pipeline(ctx, batch)
		}
		added = append(added, answered...)
		for _, job := range batch[len(answered):] {
			_, payload, err := q.Add(ctx, q.pool, job)
			added = append(added, Added{payload, err})
		}
	}
	return added
}

// pipeline sends jobs over one connection without waiting between them, and
// returns the outcomes of the first of them, up to where the connection
// failed. A Sync after each job ends its transaction, so an error leaves the
// jobs after it unharmed, and no job waits for a key while it holds another's.
func (q *Queue) pipeline(ctx context.Context, jobs []NewJob) []Added {
	conn, err := q.pool.Acquire(ctx)
	if err != nil {
		return nil
	}
	defer conn.Release()
	pipeline := conn.Conn().PgConn().StartPipeline(ctx)
	defer pipeline.Close()
	statement := q.q(addJob)
	for _, job := range jobs {
		pipeline.SendQueryParams(statement, job.textArgs(), nil, nil, nil)
		pipeline.SendPipelineSync()
	}
	if err := pipeline.Flush(); err != nil {
		return nil
	}
	added := make([]Added, 0, len(jobs))
	for range jobs {
		job, err := readAdded(pipeline)
		if err != nil {
			break
		}
		added = append(added, job)
	}
	return added
}

// readAdded reads the outcome of a pipeline's next job, or returns an error
// when the connection failed before it was known.
func readAdded(pipeline *pgconn.Pipeline) (Added, error) {
	var added Added
	results, err := pipeline.GetResults()
	if err == nil {
		added.Payload, err = readPayload(results)
	}
	if err != nil {
		if _, refused := errors.AsType[*pgconn.PgError](err); !refused {
			return Added{}, err
		}
		added.Err = fmt.Errorf("graphile: add job: %w", err)
	}
	// The job is stored once its Sync is answered.
	if _, err := pipeline.GetResults(); err != nil {
		return Added{}, err
	}
	return added, nil
}

// readPayload reads the payload addJob returned.
func readPayload(results any) ([]byte, error) {
	reader, ok := results.(*pgconn.ResultReader)
	if !ok {
		return nil, fmt.Errorf("graphile: add job answered %T", results)
	}
	result := reader.Read()
	if result.Err != nil {
		return nil, result.Err
	}
	if len(result.Rows) != 1 || len(result.Rows[0]) != 2 {
		return nil, fmt.Errorf("graphile: add job answered %d rows", len(result.Rows))
	}
	return result.Rows[0][1], nil
}

// AddCron adds the job of a cron task's tick, with one attempt, unless this
// tick or a later one was added before, as Graphile Worker's cron does.
func (q *Queue) AddCron(ctx context.Context, task string, tick time.Time) error {
	payload, err := json.Marshal(map[string]any{"_cron": map[string]any{"ts": tick.UTC().Format("2006-01-02T15:04:05.000Z"), "backfilled": false}})
	if err != nil {
		return err
	}
	_, err = q.pool.Exec(ctx, q.q(`WITH tick AS (
			INSERT INTO graphile_worker._private_known_crontabs AS known (identifier, known_since, last_execution) VALUES ($1, $2, $2)
			ON CONFLICT (identifier) DO UPDATE SET last_execution = excluded.last_execution
			WHERE known.last_execution IS NULL OR known.last_execution < excluded.last_execution
			RETURNING known.identifier, known.last_execution
		)
		SELECT graphile_worker.add_job(identifier => tick.identifier, payload => $3::text::json, run_at => tick.last_execution, max_attempts => 1) FROM tick`),
		task, tick, string(payload))
	if err != nil {
		return fmt.Errorf("graphile: add cron job: %w", err)
	}
	return nil
}

// Job is a job a worker holds the lock of.
type Job struct {
	ID int64
	// WorkerID is the worker the job's lock names, which is new for each
	// claim, so that a lock another claim took over is told apart.
	WorkerID string
	// Attempts is how many times the job was claimed, this one included.
	Attempts    int
	MaxAttempts int
	Payload     json.RawMessage
}

// Claim takes the locks of up to limit due jobs of task, by priority and
// then by when they were due.
func (q *Queue) Claim(ctx context.Context, task string, limit int) ([]Job, error) {
	workerID := newWorkerID()
	rows, err := q.pool.Query(ctx, q.q(`WITH j AS (
			SELECT jobs.id FROM graphile_worker._private_jobs AS jobs
			WHERE jobs.is_available = true AND jobs.job_queue_id IS NULL AND jobs.run_at <= now()
				AND jobs.task_id = (SELECT id FROM graphile_worker._private_tasks WHERE identifier = $2)
			ORDER BY jobs.priority, jobs.run_at
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE graphile_worker._private_jobs AS jobs SET attempts = jobs.attempts + 1, locked_by = $1, locked_at = now()
		FROM j WHERE jobs.id = j.id
		RETURNING jobs.id, jobs.attempts, jobs.max_attempts, jobs.payload::text`), workerID, task, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Job, error) {
		job := Job{WorkerID: workerID}
		var payload string
		err := row.Scan(&job.ID, &job.Attempts, &job.MaxAttempts, &payload)
		job.Payload = json.RawMessage(payload)
		return job, err
	})
}

// The statements below settle a job only while its worker still holds its
// lock, and report whether it did.

// Complete deletes a job that is done.
func (q *Queue) Complete(ctx context.Context, job Job) (bool, error) {
	return q.settle(ctx, `DELETE FROM graphile_worker._private_jobs WHERE id = $1 AND locked_by = $2`, job)
}

// Fail releases a job that failed with message, due again after Graphile
// Worker's backoff, e^attempts seconds over the first ten attempts, or after
// atLeast when that is longer. A job that is out of attempts stays, and isn't
// claimed again.
func (q *Queue) Fail(ctx context.Context, job Job, message string, atLeast time.Duration) (bool, error) {
	return q.settle(ctx, `UPDATE graphile_worker._private_jobs SET last_error = $3, locked_by = NULL, locked_at = NULL,
			run_at = greatest(now(), run_at) + greatest(exp(least(attempts, 10)), $4) * interval '1 second'
		WHERE id = $1 AND locked_by = $2`, job, message, atLeast.Seconds())
}

// Release releases a job that was interrupted, due now, and notifies Channel.
func (q *Queue) Release(ctx context.Context, job Job) (bool, error) {
	return q.settle(ctx, `WITH released AS (
			UPDATE graphile_worker._private_jobs SET locked_by = NULL, locked_at = NULL WHERE id = $1 AND locked_by = $2 RETURNING id
		)
		SELECT pg_notify($3, '') FROM released`, job, Channel)
}

// Renew keeps a job's lock from going stale.
func (q *Queue) Renew(ctx context.Context, job Job) (bool, error) {
	return q.settle(ctx, `UPDATE graphile_worker._private_jobs SET locked_at = now() WHERE id = $1 AND locked_by = $2`, job)
}

func (q *Queue) settle(ctx context.Context, statement string, job Job, args ...any) (bool, error) {
	tag, err := q.pool.Exec(ctx, q.q(statement), append([]any{job.ID, job.WorkerID}, args...)...)
	return tag.RowsAffected() > 0, err
}

// ReleaseStale releases the jobs of task whose locks have gone unrenewed for
// stale, as after the process that held them crashed, and notifies Channel.
// It returns how many.
func (q *Queue) ReleaseStale(ctx context.Context, task string, stale time.Duration) (int64, error) {
	tag, err := q.pool.Exec(ctx, q.q(`WITH stale AS (
			SELECT jobs.id FROM graphile_worker._private_jobs AS jobs
			WHERE jobs.locked_at < now() - make_interval(secs => $1)
				AND jobs.task_id = (SELECT id FROM graphile_worker._private_tasks WHERE identifier = $2)
			FOR UPDATE SKIP LOCKED
		), released AS (
			UPDATE graphile_worker._private_jobs AS jobs SET locked_by = NULL, locked_at = NULL, run_at = greatest(jobs.run_at, now())
			FROM stale WHERE jobs.id = stale.id RETURNING jobs.id
		)
		SELECT pg_notify($3, '') FROM released`), stale.Seconds(), task, Channel)
	return tag.RowsAffected(), err
}

// Locked returns the payloads of the jobs of every task that a worker holds,
// or held when its process stopped.
func (q *Queue) Locked(ctx context.Context) ([]string, error) {
	rows, err := q.pool.Query(ctx, q.q(`SELECT payload::text FROM graphile_worker._private_jobs WHERE locked_at IS NOT NULL`))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// newWorkerID returns a worker ID as Graphile Worker makes them.
func newWorkerID() string {
	id := make([]byte, 9)
	_, _ = rand.Read(id)
	return "worker-" + hex.EncodeToString(id)
}
