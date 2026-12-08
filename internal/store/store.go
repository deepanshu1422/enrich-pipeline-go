// Package store is the Postgres persistence layer. Every write that a retry
// could repeat is conditional, so repeats are no-ops.
package store

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/enrich"
)

//go:embed migrations/*.sql
var migrations embed.FS

// Store wraps a pgx pool.
type Store struct{ DB *pgxpool.Pool }

// Open connects and pings.
func Open(ctx context.Context, url string, maxConns int32) (*Store, error) {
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
	for i := 0; i < 30; i++ {
		if err = pool.Ping(ctx); err == nil {
			return &Store{DB: pool}, nil
		}
		time.Sleep(time.Second)
	}
	return nil, err
}

// Migrate applies embedded migrations under an advisory lock so concurrent
// replicas don't race.
func (s *Store) Migrate(ctx context.Context) error {
	conn, err := s.DB.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(727001)`); err != nil {
		return err
	}
	defer conn.Exec(context.Background(), `SELECT pg_advisory_unlock(727001)`) //nolint:errcheck
	entries, err := migrations.ReadDir("migrations")
	if err != nil {
		return err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for _, n := range names {
		b, _ := migrations.ReadFile("migrations/" + n)
		if _, err := conn.Exec(ctx, string(b)); err != nil {
			return fmt.Errorf("migration %s: %w", n, err)
		}
	}
	return nil
}

// Row is one normalized input row with its idempotency key.
type Row struct {
	IdemKey string
	Input   enrich.Input
}

// BatchResult is what CreateBatch returns.
type BatchResult struct {
	BatchID  uuid.UUID
	Replayed bool
	IDs      map[string]uuid.UUID // idem_key -> contact id (all rows)
	New      []uuid.UUID          // rows inserted by this call (need enqueue)
}

// ErrIdempotencyConflict means the key was reused with a different payload.
var ErrIdempotencyConflict = errors.New("idempotency key reused with a different request body")

// CreateBatch inserts the batch and its rows in one transaction.
// INSERT ... ON CONFLICT DO NOTHING on idem_key makes a replay insert zero rows;
// the RETURNING set is exactly the rows that still need work.
func (s *Store) CreateBatch(ctx context.Context, idemKey, reqHash string, rows []Row) (*BatchResult, error) {
	tx, err := s.DB.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	res := &BatchResult{IDs: make(map[string]uuid.UUID, len(rows))}
	newID := uuid.Must(uuid.NewV7())
	var gotID uuid.UUID
	var gotHash string
	err = tx.QueryRow(ctx, `
		WITH ins AS (
			INSERT INTO batches (id, idempotency_key, request_hash, total)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (idempotency_key) DO NOTHING
			RETURNING id, request_hash)
		SELECT id, request_hash FROM ins
		UNION ALL
		SELECT id, request_hash FROM batches WHERE idempotency_key = $2
		LIMIT 1`, newID, idemKey, reqHash, len(rows)).Scan(&gotID, &gotHash)
	if errors.Is(err, pgx.ErrNoRows) {
		// A concurrent request with the same key committed after our statement
		// snapshot was taken; a fresh statement sees it.
		err = tx.QueryRow(ctx, `SELECT id, request_hash FROM batches WHERE idempotency_key = $1`, idemKey).Scan(&gotID, &gotHash)
	}
	if err != nil {
		return nil, err
	}
	if gotHash != reqHash {
		return nil, ErrIdempotencyConflict
	}
	res.BatchID = gotID
	res.Replayed = gotID != newID

	n := len(rows)
	ids := make([]uuid.UUID, n)
	keys := make([]string, n)
	emails := make([]*string, n)
	names := make([]string, n)
	domains := make([]string, n)
	lis := make([]*string, n)
	for i, r := range rows {
		ids[i] = uuid.Must(uuid.NewV7())
		keys[i] = r.IdemKey
		emails[i] = nullable(r.Input.Email)
		names[i] = r.Input.Name
		domains[i] = r.Input.CompanyDomain
		lis[i] = nullable(r.Input.LinkedInURL)
	}
	q, err := tx.Query(ctx, `
		INSERT INTO contacts (id, batch_id, idem_key, input_email, input_name, input_domain, input_linkedin)
		SELECT u.id, $1, u.k, u.e, u.n, u.d, u.l
		FROM unnest($2::uuid[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[]) AS u(id, k, e, n, d, l)
		ON CONFLICT (idem_key) DO NOTHING
		RETURNING id, idem_key`, gotID, ids, keys, emails, names, domains, lis)
	if err != nil {
		return nil, err
	}
	for q.Next() {
		var id uuid.UUID
		var k string
		if err := q.Scan(&id, &k); err != nil {
			return nil, err
		}
		res.IDs[k] = id
		res.New = append(res.New, id)
	}
	if err := q.Err(); err != nil {
		return nil, err
	}
	if len(res.IDs) < n { // replayed rows: look up their existing ids
		missing := make([]string, 0, n-len(res.IDs))
		for _, k := range keys {
			if _, ok := res.IDs[k]; !ok {
				missing = append(missing, k)
			}
		}
		q, err := tx.Query(ctx, `SELECT id, idem_key FROM contacts WHERE idem_key = ANY($1)`, missing)
		if err != nil {
			return nil, err
		}
		for q.Next() {
			var id uuid.UUID
			var k string
			if err := q.Scan(&id, &k); err != nil {
				return nil, err
			}
			res.IDs[k] = id
		}
		if err := q.Err(); err != nil {
			return nil, err
		}
	}
	return res, tx.Commit(ctx)
}

// MarkEnqueued stamps rows that made it onto the stream.
func (s *Store) MarkEnqueued(ctx context.Context, ids []uuid.UUID) error {
	_, err := s.DB.Exec(ctx, `UPDATE contacts SET enqueued_at = now(), updated_at = now() WHERE id = ANY($1)`, ids)
	return err
}

// Job is the data a worker needs to process one contact.
type Job struct {
	ID        uuid.UUID
	Input     enrich.Input
	Attempts  int
	CreatedAt time.Time
}

// ErrNotClaimable means the contact is already finished (or dead): a duplicate
// delivery that must simply be acked.
var ErrNotClaimable = errors.New("contact already processed")

// ErrBusy means another worker holds a live lease on the contact. The message
// is left unacked: if that worker finishes, the redelivery becomes a dedup
// skip; if it crashed, the lease expires and the redelivery takes over.
var ErrBusy = errors.New("contact leased by another worker")

// Claim moves a contact to 'enriching' and bumps its attempt counter.
// Finished rows never match (redelivery is harmless) and an 'enriching' row
// only matches once its lease (updated_at + lease) has expired, so two copies
// of one message cannot be enriched concurrently.
func (s *Store) Claim(ctx context.Context, id uuid.UUID, lease time.Duration) (*Job, error) {
	j := &Job{ID: id}
	var email, li *string
	err := s.DB.QueryRow(ctx, `
		UPDATE contacts SET status = 'enriching', attempts = attempts + 1, updated_at = now()
		WHERE id = $1 AND (status = 'pending' OR (status = 'enriching' AND updated_at < now() - $2::interval))
		RETURNING input_email, input_name, input_domain, input_linkedin, attempts, created_at`, id, interval(lease)).
		Scan(&email, &j.Input.Name, &j.Input.CompanyDomain, &li, &j.Attempts, &j.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		var status string
		if err := s.DB.QueryRow(ctx, `SELECT status FROM contacts WHERE id = $1`, id).Scan(&status); err == nil && status == "enriching" {
			return nil, ErrBusy
		}
		return nil, ErrNotClaimable
	}
	if err != nil {
		return nil, err
	}
	j.Input.Email = deref(email)
	j.Input.LinkedInURL = deref(li)
	return j, nil
}

func interval(d time.Duration) string { return fmt.Sprintf("%d milliseconds", d.Milliseconds()) }

// SaveResult writes the merged contact once. The status guard means a second
// worker racing on a redelivered copy of the same message writes nothing;
// applied=false tells the caller it lost the race.
func (s *Store) SaveResult(ctx context.Context, id uuid.UUID, c enrich.Contact, procMS int) (applied bool, err error) {
	b, err := json.Marshal(c)
	if err != nil {
		return false, err
	}
	tag, err := s.DB.Exec(ctx, `
		UPDATE contacts SET status = 'enriched', result = $2, confidence = $3, providers = $4,
		       enriched_at = now(), updated_at = now(), processing_ms = $5, last_error = NULL
		WHERE id = $1 AND status = 'enriching'`, id, b, c.Confidence, c.Providers, procMS)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// RecordFailure stores the last error (job stays retryable).
func (s *Store) RecordFailure(ctx context.Context, id uuid.UUID, msg string) error {
	_, err := s.DB.Exec(ctx, `UPDATE contacts SET last_error = $2, updated_at = now() WHERE id = $1 AND status = 'enriching'`, id, msg)
	return err
}

// MarkDead parks a contact after max attempts.
func (s *Store) MarkDead(ctx context.Context, id uuid.UUID, msg string) error {
	_, err := s.DB.Exec(ctx, `UPDATE contacts SET status = 'dead', last_error = $2, updated_at = now() WHERE id = $1 AND status IN ('pending','enriching')`, id, msg)
	return err
}

// StaleForSweep implements the "outbox" half of the dual write (Postgres is
// the source of truth, Redis only delivers):
//   - rows never published (API died between COMMIT and XADD), and
//   - when queueDrained is true (stream has no undelivered or unacked
//     entries), rows still unfinished after olderThan: their message was lost.
//
// Rows merely waiting in a deep backlog are never swept, because a non-empty
// stream disables the second rule.
func (s *Store) StaleForSweep(ctx context.Context, olderThan time.Duration, queueDrained bool, limit int) ([]uuid.UUID, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT id FROM contacts
		WHERE status IN ('pending','enriching') AND updated_at < now() - $1::interval
		  AND (enqueued_at IS NULL OR $2)
		ORDER BY updated_at LIMIT $3`, interval(olderThan), queueDrained, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

// TryLeaderLock takes a session-level advisory lock on a dedicated connection.
// The returned release func must be called on shutdown.
func (s *Store) TryLeaderLock(ctx context.Context, key int64) (bool, func(), error) {
	conn, err := s.DB.Acquire(ctx)
	if err != nil {
		return false, nil, err
	}
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, key).Scan(&ok); err != nil {
		conn.Release()
		return false, nil, err
	}
	if !ok {
		conn.Release()
		return false, func() {}, nil
	}
	return true, func() {
		_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, key)
		conn.Release()
	}, nil
}

// SyncItem is a contact ready for CRM upsert.
type SyncItem struct {
	ID         uuid.UUID
	Input      enrich.Input
	Result     enrich.Contact
	CreatedAt  time.Time
	Attempts   int
}

// LeaseForSync claims up to limit enriched rows for lease. FOR UPDATE SKIP
// LOCKED lets several sync loops run without blocking each other, and the
// lease (rather than a long transaction) means no lock is held across the
// CRM HTTP call; a crashed syncer's rows become claimable again on expiry.
func (s *Store) LeaseForSync(ctx context.Context, limit int, lease time.Duration) ([]SyncItem, error) {
	rows, err := s.DB.Query(ctx, `
		UPDATE contacts c SET sync_lease_until = now() + $2::interval, sync_attempts = sync_attempts + 1
		FROM (
			SELECT id FROM contacts
			WHERE status = 'enriched' AND (sync_lease_until IS NULL OR sync_lease_until < now())
			ORDER BY enriched_at
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		) picked
		WHERE c.id = picked.id
		RETURNING c.id, c.input_email, c.input_name, c.input_domain, c.input_linkedin, c.result, c.created_at, c.sync_attempts`,
		limit, fmt.Sprintf("%d milliseconds", lease.Milliseconds()))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SyncItem
	for rows.Next() {
		var it SyncItem
		var email, li *string
		var raw []byte
		if err := rows.Scan(&it.ID, &email, &it.Input.Name, &it.Input.CompanyDomain, &li, &raw, &it.CreatedAt, &it.Attempts); err != nil {
			return nil, err
		}
		it.Input.Email, it.Input.LinkedInURL = deref(email), deref(li)
		if err := json.Unmarshal(raw, &it.Result); err != nil {
			return nil, err
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

// MarkSynced finalizes rows the CRM acknowledged, locking them in id order
// so concurrent callers cannot deadlock.
func (s *Store) MarkSynced(ctx context.Context, ids []uuid.UUID) error {
	_, err := s.DB.Exec(ctx, `
		UPDATE contacts SET status = 'synced', synced_at = now(), updated_at = now(), sync_lease_until = NULL
		WHERE id IN (SELECT id FROM contacts WHERE id = ANY($1) AND status = 'enriched' ORDER BY id FOR UPDATE)`, ids)
	return err
}

// ReleaseSync drops the lease early after a failed call so the next attempt
// can happen after backoff rather than full lease expiry.
func (s *Store) ReleaseSync(ctx context.Context, ids []uuid.UUID, after time.Duration) error {
	_, err := s.DB.Exec(ctx, `UPDATE contacts SET sync_lease_until = now() + $2::interval WHERE id = ANY($1) AND status = 'enriched'`,
		ids, fmt.Sprintf("%d milliseconds", after.Milliseconds()))
	return err
}

// BatchStatus is the GET /v1/batches/{id} payload.
type BatchStatus struct {
	ID        uuid.UUID      `json:"id"`
	Total     int            `json:"total"`
	Counts    map[string]int `json:"counts"`
	Done      bool           `json:"done"`
	CreatedAt time.Time      `json:"created_at"`
}

// GetBatch aggregates status counts (index-only scan on batch_id,status).
func (s *Store) GetBatch(ctx context.Context, id uuid.UUID) (*BatchStatus, error) {
	b := &BatchStatus{ID: id, Counts: map[string]int{}}
	err := s.DB.QueryRow(ctx, `SELECT total, created_at FROM batches WHERE id = $1`, id).Scan(&b.Total, &b.CreatedAt)
	if err != nil {
		return nil, err
	}
	rows, err := s.DB.Query(ctx, `SELECT status, count(*) FROM contacts WHERE batch_id = $1 GROUP BY status`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var st string
		var n int
		if err := rows.Scan(&st, &n); err != nil {
			return nil, err
		}
		b.Counts[st] = n
	}
	b.Done = b.Counts["synced"]+b.Counts["dead"] == b.Total
	return b, rows.Err()
}

// ContactView is the GET /v1/contacts/{id} payload.
type ContactView struct {
	ID          uuid.UUID       `json:"id"`
	BatchID     uuid.UUID       `json:"batch_id"`
	Input       enrich.Input    `json:"input"`
	Status      string          `json:"status"`
	Attempts    int             `json:"attempts"`
	LastError   *string         `json:"last_error,omitempty"`
	Result      *enrich.Contact `json:"result,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	EnrichedAt  *time.Time      `json:"enriched_at,omitempty"`
	SyncedAt    *time.Time      `json:"synced_at,omitempty"`
	CRMExternal string          `json:"crm_external_id"`
}

// GetContact loads one contact.
func (s *Store) GetContact(ctx context.Context, id uuid.UUID) (*ContactView, error) {
	v := &ContactView{ID: id, CRMExternal: id.String()}
	var email, li *string
	var raw []byte
	err := s.DB.QueryRow(ctx, `
		SELECT batch_id, input_email, input_name, input_domain, input_linkedin, status, attempts, last_error,
		       result, created_at, enriched_at, synced_at
		FROM contacts WHERE id = $1`, id).Scan(&v.BatchID, &email, &v.Input.Name, &v.Input.CompanyDomain, &li,
		&v.Status, &v.Attempts, &v.LastError, &raw, &v.CreatedAt, &v.EnrichedAt, &v.SyncedAt)
	if err != nil {
		return nil, err
	}
	v.Input.Email, v.Input.LinkedInURL = deref(email), deref(li)
	if raw != nil {
		var c enrich.Contact
		if err := json.Unmarshal(raw, &c); err == nil {
			v.Result = &c
		}
	}
	return v, nil
}

func nullable(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
