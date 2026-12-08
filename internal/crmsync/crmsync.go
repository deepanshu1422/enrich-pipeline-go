// Package crmsync pushes enriched contacts to the CRM in batches.
package crmsync

import (
	"bytes"
	"context"
	"io"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/obs"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/resilience"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/store"
)

// Config tunes the syncer.
type Config struct {
	URL       string // .../crm/v3/objects/contacts/batch/upsert
	BatchSize int
	Lease     time.Duration
	Idle      time.Duration
	Loops     int
}

// Syncer runs Loops concurrent lease->upsert->mark cycles.
type Syncer struct {
	cfg  Config
	st   *store.Store
	http *http.Client
	bo   resilience.Backoff
}

// New creates a Syncer.
func New(cfg Config, st *store.Store) *Syncer {
	return &Syncer{cfg: cfg, st: st,
		http: &http.Client{Timeout: 10 * time.Second},
		bo:   resilience.Backoff{Base: 200 * time.Millisecond, Cap: 10 * time.Second}}
}

// Input is one HubSpot-style batch upsert row. The contact UUID is the
// external id, so replays upsert the same CRM record.
type Input struct {
	ID         string            `json:"id"`
	IDProperty string            `json:"idProperty"`
	Properties map[string]string `json:"properties"`
}

// BuildInputs maps store items to CRM payload rows.
func BuildInputs(items []store.SyncItem) []Input {
	out := make([]Input, 0, len(items))
	for _, it := range items {
		p := map[string]string{
			"firstname_lastname": it.Input.Name,
			"company_domain":     it.Input.CompanyDomain,
			"enrich_confidence":  fmt.Sprintf("%.3f", it.Result.Confidence),
		}
		for k, v := range it.Result.Fields {
			p[k] = v.Value
		}
		out = append(out, Input{ID: it.ID.String(), IDProperty: "external_id", Properties: p})
	}
	return out
}

// Run blocks until ctx is done.
func (s *Syncer) Run(ctx context.Context) {
	done := make(chan struct{})
	for i := 0; i < s.cfg.Loops; i++ {
		go func() { s.loop(ctx); done <- struct{}{} }()
	}
	for i := 0; i < s.cfg.Loops; i++ {
		<-done
	}
}

func (s *Syncer) loop(ctx context.Context) {
	fails := 0
	for ctx.Err() == nil {
		items, err := s.st.LeaseForSync(ctx, s.cfg.BatchSize, s.cfg.Lease)
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("lease", "err", err)
			}
			sleep(ctx, time.Second)
			continue
		}
		if len(items) == 0 {
			sleep(ctx, s.cfg.Idle)
			continue
		}
		ids := make([]uuid.UUID, len(items))
		for i, it := range items {
			ids[i] = it.ID
		}
		obs.CRMBatchSize.Observe(float64(len(items)))
		if err := s.upsert(ctx, BuildInputs(items)); err != nil {
			fails++
			obs.CRMBatches.WithLabelValues("error").Inc()
			d := s.bo.Next(fails)
			_ = s.st.ReleaseSync(context.WithoutCancel(ctx), ids, d)
			sleep(ctx, d/2)
			continue
		}
		fails = 0
		obs.CRMBatches.WithLabelValues("ok").Inc()
		if err := s.st.MarkSynced(context.WithoutCancel(ctx), ids); err != nil {
			slog.Warn("mark synced", "err", err) // lease expires; replay is an idempotent upsert
			continue
		}
		obs.CRMContacts.Add(float64(len(items)))
		now := time.Now()
		for _, it := range items {
			obs.EndToEndSeconds.WithLabelValues("synced").Observe(now.Sub(it.CreatedAt).Seconds())
		}
	}
}

func (s *Syncer) upsert(ctx context.Context, inputs []Input) error {
	body, _ := json.Marshal(map[string]any{"inputs": inputs})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		// Drain before close so the keep-alive connection is reused. Without
		// this every 5xx/429 dropped its TCP connection; at 30% errors the
		// workers ran out of ephemeral ports in ~55 s (see README).
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("crm status %d", resp.StatusCode)
	}
	return nil
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
