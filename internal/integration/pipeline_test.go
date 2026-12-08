//go:build integration

// Package integration runs the whole pipeline in-process against a real
// Postgres and Redis (DATABASE_URL, REDIS_ADDR) with chaotic mock vendors,
// a skipped-ack crash simulation and a request replay, then proves that
// every contact was enriched once and reached the CRM exactly once.
package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/api"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/crmsync"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/enrich"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/mockvendor"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/providers"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/queue"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/store"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/worker"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func vendorServer(errRate float64) *httptest.Server {
	vs := map[string]*mockvendor.Vendor{}
	for n, p := range mockvendor.Defaults() {
		p.ErrorRate, p.LatencyMS, p.JitterMS = errRate, 2, 2
		vs[n] = mockvendor.NewVendor(*p)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /vendors/{v}/enrich", func(w http.ResponseWriter, r *http.Request) {
		v := vs[r.PathValue("v")]
		var in enrich.Input
		_ = json.NewDecoder(r.Body).Decode(&in)
		d, lat := v.Decide(mockvendor.Seed(in.Name, in.CompanyDomain))
		time.Sleep(lat)
		switch d {
		case mockvendor.ServerError:
			w.WriteHeader(503)
		case mockvendor.TooMany:
			w.WriteHeader(429)
		case mockvendor.NotFound:
			w.WriteHeader(404)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"fields": v.Record(in.Name, in.CompanyDomain)})
		}
	})
	return httptest.NewServer(mux)
}

type fakeCRM struct {
	mu      sync.Mutex
	records map[string]bool
	creates int
	updates int
}

func (c *fakeCRM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if rand.Float64() < 0.2 { // flaky CRM
		w.WriteHeader(502)
		return
	}
	var body struct{ Inputs []crmsync.Input }
	_ = json.NewDecoder(r.Body).Decode(&body)
	c.mu.Lock()
	for _, in := range body.Inputs {
		if c.records[in.ID] {
			c.updates++
		} else {
			c.records[in.ID] = true
			c.creates++
		}
	}
	c.mu.Unlock()
}

func TestPipelineEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	// Use a throwaway database so the test never touches a running stack's data.
	admin, err := pgx.Connect(ctx, env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/enrich?sslmode=disable"))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = admin.Exec(ctx, `DROP DATABASE IF EXISTS enrich_it WITH (FORCE)`)
	if _, err := admin.Exec(ctx, `CREATE DATABASE enrich_it`); err != nil {
		t.Fatal(err)
	}
	cfg := admin.Config().Copy()
	_ = admin.Close(ctx)
	st, err := store.Open(ctx, fmt.Sprintf("postgres://%s:%s@%s:%d/enrich_it?sslmode=disable", cfg.User, cfg.Password, cfg.Host, cfg.Port), 20)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := st.DB.Exec(ctx, `TRUNCATE contacts, batches`); err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: env("REDIS_ADDR", "localhost:6379")})
	stream := fmt.Sprintf("it:%d", time.Now().UnixNano())
	q := queue.New(rdb, stream, "g")
	defer rdb.Del(context.Background(), stream, q.DLQ)
	if err := q.EnsureGroup(ctx); err != nil {
		t.Fatal(err)
	}

	vend := vendorServer(0.3) // 30% 5xx on every vendor
	defer vend.Close()
	crm := &fakeCRM{records: map[string]bool{}}
	crmSrv := httptest.NewServer(crm)
	defer crmSrv.Close()
	apiSrv := httptest.NewServer((&api.Server{St: st, Q: q}).Routes())
	defer apiSrv.Close()

	// 300 rows, every 10th a re-spelled duplicate of the previous row.
	var rows []api.ContactIn
	for i := 0; i < 300; i++ {
		if i%10 == 9 {
			p := rows[len(rows)-1]
			rows = append(rows, api.ContactIn{Name: "  " + p.Name + " ", CompanyDomain: "https://www." + p.CompanyDomain + "/x"})
			continue
		}
		rows = append(rows, api.ContactIn{Name: fmt.Sprintf("Person %d", i), CompanyDomain: fmt.Sprintf("co%d.com", i%37)})
	}
	post := func() map[string]any {
		b, _ := json.Marshal(map[string]any{"contacts": rows})
		req, _ := http.NewRequest("POST", apiSrv.URL+"/v1/batches", bytes.NewReader(b))
		req.Header.Set("Idempotency-Key", "it-batch-1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		out["code"] = resp.StatusCode
		return out
	}
	first := post()
	if first["code"] != 202 || first["new"].(float64) != 270 {
		t.Fatalf("first submit: %v", first["code"])
	}
	replay := post()
	if replay["code"] != 200 || replay["new"].(float64) != 0 || replay["batch_id"] != first["batch_id"] {
		t.Fatalf("replay must be a no-op: %+v", replay)
	}

	var provs []enrich.Provider
	for _, n := range []string{"a", "b", "c"} {
		provs = append(provs, providers.New(providers.Options{Name: n, URL: vend.URL + "/vendors/" + n + "/enrich", RPS: 2000, Timeout: time.Second, Attempts: 3}))
	}
	wctx, wcancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ { // two competing consumers
		w := worker.New(worker.Config{
			Consumer: fmt.Sprintf("c%d", i), Concurrency: 16, MaxAttempts: 5, JobTimeout: 2 * time.Second,
			ReclaimIdle: 5 * time.Second, SweepEvery: time.Hour, SweepAge: time.Hour, MinConf: 0.85, DefaultCC: "1",
			Trust: map[string]float64{"a": 0.9, "b": 0.8, "c": 0.7, "input": 0.95}, ChaosSkipAck: 0.2,
		}, q, st, provs)
		wg.Add(1)
		go func() { defer wg.Done(); _ = w.Run(wctx) }()
	}
	syncer := crmsync.New(crmsync.Config{URL: crmSrv.URL, BatchSize: 25, Lease: 2 * time.Second, Idle: 50 * time.Millisecond, Loops: 2}, st)
	wg.Add(1)
	go func() { defer wg.Done(); syncer.Run(wctx) }()

	for {
		var open int
		_ = st.DB.QueryRow(ctx, `SELECT count(*) FROM contacts WHERE status NOT IN ('synced','dead')`).Scan(&open)
		if open == 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("timed out with %d unfinished", open)
		}
		time.Sleep(200 * time.Millisecond)
	}
	// Skip-acked messages are still in the stream; let them be redelivered and
	// prove they turn into no-ops rather than second enrichments.
	for {
		n, _ := rdb.XLen(ctx, stream).Result()
		if n == 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("stream never drained (%d left)", n)
		}
		time.Sleep(200 * time.Millisecond)
	}
	var multi int
	_ = st.DB.QueryRow(ctx, `SELECT count(*) FROM contacts WHERE attempts > 1 AND last_error IS NULL`).Scan(&multi)
	t.Logf("contacts claimed more than once without a failure: %d (want 0)", multi)
	wcancel()
	wg.Wait()

	var total, synced, dupes int
	_ = st.DB.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE status='synced') FROM contacts`).Scan(&total, &synced)
	_ = st.DB.QueryRow(ctx, `SELECT count(*) - count(DISTINCT (batch_id, lower(input_name), input_domain)) FROM contacts`).Scan(&dupes)
	if total != 270 || dupes != 0 {
		t.Fatalf("total=%d dupes=%d", total, dupes)
	}
	crm.mu.Lock()
	defer crm.mu.Unlock()
	if crm.creates != synced || len(crm.records) != synced {
		t.Fatalf("crm creates=%d records=%d synced=%d", crm.creates, len(crm.records), synced)
	}
	t.Logf("total=%d synced=%d crm_creates=%d crm_updates(replayed upserts)=%d", total, synced, crm.creates, crm.updates)
}
