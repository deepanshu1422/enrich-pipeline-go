// Command mockcrm is a CRM-shaped batch upsert endpoint
// (POST /crm/v3/objects/contacts/batch/upsert, max 100 inputs) that keys
// records by external id and counts creates vs updates, so duplicate CRM
// records would be visible in GET /stats.
package main

import (
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/config"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/obs"
)

type input struct {
	ID         string            `json:"id"`
	IDProperty string            `json:"idProperty"`
	Properties map[string]string `json:"properties"`
}

type crm struct {
	mu       sync.Mutex
	records  map[string]map[string]string
	creates  int
	updates  int
	requests int
	rejected int
	errRate  float64
	rlRate   float64
	latency  time.Duration
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	c := &crm{records: map[string]map[string]string{},
		errRate: config.Float("CRM_ERROR_RATE", 0.02), rlRate: config.Float("CRM_429_RATE", 0.02),
		latency: config.Duration("CRM_LATENCY", 40*time.Millisecond)}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /crm/v3/objects/contacts/batch/upsert", c.upsert)
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]int{"records": len(c.records), "creates": c.creates, "updates": c.updates, "requests": c.requests, "rejected": c.rejected})
	})
	mux.HandleFunc("GET /crm/v3/objects/contacts/{id}", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		rec, ok := c.records[r.PathValue("id")]
		c.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": r.PathValue("id"), "properties": rec})
	})
	mux.HandleFunc("POST /admin/reset", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		c.records = map[string]map[string]string{}
		c.creates, c.updates, c.requests, c.rejected = 0, 0, 0, 0
		c.mu.Unlock()
		w.WriteHeader(204)
	})
	mux.Handle("GET /metrics", obs.Handler())
	addr := config.String("ADDR", ":9100")
	slog.Info("mock crm listening", "addr", addr)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}
}

func (c *crm) upsert(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Inputs []input `json:"inputs"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Inputs) == 0 || len(body.Inputs) > 100 {
		http.Error(w, `{"status":"error","message":"1..100 inputs required"}`, 400)
		return
	}
	time.Sleep(c.latency + time.Duration(rand.Float64()*float64(c.latency)))
	x := rand.Float64()
	c.mu.Lock()
	c.requests++
	if x < c.errRate+c.rlRate {
		c.rejected++
		c.mu.Unlock()
		if x < c.errRate {
			http.Error(w, `{"status":"error","message":"internal"}`, http.StatusBadGateway)
		} else {
			w.Header().Set("Retry-After", "1")
			http.Error(w, `{"status":"error","category":"RATE_LIMITS"}`, http.StatusTooManyRequests)
		}
		return
	}
	results := make([]map[string]any, 0, len(body.Inputs))
	for _, in := range body.Inputs {
		_, exists := c.records[in.ID]
		if exists {
			c.updates++
		} else {
			c.creates++
		}
		c.records[in.ID] = in.Properties
		results = append(results, map[string]any{"id": in.ID, "new": !exists})
	}
	c.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "COMPLETE", "results": results})
}
