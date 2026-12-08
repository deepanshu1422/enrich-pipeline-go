// Package api serves the public HTTP API.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/enrich"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/idempotency"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/normalize"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/obs"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/queue"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/store"
)

// MaxBatch is the largest accepted batch.
const MaxBatch = 10000

// Server holds dependencies.
type Server struct {
	St         *store.Store
	Q          *queue.Queue
	MaxBacklog int64 // shed load with 429 above this queue depth
}

// ContactIn is one input row.
type ContactIn struct {
	Email         string `json:"email,omitempty"`
	Name          string `json:"name"`
	CompanyDomain string `json:"company_domain"`
	LinkedInURL   string `json:"linkedin_url,omitempty"`
}

// RowError reports a rejected row.
type RowError struct {
	Index int    `json:"index"`
	Error string `json:"error"`
}

// ValidateRows normalizes rows, returning keyed rows, per-index keys ("" for
// rejected) and row errors. Duplicate rows inside one request share a key.
func ValidateRows(batchKey string, in []ContactIn) (rows []store.Row, keys []string, rejected []RowError) {
	keys = make([]string, len(in))
	seen := make(map[string]bool, len(in))
	for i, c := range in {
		name := normalize.Name(c.Name)
		if name == "" {
			rejected = append(rejected, RowError{i, "name is required"})
			continue
		}
		dom, err := normalize.Domain(c.CompanyDomain)
		if err != nil {
			rejected = append(rejected, RowError{i, "company_domain is invalid"})
			continue
		}
		email, err := normalize.Email(c.Email)
		if err != nil {
			rejected = append(rejected, RowError{i, "email is invalid"})
			continue
		}
		li, err := normalize.LinkedInURL(c.LinkedInURL)
		if err != nil {
			rejected = append(rejected, RowError{i, "linkedin_url is invalid"})
			continue
		}
		ni := enrich.Input{Email: email, Name: name, CompanyDomain: dom, LinkedInURL: li}
		k := idempotency.RowKey(batchKey, idempotency.Input{Email: email, Name: name, CompanyDomain: dom, LinkedInURL: li})
		keys[i] = k
		if !seen[k] {
			seen[k] = true
			rows = append(rows, store.Row{IdemKey: k, Input: ni})
		}
	}
	return rows, keys, rejected
}

// Routes returns the HTTP handler.
func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	handle := func(pattern, route string, h http.HandlerFunc) {
		mux.Handle(pattern, obs.Instrument(route, h))
	}
	handle("POST /v1/batches", "/v1/batches", s.createBatch)
	handle("GET /v1/batches/{id}", "/v1/batches/{id}", s.getBatch)
	handle("GET /v1/contacts/{id}", "/v1/contacts/{id}", s.getContact)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.Handle("GET /metrics", obs.Handler())
	return cors(otelhttp.NewHandler(mux, "api"))
}

func (s *Server) createBatch(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	if s.MaxBacklog > 0 {
		if backlog, _, _, err := s.Q.Stats(ctx); err == nil && backlog > s.MaxBacklog {
			w.Header().Set("Retry-After", "5")
			writeErr(w, http.StatusTooManyRequests, "queue backlog too deep; retry later")
			return
		}
	}
	var body struct {
		Contacts []ContactIn `json:"contacts"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 16<<20)
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if len(body.Contacts) == 0 || len(body.Contacts) > MaxBatch {
		writeErr(w, http.StatusUnprocessableEntity, "contacts must have 1.."+strconv.Itoa(MaxBatch)+" rows")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		key = "auto:" + uuid.NewString() // no key: no cross-request dedupe
	} else if len(key) > 200 {
		writeErr(w, http.StatusBadRequest, "Idempotency-Key too long")
		return
	}
	rows, keys, rejected := ValidateRows(key, body.Contacts)
	if len(rows) == 0 {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{"error": "no valid rows", "rejected": rejected})
		return
	}
	rowKeys := make([]string, len(rows))
	for i, r := range rows {
		rowKeys[i] = r.IdemKey
	}
	res, err := s.St.CreateBatch(ctx, key, idempotency.RequestHash(rowKeys), rows)
	if errors.Is(err, store.ErrIdempotencyConflict) {
		writeErr(w, http.StatusUnprocessableEntity, err.Error())
		return
	}
	if err != nil {
		slog.Error("create batch", "err", err)
		writeErr(w, http.StatusInternalServerError, "internal error")
		return
	}
	// Committed; now publish. If we crash here the sweeper republishes rows
	// whose enqueued_at stayed NULL.
	if len(res.New) > 0 {
		strs := make([]string, len(res.New))
		for i, id := range res.New {
			strs[i] = id.String()
		}
		if err := s.Q.Enqueue(ctx, strs, obs.Inject(ctx)); err != nil {
			slog.Warn("enqueue failed; sweeper will retry", "err", err)
		} else if err := s.St.MarkEnqueued(context.WithoutCancel(ctx), res.New); err != nil {
			slog.Warn("mark enqueued", "err", err)
		}
	}
	ids := make([]*string, len(body.Contacts))
	for i, k := range keys {
		if k != "" {
			s := res.IDs[k].String()
			ids[i] = &s
		}
	}
	obs.ContactsAccepted.WithLabelValues("new").Add(float64(len(res.New)))
	obs.ContactsAccepted.WithLabelValues("duplicate").Add(float64(len(body.Contacts) - len(rejected) - len(res.New)))
	obs.ContactsAccepted.WithLabelValues("rejected").Add(float64(len(rejected)))
	code := http.StatusAccepted
	if res.Replayed {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{
		"batch_id":    res.BatchID,
		"replayed":    res.Replayed,
		"received":    len(body.Contacts),
		"unique":      len(rows),
		"new":         len(res.New),
		"rejected":    rejected,
		"contact_ids": ids,
	})
}

func (s *Server) getBatch(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "bad id")
		return
	}
	b, err := s.St.GetBatch(r.Context(), id)
	if errors.Is(err, pgx.ErrNoRows) {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, b)
}

func (s *Server) getContact(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "bad id")
		return
	}
	c, err := s.St.GetContact(r.Context(), id)
	if errors.Is(err, pgx.ErrNoRows) {
		writeErr(w, http.StatusNotFound, "not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, c)
}

func cors(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Idempotency-Key")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
