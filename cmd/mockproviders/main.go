// Command mockproviders simulates three contact-data vendors.
//
//	POST /vendors/{a|b|c}/enrich   {"name","company_domain",...}
//	POST /admin/chaos              {"vendor":"all"|"a",...,"error_rate":0.3,"rate_limit_rate":0.05}
//	GET  /admin/config
package main

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/config"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/mockvendor"
	"github.com/deepanshu1422/enrich-pipeline-go/internal/obs"
)

var served = promauto.NewCounterVec(prometheus.CounterOpts{Name: "mockvendor_responses_total", Help: "Responses by vendor and code."}, []string{"vendor", "code"})

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	vendors := map[string]*mockvendor.Vendor{}
	for name, p := range mockvendor.Defaults() {
		up := strings.ToUpper(name)
		p.ErrorRate = config.Float("VENDOR_"+up+"_ERROR_RATE", p.ErrorRate)
		p.RateLimit = config.Float("VENDOR_"+up+"_429_RATE", p.RateLimit)
		p.LatencyMS = config.Float("VENDOR_"+up+"_LATENCY_MS", p.LatencyMS)
		p.QuotaRPS = config.Float("VENDOR_"+up+"_QUOTA_RPS", p.QuotaRPS)
		vendors[name] = mockvendor.NewVendor(*p)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /vendors/{v}/enrich", func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("v")
		v, ok := vendors[name]
		if !ok {
			http.NotFound(w, r)
			return
		}
		var in struct {
			Name          string `json:"name"`
			CompanyDomain string `json:"company_domain"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Name == "" || in.CompanyDomain == "" {
			served.WithLabelValues(name, "400").Inc()
			http.Error(w, "bad request", 400)
			return
		}
		d, lat := v.Decide(mockvendor.Seed(in.Name, in.CompanyDomain))
		select {
		case <-time.After(lat):
		case <-r.Context().Done():
			return
		}
		switch d {
		case mockvendor.ServerError:
			served.WithLabelValues(name, "503").Inc()
			http.Error(w, "upstream unavailable", http.StatusServiceUnavailable)
		case mockvendor.TooMany:
			served.WithLabelValues(name, "429").Inc()
			w.Header().Set("Retry-After", "0")
			http.Error(w, "quota exceeded", http.StatusTooManyRequests)
		case mockvendor.NotFound:
			served.WithLabelValues(name, "404").Inc()
			http.Error(w, "no record", 404)
		default:
			served.WithLabelValues(name, "200").Inc()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"fields": v.Record(in.Name, in.CompanyDomain)})
		}
	})
	mux.HandleFunc("POST /admin/chaos", func(w http.ResponseWriter, r *http.Request) {
		var c struct {
			Vendor    string  `json:"vendor"`
			ErrorRate float64 `json:"error_rate"`
			RateLimit float64 `json:"rate_limit_rate"`
		}
		if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		for name, v := range vendors {
			if c.Vendor == "all" || c.Vendor == name {
				v.SetChaos(c.ErrorRate, c.RateLimit)
			}
		}
		slog.Info("chaos updated", "vendor", c.Vendor, "error_rate", c.ErrorRate, "rate_limit_rate", c.RateLimit)
		writeConfig(w, vendors)
	})
	mux.HandleFunc("GET /admin/config", func(w http.ResponseWriter, r *http.Request) { writeConfig(w, vendors) })
	mux.Handle("GET /metrics", obs.Handler())
	addr := config.String("ADDR", ":9000")
	slog.Info("mock vendors listening", "addr", addr)
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}
}

func writeConfig(w http.ResponseWriter, vendors map[string]*mockvendor.Vendor) {
	out := map[string]mockvendor.Profile{}
	for k, v := range vendors {
		out[k] = v.Profile()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
