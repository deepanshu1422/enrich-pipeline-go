// Command loadreport generates load-test data, resets state between runs, and
// after a run waits for the pipeline to drain and writes a results JSON built
// from SQL, Redis, the CRM mock and Prometheus.
//
//	loadreport gen   -batches 50 -size 1000 -out /data
//	loadreport reset
//	loadreport report -scenario baseline -start <unix> -out /results/baseline.json
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/deepanshu1422/enrich-pipeline-go/internal/config"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: loadreport gen|reset|report")
	}
	switch os.Args[1] {
	case "gen":
		gen(os.Args[2:])
	case "reset":
		reset()
	case "report":
		report(os.Args[2:])
	default:
		log.Fatal("unknown command")
	}
}

var (
	firsts  = []string{"Olivia", "Liam", "Emma", "Noah", "Ava", "Elijah", "Sophia", "James", "Isabella", "Lucas", "Mia", "Mateo", "Amelia", "Arjun", "Priya", "Chen", "Fatima", "Diego", "Hannah", "Kenji"}
	lasts   = []string{"Smith", "Garcia", "Muller", "Rossi", "Kumar", "Nguyen", "Dubois", "Kowalski", "Silva", "Cohen", "Okafor", "Tanaka", "Jensen", "Novak", "Haddad", "Larsen"}
	domains = []string{"northwind", "contoso", "globex", "initech", "umbrella", "hooli", "stark", "wayne", "acme", "piedpiper", "vandelay", "wonka", "tyrell", "cyberdyne", "soylent", "aperture"}
	tlds    = []string{".com", ".io", ".co", ".ai", ".de", ".co.uk"}
)

type contact struct {
	Email         string `json:"email,omitempty"`
	Name          string `json:"name"`
	CompanyDomain string `json:"company_domain"`
	LinkedInURL   string `json:"linkedin_url,omitempty"`
}

// gen writes batch_000.json.. plus manifest.json. Each batch contains ~2%
// rows that are the same person re-spelled (case, whitespace, URL-form domain)
// and ~0.5% invalid rows, so normalization-based dedupe and validation are
// exercised by the load test, not only by unit tests.
func gen(args []string) {
	fs := flag.NewFlagSet("gen", flag.ExitOnError)
	batches := fs.Int("batches", 50, "number of batches")
	size := fs.Int("size", 1000, "rows per batch")
	out := fs.String("out", "loadtest/data", "output dir")
	_ = fs.Parse(args)
	_ = os.MkdirAll(*out, 0o755)
	r := rand.New(rand.NewPCG(42, 7))
	var unique, invalid, dupes int
	for b := 0; b < *batches; b++ {
		rows := make([]contact, 0, *size)
		for i := 0; i < *size; i++ {
			x := r.Float64()
			switch {
			case x < 0.005:
				rows = append(rows, contact{Name: "Broken Row", CompanyDomain: "not a domain"})
				invalid++
				continue
			case x < 0.025 && len(rows) > 0:
				src := rows[r.IntN(len(rows))]
				if src.CompanyDomain == "not a domain" {
					break
				}
				d := src
				d.Name = "  " + strings.ToUpper(src.Name) + " "
				d.CompanyDomain = "https://www." + src.CompanyDomain + "/about"
				d.Email = strings.ToUpper(src.Email)
				rows = append(rows, d)
				dupes++
				continue
			}
			f, l := firsts[r.IntN(len(firsts))], lasts[r.IntN(len(lasts))]
			dom := fmt.Sprintf("%s%d%s", domains[r.IntN(len(domains))], r.IntN(400), tlds[r.IntN(len(tlds))])
			c := contact{Name: fmt.Sprintf("%s %s %d-%d", f, l, b, i), CompanyDomain: dom}
			if r.Float64() < 0.4 {
				c.Email = strings.ToLower(fmt.Sprintf("%s.%s%d%d@%s", f, l, b, i, dom))
			}
			if r.Float64() < 0.3 {
				c.LinkedInURL = strings.ToLower(fmt.Sprintf("https://www.linkedin.com/in/%s-%s-%d-%d", f, l, b, i))
			}
			rows = append(rows, c)
			unique++
		}
		writeJSON(filepath.Join(*out, fmt.Sprintf("batch_%03d.json", b)), map[string]any{"contacts": rows})
	}
	m := map[string]int{"batches": *batches, "size": *size, "rows": *batches * *size, "unique": unique, "invalid": invalid, "in_batch_duplicates": dupes}
	writeJSON(filepath.Join(*out, "manifest.json"), m)
	log.Printf("generated %+v", m)
}

func writeJSON(path string, v any) {
	b, _ := json.MarshalIndent(v, "", " ")
	if err := os.WriteFile(path, b, 0o644); err != nil {
		log.Fatal(err)
	}
}

func deps(ctx context.Context) (*pgxpool.Pool, *redis.Client) {
	db, err := pgxpool.New(ctx, config.String("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/enrich?sslmode=disable"))
	if err != nil {
		log.Fatal(err)
	}
	return db, redis.NewClient(&redis.Options{Addr: config.String("REDIS_ADDR", "localhost:6379")})
}

func reset() {
	ctx := context.Background()
	db, rdb := deps(ctx)
	if _, err := db.Exec(ctx, `TRUNCATE contacts, batches`); err != nil {
		log.Fatal(err)
	}
	rdb.Del(ctx, "enrich:jobs", "enrich:jobs:dlq")
	rdb.XGroupCreateMkStream(ctx, "enrich:jobs", "enrichers", "0")
	resp, err := http.Post(config.String("CRM_BASE", "http://mockcrm:9100")+"/admin/reset", "application/json", nil)
	if err == nil {
		_ = resp.Body.Close()
	}
	log.Print("state reset")
}

func report(args []string) {
	fs := flag.NewFlagSet("report", flag.ExitOnError)
	scenario := fs.String("scenario", "baseline", "name")
	start := fs.Int64("start", 0, "unix start of run")
	manifest := fs.String("manifest", "loadtest/data/manifest.json", "manifest path")
	k6 := fs.String("k6", "", "k6 summary json path")
	out := fs.String("out", "results/baseline.json", "output path")
	timeout := fs.Duration("timeout", 20*time.Minute, "max wait")
	note := fs.String("note", "", "free-text scenario description")
	_ = fs.Parse(args)

	ctx := context.Background()
	db, rdb := deps(ctx)
	var man map[string]int
	b, err := os.ReadFile(*manifest)
	if err != nil {
		log.Fatal(err)
	}
	_ = json.Unmarshal(b, &man)
	expected := man["unique"]

	deadline := time.Now().Add(*timeout)
	for {
		var done, total int
		_ = db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status IN ('synced','dead')), count(*) FROM contacts`).Scan(&done, &total)
		log.Printf("drain: %d/%d finished (rows=%d)", done, expected, total)
		if total >= expected && done == total {
			// also wait for the stream to drain, so redeliveries of messages
			// whose work was already done (dedup skips) are counted
			bl, _ := rdb.XLen(ctx, "enrich:jobs").Result()
			if bl == 0 || time.Now().After(deadline) {
				break
			}
			log.Printf("rows done; waiting for %d stream entries (redeliveries) to drain", bl)
		}
		if time.Now().After(deadline) {
			log.Print("timeout waiting for drain; reporting partial state")
			break
		}
		time.Sleep(3 * time.Second)
	}
	time.Sleep(6 * time.Second) // let Prometheus scrape the final counters
	end := time.Now()

	res := map[string]any{"scenario": *scenario, "note": *note, "generated_at": end.UTC().Format(time.RFC3339), "manifest": man}

	q1 := func(sql string, dst ...any) {
		if err := db.QueryRow(ctx, sql).Scan(dst...); err != nil {
			log.Printf("query failed: %v\n%s", err, sql)
		}
	}
	var rows, synced, dead, enriched int
	q1(`SELECT count(*), count(*) FILTER (WHERE status='synced'), count(*) FILTER (WHERE status='dead'), count(*) FILTER (WHERE enriched_at IS NOT NULL) FROM contacts`, &rows, &synced, &dead, &enriched)
	var wallEnrich, wallSync float64
	q1(`SELECT EXTRACT(EPOCH FROM max(enriched_at) - min(created_at)), EXTRACT(EPOCH FROM max(synced_at) - min(created_at)) FROM contacts`, &wallEnrich, &wallSync)
	var e2e50, e2e95, e2e99, en50, en95, en99, pr50, pr95, pr99 float64
	q1(`SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM synced_at-created_at)),
	           percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM synced_at-created_at)),
	           percentile_cont(0.99) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM synced_at-created_at))
	    FROM contacts WHERE synced_at IS NOT NULL`, &e2e50, &e2e95, &e2e99)
	q1(`SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM enriched_at-created_at)),
	           percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM enriched_at-created_at)),
	           percentile_cont(0.99) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM enriched_at-created_at))
	    FROM contacts WHERE enriched_at IS NOT NULL`, &en50, &en95, &en99)
	q1(`SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY processing_ms), percentile_cont(0.95) WITHIN GROUP (ORDER BY processing_ms),
	           percentile_cont(0.99) WITHIN GROUP (ORDER BY processing_ms) FROM contacts WHERE processing_ms IS NOT NULL`, &pr50, &pr95, &pr99)

	dupSQL := `SELECT (SELECT count(*) FROM (SELECT idem_key FROM contacts GROUP BY idem_key HAVING count(*) > 1) d)
	   + (SELECT count(*) - count(DISTINCT (batch_id, lower(input_name), input_domain, coalesce(input_email,''), coalesce(input_linkedin,''))) FROM contacts)`
	var dups int
	q1(dupSQL, &dups)
	var avgConf, fillEmail, fillPhone, fillTitle, multiAttempt float64
	q1(`SELECT avg(confidence),
	           avg((result->'fields' ? 'email')::int), avg((result->'fields' ? 'phone')::int), avg((result->'fields' ? 'title')::int),
	           avg((attempts > 1)::int)
	    FROM contacts WHERE result IS NOT NULL`, &avgConf, &fillEmail, &fillPhone, &fillTitle, &multiAttempt)
	provMix := map[string]int{}
	if r, err := db.Query(ctx, `SELECT cardinality(providers)::text || '_vendor_sources', count(*) FROM contacts WHERE providers IS NOT NULL GROUP BY 1`); err == nil {
		for r.Next() {
			var k string
			var n int
			_ = r.Scan(&k, &n)
			provMix[k] = n
		}
		r.Close()
	}
	dlqLen, _ := rdb.XLen(ctx, "enrich:jobs:dlq").Result()

	crm := map[string]int{}
	if resp, err := http.Get(config.String("CRM_BASE", "http://mockcrm:9100") + "/stats"); err == nil {
		_ = json.NewDecoder(resp.Body).Decode(&crm)
		_ = resp.Body.Close()
	}

	var sample json.RawMessage
	q1(`SELECT json_build_object('id', id, 'input', json_build_object('name', input_name, 'company_domain', input_domain, 'email', input_email),
	        'status', status, 'attempts', attempts, 'result', result)::text FROM contacts WHERE status='synced' AND cardinality(providers) >= 3 LIMIT 1`, &sample)

	window := fmt.Sprintf("%ds", max(60, end.Unix()-*start))
	// counters: Prometheus increase() extrapolates, so round to whole events
	prom := func(q string) float64 {
		v, _ := promScalar(q, end)
		return roundInt(v)
	}
	res["counts"] = map[string]any{"expected_unique": expected, "contacts_rows": rows, "enriched": enriched, "synced": synced, "dead": dead}
	res["throughput"] = map[string]any{
		"enriched_per_sec":    round(float64(enriched) / wallEnrich),
		"synced_per_sec":      round(float64(synced) / wallSync),
		"wall_seconds_enrich": round(wallEnrich),
		"wall_seconds_to_crm": round(wallSync),
	}
	res["latency_seconds"] = map[string]any{
		"accept_to_crm":      map[string]float64{"p50": round(e2e50), "p95": round(e2e95), "p99": round(e2e99)},
		"accept_to_enriched": map[string]float64{"p50": round(en50), "p95": round(en95), "p99": round(en99)},
		"worker_processing":  map[string]float64{"p50": round(pr50 / 1000), "p95": round(pr95 / 1000), "p99": round(pr99 / 1000)},
	}
	res["idempotency"] = map[string]any{
		"duplicate_rows_sql":    dups,
		"duplicate_check_query": dupSQL,
		"rows_equal_expected":   rows == expected,
		"crm_records":           crm["records"],
		"crm_creates":           crm["creates"],
		"crm_updates":           crm["updates"],
		"crm_duplicate_records": crm["creates"] - crm["records"],
		"redeliveries":          prom(`sum(increase(enrich_redeliveries_total[` + window + `]))`),
		"dedup_skips":           prom(`sum(increase(enrich_jobs_total{outcome="dedup_skip"}[` + window + `]))`),
		"busy_skips":            prom(`sum(increase(enrich_jobs_total{outcome="busy"}[` + window + `]))`),
		"api_duplicate_rows":    prom(`sum(increase(enrich_contacts_accepted_total{result="duplicate"}[` + window + `]))`),
		"api_rejected_rows":     prom(`sum(increase(enrich_contacts_accepted_total{result="rejected"}[` + window + `]))`),
	}
	res["reliability"] = map[string]any{
		"dlq_length":                 dlqLen,
		"dead_contacts":              dead,
		"job_retries":                prom(`sum(increase(enrich_jobs_total{outcome="retry"}[` + window + `]))`),
		"contacts_multi_attempt_pct": round(multiAttempt * 100),
		"provider_retries":           prom(`sum(increase(provider_retries_total[` + window + `]))`),
		"provider_errors":            prom(`sum(increase(provider_requests_total{result=~"error|timeout"}[` + window + `]))`),
		"provider_429s":              prom(`sum(increase(provider_requests_total{result="rate_limited"}[` + window + `]))`),
		"provider_requests":          prom(`sum(increase(provider_requests_total[` + window + `]))`),
		"circuit_open_rejects":       prom(`sum(increase(provider_requests_total{result="circuit_open"}[` + window + `]))`),
		"crm_batch_errors":           prom(`sum(increase(crm_sync_batches_total{result="error"}[` + window + `]))`),
		"crm_batches_ok":             prom(`sum(increase(crm_sync_batches_total{result="ok"}[` + window + `]))`),
	}
	waterfall := map[string]float64{}
	for _, p := range []string{"a", "b", "c"} {
		waterfall[p] = prom(`sum(increase(provider_waterfall_calls_total{provider="` + p + `"}[` + window + `]))`)
	}
	res["waterfall_calls"] = waterfall
	res["quality"] = map[string]any{"avg_confidence": round(avgConf), "fill_email_pct": round(fillEmail * 100), "fill_phone_pct": round(fillPhone * 100), "fill_title_pct": round(fillTitle * 100), "source_mix": provMix}
	res["sample_contact"] = sample
	res["series"] = map[string]any{
		"enriched_per_sec": promRange(`sum(rate(enrich_jobs_total{outcome=~"enriched|partial"}[15s]))`, *start, end.Unix()),
		"synced_per_sec":   promRange(`sum(rate(crm_synced_contacts_total[15s]))`, *start, end.Unix()),
		"backlog":          promRange(`max(enrich_queue_backlog)`, *start, end.Unix()),
		"retries_per_sec":  promRange(`sum(rate(provider_retries_total[15s]))`, *start, end.Unix()),
		"processing_p95":   promRange(`histogram_quantile(0.95, sum by (le) (rate(enrich_processing_seconds_bucket[15s])))`, *start, end.Unix()),
		"errors_per_sec":   promRange(`sum by (provider) (rate(provider_requests_total{result=~"error|timeout"}[15s]))`, *start, end.Unix()),
	}
	if *k6 != "" {
		if kb, err := os.ReadFile(*k6); err == nil {
			var ks map[string]any
			if json.Unmarshal(kb, &ks) == nil {
				res["k6"] = summarizeK6(ks)
				// Exact API-side counts from the API's own responses (Prometheus
				// increase() misses a counter that jumps within one scrape).
				if m, ok := ks["metrics"].(map[string]any); ok {
					idem := res["idempotency"].(map[string]any)
					for key, metric := range map[string]string{"api_duplicate_rows": "rows_duplicate", "api_rejected_rows": "rows_rejected", "api_new_rows": "rows_new"} {
						if c, ok := m[metric].(map[string]any); ok {
							idem[key] = c["count"]
						}
					}
				}
			}
		}
	}
	_ = os.MkdirAll(filepath.Dir(*out), 0o755)
	writeJSON(*out, res)
	j, _ := json.MarshalIndent(map[string]any{"counts": res["counts"], "throughput": res["throughput"], "latency_seconds": res["latency_seconds"], "idempotency": res["idempotency"], "reliability": res["reliability"]}, "", "  ")
	fmt.Println(string(j))
}

func summarizeK6(ks map[string]any) map[string]any {
	out := map[string]any{}
	metrics, _ := ks["metrics"].(map[string]any)
	for _, name := range []string{"http_req_duration{name:submit}", "http_req_duration{name:replay}", "http_req_duration", "http_reqs", "http_req_failed", "iterations"} {
		if m, ok := metrics[name].(map[string]any); ok {
			if v, ok := m["values"]; ok {
				out[name] = v
			} else {
				out[name] = m
			}
		}
	}
	return out
}

func round(f float64) float64 { return float64(int64(f*100+0.5)) / 100 }

func roundInt(f float64) float64 { return float64(int64(f + 0.5)) }

func promBase() string { return config.String("PROM_URL", "http://prometheus:9090") }

func promScalar(q string, at time.Time) (float64, error) {
	u := promBase() + "/api/v1/query?" + url.Values{"query": {q}, "time": {fmt.Sprint(at.Unix())}}.Encode()
	resp, err := http.Get(u)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	var body struct {
		Data struct {
			Result []struct {
				Value []any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || len(body.Data.Result) == 0 {
		return 0, err
	}
	var f float64
	_, _ = fmt.Sscan(fmt.Sprint(body.Data.Result[0].Value[1]), &f)
	return round(f), nil
}

type point struct {
	T float64 `json:"t"` // seconds since run start
	V float64 `json:"v"`
}

func promRange(q string, start, end int64) map[string][]point {
	u := promBase() + "/api/v1/query_range?" + url.Values{"query": {q}, "start": {fmt.Sprint(start)}, "end": {fmt.Sprint(end)}, "step": {"5"}}.Encode()
	out := map[string][]point{}
	resp, err := http.Get(u)
	if err != nil {
		return out
	}
	defer func() { _ = resp.Body.Close() }()
	var body struct {
		Data struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Values [][]any           `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if json.NewDecoder(resp.Body).Decode(&body) != nil {
		return out
	}
	for _, r := range body.Data.Result {
		key := "total"
		if p, ok := r.Metric["provider"]; ok {
			key = p
		}
		for _, v := range r.Values {
			var ts, val float64
			_, _ = fmt.Sscan(fmt.Sprint(v[0]), &ts)
			_, _ = fmt.Sscan(fmt.Sprint(v[1]), &val)
			if val != val { // NaN
				val = 0
			}
			out[key] = append(out[key], point{T: ts - float64(start), V: round(val)})
		}
	}
	return out
}
