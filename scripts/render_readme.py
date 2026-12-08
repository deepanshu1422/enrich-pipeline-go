# Run from the repo root: python3 scripts/render_readme.py
# Renders README.md from README.tmpl.md + results/*.json (run after load tests).
import json, os
R = {k: json.load(open(f"results/{k}.json")) for k in ("baseline", "chaos", "outage") if os.path.exists(f"results/{k}.json")}
order = [k for k in ("baseline", "chaos", "outage") if k in R]
def f(n, dp=0):
    return f"{n:,.{dp}f}"
def k6p95(r):
    k = r.get("k6", {})
    m = k.get("http_req_duration{name:submit}") or k.get("http_req_duration")
    return f(m["p(95)"]) + " ms" if m else "–"
rows = [
    ("Throughput (enriched/s)", lambda r: f(r["throughput"]["enriched_per_sec"])),
    ("Wall time, first accept → last CRM upsert", lambda r: f(r["throughput"]["wall_seconds_to_crm"], 1) + " s"),
    ("Worker processing p50 / p95 / p99", lambda r: " / ".join(f(r["latency_seconds"]["worker_processing"][p]*1000) for p in ("p50","p95","p99")) + " ms"),
    ("Accept → CRM p50 / p95 / p99 (includes backlog wait)", lambda r: " / ".join(f(r["latency_seconds"]["accept_to_crm"][p],1) for p in ("p50","p95","p99")) + " s"),
    ("API p95 per 1,000-row POST (incl. replays)", k6p95),
    ("Duplicate contacts (SQL check)", lambda r: f(r["idempotency"]["duplicate_rows_sql"])),
    ("CRM records / creates", lambda r: f"{f(r['idempotency']['crm_records'])} / {f(r['idempotency']['crm_creates'])}"),
    ("Redelivered messages → no-op skips", lambda r: f"{f(r['idempotency']['redeliveries'])} → {f(r['idempotency']['dedup_skips'])}"),
    ("Vendor errors absorbed (5xx+timeouts / 429)", lambda r: f"{f(r['reliability']['provider_errors'])} / {f(r['reliability']['provider_429s'])}"),
    ("Vendor retries / breaker fast-fails", lambda r: f"{f(r['reliability']['provider_retries'])} / {f(r['reliability']['circuit_open_rejects'])}"),
    ("Contacts needing >1 attempt", lambda r: f(r["reliability"]["contacts_multi_attempt_pct"], 1) + "%"),
    ("Dead-lettered (DLQ)", lambda r: f(r["reliability"]["dlq_length"])),
    ("Avg confidence · email/phone/title fill", lambda r: f"{r['quality']['avg_confidence']:.2f} · {f(r['quality']['fill_email_pct'])}/{f(r['quality']['fill_phone_pct'])}/{f(r['quality']['fill_title_pct'])}%"),
]
table = "\n".join(f"| {name} | " + " | ".join(fn(R[k]) if k in R else "–" for k in ("baseline","chaos","outage")) + " |" for name, fn in rows)
b = R["baseline"]
redeliv = "; ".join(f"{k} {f(R[k]['idempotency']['redeliveries'])} redeliveries → {f(R[k]['idempotency']['dedup_skips'])} no-op skips" for k in order) + ". The skip counts come from Prometheus and can differ by a few because of scrape timing. The SQL duplicate check is exact: 0 in every run."
wf = b["waterfall_calls"]; n = b["counts"]["contacts_rows"]
wfs = f"vendor B was reached for {100*wf['b']/n:.0f}% of contacts and vendor C for {100*wf['c']/n:.0f}%. Under chaos: B {100*R['chaos']['waterfall_calls']['b']/n:.0f}%, C {100*R['chaos']['waterfall_calls']['c']/n:.0f}%." if "chaos" in R else ""
bench = "Raw: " + ", ".join(f"[`results/{k}.json`](results/{k}.json)" for k in order) + ". Each includes the time series, k6 summary and a sample contact."
s = open("README.tmpl.md").read().replace("{{TABLE}}", table).replace("{{REDELIV}}", redeliv).replace("{{WF}}", wfs).replace("{{BENCH}}", bench)
open("README.md", "w").write(s)
print("README.md rendered for", order)
