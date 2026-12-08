# Enrich Pipeline

**Live demo:** https://enrich-pipeline-go.vercel.app · **Video walkthrough (2 min):** https://youtu.be/qMOTU1kiBsA

A contact-enrichment backend in Go. It accepts batches of up to 10,000 contacts, enriches each one through a waterfall of
three unreliable data vendors, merges the fields with per-field confidence, and upserts the result into a CRM. Retries,
crashes, replays and vendor outages must not create duplicate work or duplicate records.

Every number in this README comes from a real run on one Apple-silicon Mac mini (Docker via colima: 6 vCPU and 8 GB for
the whole stack, including Postgres, Redis, Prometheus, Grafana, Jaeger and k6). Raw output is in [`results/`](results/).

| 50,000 rows submitted (48,754 unique) | Baseline (2% vendor 5xx) | Chaos (30% 5xx + 5% 429, every vendor) | Vendor A hard down |
|---|---|---|---|
| Throughput (enriched/s) | 1,063 | 738 | 861 |
| Wall time, first accept → last CRM upsert | 46.0 s | 66.5 s | 56.9 s |
| Worker processing p50 / p95 / p99 | 380 / 580 / 720 ms | 500 / 1,010 / 1,230 ms | 400 / 610 / 770 ms |
| Accept → CRM p50 / p95 / p99 (includes backlog wait) | 22.8 / 42.9 / 44.6 s | 32.9 / 61.9 / 64.6 s | 28.2 / 52.6 / 54.9 s |
| API p95 per 1,000-row POST (incl. replays) | 88 ms | 78 ms | 468 ms |
| Duplicate contacts (SQL check) | 0 | 0 | 0 |
| CRM records / creates | 48,754 / 48,754 | 48,754 / 48,754 | 48,754 / 48,754 |
| Redelivered messages → no-op skips | 544 → 542 | 497 → 493 | 546 → 546 |
| Vendor errors absorbed (5xx+timeouts / 429) | 2,882 / 1,365 | 56,446 / 9,455 | 2,265 / 1,092 |
| Vendor retries / breaker fast-fails | 4,241 / 0 | 60,283 / 0 | 3,356 / 51,812 |
| Contacts needing >1 attempt | 0.0% | 0.0% | 0.0% |
| Dead-lettered (DLQ) | 0 | 0 | 0 |
| Avg confidence · email/phone/title fill | 0.82 · 98/94/97% | 0.81 · 98/92/95% | 0.71 · 92/89/87% |

## The problem

Sales-data enrichment combines three properties that pull against each other:

- **Vendors are slow, rate-limited, flaky and partial.** No single vendor has every field, they disagree, and each one
  fails in its own way (5xx, 429, timeouts, "no record").
- **Clients retry.** A 10k-row upload that times out is uploaded again, and an extension double-fires. Paying a vendor
  twice or creating two CRM records is a real cost.
- **Throughput matters, but the vendors' quotas set the ceiling.** The system must go as fast as the quotas allow and
  absorb bursts without falling over.

## Architecture

![architecture](docs/architecture.svg)

```
client ──POST /v1/batches──▶ API ──1 tx──▶ Postgres (contacts, UNIQUE idem_key)
                              │
                              └─XADD (after COMMIT)─▶ Redis Stream enrich:jobs ──consumer group──▶ workers ×N
                                                            ▲   │ (PEL, XAUTOCLAIM)                  │
                                              sweeper ──────┘   └──▶ enrich:jobs:dlq                 │
                                                                                                    ▼
                                         vendor A ─▶ vendor B ─▶ vendor C   (waterfall, per-vendor token bucket,
                                                                              breaker, jittered retries)
                                                                                                    │
                    CRM (batch upsert by external id) ◀── syncer (SKIP LOCKED leases) ◀── conditional write
```

| Path | What it is |
|---|---|
| `cmd/api` | HTTP API: `POST /v1/batches`, `GET /v1/batches/{id}`, `GET /v1/contacts/{id}`, `/metrics` |
| `cmd/worker` | Stream consumer pool + CRM syncer + outbox sweeper |
| `cmd/mockproviders` | Three simulated vendors with configurable latency, 5xx, 429, quotas and partial or conflicting data. `POST /admin/chaos` changes failure rates at runtime |
| `cmd/mockcrm` | CRM-style `POST /crm/v3/objects/contacts/batch/upsert` (≤100 rows, keyed by external id). Counts creates vs updates |
| `cmd/loadreport` | Generates the load-test data set, resets state, and writes the results JSON from SQL, Redis, the CRM and Prometheus |
| `internal/normalize` | Email, domain, E.164 phone and LinkedIn URL canonicalization |
| `internal/enrich` | Waterfall + field-level merge with noisy-OR confidence |
| `internal/resilience` | Full-jitter backoff, sliding-window circuit breaker |
| `internal/store` | Schema, migrations, every conditional write |
| `internal/queue` | Redis Streams: consumer group, XAUTOCLAIM, DLQ |
| `extension/` | Chrome MV3 popup: "Enrich this LinkedIn profile". Reads only the tab title and URL |
| `web/` | The showcase site (`npm run build` → `web/dist`) |

## API

```bash
curl -s -XPOST localhost:8080/v1/batches \
  -H 'Idempotency-Key: upload-2026-12-08-001' -H 'Content-Type: application/json' \
  -d '{"contacts":[
        {"name":"Jane Doe","company_domain":"https://www.Acme.com/about","email":"JANE.DOE@ACME.COM"},
        {"name":"  jane   doe ","company_domain":"acme.com","email":"jane.doe@acme.com"},
        {"name":"Bob","company_domain":"not a domain"}]}'
# 202 {"batch_id":"…","replayed":false,"received":3,"unique":1,"new":1,
#      "rejected":[{"index":2,"error":"company_domain is invalid"}],"contact_ids":["…","…",null]}
# The same request again returns 200, "replayed":true, "new":0.
# The same key with a different body returns 422.
```

`GET /v1/contacts/{id}` returns the input, status (`pending → enriching → enriched → synced`, or `dead`), the attempt
count, and the merged fields, each with `value`, `confidence` and `sources`.

## Delivery guarantees

**At-least-once delivery, exactly-once effects.**

1. **Ingest is idempotent.** Each row gets `idem_key = sha256(Idempotency-Key ‖ email ‖ lower(name) ‖ canonical domain ‖
   LinkedIn URL)` behind a unique index. The batch and its rows are inserted in one transaction with
   `ON CONFLICT DO NOTHING`, and `RETURNING` gives exactly the rows that still need work. A replay inserts nothing and
   enqueues nothing. A re-used key with a different body is rejected (stored request hash).
2. **Publish is after commit, and a sweeper closes the dual-write gap.** If the API dies between `COMMIT` and `XADD`,
   the row keeps `enqueued_at IS NULL` and the sweeper (one leader, via a Postgres advisory lock) republishes it. If a
   message is lost inside Redis (AOF `everysec` can drop about 1 s), the sweeper republishes unfinished rows, but only
   when the stream is fully drained. A row that is merely waiting in a deep backlog is never swept.
3. **Claims are leased.** A worker claims a row with
   `UPDATE … SET status='enriching', attempts=attempts+1 WHERE status='pending' OR (status='enriching' AND updated_at < now()-lease)`.
   A redelivered copy cannot enrich a row another worker holds. If that worker crashed, the lease expires and the copy
   takes over.
4. **The result write is conditional** (`WHERE status='enriching'`), so the loser of any race writes nothing.
5. **The ack comes last.** A crash after the write and before `XACK` means redelivery, which then finds the row finished
   and acks it as a `dedup_skip`. The workers simulate this on purpose (`CHAOS_SKIP_ACK=0.01`): baseline 544 redeliveries → 542 no-op skips; chaos 497 redeliveries → 493 no-op skips; outage 546 redeliveries → 546 no-op skips. The skip counts come from Prometheus and can differ by a few because of scrape timing. The SQL duplicate check is exact: 0 in every run.
6. **CRM sync is idempotent on the external id** (the contact UUID). A batch that succeeds at the CRM but whose
   `MarkSynced` fails is replayed as an *update*, never a second record.

**Max attempts → DLQ.** A job that fails 5 times (every vendor failed every retry) is marked `dead` and copied to
`enrich:jobs:dlq` with the reason.

## Failure modes and how they are handled

| Failure | Handling |
|---|---|
| Vendor 5xx / timeout | Up to 3 tries per vendor with full-jitter exponential backoff (50 ms base, 2 s cap), then fall through to the next vendor |
| Vendor 429 | Retry-After respected. Counted as a breaker *success*, because the vendor is protecting itself, not failing. The client-side token bucket keeps us under quota |
| Vendor hard down | Sliding-window breaker (70% failures over the last 100 calls, min 50) opens for 5 s and lets 2 half-open probes through. Calls fail fast and the waterfall moves on |
| Every vendor fails | Job left unacked. XAUTOCLAIM redelivers it after 15 s (the retry delay). After 5 attempts it goes to the DLQ |
| Worker crash / SIGKILL | Unacked messages stay in the PEL. Peers XAUTOCLAIM them after 15 s, and the lease (12 s) has expired by then |
| SIGTERM / deploy | Stop reading, finish in-flight jobs (bounded by job timeout), exit. Whatever is unfinished is reclaimed |
| API crash after commit | Sweeper republishes rows with `enqueued_at IS NULL` |
| Redis message loss | Sweeper republishes unfinished rows once the stream is drained |
| Burst larger than capacity | Workers pull only as many messages as they have free slots, so the backlog sits in Redis and memory stays flat. The API returns 429 + Retry-After above `MAX_BACKLOG` |
| CRM 5xx / 429 | Lease released with backoff and the batch retried. Upserts are idempotent |
| Concurrent identical uploads | Unique index serializes them. The second sees the first's batch (fresh-snapshot re-read) |

## Benchmarks

`make load` / `make load-chaos` / `make load-outage`: 50 batches × 1,000 rows (2% re-spelled duplicates such as
`"  JANE DOE "` / `https://www.acme.com/about`, 0.5% invalid rows), sent by 8 k6 VUs as fast as the API accepts them.
Then 20% of the batches are replayed with the same Idempotency-Key. Two worker replicas × 192 concurrent jobs.
Client-side vendor quotas: A 700 rps, B 550 rps, C 450 rps per worker. Mock vendor latency: A ~35 ms, B ~60 ms, C ~90 ms
median, plus an exponential tail.

Raw: [`results/baseline.json`](results/baseline.json), [`results/chaos.json`](results/chaos.json), [`results/outage.json`](results/outage.json). Each includes the time series, k6 summary and a sample contact.

**How to read these.** The whole data set lands in about 3 seconds, so "accept → CRM" is mostly time spent waiting in the
backlog, and its p95 is roughly the time to drain 50k contacts. Per-contact cost is the worker processing latency.
Baseline throughput is bounded by concurrency: Little's law gives 384 in-flight / ~0.38 s per job ≈ 1,000/s. More slots,
up to the vendor quotas, would raise it. Under chaos, each failed call costs a backoff sleep and pushes more contacts
down the waterfall to slower vendors.

### What the chaos run caught

The first chaos runs looked fine on the summary line (0 duplicates, 0 DLQ), but throughput collapsed from ~740/s to
~40/s about 55 s in, and a 4-minute tail followed. Four real bugs were behind it, each fixed in its own commit
([`results/history/`](results/history/) keeps the run from before fixes 1 and 2):

1. **Ephemeral-port exhaustion.** The vendor client closed 5xx/429 response bodies without reading them, so Go
   discarded the keep-alive connection. At a 30% error rate the workers opened hundreds of new TCP connections per
   second and ran out of ports (TIME_WAIT) after ~55 s. The resulting connection errors tripped all three vendor
   breakers on both workers at the same moment. Fix: drain the body before closing it.
2. **Reclaim never followed the XAUTOCLAIM cursor.** Every scan restarted at `0-0`, and XAUTOCLAIM only examines about
   10×COUNT entries per call. With in-flight entries at the head of the pending list, scans came back nearly empty
   while ~12k parked jobs waited. Recovery was capped at ~40 jobs/s. Fix: follow the cursor, and keep scanning until it
   wraps before blocking on new messages.
3. **The breaker was too twitchy.** At 60% of 50 calls (min 20), a steady 30% random error rate tripped it a few times
   a minute. It is now 70% of 100 (min 50), and a unit test checks that it ignores 30% noise and trips within ~60
   calls of a real outage.
4. **The sweeper re-enqueued rows that were only waiting in the backlog** ("pending for over 2 minutes"), so 12.5k
   contacts were enriched twice. The results were still written once thanks to the conditional write, but vendors were
   paid twice. Fix: claim leases, plus sweeping only when the stream is drained.

The Grafana dashboard (`deploy/grafana/dashboards/enrich.json`, provisioned automatically) during the runs:

![grafana](docs/grafana.png)

## Run it

```bash
make up            # build + start Postgres, Redis, API, 2 workers, mock vendors, mock CRM, Prometheus, Grafana, Jaeger
make load          # 50k rows, baseline         -> results/baseline.json
make load-chaos    # 50k rows, 30% vendor 5xx   -> results/chaos.json
make load-outage   # 50k rows, vendor A down    -> results/outage.json
make test          # unit tests (-race)
make integration-docker   # full pipeline vs real Postgres/Redis, 30% vendor errors, 20% skipped acks, replay
```

- API http://localhost:8080 · Grafana http://localhost:3000 (dashboard "Enrich Pipeline") · Jaeger http://localhost:16686
  · Prometheus http://localhost:9090
- Traces follow a row from `POST /v1/batches` through the stream (W3C `traceparent` stored in the message) into
  `enrich.job` and each `vendor.*` call. Sampling is 5% under load (`OTEL_SAMPLE_RATIO`).
- Chrome extension: `chrome://extensions` → Developer mode → Load unpacked → `extension/`. Open a LinkedIn profile,
  enter the company domain, and click Enrich. It reads only the tab's title and URL.
- Showcase site: `cd web && npm ci && npm run build` → `web/dist/`.

## Schema and indexing

```sql
contacts (id uuid PK /* UUIDv7 */, batch_id, idem_key, input_*, status, attempts, result jsonb, confidence, providers text[],
          created_at, enqueued_at, updated_at, processing_ms, enriched_at, synced_at, sync_lease_until, sync_attempts)
UNIQUE (idem_key)                                   -- idempotency
(batch_id, status)                                  -- GET /v1/batches/{id}: index-only aggregate
(updated_at) WHERE status IN ('pending','enriching') -- sweeper; tiny because finished rows leave it
(enriched_at) WHERE status = 'enriched'             -- CRM sync queue, read with FOR UPDATE SKIP LOCKED
```

UUIDv7 keys are time-ordered, so 50k-row bulk inserts append to the right edge of the primary-key B-tree instead of
splitting random pages. Batch rows go in with a single `INSERT … SELECT FROM unnest($arrays)`: one round trip for
10k rows.

## Trade-offs

- **Redis Streams vs Postgres `SKIP LOCKED` for jobs.** Streams give consumer groups, a pending list and XAUTOCLAIM
  without polling, and keep a high-churn queue off the primary database. The price is a dual write, which the
  sweeper closes. A Postgres-only queue would be simpler and transactional, and is a good choice below a few hundred
  jobs/s. This repo uses `SKIP LOCKED` where the table already *is* the queue: CRM sync.
- **Retry by redelivery instead of a delay queue.** A failed job stays in the PEL, and XAUTOCLAIM's min-idle is the
  retry delay. This is simple, and a crash and a failure are the same code path. The downside is a fixed delay (15 s)
  rather than exponential backoff at the job level. Per-call backoff happens inside the job.
- **Waterfall vs fan-out.** Calling all vendors in parallel would cut latency but pay every vendor for every
  contact. The waterfall stops as soon as email, phone and title reach 0.85 confidence. In the baseline run
  vendor B was reached for 86% of contacts and vendor C for 86%. Under chaos: B 82%, C 82%.
- **Leases vs long transactions.** No lock is held across a vendor or CRM HTTP call. Leases expire on their own.
- **Merge model.** Noisy-OR over vendor trust weights, penalized by the strongest dissenting value. It is simple and
  explainable per field. A learned model would need labelled ground truth.

## What changes at 100× (≈100k contacts/s)

- **Partition the stream** by tenant or hash (`enrich:jobs:{0..N}`) with a fair scheduler, so one 10M-row customer can't
  starve everyone else. Use Kafka if replay or retention becomes a requirement.
- **Replace the sweeper with a CDC outbox** (logical replication / Debezium) so publishing is driven by the WAL.
- **Partition `contacts` by `created_at`** (daily), keep hot partitions small, archive old ones, and move the sync
  queue to its own table to cut index churn on the main one.
- **Cache vendor answers** by person key with TTLs: the same person shows up across customers, and that saves vendor spend.
- **Global, not per-worker, rate limits** (Redis GCRA or a quota service) once there are dozens of workers.
- **Autoscale workers on queue lag** (KEDA on `enrich_queue_backlog`), and use PgBouncer in transaction mode in front
  of Postgres.
- **Job-level exponential retry** via a delayed sorted set or per-attempt streams instead of a fixed redelivery delay.

## Testing

- Unit: normalization (E.164, domains, emails, LinkedIn), merge and confidence, waterfall stop and fallback, backoff
  bounds, breaker state machine, vendor client retry, 429 and breaker behaviour, idempotency keys, API row validation.
- Integration (`-tags integration`, real Postgres + Redis, also in CI): two competing consumers, 30% vendor 5xx, 20%
  deliberately skipped acks, a flaky CRM, and a replayed batch. Asserts rows = unique inputs, 0 duplicates, CRM
  creates = records = synced, 0 contacts claimed twice without a failure.
- CI: golangci-lint, `go test -race`, integration test with service containers, Docker build.
