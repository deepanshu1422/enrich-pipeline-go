import './style.css';
import archSvg from './architecture.svg?raw';
const data = import.meta.glob('./data/*.json', { eager: true, import: 'default' });
const baseline = data['./data/baseline.json'];
const chaos = data['./data/chaos.json'];
const outage = data['./data/outage.json'];

const runs = [
  { key: 'baseline', label: 'Baseline (2% vendor 5xx, 1% 429)', short: 'Baseline', color: 'var(--series-1)', d: baseline },
  { key: 'chaos', label: 'Chaos (30% 5xx + 5% 429 on every vendor)', short: 'Chaos: 30% errors', color: 'var(--series-2)', d: chaos },
  { key: 'outage', label: 'Vendor A hard down (100% 5xx)', short: 'Vendor A down', color: 'var(--series-3)', d: outage },
].filter((r) => r.d);

const fmt = (n, dp = 0) => (n == null || Number.isNaN(n) ? '–' : Number(n).toLocaleString('en-US', { maximumFractionDigits: dp, minimumFractionDigits: dp }));
const esc = (s) => String(s).replace(/[&<>]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' })[c]);

const b = baseline, c = chaos;
const sum = (o) => Object.values(o || {}).reduce((a, x) => a + x, 0);

document.querySelector('#app').innerHTML = `
<header class="hero wrap">
  <div class="eyebrow">Go · Redis Streams · PostgreSQL · OpenTelemetry</div>
  <h1>Enrich Pipeline</h1>
  <p class="lede">A contact-enrichment backend: accept batches of up to 10k contacts, enrich each one through a waterfall of three
  unreliable data vendors, merge fields with confidence scores, and upsert the result into a CRM. It is built to survive
  retries, crashes and vendor outages without doing work twice. Every number below comes from a real run.</p>
  <div class="tiles">
    <div class="tile"><div class="k">Throughput, 50k-row burst</div><div class="v">${fmt(b.throughput.enriched_per_sec)}<small>contacts/s</small></div><div class="n">${fmt(b.counts.contacts_rows)} unique contacts to CRM in ${fmt(b.throughput.wall_seconds_to_crm)} s</div></div>
    <div class="tile"><div class="k">Worker p95 per contact</div><div class="v">${fmt(b.latency_seconds.worker_processing.p95 * 1000)}<small>ms</small></div><div class="n">up to 3 vendor calls + merge + write · ${fmt(c.latency_seconds.worker_processing.p95 * 1000)} ms under chaos</div></div>
    <div class="tile"><div class="k">Duplicate rows / CRM records</div><div class="v">${fmt(b.idempotency.duplicate_rows_sql + c.idempotency.duplicate_rows_sql)} / ${fmt(b.idempotency.crm_duplicate_records + c.idempotency.crm_duplicate_records)}</div><div class="n">across both runs, with replays and redeliveries</div></div>
    <div class="tile"><div class="k">Dead-lettered under 30% vendor errors</div><div class="v">${fmt(c.reliability.dlq_length)}<small>of ${fmt(c.counts.contacts_rows)}</small></div><div class="n">${fmt(c.reliability.provider_errors)} vendor errors absorbed by retries + fallback</div></div>
  </div>
  <nav class="toc">
    <a href="#architecture">Architecture</a><a href="#load">Load test</a><a href="#grafana">Dashboard</a><a href="#chaos">Chaos</a>
    <a href="#caught">Bugs found</a><a href="#idempotency">Idempotency proof</a><a href="#sample">Sample in/out</a><a href="#decisions">Design decisions</a>
  </nav>
</header>

<main>
<section id="architecture"><div class="wrap">
  <h2>Architecture</h2>
  <p class="sub">Postgres is the source of truth and Redis Streams is the delivery mechanism. Every step that a retry can repeat
  is a conditional write, so at-least-once delivery produces exactly-once results.</p>
  <div class="arch">${archSvg}</div>
</div></section>

<section id="load"><div class="wrap">
  <h2>Load test: 50,000 rows, submitted as fast as k6 can send them</h2>
  <p class="sub">50 batches of 1,000 rows (2% re-spelled duplicates, 0.5% invalid rows), then 20% of the batches replayed with
  the same <code class="inline">Idempotency-Key</code>. The backlog builds in the first
  seconds and two worker replicas drain it at a steady rate. This ran in Docker on one Apple-silicon Mac mini (6 vCPU, 8 GB for the whole stack).</p>
  <div class="grid2">
    <div class="card"><h3>Contacts enriched per second</h3><div class="chart" id="ch-thr"></div></div>
    <div class="card"><h3>Queue backlog (stream entries)</h3><div class="chart" id="ch-backlog"></div></div>
  </div>
  <div class="card" style="margin-top:16px">
    <div class="tablewrap"><table class="cmp" id="cmp"></table></div>
    <p class="note">Accept-to-CRM latency counts the time a row waits in the backlog. With all 50k rows arriving inside ~3 s, it measures how fast the backlog drains, not per-request latency. That is what the worker p50/p95/p99 rows are for.</p>
  </div>
</div></section>

<section id="grafana"><div class="wrap">
  <h2>The Grafana dashboard during the three runs</h2>
  <p class="sub">Provisioned with the stack: throughput, queue lag, end-to-end and worker latency percentiles, vendor latency and error rate, retries, DLQ, waterfall reach, breaker state, idempotency counters, CRM sync and API latency. The three humps are baseline, chaos and the vendor A outage. In the third, the circuit-state panel shows vendor A's breaker open.</p>
  <a href="/grafana.png" target="_blank" rel="noopener"><img src="/grafana.png" alt="Grafana dashboard covering the baseline, chaos and outage runs" style="width:100%;height:auto;border-radius:12px;border:1px solid var(--line);display:block"></a>
</div></section>

<section id="chaos"><div class="wrap">
  <h2>Chaos: every vendor fails 30% of calls</h2>
  <p class="sub">Vendor error rates were raised at runtime through the mock's admin endpoint. The workers also skip 1% of acks on
  purpose, to simulate a crash between the database write and <code class="inline">XACK</code>.</p>
  <div class="grid2">
    <div class="card"><h3>Vendor retries per second</h3><div class="chart" id="ch-retries"></div></div>
    <div class="card"><h3>How the failures were absorbed</h3>
      <div class="kv">
        <span>Vendor calls</span><span>${fmt(c.reliability.provider_requests)}</span>
        <span>5xx / timeouts returned by vendors</span><span>${fmt(c.reliability.provider_errors)}</span>
        <span>429 rate limits</span><span>${fmt(c.reliability.provider_429s)}</span>
        <span>Retries (full-jitter backoff)</span><span>${fmt(c.reliability.provider_retries)}</span>
        <span>Calls skipped by an open breaker</span><span>${fmt(c.reliability.circuit_open_rejects)}</span>
        <span>Jobs re-queued (every vendor failed)</span><span>${fmt(c.reliability.job_retries)}</span>
        <span>Contacts needing more than 1 attempt</span><span>${fmt(c.reliability.contacts_multi_attempt_pct, 1)}%</span>
        <span>Dead-lettered</span><span>${fmt(c.reliability.dlq_length)}</span>
      </div>
      <p>Throughput falls from ${fmt(b.throughput.enriched_per_sec)} to ${fmt(c.throughput.enriched_per_sec)} contacts/s because each failed call costs a backoff sleep and more contacts fall through to slower vendors (waterfall reach below). No contact was lost, duplicated or dead-lettered.</p>
    </div>
  </div>
  <div class="card" style="margin-top:16px"><h3>Waterfall reach: how often each vendor was called</h3>
    <div class="tablewrap"><table class="cmp" id="wf"></table></div>
    <p class="note">Vendors are called in order A → B → C and the waterfall stops when email, phone and title all reach 0.85 confidence. Under chaos, a failed A call pushes the contact on to B and C. More than 1.00 per contact means some contacts went through the waterfall again after a re-queue.</p>
  </div>
  ${outage ? `<div class="card" style="margin-top:16px"><h3>Vendor A hard down: the circuit breaker at work</h3>
    <div class="kv">
      <span>Calls to vendor A that failed (5xx)</span><span>${fmt(outage.reliability.provider_errors)}</span>
      <span>Calls to vendor A skipped by the open breaker</span><span>${fmt(outage.reliability.circuit_open_rejects)}</span>
      <span>Throughput (vs ${fmt(b.throughput.enriched_per_sec)} baseline)</span><span>${fmt(outage.throughput.enriched_per_sec)} /s</span>
      <span>Worker p95</span><span>${fmt(outage.latency_seconds.worker_processing.p95 * 1000)} ms</span>
      <span>Dead-lettered</span><span>${fmt(outage.reliability.dlq_length)}</span>
    </div>
    <p>With the breaker open, a contact skips vendor A in microseconds instead of spending three timed-out retries on it, and B and C take over. Half-open probes every 5 s would close the breaker as soon as A recovered.</p>
  </div>` : ''}
</div></section>

<section id="caught"><div class="wrap">
  <h2>What the chaos run caught</h2>
  <p class="sub">The first chaos runs passed the correctness checks (0 duplicates, 0 dead-lettered), but throughput fell from about 740/s to about 40/s some 55 s in, followed by a 4-minute tail. Four bugs were behind it, and each one is fixed in its own commit.</p>
  <div class="grid2">
    <div class="card"><h3>1 · Ephemeral-port exhaustion</h3><p>5xx and 429 bodies were closed unread, so every error dropped its keep-alive connection. At 30% errors the workers ran out of ports after ~55 s, and the connection errors tripped every breaker at once. Fix: drain the body before closing it.</p></div>
    <div class="card"><h3>2 · XAUTOCLAIM cursor ignored</h3><p>Every reclaim scan restarted at 0-0 and only examined ~10×COUNT entries, which kept re-scanning in-flight jobs while 12k parked jobs waited. Recovery was capped at ~40/s. Fix: follow the cursor until the scan wraps.</p></div>
    <div class="card"><h3>3 · Twitchy circuit breaker</h3><p>At 60% of 50 calls, 30% random noise tripped it a few times a minute. It is now 70% of 100, with a test that it ignores the noise and still trips within ~60 calls of a real outage.</p></div>
    <div class="card"><h3>4 · Sweeper re-enqueued queued rows</h3><p>A "pending > 2 min" rule republished 12.5k rows that were only waiting in the backlog. The results were still written once, but vendors were paid twice. Fix: claim leases, and sweep only once the stream is drained.</p></div>
  </div>
</div></section>

<section id="idempotency"><div class="wrap">
  <h2>Idempotency proof</h2>
  <p class="sub">The load test resends batches, the API sees re-spelled duplicates inside a batch, and workers get redelivered
  messages. After each run, this query counts duplicate contacts, by key and by normalized input:</p>
  <div class="proof">
    <pre>${esc(b.idempotency.duplicate_check_query.replace(/\t/g, ''))}</pre>
    <div class="card">
      <div class="zero">${fmt(b.idempotency.duplicate_rows_sql + c.idempotency.duplicate_rows_sql)}</div>
      <p style="margin-top:8px">duplicate rows across both runs</p>
      <div class="kv">
        <span>Duplicate rows rejected at the API</span><span>${fmt(b.idempotency.api_duplicate_rows + c.idempotency.api_duplicate_rows)}</span>
        <span>Messages redelivered (XAUTOCLAIM)</span><span>${fmt(b.idempotency.redeliveries + c.idempotency.redeliveries)}</span>
        <span>…that turned into no-op skips</span><span>${fmt(b.idempotency.dedup_skips + c.idempotency.dedup_skips)}</span>
        <span>CRM records / creates (chaos run)</span><span>${fmt(c.idempotency.crm_records)} / ${fmt(c.idempotency.crm_creates)}</span>
        <span>CRM upserts replayed as updates</span><span>${fmt(c.idempotency.crm_updates)}</span>
      </div>
    </div>
  </div>
  <p class="note">Row key = sha256(Idempotency-Key ‖ email ‖ lower(name) ‖ canonical domain ‖ LinkedIn URL), behind a unique index. Workers claim a row with a lease and write the result only <code class="inline">WHERE status = 'enriching'</code>. The CRM upsert is keyed on the contact UUID, so a replayed batch becomes an update, never a second record.</p>
</div></section>

<section id="sample"><div class="wrap">
  <h2>Sample batch: in and out</h2>
  <p class="sub">Two rows describe the same person in different spellings, and one row is invalid. The API stores one contact and rejects the bad row.</p>
  <div class="grid2">
    <div><div class="tabs" role="tablist"><button role="tab" aria-selected="true" data-t="req">POST /v1/batches</button><button role="tab" aria-selected="false" data-t="res">202 response</button></div>
      <pre id="io"></pre></div>
    <div><div class="tabs"><button aria-selected="true" disabled>GET /v1/contacts/{id}</button></div><pre id="contact"></pre></div>
  </div>
</div></section>

<section id="decisions"><div class="wrap">
  <h2>Design decisions and trade-offs</h2>
  <div class="grid2">
    <div class="card"><ul class="decisions">
      <li><b>Redis Streams over Postgres SKIP LOCKED for jobs</b>Consumer groups give fan-out, a pending list and XAUTOCLAIM without polling, and keep the hot path's queue churn off the primary database. The cost is a dual write. A sweeper closes that gap: it republishes rows that were never enqueued, and, only once the stream is fully drained, rows that are still unfinished.</li>
      <li><b>SKIP LOCKED where the table is already the queue</b>CRM sync reads "enriched, not synced" rows straight from Postgres with leases and <code class="inline">FOR UPDATE SKIP LOCKED</code>. No second queue, no lock held across the HTTP call.</li>
      <li><b>Backpressure by pulling, not buffering</b>A worker reads only as many messages as it has free slots, so the backlog waits in Redis and memory stays flat. The API returns 429 when the backlog passes a limit.</li>
      <li><b>Leases, not just status flags</b>A redelivered copy cannot claim a row that another worker is processing. If that worker crashed, the lease expires and the copy takes over.</li>
    </ul></div>
    <div class="card"><ul class="decisions">
      <li><b>Per-vendor token bucket + breaker + full-jitter retries</b>The token bucket keeps us under each vendor's quota. A 429 slows the client down but does not trip the breaker, because the vendor is protecting itself, not failing. A vendor that is down costs one probe per cooldown instead of a full retry budget on every request.</li>
      <li><b>Field-level merge with noisy-OR confidence</b>Values are normalized before comparison (E.164 phones, lowercase emails, canonical domains), so agreement between vendors raises confidence and disagreement lowers it.</li>
      <li><b>UUIDv7 primary keys</b>Time-ordered keys append to the right edge of the B-tree, so bulk inserts avoid random page splits.</li>
      <li><b>At 100× scale</b>Partition contacts by batch time, move to a sharded stream per tenant, keep per-tenant fairness in the scheduler, cache vendor answers by person key, and replace the sweeper with a CDC outbox (Debezium or logical replication).</li>
    </ul></div>
  </div>
</div></section>
</main>

<footer><div class="wrap">Built by Deepanshu Udhwani · <a href="https://github.com/deepanshu1422">github.com/deepanshu1422</a></div></footer>
`;

// ---------- comparison tables ----------
const rows = [
  ['Unique contacts → CRM', (r) => fmt(r.counts.synced)],
  ['Wall time to last CRM upsert', (r) => fmt(r.throughput.wall_seconds_to_crm, 1) + ' s'],
  ['Throughput (enriched/s)', (r) => fmt(r.throughput.enriched_per_sec)],
  ['Worker processing p50 / p95 / p99', (r) => ['p50', 'p95', 'p99'].map((k) => fmt(r.latency_seconds.worker_processing[k] * 1000)).join(' / ') + ' ms'],
  ['Accept → CRM p50 / p95 / p99 (incl. backlog wait)', (r) => ['p50', 'p95', 'p99'].map((k) => fmt(r.latency_seconds.accept_to_crm[k], 1)).join(' / ') + ' s'],
  ['API p95 per 1,000-row POST (incl. replays)', (r) => { const m = r.k6?.['http_req_duration{name:submit}'] || r.k6?.http_req_duration; return m ? fmt(m['p(95)']) + ' ms' : '–'; }],
  ['Avg confidence (email+phone+title)', (r) => fmt(r.quality.avg_confidence, 2)],
  ['Fill rate: email / phone / title', (r) => `${fmt(r.quality.fill_email_pct)}% / ${fmt(r.quality.fill_phone_pct)}% / ${fmt(r.quality.fill_title_pct)}%`],
  ['Dead-lettered', (r) => fmt(r.reliability.dlq_length)],
  ['Duplicate rows (SQL)', (r) => fmt(r.idempotency.duplicate_rows_sql)],
];
const head = `<thead><tr><th></th>${runs.map((r) => `<th><span class="sw" style="background:${r.color}"></span>${r.short}</th>`).join('')}</tr></thead>`;
document.querySelector('#cmp').innerHTML = head + '<tbody>' + rows.map(([k, f]) => `<tr><td>${k}</td>${runs.map((r) => `<td>${f(r.d)}</td>`).join('')}</tr>`).join('') + '</tbody>';
document.querySelector('#wf').innerHTML = head + '<tbody>' + ['a', 'b', 'c'].map((v) => `<tr><td>Vendor ${v.toUpperCase()}</td>${runs.map((r) => `<td>${fmt(r.d.waterfall_calls[v])} <span style="color:var(--faint)">(${fmt(r.d.waterfall_calls[v] / r.d.counts.contacts_rows, 2)} per contact)</span></td>`).join('')}</tr>`).join('') + '</tbody>';

// ---------- line charts ----------
function lineChart(el, series, { unit = '', dp = 0 } = {}) {
  const W = 480, H = 230, m = { l: 48, r: 12, t: 10, b: 28 };
  const all = series.flatMap((s) => s.points);
  const xMax = Math.max(...all.map((p) => p.t), 1);
  const yMaxRaw = Math.max(...all.map((p) => p.v), 1);
  const step = niceStep(yMaxRaw / 4);
  const yMax = Math.ceil(yMaxRaw / step) * step;
  const x = (t) => m.l + (t / xMax) * (W - m.l - m.r);
  const y = (v) => H - m.b - (v / yMax) * (H - m.t - m.b);
  const xStep = niceStep(xMax / 5);
  let g = '';
  for (let v = 0; v <= yMax + 1e-9; v += step) g += `<line class="${v === 0 ? 'baseline' : 'gridline'}" x1="${m.l}" x2="${W - m.r}" y1="${y(v)}" y2="${y(v)}"/><text x="${m.l - 6}" y="${y(v) + 4}" text-anchor="end">${fmt(v, step < 1 ? 1 : 0)}</text>`;
  for (let t = 0; t <= xMax + 1e-9; t += xStep) g += `<text x="${x(t)}" y="${H - 8}" text-anchor="middle">${fmt(t)}s</text>`;
  const paths = series.map((s) => `<path d="${s.points.map((p, i) => `${i ? 'L' : 'M'}${x(p.t).toFixed(1)},${y(p.v).toFixed(1)}`).join('')}" fill="none" stroke="${s.color}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>`).join('');
  el.innerHTML = `<div class="legend">${series.map((s) => `<span><i style="background:${s.color}"></i>${s.name}</span>`).join('')}</div>
    <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${series.map((s) => s.name).join(' vs ')}"><g class="axis">${g}</g>${paths}
    <line class="hair" y1="${m.t}" y2="${H - m.b}" x1="-10" x2="-10"/>${series.map(() => `<circle r="4" cx="-10" cy="-10" stroke="var(--surface)" stroke-width="2"/>`).join('')}
    <rect x="${m.l}" y="${m.t}" width="${W - m.l - m.r}" height="${H - m.t - m.b}" fill="transparent"/></svg><div class="tip"></div>`;
  const svg = el.querySelector('svg'), hair = el.querySelector('.hair'), tip = el.querySelector('.tip');
  const dots = [...el.querySelectorAll('circle')];
  dots.forEach((d, i) => d.setAttribute('fill', series[i].color));
  const move = (ev) => {
    const r = svg.getBoundingClientRect();
    const px = ((ev.clientX - r.left) / r.width) * W;
    const t = Math.max(0, Math.min(xMax, ((px - m.l) / (W - m.l - m.r)) * xMax));
    hair.setAttribute('x1', x(t)); hair.setAttribute('x2', x(t));
    const lines = series.map((s, i) => {
      if (!s.points.length) return '';
      const p = s.points.reduce((a, q) => (Math.abs(q.t - t) < Math.abs(a.t - t) ? q : a));
      const beyond = t > s.points[s.points.length - 1].t + 5;
      dots[i].setAttribute('cx', beyond ? -10 : x(p.t)); dots[i].setAttribute('cy', beyond ? -10 : y(p.v));
      return beyond ? '' : `<div><span class="sw" style="background:${s.color}"></span>${s.name}: <b>${fmt(p.v, dp)}</b>${unit}</div>`;
    }).join('');
    tip.innerHTML = `<div style="color:var(--muted)">t = ${fmt(t)} s</div>${lines}`;
    tip.style.opacity = 1;
    const left = ((x(t) / W) * r.width);
    tip.style.left = Math.min(left + 12, r.width - tip.offsetWidth) + 'px';
    tip.style.top = '28px';
  };
  svg.addEventListener('pointermove', move);
  svg.addEventListener('pointerleave', () => { tip.style.opacity = 0; hair.setAttribute('x1', -10); hair.setAttribute('x2', -10); dots.forEach((d) => d.setAttribute('cx', -10)); });
}
function niceStep(raw) {
  const p = Math.pow(10, Math.floor(Math.log10(raw || 1)));
  const n = raw / p;
  return (n <= 1 ? 1 : n <= 2 ? 2 : n <= 5 ? 5 : 10) * p;
}
// trim the idle tail after the backlog is gone so both runs share a readable x range
function trim(points) {
  let last = points.length - 1;
  while (last > 0 && points[last].v === 0) last--;
  return points.slice(0, Math.min(points.length, last + 3));
}
const ser = (k) => runs.map((r) => ({ name: r.short, color: r.color, points: trim(r.d.series[k]?.total || []) }));
lineChart(document.querySelector('#ch-thr'), ser('enriched_per_sec'), { unit: '/s' });
lineChart(document.querySelector('#ch-backlog'), ser('backlog'));
lineChart(document.querySelector('#ch-retries'), ser('retries_per_sec'), { unit: '/s' });

// ---------- sample I/O ----------
const sampleReq = { contacts: [
  { name: 'Jane Doe', company_domain: 'https://www.Acme.com/about', email: 'JANE.DOE@ACME.COM' },
  { name: '  jane   doe ', company_domain: 'acme.com', email: 'jane.doe@acme.com' },
  { name: 'Bob', company_domain: 'not a domain' },
] };
const sampleRes = {
  batch_id: '01a25592-3d8e-7b72-a5ba-c4051ab3f312', replayed: false, received: 3, unique: 1, new: 1,
  rejected: [{ index: 2, error: 'company_domain is invalid' }],
  contact_ids: ['01a25592-3d90-70e4-9b65-a93b67a851f4', '01a25592-3d90-70e4-9b65-a93b67a851f4', null],
};
const io = document.querySelector('#io');
const show = (t) => { io.textContent = JSON.stringify(t === 'req' ? sampleReq : sampleRes, null, 2); };
document.querySelectorAll('[data-t]').forEach((btn) => btn.addEventListener('click', () => {
  document.querySelectorAll('[data-t]').forEach((x) => x.setAttribute('aria-selected', String(x === btn)));
  show(btn.dataset.t);
}));
show('req');
const sc = c.sample_contact || b.sample_contact;
document.querySelector('#contact').textContent = JSON.stringify(sc, null, 2);
