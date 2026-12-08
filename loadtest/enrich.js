// k6 load test: submit every generated batch once (Idempotency-Key per batch),
// then replay REPLAY_PCT of them with the same key, as a client retrying after
// a timeout would. Replays must return 200 with new=0.
import http from 'k6/http';
import { check } from 'k6';
import { SharedArray } from 'k6/data';
import { Counter } from 'k6/metrics';
import exec from 'k6/execution';

const manifest = JSON.parse(open('/loadtest/data/manifest.json'));
const RUN = __ENV.RUN || 'run';
const API = __ENV.API || 'http://localhost:8080';
const REPLAY_PCT = Number(__ENV.REPLAY_PCT || 20);
const replays = Math.floor((manifest.batches * REPLAY_PCT) / 100);

const bodies = new SharedArray('batches', () => {
  const out = [];
  for (let i = 0; i < manifest.batches; i++) {
    out.push(open(`/loadtest/data/batch_${String(i).padStart(3, '0')}.json`));
  }
  return out;
});

const newRows = new Counter('rows_new');
const replayRows = new Counter('rows_replayed_new');
const dupRows = new Counter('rows_duplicate');
const rejRows = new Counter('rows_rejected');

export const options = {
  scenarios: {
    submit: { executor: 'shared-iterations', vus: Number(__ENV.VUS || 8), iterations: manifest.batches + replays, maxDuration: '10m' },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    // thresholds on tagged sub-metrics make k6 export them separately
    'http_req_duration{name:submit}': ['p(95)<10000'],
    'http_req_duration{name:replay}': ['p(95)<10000'],
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const i = exec.scenario.iterationInTest; // global 0..N-1 across all VUs
  const isReplay = i >= manifest.batches;
  const b = isReplay ? (i - manifest.batches) * Math.floor(manifest.batches / Math.max(replays, 1)) : i;
  const res = http.post(`${API}/v1/batches`, bodies[b], {
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': `${RUN}-batch-${b}` },
    tags: { name: isReplay ? 'replay' : 'submit' },
    timeout: '60s',
  });
  const body = res.json();
  const rejected = (body.rejected || []).length;
  rejRows.add(rejected);
  dupRows.add((body.received || 0) - rejected - (body.new || 0));
  if (isReplay) {
    check(res, { 'replay is 200': (r) => r.status === 200, 'replay creates nothing': () => body.new === 0 });
    replayRows.add(body.new || 0);
  } else {
    check(res, { 'submit is 202': (r) => r.status === 202 || r.status === 200 });
    newRows.add(body.new || 0);
  }
}
