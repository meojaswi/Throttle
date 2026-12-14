// Load scenarios for Throttle. Pick one with SCENARIO:
//
//   docker compose run --rm -e SCENARIO=accuracy   k6
//   docker compose run --rm -e SCENARIO=overhead   k6
//   docker compose run --rm -e SCENARIO=throughput k6
//   sh deploy/k6/resilience.sh        # resilience needs Redis stopped mid-run
//   sh deploy/k6/failover.sh          # failover needs Redis killed or frozen mid-run
//
// The client key is the X-Forwarded-For value: k6 runs inside the compose
// network, which the servers trust as a proxy.
import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://nginx';
const SCENARIO = __ENV.SCENARIO || 'accuracy';
const RATE = Number(__ENV.RATE || 100); // must match the servers' RATE
const BURST = Number(__ENV.BURST || 100); // must match the servers' BURST

const OFFERED = 500; // req/s offered to one key: 5x the limit, and above 3x for the outage
const SECONDS = 60;
// Resilience measuring windows, in seconds since the start. resilience.sh
// stops Redis at about 20s and restarts it at about 40s; the gaps between the
// windows absorb container start-up and the burst at the beginning.
const PHASES = { before: [5, 18], during: [25, 38], after: [45, 58] };

const allowed = new Counter('allowed');
const limited = new Counter('limited');
const serverErrors = new Counter('server_errors');
const phaseAllowed = {
  before: new Counter('allowed_before'),
  during: new Counter('allowed_during'),
  after: new Counter('allowed_after'),
};
const helloMs = new Trend('hello_ms', true);
const healthzMs = new Trend('healthz_ms', true);

const arrival = (rate, duration, exec, startTime = '0s') => ({
  executor: 'constant-arrival-rate',
  rate, timeUnit: '1s', duration, exec, startTime,
  preAllocatedVUs: 200, maxVUs: 1000,
});

const scenarios = {
  accuracy: { load: arrival(OFFERED, `${SECONDS}s`, 'oneKey') },
  resilience: { load: arrival(OFFERED, `${SECONDS}s`, 'oneKey') },
  overhead: {
    healthz: arrival(1000, '30s', 'healthz'),
    hello: arrival(1000, '30s', 'manyKeys', '35s'),
  },
  failover: { load: arrival(1000, __ENV.DURATION || '60s', 'manyKeys') },
  throughput: { load: { executor: 'constant-vus', vus: 100, duration: '30s', exec: 'manyKeys' } },
};
if (!scenarios[SCENARIO]) throw new Error(`unknown SCENARIO "${SCENARIO}"`);

export const options = {
  scenarios: scenarios[SCENARIO],
  discardResponseBodies: true,
  summaryTrendStats: ['med', 'p(99)', 'max'],
};

export function setup() {
  return { start: Date.now() };
}

function hello(key) {
  const res = http.get(`${BASE}/api/hello`, { headers: { 'X-Forwarded-For': key } });
  if (res.status === 200) allowed.add(1);
  else if (res.status === 429) limited.add(1);
  else serverErrors.add(1);
  return res;
}

// Every request uses the same client key, so they all share one limit.
export function oneKey(data) {
  const res = hello('198.18.0.1');
  const t = (Date.now() - data.start) / 1000;
  for (const [name, [from, to]] of Object.entries(PHASES)) {
    if (res.status === 200 && t >= from && t < to) phaseAllowed[name].add(1);
  }
}

// A random client key per request, so no key reaches its limit.
export function manyKeys() {
  const byte = () => Math.floor(Math.random() * 256);
  helloMs.add(hello(`198.18.${byte()}.${byte()}`).timings.duration);
}

export function healthz() {
  healthzMs.add(http.get(`${BASE}/healthz`).timings.duration);
}

export function handleSummary(data) {
  const m = data.metrics;
  const count = (name) => (m[name] ? m[name].values.count : 0);
  const stat = (name, s) => (m[name] ? m[name].values[s].toFixed(2) : 'n/a');
  const total = count('allowed') + count('limited') + count('server_errors');
  const lines = [
    `scenario:        ${SCENARIO}`,
    `requests:        ${total} (allowed ${count('allowed')}, limited ${count('limited')}, other ${count('server_errors')})`,
    `dropped by k6:   ${count('dropped_iterations')}`,
  ];

  if (SCENARIO === 'accuracy') {
    const expected = BURST + RATE * SECONDS;
    lines.push(
      `configured:      ${RATE} req/s, burst ${BURST}, offered ${OFFERED} req/s for ${SECONDS}s on one key`,
      `expected allowed: ${expected} (burst + rate x duration)`,
      `actual allowed:   ${count('allowed')}`,
      `deviation:        ${(((count('allowed') - expected) / expected) * 100).toFixed(2)}%`,
    );
  }
  if (SCENARIO === 'resilience') {
    for (const [name, [from, to]] of Object.entries(PHASES)) {
      const perSec = (count(`allowed_${name}`) / (to - from)).toFixed(1);
      lines.push(`allowed ${name.padEnd(7)} ${perSec} req/s (seconds ${from}-${to})`);
    }
    lines.push(`configured:      ${RATE} req/s shared by all instances, offered ${OFFERED} req/s on one key`);
  }
  if (SCENARIO === 'overhead') {
    lines.push(
      `/healthz (no limiter): p50 ${stat('healthz_ms', 'med')} ms, p99 ${stat('healthz_ms', 'p(99)')} ms`,
      `/api/hello (limiter):  p50 ${stat('hello_ms', 'med')} ms, p99 ${stat('hello_ms', 'p(99)')} ms`,
      'load:            1000 req/s on each route, 30s each, one after the other',
    );
  }
  if (SCENARIO === 'failover') {
    lines.push(`latency:         p50 ${stat('hello_ms', 'med')} ms, p99 ${stat('hello_ms', 'p(99)')} ms, max ${stat('hello_ms', 'max')} ms`);
  }
  if (SCENARIO === 'throughput') {
    lines.push(
      `throughput:      ${m.http_reqs.values.rate.toFixed(0)} req/s (100 virtual users, 30s)`,
      `rejected share:  ${((count('limited') / total) * 100).toFixed(2)}%`,
      `latency:         p50 ${stat('hello_ms', 'med')} ms, p99 ${stat('hello_ms', 'p(99)')} ms`,
    );
  }
  return { stdout: lines.join('\n') + '\n' };
}
