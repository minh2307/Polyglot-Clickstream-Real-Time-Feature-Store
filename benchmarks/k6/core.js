import http from 'k6/http';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const plan = JSON.parse(open('/fixture/plan.json'));
const profile = __ENV.PROFILE || 'slo';
const tier = profile.startsWith('streaming-') ? Number(profile.split('-')[1]) : 0;
const isMixed = profile === 'mixed' || tier > 0;
const mixedVus = tier ? tier * 0.8 : 8;
const batchVus = tier ? tier * 0.2 : 2;
const exactTrending = __ENV.EXACT_TRENDING === '1';
const duration = {
  single_ingest: new Trend('single_ingest_duration_ms', true),
  batch_ingest: new Trend('batch_ingest_duration_ms', true),
  trending: new Trend('serving_trending_duration_ms', true),
  user_features: new Trend('serving_user_feature_duration_ms', true),
  product_features: new Trend('serving_product_feature_duration_ms', true),
};
const failures = new Counter('server_errors');
function scenario(vus, iterations, handler) {
  return { executor: 'shared-iterations', vus, iterations, maxDuration: '75s', exec: handler };
}

export const options = {
  scenarios: isMixed ? {
    mixed: scenario(mixedVus, plan.mixed.length, 'mixed'),
    batch: scenario(batchVus, plan.batch.length, 'batch'),
  } : { batch100: scenario(2, plan.batch100.length, 'batch') },
  discardResponseBodies: false,
};

http.setResponseCallback(http.expectedStatuses(200, 202));
const base = 'http://ingestion-serving-api:8080';
const params = { headers: { 'Content-Type': 'application/json' }, timeout: `${plan.timeout_ms}ms` };

function emit(route, index, response, ok, accepted = []) {
  duration[route].add(response.timings.duration);
  failures.add(response.status >= 500 ? 1 : 0);
  check(response, { [route]: () => ok });
  console.log(JSON.stringify({ route, index, status: response.status, accepted }));
}

function waitForSlot(index, vus, slotMs) {
  const due = exec.scenario.startTime + index * slotMs / vus;
  const delay = due - Date.now();
  if (delay > 0) sleep(delay / 1000);
}

export function mixed() {
  const index = exec.scenario.iterationInTest;
  if (!tier) waitForSlot(index, mixedVus, plan.mixed_slot_ms);
  const event = plan.mixed[index];
  const response = http.post(`${base}/api/v1/events`, JSON.stringify(event), params);
  const accepted = response.status === 202 && response.json('status') === 'ACCEPTED' ? [event.event_id] : [];
  emit('single_ingest', index, response, accepted.length === 1, accepted);
  const routes = {
    trending: `/trending/products?limit=10${exactTrending ? '&precision=exact' : ''}`,
    user_features: `/features/users/${encodeURIComponent(plan.users[index % plan.users.length])}?as_of=${plan.anchor}`,
    product_features: `/features/products/${encodeURIComponent(plan.products[index % plan.products.length])}?as_of=${plan.anchor}`,
  };
  for (const [route, path] of Object.entries(routes)) {
    const result = http.get(`${base}/api/v1${path}`, params);
    emit(route, index, result, result.status === 200);
  }
}

export function batch() {
  const index = exec.scenario.iterationInTest;
  if (profile === 'mixed') waitForSlot(index, batchVus, plan.mixed_batch_slot_ms);
  const events = plan[isMixed ? 'batch' : 'batch100'][index];
  const response = http.post(`${base}/api/v1/events/batch`, JSON.stringify({ events }), params);
  const body = response.status === 202 ? response.json() : {};
  const outcomes = body.results || [];
  const accepted = outcomes.filter((item) => item.status === 'ACCEPTED').map((item) => item.event_id);
  const valid = outcomes.length === events.length && accepted.length === body.accepted_count
    && outcomes.every((item, i) => item.index === i && item.event_id === events[i].event_id
      && item.status === 'ACCEPTED');
  emit('batch_ingest', index, response, valid, accepted);
}
