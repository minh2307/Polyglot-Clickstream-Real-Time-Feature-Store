import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend } from 'k6/metrics';

const API_BASE = __ENV.API_BASE_URL || 'http://ingestion-serving-api:8080';
const API_KEY = __ENV.API_KEY || '';

const singleIngestLatency = new Trend('single_ingest_duration_ms');
const batchIngestLatency = new Trend('batch_ingest_duration_ms');
const servingTrendingLatency = new Trend('serving_trending_duration_ms');
const servingUserFeatureLatency = new Trend('serving_user_feature_duration_ms');
const servingProductFeatureLatency = new Trend('serving_product_feature_duration_ms');

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    single_ingestion_and_serving: {
      executor: 'constant-vus',
      vus: Number(__ENV.VUS || 8),
      duration: __ENV.DURATION || '30s',
      exec: 'mixedWorkload',
    },
    batch_ingestion: {
      executor: 'constant-vus',
      vus: Number(__ENV.BATCH_VUS || 2),
      duration: __ENV.DURATION || '30s',
      exec: 'batchIngestion',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
  },
};

function headers() {
  const h = { 'Content-Type': 'application/json' };
  if (API_KEY) {
    h['X-API-Key'] = API_KEY;
  }
  return h;
}

function nowIso() {
  return new Date().toISOString();
}

function makeEvent(prefix, vu, iter) {
  const userIdx = ((vu + iter) % 20) + 1;
  const prodIdx = ((vu + iter) % 5) + 1;
  const padded = String(iter).padStart(6, '0');
  return {
    event_id: `evt_${prefix}_${vu}_${padded}_${Math.floor(Math.random() * 1e6)}`,
    schema_version: '1.0',
    event_type: iter % 3 === 0 ? 'add_to_cart' : 'product_view',
    source: 'simulator',
    user_id: `user_k6_${userIdx}`,
    session_id: `sess_k6_${vu}_${iter % 10}`,
    event_timestamp: nowIso(),
    payload:
      iter % 3 === 0
        ? { product_id: `prod_k6_${prodIdx}`, quantity: 1, unit_price: 199.95, category: 'electronics', currency: 'USD' }
        : { product_id: `prod_k6_${prodIdx}`, category: 'electronics', price: 199.95, currency: 'USD' },
  };
}

export function mixedWorkload() {
  const h = headers();
  const ev = makeEvent('s', __VU, __ITER);

  const postRes = http.post(`${API_BASE}/api/v1/events`, JSON.stringify(ev), { headers: h });
  singleIngestLatency.add(postRes.timings.duration);
  check(postRes, { 'single ingest 202/200': (r) => r.status === 202 || r.status === 200 });

  const userId = `user_k6_${((__VU + __ITER) % 20) + 1}`;
  const prodId = `prod_k6_${((__VU + __ITER) % 5) + 1}`;

  const trRes = http.get(`${API_BASE}/api/v1/trending/products?window=1h&limit=10`, { headers: h });
  servingTrendingLatency.add(trRes.timings.duration);
  check(trRes, { 'trending 200': (r) => r.status === 200 });

  const ufRes = http.get(`${API_BASE}/api/v1/features/users/${userId}`, { headers: h });
  servingUserFeatureLatency.add(ufRes.timings.duration);
  check(ufRes, { 'user features 200': (r) => r.status === 200 });

  const pfRes = http.get(`${API_BASE}/api/v1/features/products/${prodId}`, { headers: h });
  servingProductFeatureLatency.add(pfRes.timings.duration);
  check(pfRes, { 'product features 200': (r) => r.status === 200 });

  sleep(0.05);
}

export function batchIngestion() {
  const h = headers();
  const batch = [];
  for (let i = 0; i < 50; i++) {
    batch.push(makeEvent('b', __VU, __ITER * 50 + i));
  }
  const res = http.post(`${API_BASE}/api/v1/events/batch`, JSON.stringify({ events: batch }), { headers: h });
  batchIngestLatency.add(res.timings.duration);
  check(res, { 'batch ingest 202': (r) => r.status === 202 });
  sleep(0.1);
}
