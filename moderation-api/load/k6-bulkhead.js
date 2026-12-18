import http from 'k6/http';
import { check } from 'k6';

const rate = Number(__ENV.RATE || 1500);
const duration = __ENV.DURATION || '20s';
const baseUrl = __ENV.BASE_URL || 'http://host.docker.internal:8000';
const payload = JSON.stringify({
  seller_id: 12, is_verified_seller: false, item_id: 42,
  name: 'Bulkhead probe', description: 'Synchronous model request',
  category: 1, images_qty: 0,
});

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    predictions: {
      executor: 'constant-arrival-rate', rate, timeUnit: '1s', duration,
      gracefulStop: __ENV.GRACEFUL_STOP || '0s',
      preAllocatedVUs: Math.max(20, Math.min(300, Math.ceil(rate * 0.5))),
      maxVUs: Math.max(100, Math.min(800, Math.ceil(rate * 1.5))),
    },
  },
};

export default function () {
  const response = http.post(`${baseUrl}/predict`, payload, {
    headers: { 'Content-Type': 'application/json' },
    tags: { endpoint: 'predict' },
  });
  check(response, { 'prediction is 200': (r) => r.status === 200 });
}
