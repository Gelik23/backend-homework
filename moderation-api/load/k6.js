import http from 'k6/http';
import { check } from 'k6';
import { Rate } from 'k6/metrics';

const serverErrors = new Rate('simple_predict_server_errors');

const ids = JSON.parse(open('/scripts/item_ids.json'));
const rate = Number(__ENV.RATE || 10);
const duration = __ENV.DURATION || '2m';
const baseUrl = __ENV.BASE_URL || 'http://host.docker.internal:8000';

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    predictions: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration,
      gracefulStop: __ENV.GRACEFUL_STOP || '30s',
      preAllocatedVUs: Math.max(20, Math.min(300, Math.ceil(rate * 0.5))),
      maxVUs: Math.max(100, Math.min(800, Math.ceil(rate * 1.5))),
    },
  },
  thresholds: {
    // The availability SLO counts 5xx (and requests without any HTTP reply),
    // while k6's built-in http_req_failed also treats client 4xx as failures.
    simple_predict_server_errors: ['rate<0.005'],
    'http_req_duration{endpoint:simple_predict}': ['p(95)<500'],
  },
};

export default function () {
  const itemId = ids[Math.floor(Math.random() * ids.length)];
  const response = http.post(`${baseUrl}/simple_predict?item_id=${itemId}`, null, {
    tags: { endpoint: 'simple_predict' },
  });
  serverErrors.add(response.status === 0 || response.status >= 500);
  check(response, { 'prediction is 200': (r) => r.status === 200 });
}
