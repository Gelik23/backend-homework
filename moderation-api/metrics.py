"""Low-cardinality Prometheus metrics shared by the API and worker."""

from prometheus_client import Counter, Gauge, Histogram

# Millisecond buckets show Redis hits; the larger buckets cover the model's
# configured 0.1–6 s delay and make its slow tail visible without averaging it.
HTTP_BUCKETS = (
    .001, .005, .01, .025, .05, .1, .2, .25, .3, .4, .5, .75,
    1, 1.5, 2, 3, 5, 6, 8, 10,
)
MODEL_BUCKETS = (.01, .05, .1, .2, .25, .3, .4, .5, 1, 2, 3, 5, 6, 8, 10)
E2E_BUCKETS = (.1, .5, 1, 2, 3, 5, 10, 20, 30, 60, 120)

HTTP_REQUESTS = Counter("http_requests_total", "HTTP requests", ("method", "path", "status"))
HTTP_DURATION = Histogram(
    "http_request_duration_seconds", "HTTP request duration", ("method", "path"),
    buckets=HTTP_BUCKETS,
)
HTTP_IN_FLIGHT = Gauge("http_in_flight_requests", "Currently processing HTTP requests")
MODEL_PREDICTIONS = Counter("model_predictions_total", "Model outcomes", ("result",))
MODEL_DURATION = Histogram("model_prediction_duration_seconds", "Model call duration", buckets=MODEL_BUCKETS)
MODEL_IN_FLIGHT = Gauge("model_in_flight", "Synchronous model calls currently running")
MODEL_REJECTED = Counter("model_rejected_total", "Synchronous model calls rejected by the bulkhead")
CACHE_REQUESTS = Counter("cache_requests_total", "Cache access outcomes", ("result",))
MODERATION_MESSAGES = Counter("moderation_messages_total", "Worker message outcomes", ("status",))
MODERATION_RETRIES = Counter("moderation_retries_total", "Temporary moderation retries")
MODERATION_DLQ = Counter("moderation_dlq_total", "Messages published to the DLQ")
MODERATION_E2E = Histogram("moderation_task_e2e_seconds", "Task creation to saved result", buckets=E2E_BUCKETS)
OUTBOX_UNPUBLISHED = Gauge("outbox_unpublished", "Unpublished outbox rows")
OUTBOX_OLDEST_AGE = Gauge("outbox_oldest_unpublished_age_seconds", "Age of oldest unpublished outbox row")
DB_POOL_IN_USE = Gauge("db_pool_in_use", "PostgreSQL connections checked out by the API")
DB_POOL_TIMEOUTS = Counter("db_pool_acquire_timeouts_total", "Timed-out API pool checkouts")
API_CPU_SECONDS = Gauge("api_cpu_seconds_total", "CPU seconds consumed by the API process")

# Export zero-valued series from startup so Grafana can show 0% even before
# the first model failure, cache hit, or worker outcome of a given kind.
for _result in ("violation", "ok", "error", "timeout"):
    MODEL_PREDICTIONS.labels(_result)
for _result in ("hit", "miss", "error"):
    CACHE_REQUESTS.labels(_result)
for _status in ("completed", "duplicate", "failed"):
    MODERATION_MESSAGES.labels(_status)
