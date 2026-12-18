import asyncio
import logging
import resource
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi import Request
from fastapi.responses import Response, JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from health import check_postgres, check_redis
from logging_config import configure_logging
from cache_storage import close_redis_client
from database import close_pool
from metrics import API_CPU_SECONDS, HTTP_DURATION, HTTP_IN_FLIGHT, HTTP_REQUESTS

from routers.predict import router, validation_error
from routers.simple_predict import router as simple_predict_router
from routers.async_predict import router as async_predict_router
from routers.close import router as close_router
from trace_context import TRACE_ID, request_trace_id

logger = logging.getLogger(__name__)
configure_logging("api")

@asynccontextmanager
async def lifespan(_app: FastAPI):
    yield
    await close_pool()
    await close_redis_client()


app = FastAPI(title="Модерация объявлений", lifespan=lifespan)
app.add_exception_handler(RequestValidationError, validation_error)
app.include_router(router)
app.include_router(simple_predict_router)
app.include_router(async_predict_router)
app.include_router(close_router)


@app.middleware("http")
async def observe_http(request: Request, call_next):
    trace_id = request_trace_id(request.headers.get("X-Request-ID"))
    token = TRACE_ID.set(trace_id)
    observed = request.url.path not in {"/metrics", "/health/live", "/health/ready"}
    if observed:
        started = time.perf_counter()
        HTTP_IN_FLIGHT.inc()
    status = 500
    try:
        try:
            response = await call_next(request)
        except Exception:
            logger.exception("Unhandled HTTP request error")
            response = JSONResponse(status_code=500, content={"detail": "Internal server error"})
        status = response.status_code
        response.headers["X-Request-ID"] = trace_id
        return response
    finally:
        if observed:
            route = request.scope.get("route")
            path = route.path if route is not None else "unmatched"
            HTTP_REQUESTS.labels(request.method, path, str(status)).inc()
            HTTP_DURATION.labels(request.method, path).observe(time.perf_counter() - started)
            HTTP_IN_FLIGHT.dec()
        TRACE_ID.reset(token)


@app.get("/metrics", include_in_schema=False)
async def metrics_endpoint() -> Response:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    API_CPU_SECONDS.set(usage.ru_utime + usage.ru_stime)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health/live")
async def health_live() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/health/ready")
async def health_ready() -> Response:
    postgres_ok, redis_ok = await asyncio.gather(check_postgres(), check_redis())
    dependencies = {
        "postgres": "ok" if postgres_ok else "unavailable",
        "redis": "ok" if redis_ok else "unavailable",
    }
    status = "ok" if postgres_ok and redis_ok else "degraded" if postgres_ok else "unavailable"
    return JSONResponse(
        status_code=200 if postgres_ok else 503,
        content={"status": status, "dependencies": dependencies},
    )
