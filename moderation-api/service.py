import asyncio
import logging
import random
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from weakref import WeakKeyDictionary

from redis.exceptions import RedisError

from cache_storage import ModerationResultCache
from metrics import CACHE_REQUESTS, MODEL_DURATION, MODEL_IN_FLIGHT, MODEL_PREDICTIONS, MODEL_REJECTED
from repository import AdvertisementRepository, ModerationPolicyRepository
from schemas import Advertisement
from settings import (
    model_delay_bounds, model_failure_rate, model_max_concurrency,
    model_queue_timeout_s, model_timeout_s,
)


_bulkheads: WeakKeyDictionary = WeakKeyDictionary()
_bulkheads_lock = threading.Lock()
logger = logging.getLogger(__name__)


class ModelError(Exception):
    """Injected or real model failure."""


class ModelQueueFull(Exception):
    """The synchronous model bulkhead has no free slot in time."""


def model_semaphore() -> asyncio.Semaphore | None:
    maximum = model_max_concurrency()
    if maximum == 0:
        return None
    loop = asyncio.get_running_loop()
    with _bulkheads_lock:
        current = _bulkheads.get(loop)
        if current is None or current[0] != maximum:
            current = (maximum, asyncio.Semaphore(maximum))
            _bulkheads[loop] = current
        return current[1]


async def model_delay() -> None:
    await asyncio.sleep(random.uniform(*model_delay_bounds()))


class ModerationService:
    def __init__(self, repository: ModerationPolicyRepository) -> None:
        self._repository = repository

    def predict_violation(self, advertisement: Advertisement) -> bool:
        min_images = self._repository.get_min_images(advertisement.is_verified_seller)
        return advertisement.images_qty < min_images

    async def predict_violation_with_delay(self, advertisement: Advertisement) -> bool:
        await model_delay()
        if random.random() < model_failure_rate():
            raise ModelError("Model failed")
        return self.predict_violation(advertisement)


async def predict_with_timeout(moderation: ModerationService, advertisement: Advertisement) -> bool:
    with MODEL_DURATION.time():
        try:
            async with asyncio.timeout(model_timeout_s()):
                result = await moderation.predict_violation_with_delay(advertisement)
        except TimeoutError:
            MODEL_PREDICTIONS.labels("timeout").inc()
            raise
        except Exception:
            MODEL_PREDICTIONS.labels("error").inc()
            raise
    MODEL_PREDICTIONS.labels("violation" if result else "ok").inc()
    return result


@asynccontextmanager
async def model_slot() -> AsyncIterator[None]:
    semaphore = model_semaphore()
    acquired = False
    if semaphore is not None:
        timeout = model_queue_timeout_s()
        try:
            if timeout == 0:
                if semaphore.locked():
                    raise TimeoutError
                await semaphore.acquire()
            else:
                await asyncio.wait_for(semaphore.acquire(), timeout)
            acquired = True
        except TimeoutError as exc:
            MODEL_REJECTED.inc()
            raise ModelQueueFull("Model is busy") from exc
    try:
        yield
    finally:
        if acquired:
            semaphore.release()


async def predict_reserved(moderation: ModerationService, advertisement: Advertisement) -> bool:
    MODEL_IN_FLIGHT.inc()
    try:
        return await predict_with_timeout(moderation, advertisement)
    finally:
        MODEL_IN_FLIGHT.dec()


async def predict_synchronously(moderation: ModerationService, advertisement: Advertisement) -> bool:
    async with model_slot():
        return await predict_reserved(moderation, advertisement)


class AdvertisementNotFoundError(Exception):
    pass


class SimplePredictionService:
    def __init__(
        self, repository: AdvertisementRepository, moderation: ModerationService,
    ) -> None:
        self._repository = repository
        self._moderation = moderation

    async def predict_violation(self, item_id: int) -> bool:
        # Reserve capacity before the database read, so rejected requests do
        # not exhaust the small PostgreSQL pool on their way to the model.
        async with model_slot():
            advertisement = await self._repository.get_for_prediction(item_id)
            if advertisement is None:
                raise AdvertisementNotFoundError(item_id)
            return await predict_reserved(self._moderation, advertisement)

    async def cache_prediction_if_open(
        self, item_id: int, result: bool, cache: ModerationResultCache,
    ) -> bool:
        return await self._repository.cache_prediction_if_open(item_id, result, cache)


class CachedSimplePredictionService:
    """Use Redis for repeat predictions and fall back to the model on cache failure."""

    def __init__(
        self, prediction: SimplePredictionService,
        cache: ModerationResultCache | None,
    ) -> None:
        self._prediction = prediction
        self._cache = cache

    async def predict_violation(self, item_id: int) -> bool:
        if self._cache is not None:
            try:
                cached = await self._cache.get_prediction(item_id)
                if cached is not None:
                    CACHE_REQUESTS.labels("hit").inc()
                    return cached
                CACHE_REQUESTS.labels("miss").inc()
            except RedisError:
                logger.warning("Redis unavailable while reading prediction %s", item_id)
                CACHE_REQUESTS.labels("error").inc()

        result = await self._prediction.predict_violation(item_id)
        if self._cache is not None:
            try:
                if not await self._prediction.cache_prediction_if_open(
                    item_id, result, self._cache,
                ):
                    raise AdvertisementNotFoundError(item_id)
            except RedisError:
                logger.warning("Redis unavailable while caching prediction %s", item_id)
                CACHE_REQUESTS.labels("error").inc()
        return result
