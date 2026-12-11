import asyncio
import random

from repository import AdvertisementRepository, ModerationPolicyRepository
from schemas import Advertisement


async def model_delay() -> None:
    await asyncio.sleep(random.uniform(0.1, 6.0))


class ModerationService:
    def __init__(self, repository: ModerationPolicyRepository) -> None:
        self._repository = repository

    def predict_violation(self, advertisement: Advertisement) -> bool:
        min_images = self._repository.get_min_images(advertisement.is_verified_seller)
        return advertisement.images_qty < min_images

    async def predict_violation_with_delay(self, advertisement: Advertisement) -> bool:
        await model_delay()
        return self.predict_violation(advertisement)


class AdvertisementNotFoundError(Exception):
    pass


class SimplePredictionService:
    def __init__(
        self, repository: AdvertisementRepository, moderation: ModerationService,
    ) -> None:
        self._repository = repository
        self._moderation = moderation

    async def predict_violation(self, item_id: int) -> bool:
        advertisement = await self._repository.get_for_prediction(item_id)
        if advertisement is None:
            raise AdvertisementNotFoundError(item_id)
        return await self._moderation.predict_violation_with_delay(advertisement)
