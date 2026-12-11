from unittest.mock import AsyncMock, Mock

import pytest

import service
from service import model_delay

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize("duration", [0.1, 3.2, 6.0])
async def test_model_delay_range(duration, monkeypatch):
    sleep = AsyncMock()
    uniform = Mock(return_value=duration)
    monkeypatch.setattr(service.random, "uniform", uniform)
    monkeypatch.setattr(service.asyncio, "sleep", sleep)

    await model_delay()

    uniform.assert_called_once_with(0.1, 6.0)
    sleep.assert_awaited_once_with(duration)
