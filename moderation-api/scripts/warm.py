"""Warm the 1000 seeded simple-prediction keys before a warm k6 run."""

import asyncio
import json
from pathlib import Path

import httpx

IDS = Path(__file__).resolve().parents[1] / "load" / "item_ids.json"


async def main() -> None:
    ids = json.loads(IDS.read_text())
    # Stay below both the API database pool (10) and the model bulkhead (32).
    limit = asyncio.Semaphore(8)
    async with httpx.AsyncClient(base_url="http://localhost:8000", timeout=5) as client:
        async def warm(item_id: int) -> None:
            async with limit:
                for attempt in range(10):
                    response = await client.post("/simple_predict", params={"item_id": item_id})
                    if response.status_code != 503:
                        break
                    await asyncio.sleep(min(0.1 * 2 ** attempt, 1))
                response.raise_for_status()

        await asyncio.gather(*(warm(item_id) for item_id in ids))
    print(f"Warmed {len(ids)} prediction keys")


if __name__ == "__main__":
    asyncio.run(main())
