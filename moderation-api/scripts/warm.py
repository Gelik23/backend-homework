"""Warm the 1000 seeded simple-prediction keys before a warm k6 run."""

import asyncio
import json
from pathlib import Path

import httpx

IDS = Path(__file__).resolve().parents[1] / "load" / "item_ids.json"


async def main() -> None:
    ids = json.loads(IDS.read_text())
    limit = asyncio.Semaphore(40)
    async with httpx.AsyncClient(base_url="http://localhost:8000", timeout=5) as client:
        async def warm(item_id: int) -> None:
            async with limit:
                response = await client.post("/simple_predict", params={"item_id": item_id})
                response.raise_for_status()

        await asyncio.gather(*(warm(item_id) for item_id in ids))
    print(f"Warmed {len(ids)} prediction keys")


if __name__ == "__main__":
    asyncio.run(main())
