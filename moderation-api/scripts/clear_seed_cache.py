"""Clear only the seeded prediction keys before a cold load run."""

import asyncio
import json
from pathlib import Path

import redis.asyncio as redis

from cache_storage import redis_url

IDS = Path(__file__).resolve().parents[1] / "load" / "item_ids.json"


async def main() -> None:
    ids = json.loads(IDS.read_text())
    keys = [f"moderation:prediction:{item_id}" for item_id in ids]
    async with redis.Redis.from_url(redis_url()) as client:
        removed = await client.delete(*keys)
    print(f"Cleared {removed} seeded prediction keys")


if __name__ == "__main__":
    asyncio.run(main())
