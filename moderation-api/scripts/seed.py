"""Create a stable set of 1000 advertisements for the k6 open-load scenario."""

import asyncio
import json
from pathlib import Path

import asyncpg

from database import connection_options

COUNT = 1000
OUTPUT = Path(__file__).resolve().parents[1] / "load" / "item_ids.json"


async def main() -> None:
    connection = await asyncpg.connect(**connection_options())
    try:
        async with connection.transaction():
            seller_id = await connection.fetchval(
                "SELECT id FROM users WHERE first_name = 'HW6' AND last_name = 'LoadSeed' LIMIT 1"
            )
            if seller_id is None:
                seller_id = await connection.fetchval(
                    "INSERT INTO users (first_name, last_name, is_verified, violations_qty) "
                    "VALUES ('HW6', 'LoadSeed', false, 0) RETURNING id"
                )
            existing = [row["id"] for row in await connection.fetch(
                "SELECT id FROM advertisements WHERE seller_id = $1 AND "
                "description = 'HW6 load test' AND NOT is_closed ORDER BY id", seller_id,
            )]
            for index in range(len(existing), COUNT):
                existing.append(await connection.fetchval(
                    "INSERT INTO advertisements "
                    "(seller_id, name, description, category, images_qty) "
                    "VALUES ($1, $2, 'HW6 load test', 1, $3) RETURNING id",
                    seller_id, f"Load item {index}", index % 2,
                ))
        OUTPUT.write_text(json.dumps(existing[:COUNT]))
        print(f"Seeded {COUNT} advertisements; IDs written to {OUTPUT}")
    finally:
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
