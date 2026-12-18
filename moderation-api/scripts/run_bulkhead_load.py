"""Run the same overload with either model setting and probe recovery."""

import argparse
import asyncio
import json
import subprocess
import time
from pathlib import Path

import httpx


RESULTS = Path(__file__).resolve().parents[1] / "load" / "results"
PREDICTION = {
    "seller_id": 12, "is_verified_seller": False, "item_id": 42,
    "name": "Probe", "description": "Recovery probe", "category": 1,
    "images_qty": 0,
}


async def probe_recovery() -> float | None:
    started = time.perf_counter()
    async with httpx.AsyncClient(base_url="http://localhost:8000", timeout=3) as client:
        while time.perf_counter() - started < 20:
            async def predict() -> tuple[int | None, float]:
                began = time.perf_counter()
                try:
                    response = await client.post("/predict", json=PREDICTION)
                    return response.status_code, time.perf_counter() - began
                except httpx.RequestError:
                    return None, time.perf_counter() - began

            batch = await asyncio.gather(*(predict() for _ in range(10)))
            if all(status == 200 and latency < 0.5 for status, latency in batch):
                return time.perf_counter() - started
            await asyncio.sleep(0.25)
    return None


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("name", help="Result filename stem, e.g. unbounded or bounded")
    parser.add_argument("--rate", type=int, default=1500)
    parser.add_argument("--duration", default="20s")
    args = parser.parse_args()
    RESULTS.mkdir(parents=True, exist_ok=True)
    summary = RESULTS / f"bonus-{args.name}.json"
    output = RESULTS / f"bonus-{args.name}.log"
    command = [
        "docker", "compose", "run", "--rm", "k6", "run",
        f"--summary-export=/results/{summary.name}",
        "-e", f"RATE={args.rate}", "-e", f"DURATION={args.duration}",
        "-e", "GRACEFUL_STOP=0s", "/scripts/k6-bulkhead.js",
    ]
    with output.open("w") as log:
        completed = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=False)
    recovery = asyncio.run(probe_recovery())
    data = json.loads(summary.read_text())
    metrics = data["metrics"]
    successful = metrics.get("http_req_duration{expected_response:true}", {})
    failed = metrics.get("http_req_failed", {})
    requests = metrics.get("http_reqs", {})
    report = {
        "run": args.name, "k6_exit": completed.returncode,
        "actual_rps": requests.get("rate"),
        "successful_p99_ms": successful.get("p(99)"),
        "error_fraction": failed.get("value"),
        "recovery_seconds": recovery,
        "summary": str(summary), "log": str(output),
    }
    (RESULTS / f"bonus-{args.name}-report.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
