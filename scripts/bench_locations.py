"""Measure how many rider GPS pings per second a deployment can absorb.

    uv run python scripts/bench_locations.py --base-url https://your-host

Needs ENABLE_EVAL_HOOKS=true. Sends real authenticated HTTP pings as fast as it can for
--seconds, spread over many riders so nobody hits the per-rider rate limit.
"""

import argparse
import asyncio
import itertools
import random
import statistics
import time

import httpx


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--riders", type=int, default=500)
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--seconds", type=float, default=15)
    args = parser.parse_args()

    lat, lng = random.uniform(-60, 60), random.uniform(-170, 170)
    limits = httpx.Limits(max_connections=args.concurrency)
    async with httpx.AsyncClient(base_url=args.base_url, limits=limits, timeout=60) as client:
        body = {
            "riders": args.riders, "restaurants": 1, "customers": 1,
            "near": {"lat": lat, "lng": lng}, "rider_capacity": 2,
        }
        resp = await client.post("/api/eval/actors", json=body)
        resp.raise_for_status()
        riders = itertools.cycle(resp.json()["riders"])

        took: list[float] = []
        failed = 0
        start = time.perf_counter()

        async def ping_until_done() -> None:
            nonlocal failed
            while time.perf_counter() - start < args.seconds:
                rider, sent = next(riders), time.perf_counter()
                resp = await client.post(
                    f"/api/riders/{rider['id']}/location",
                    json={"lat": lat + random.uniform(-0.02, 0.02), "lng": lng},
                    headers={"Authorization": f"Bearer {rider['token']}"},
                )
                took.append((time.perf_counter() - sent) * 1000)
                failed += resp.status_code != 200

        await asyncio.gather(*(ping_until_done() for _ in range(args.concurrency)))
        rate = len(took) / (time.perf_counter() - start)

    cuts = statistics.quantiles(took, n=100)
    print(f"{len(took)} pings, {failed} failed")
    print(f"{rate:.0f} pings/s = {rate * 5:.0f} riders pinging every 5 seconds")
    print(f"latency p50 {cuts[49]:.0f} ms, p95 {cuts[94]:.0f} ms, p99 {cuts[98]:.0f} ms")


if __name__ == "__main__":
    asyncio.run(main())
