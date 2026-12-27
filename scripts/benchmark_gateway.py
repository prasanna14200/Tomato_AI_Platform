"""Lightweight gateway benchmark for synthetic HTTP load preparation."""

import argparse
import asyncio
import json
import os
import time

import httpx


def memory_rss_bytes() -> int | None:
    if os.name == "nt":
        try:
            import ctypes
            import ctypes.wintypes

            class ProcessMemoryCounters(ctypes.Structure):
                _fields_ = [
                    ("cb", ctypes.wintypes.DWORD),
                    ("PageFaultCount", ctypes.wintypes.DWORD),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            counters = ProcessMemoryCounters()
            counters.cb = ctypes.sizeof(counters)
            process = ctypes.windll.kernel32.GetCurrentProcess()
            if ctypes.windll.psapi.GetProcessMemoryInfo(
                process, ctypes.byref(counters), counters.cb
            ):
                return counters.WorkingSetSize
        except (AttributeError, OSError):
            return None
        return None
    try:
        import resource

        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    except (AttributeError, ImportError):
        return None


async def one_request(
    client: httpx.AsyncClient, url: str, headers: dict[str, str], model: str, prompt: str
) -> tuple[bool, float]:
    started = time.perf_counter()
    try:
        response = await client.post(
            url,
            headers=headers,
            json={
                "model": model,
                "messages": [{"role": "user", "content": prompt}],
                "stream": False,
            },
        )
        elapsed = (time.perf_counter() - started) * 1000
        return response.is_success, elapsed
    except httpx.HTTPError:
        elapsed = (time.perf_counter() - started) * 1000
        return False, elapsed


async def run_level(
    url: str, key: str | None, model: str, concurrency: int, requests: int, cache_label: str
) -> dict[str, object]:
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Authorization"] = f"Bearer {key}"
    prompt = f"[{cache_label}] synthetic benchmark request"
    latencies: list[float] = []
    successes = 0
    failures = 0
    limits = asyncio.Semaphore(concurrency)

    async def guarded(client: httpx.AsyncClient) -> None:
        nonlocal successes, failures
        async with limits:
            success, elapsed = await one_request(client, url, headers, model, prompt)
        latencies.append(elapsed)
        successes += 1 if success else 0
        failures += 1 if not success else 0

    started = time.perf_counter()
    async with httpx.AsyncClient(timeout=30.0) as client:
        await asyncio.gather(*(guarded(client) for _ in range(requests)))
    elapsed = time.perf_counter() - started
    ordered = sorted(latencies)

    def percentile(percent: float) -> float | None:
        if not ordered:
            return None
        index = min(len(ordered) - 1, int(round((len(ordered) - 1) * percent)))
        return ordered[index]

    return {
        "concurrency": concurrency,
        "requests": requests,
        "successes": successes,
        "failures": failures,
        "throughput_rps": requests / elapsed if elapsed else None,
        "p50_latency_ms": percentile(0.50),
        "p95_latency_ms": percentile(0.95),
        "p99_latency_ms": percentile(0.99),
        "max_latency_ms": ordered[-1] if ordered else None,
        "memory_rss_bytes": memory_rss_bytes(),
        "cache_label": cache_label,
        "synthetic": True,
    }


async def main_async(args: argparse.Namespace) -> int:
    rows = []
    for cache_label in ("cache-miss", "cache-hit"):
        for concurrency in args.concurrency:
            rows.append(
                await run_level(
                    args.url,
                    args.key,
                    args.model,
                    concurrency,
                    args.requests,
                    cache_label,
                )
            )
    print(json.dumps({"benchmark_type": "synthetic-http", "results": rows}, indent=2))
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Synthetic gateway HTTP benchmark")
    parser.add_argument("--url", default="http://127.0.0.1:8000/v1/chat/completions")
    parser.add_argument("--key")
    parser.add_argument("--model", default="synthetic-model")
    parser.add_argument("--requests", type=int, default=50)
    parser.add_argument("--concurrency", type=int, nargs="+", default=[1, 10, 25, 50])
    args = parser.parse_args()
    if args.requests < 1:
        parser.error("--requests must be at least 1")
    if any(value < 1 for value in args.concurrency):
        parser.error("--concurrency values must be at least 1")
    return asyncio.run(main_async(args))


if __name__ == "__main__":
    raise SystemExit(main())
