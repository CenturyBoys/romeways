"""Load / soak test harness for romeways.

romeways is a queue-consumer framework, not a server, so this harness drives a
real in-process consumer over the `memory` extra (a multiprocessing.Queue), feeds
it messages and reports throughput, end-to-end latency percentiles, resend
correctness and — for the soak scenario — memory (RSS) and backlog trends.

Examples:
    uv run python loadtest/run.py smoke                      # tiny, fast (CI)
    uv run python loadtest/run.py throughput --messages 50000 --chunk 500
    uv run python loadtest/run.py resend --retries 5
    uv run python loadtest/run.py soak --duration 60 --rate 5000
    uv run python loadtest/run.py all

Numbers are relative to the machine they run on — use them to compare runs,
catch regressions and detect leaks, not as absolute production capacity.
"""

import argparse
import asyncio
import json
import logging
import sys
import time
from multiprocessing import Queue
from queue import SimpleQueue

from romeways_memory_queue import (
    MemoryConnectorConfig,
    MemoryQueueConfig,
    MemoryQueueConnector,
)

import romeways
from romeways.src.service.guide.service import guide_service_singleton_ref

# Which memory backend to drive: "mp" (multiprocessing.Queue, cross-process) or
# "local" (queue.SimpleQueue, in-process, fast — needs romeways-memory-queue >= 0.3.0).
# Set from --backend in main().
_BACKEND = {"name": "mp"}


def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * (p / 100)
    lo = int(k)
    hi = min(lo + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def read_rss_kb() -> int | None:
    try:
        with open("/proc/self/status") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except OSError:
        return None
    return None


def _reset() -> None:
    """Drop the GuideService singleton so each scenario starts clean."""
    guide_service_singleton_ref.clean_references()


def _new_queue():
    return Queue() if _BACKEND["name"] == "mp" else SimpleQueue()


def _register(queue, handler, *, chunk: int, retries: int) -> None:
    common = {
        "connector_name": "loadtest",
        "frequency": 0.0,
        "max_chunk_size": chunk,
        "sequential": False,
        "retries": retries,
        "queue": queue,
    }
    if _BACKEND["name"] == "mp":
        config_q = MemoryQueueConfig(**common)
        connector = MemoryQueueConnector
    else:
        # Lazy import: the local connector only exists in romeways-memory-queue >= 0.3.0.
        from romeways_memory_queue import (
            LocalMemoryQueueConfig,
            LocalMemoryQueueConnector,
        )

        config_q = LocalMemoryQueueConfig(**common)
        connector = LocalMemoryQueueConnector
    romeways.queue_consumer(queue_name="loadtest.queue", config=config_q)(handler)
    romeways.connector_register(
        connector=connector,
        config=MemoryConnectorConfig(connector_name="loadtest"),
        spawn_process=False,
    )


async def _run_consumer_until(predicate, *, timeout: float) -> bool:
    """Run romeways in a task until predicate() is true or timeout elapses."""
    task = asyncio.create_task(romeways.start())
    deadline = time.perf_counter() + timeout
    try:
        while time.perf_counter() < deadline:
            if predicate():
                return True
            await asyncio.sleep(0.01)
        return predicate()
    finally:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, BaseException):
            pass


async def scenario_throughput(messages: int, chunk: int, timeout: float) -> bool:
    print("\n== Throughput (drain a pre-filled queue) ==")
    _reset()
    queue = _new_queue()
    counters = {"n": 0}
    latencies: list[float] = []

    async def handler(message: romeways.Message) -> None:
        data = json.loads(message.payload)
        latencies.append((time.perf_counter() - data["t"]) * 1000)
        counters["n"] += 1

    _register(queue, handler, chunk=chunk, retries=0)

    enqueue_start = time.perf_counter()
    for n in range(messages):
        body = romeways.Message(
            payload=json.dumps({"t": time.perf_counter(), "n": n}),
            rw_resend_times=0,
        ).to_json()
        queue.put_nowait(body)

    ok = await _run_consumer_until(lambda: counters["n"] >= messages, timeout=timeout)
    elapsed = time.perf_counter() - enqueue_start
    rps = counters["n"] / elapsed if elapsed else 0
    print(f"messages={messages} consumed={counters['n']} in {elapsed:.2f}s")
    print(f"throughput {rps:,.0f} msg/s")
    if latencies:
        print(
            f"end-to-end latency  p50={pct(latencies, 50):.1f}ms  "
            f"p95={pct(latencies, 95):.1f}ms  p99={pct(latencies, 99):.1f}ms"
        )
    if not ok:
        print("FAIL: did not consume all messages before timeout")
    return ok


async def scenario_resend(retries: int, timeout: float) -> bool:
    print("\n== Resend (handler always raises ResendException) ==")
    _reset()
    queue = _new_queue()
    counters = {"deliveries": 0}

    async def handler(message: romeways.Message) -> None:
        counters["deliveries"] += 1
        raise romeways.ResendException("forced resend")

    _register(queue, handler, chunk=10, retries=retries)
    queue.put_nowait(romeways.Message(payload="x", rw_resend_times=0).to_json())

    expected = retries + 1  # initial delivery + `retries` resends
    await _run_consumer_until(
        lambda: counters["deliveries"] >= expected, timeout=timeout
    )
    # Give the loop a moment to confirm no extra redelivery happens.
    await asyncio.sleep(0.2)
    got = counters["deliveries"]
    print(f"retries={retries} expected_deliveries={expected} actual={got}")
    ok = got == expected
    print("OK: resend stops at retries" if ok else "FAIL: delivery count mismatch")
    return ok


async def scenario_soak(
    duration: float, rate: int, chunk: int, interval: float
) -> bool:
    print("\n== Soak (steady enqueue + sampling) ==")
    _reset()
    queue = _new_queue()
    counters = {"produced": 0, "consumed": 0}

    async def handler(message: romeways.Message) -> None:
        counters["consumed"] += 1

    _register(queue, handler, chunk=chunk, retries=0)

    task = asyncio.create_task(romeways.start())
    rss_samples: list[int] = []
    print(f"{'t(s)':>5} {'produced':>10} {'consumed':>10} {'backlog':>8} {'rss_kb':>9}")
    t0 = time.perf_counter()
    next_sample = t0
    per_tick = max(1, rate // 100)
    stop_at = t0 + duration
    try:
        while time.perf_counter() < stop_at:
            for _ in range(per_tick):
                queue.put_nowait(
                    romeways.Message(payload="x", rw_resend_times=0).to_json()
                )
                counters["produced"] += 1
            await asyncio.sleep(0.01)
            now = time.perf_counter()
            if now >= next_sample:
                rss = read_rss_kb()
                if rss is not None:
                    rss_samples.append(rss)
                backlog = counters["produced"] - counters["consumed"]
                print(
                    f"{now - t0:>5.0f} {counters['produced']:>10} "
                    f"{counters['consumed']:>10} {backlog:>8} {rss or 0:>9}"
                )
                next_sample = now + interval
        # Drain whatever is left.
        drain_deadline = time.perf_counter() + 10
        while (
            counters["consumed"] < counters["produced"]
            and time.perf_counter() < drain_deadline
        ):
            await asyncio.sleep(0.05)
    finally:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, BaseException):
            pass

    backlog = counters["produced"] - counters["consumed"]
    print(
        f"\nproduced={counters['produced']} consumed={counters['consumed']} backlog={backlog}"
    )
    ok = True
    steady = rss_samples[2:]
    if len(steady) >= 2:
        baseline = min(steady)
        latest = steady[-1]
        growth = (latest - baseline) / baseline if baseline else 0
        print(
            f"steady-state RSS: baseline={baseline}kB latest={latest}kB "
            f"({growth * 100:+.1f}%)"
        )
        if growth > 0.25:
            print("WARN: RSS keeps growing in steady state — possible memory leak")
            ok = False
        else:
            print("OK: RSS plateaued in steady state (no leak signal)")
    else:
        print("(soak too short for a steady-state verdict — increase --duration)")
    if backlog > counters["produced"] * 0.05:
        print("WARN: consumer could not keep up with the enqueue rate")
        ok = False
    return ok


async def run(args: argparse.Namespace) -> int:
    if args.scenario in ("all", "smoke"):
        scenarios = ["throughput", "resend", "soak"]
    else:
        scenarios = [args.scenario]

    results = []
    for name in scenarios:
        if name == "throughput":
            results.append(
                await scenario_throughput(args.messages, args.chunk, args.timeout)
            )
        elif name == "resend":
            results.append(await scenario_resend(args.retries, args.timeout))
        elif name == "soak":
            results.append(
                await scenario_soak(args.duration, args.rate, args.chunk, args.interval)
            )

    ok = all(results)
    print(f"\n{'PASS' if ok else 'FAIL'}: {sum(results)}/{len(results)} scenarios ok")
    return 0 if ok else 1


def main() -> None:
    parser = argparse.ArgumentParser(description="romeways load/soak harness")
    parser.add_argument(
        "scenario", choices=["throughput", "resend", "soak", "smoke", "all"]
    )
    parser.add_argument("--messages", type=int, default=50000)
    parser.add_argument("--chunk", type=int, default=500)
    parser.add_argument("--retries", type=int, default=5)
    parser.add_argument("--duration", type=float, default=30)
    parser.add_argument("--rate", type=int, default=5000)
    parser.add_argument("--interval", type=float, default=5)
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument(
        "--backend",
        choices=["mp", "local"],
        default="mp",
        help="mp = multiprocessing.Queue (default); "
        "local = queue.SimpleQueue, in-process & fast (needs romeways-memory-queue >= 0.3.0)",
    )
    args = parser.parse_args()
    _BACKEND["name"] = args.backend

    # The harness intentionally runs at frequency=0.0 to maximise throughput, which
    # makes romeways emit a "handler slower than frequency" warning every cycle.
    # That is not what we are measuring here, so quiet it down.
    logging.getLogger("romeways").setLevel(logging.ERROR)

    if args.scenario == "smoke":
        # tiny, fast parameters for CI sanity
        args.messages, args.chunk = 2000, 200
        args.retries = 3
        args.duration, args.rate, args.interval = 3, 1000, 1
        args.timeout = 20

    sys.exit(asyncio.run(run(args)))


if __name__ == "__main__":
    main()
