# Load / soak harness

A self-contained harness that drives a real in-process romeways consumer over the
`memory` extra (a `multiprocessing.Queue`), feeds it messages and reports throughput,
end-to-end latency percentiles, resend correctness and — for the soak scenario —
memory (RSS) and backlog trends over time.

> Numbers are **relative to the machine** they run on. Use them to compare runs,
> catch regressions and detect leaks — not as absolute production capacity.

## Usage

```shell
uv run python loadtest/run.py smoke                      # tiny & fast (CI sanity)
uv run python loadtest/run.py throughput --messages 50000 --chunk 500
uv run python loadtest/run.py resend --retries 5
uv run python loadtest/run.py soak --duration 60 --rate 5000 --interval 5
uv run python loadtest/run.py all
```

## Scenarios

- **throughput** — pre-fills the queue with N messages, then runs the consumer and
  reports how fast it drains them (msg/s) plus p50/p95/p99 end-to-end latency
  (enqueue → handler).
- **resend** — a handler that always raises `ResendException`; verifies the message is
  redelivered exactly `retries + 1` times (initial delivery + `retries` resends) and
  then stops.
- **soak** — enqueues at a steady rate for a duration while the consumer drains, and
  samples the queue backlog and process RSS over time. A healthy run shows RSS
  plateauing and the backlog staying near zero (a leak shows growing RSS; an
  undersized consumer shows a growing backlog).

Exit code is non-zero if any scenario fails its thresholds (unconsumed messages,
resend count mismatch, or soak leak/backlog heuristics). `soak` reads RSS from
`/proc` (Linux). The harness runs the consumer as an async worker
(`spawn_process=False`) so it can observe the handler in-process.
