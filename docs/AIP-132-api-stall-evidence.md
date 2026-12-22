# AIP-132 API stall investigation on Docker Desktop

Investigation began at PR #15 branch `cursor/aip132-path-ops-layers-5b22`,
head `43fe09c`. All runs used `just aip132-e2e` on this Mac. Docker Desktop
initially had 8 GiB allocated on a 24 GiB arm64 Mac; with the user's approval,
its allocation was increased to 14 GiB and the daemon reported 14,636,097,536
usable bytes. That reduced memory pressure but did not eliminate the stall.

## Evidence and cause

Postgres activity and `pg_blocking_pids(pid)` were sampled first, followed by
`docker stats --no-stream`, then memory/IO pressure counters. During the
08:02:31 UTC November 30 stall (attempt 3), application sessions were idle
with `ClientRead` and empty blocking-PID arrays; the only active query was
the diagnostic query. The first execution PATCH took 18,706,255 microseconds
and the SDK logged three retries before eventually succeeding.

The 8 GiB VM also showed substantial resource pressure: memory `some`
48.50% / `full` 20.31% and IO `some` 65.89% / `full` 10.52% (10-second
averages), with 2,348,676 swap-in pages and 3,360,256 swap-out pages. A later
sample reached 73.91% memory `some` and 70.30% IO `some`. Other workloads
were active. These counters explain why timing varied, but pressure alone
was not sufficient to explain or fix the problem.

After the VM increase, attempt 7 still failed before the operator executed:
the first PATCH took 34,385,691 microseconds and returned 400 after the
client disconnected. The DAG trigger had taken only 651,736 microseconds.
Public Dag-run GETs also stopped completing during initialization. No
host GET timeout was captured in these attempts; the execution PATCH
exhausted retries and the task failed while still queued.

A temporary diagnostic configuration enabled `SYS_PTRACE` and an unconfined
seccomp profile for the API container only. Those settings were removed
before fix verification. Attempt 8 captured this API main-thread stack at
07:01:20 UTC December 1 while processing the first execution request:

```text
Thread 7 (active+gil): MainThread
    __instancecheck__ (typing.py:2127)
    expand_grouped_metadata (pydantic/_internal/_known_annotated_metadata.py:129)
    _apply_annotations (pydantic/_internal/_generate_schema.py:2293)
    ...
    create_model_field (fastapi/utils.py:73)
    analyze_param (fastapi/dependencies/utils.py:586)
    get_dependant (fastapi/dependencies/utils.py:324)
    ...
    _remake_endpoint_dependencies (cadwyn/schema_generation.py:1579)
    migrate_route_to_version (cadwyn/schema_generation.py:1278)
    migrate_router_to_version (cadwyn/schema_generation.py:1260)
    transform (cadwyn/route_generation.py:223)
    generate_versioned_routers (cadwyn/route_generation.py:89)
    _cadwyn_initialize (cadwyn/applications.py:350)
    __call__ (cadwyn/applications.py:345)
    ...
    run_asgi (uvicorn/protocols/http/httptools_impl.py:422)
```

Cadwyn's `__call__` initializes versioned routers synchronously on the first
request. Airflow mounts that app under `/execution`; public monitor health
does not exercise it. The blocking route/schema construction therefore
ran on the first task's request and held the shared event loop. Each extra
worker would have its own cold app. Memory pressure amplified this startup
cost, while a longer task timeout did not make readiness accurate.

## Fix and validation

The image includes `api_healthcheck.py`. Docker health checks public health,
then requests `/execution/` and requires its expected 404. That read-only
probe enters the mounted app and finishes Cadwyn initialization before the
scheduler's existing `service_healthy` dependency is released. The cold
probe has a 120-second bound; Docker allows 130 seconds for the whole check.
The API remains at one worker and task execution timeout is unchanged.

In attempt 9, the initial execution-root health probe took 3,320,387
microseconds. The task's first PATCH then took 56,318 microseconds. Attempt
10's first task PATCH took 135,780 microseconds.

Attempts 9–13 were five consecutive full passes with the final fix; each ran
both tests with no skips and zero retries. Durations measure the
`just` invocation through cleanup; manual emulator prewarming is excluded.
Retry counts are literal occurrences of `_request_with_retry` in each
preserved compose log, including traceback occurrences on failed runs.
Raw logs and diagnostic snapshots are retained locally under
`/tmp/aip132-evidence`; each previous compose log was copied before rerunning.


| Attempt | Actual result | Duration | `_request_with_retry` count |
|---|---|---:|---:|
| 1 | S3Mock startup failure; no tests | 59s | 0 |
| 2 | 2 passed | 314s | 1 |
| 3 | 2 passed | 324s | 3 |
| 4 | 2 passed | 353s | 1 |
| 5 | Scheduler health failure; no tests | 728s | 0 |
| 6 | API health failure; no tests | 1815s | 0 |
| 7 | 2 setup errors; execution retries exhausted | 235s | 6 |
| 8 | 2 passed | 155s | 0 |
| 9 | 2 passed | 93s | 0 |
| 10 | 2 passed | 116s | 0 |
| 11 | 2 passed | 116s | 0 |
| 12 | 2 passed | 147s | 0 |
| 13 | 2 passed | 106s | 0 |

Attempts 1–5 used the original configuration. Attempt 6 tested soft memory
reservations, failed startup, and was reverted. Attempts 7–8 used the larger
VM without the readiness fix; attempt 8 also enabled temporary stack capture.
Attempts 9–13 used the final readiness fix without diagnostic privileges.
Attempt 1 duration is from transcript-file creation through its last output;
all later durations use recorded start/end epoch seconds.

Preserved compose-log SHA-256 digests:

```text
e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855  attempt-1-compose.log
3c0caa75a8e808290c3121049b2d0fdf7b584058233c9587f3fe64532343f601  attempt-2-compose.log
e344224ec183d9e4ee891b8e01efd84fb2a48e3bb878e0815617442d27941c42  attempt-3-compose.log
9a1f792d51fa3875778e845859057c0027471986a0a5daa1378504fc643ee09f  attempt-4-compose.log
65d2760cf764a5ccf058265bf51a3b67effd8e868c746f780cfe8989e054cff4  attempt-5-compose.log
ea621503e6c03460e53c6e9aad8b89072cff69a6dabe0e4f9e22f6d0066fc65f  attempt-6-compose.log
ca016d0a2f071ce34d42b351f8443fe307308ad14ec180cf8fcd19fe1be108b0  attempt-7-compose.log
359387292ec950dbeb8163160de93fd945f3b01c2d949fb96e88a5e5e8059608  attempt-8-compose.log
16102bafe634799545623af38b0a0f8667d89c3dc5d9503c0a8492a870703740  attempt-9-compose.log
4f7f19fd6c2e18da62f38f85f0201839ae4631080d4b51cd5ce952400c8ae10f  attempt-10-compose.log
d6e19b3a2fd39311d952505699e405363754dfe11c0cc750b6b6fbfbb494897c  attempt-11-compose.log
3ca420b88239a598e9ca332bb3be3bc6354612fb70cd0cf5418e3f68024a70e2  attempt-12-compose.log
8d6f862bb98aab87bffad6af984c6fc2300d4c3cf389c05f081accf232dded66  attempt-13-compose.log
```
