# async-cachelab: a concurrent fetch-on-miss cache in C

A multithreaded in-memory cache that fills itself from a slow backing store.
N client threads replay a request trace against it. The cache is built on a
fixed-size memory pool (first-fit or best-fit allocation, FIFO or Clock
eviction) and has to stay correct and responsive while fetches are in flight.

This was Project 3 in my upper-division systems course at Sacramento State.
It is my implementation of the synchronization and request-handling layer
on top of instructor-provided scaffolding. See [What I wrote vs. what was provided](#what-i-wrote-vs-what-was-provided).

## What problem this solves

A cache that fetches on miss gets four things wrong easily:

1. **Hits stall behind slow fetches** if the lock is held during backing-store I/O.
2. **Cache stampede**: N clients that miss the same key all fetch it.
3. **Unbounded fetch concurrency** overloads the backing store.
4. **Shutdown hangs** if some thread is parked on a condition variable nobody will signal.

`handle_get` / `handle_put` in [`cache.c`](cache.c) address all four with one
mutex, one condition variable, and an in-flight table.

## Build and run

Requires `gcc`, `make`, `python3`; `valgrind` for the memory/race targets.

```sh
make                 # builds ./cachelab (-std=c11 -Wall -Wextra -Werror -pthread)
make test            # trace-property checks + multi-client stress (short)
make test-stress     # same, 20 stress iterations
make test-helgrind   # data-race / lock-order check
make test-valgrind   # memory errors + leak check
```

```
./cachelab <pool_size> <trace_file> <num_clients> -a first|best -e fifo|clock \
           [-f max_fetches] [--latency-ms N] [--jitter] [--sync-fetches N] [--barrier-start]
```

Example: four clients hammering one key (`test_tr/stampede.trace`):

```
$ ./cachelab 1024 test_tr/stampede.trace 4 -f 2 -a first -e clock --barrier-start
MISS req=0 client=3 key=A
FETCH_START req=0 client=3 key=A active=1/2
COALESCED_WAIT req=2 client=1 key=A
COALESCED_WAIT req=3 client=2 key=A
COALESCED_WAIT req=1 client=0 key=A
FETCH_DONE req=0 client=3 key=A size=200
ALLOC req=0 client=3 key=A addr=24 size=200
COALESCED_HIT req=3 client=2 key=A
...
STATS hits=1 coalesced_hits=3 misses=2 fetches=2 fetch_fails=0 peak_fetches=1/2 evictions=0 rejects=0 final_occupancy=300/1024
```

Five requests for `A`, one backing fetch. The other requests waited on the in-flight
record, then reported `COALESCED_HIT`. Thread interleaving varies between runs.

## Design

All shared state (hash index, eviction list, pool, statistics, in-flight table) is
guarded by a single mutex. The lock is released in exactly one place: around
`backing_fetch()`.

```
handle_get(key)                       lock held unless noted
 │
 ├─ shutting down? ───────────────▶ ABORT
 ├─ in hash index? ───────────────▶ HIT            (set reference bit)
 ├─ in in-flight table? ──────────▶ COALESCED_WAIT ─ wait until record.done
 │                                     └─▶ COALESCED_HIT | COALESCED_FAIL | ABORT
 └─ otherwise (this thread is the fetcher):
      MISS; push in-flight record
      wait while active_fetches >= max_fetches        (throttle)
      active_fetches++; FETCH_START
      ── unlock ── backing_fetch() ── relock ──
      active_fetches--; unlink record
      shutdown? ABORT │ failed? FETCH_FAIL │ size 0 or too big? REJECT │ else allocate_and_insert
      record.done = 1; broadcast
      wait until record.waiters == 0          (record lives on this stack frame)
```

Decisions and why:

- **Lock dropped around the fetch only.** Hits, PUTs of other keys, and
  bookkeeping proceed during a slow fetch. The `parallel_hits` check asserts a
  `HIT` lands between `FETCH_START` and `FETCH_DONE` of a slow key.
- **Register the in-flight record before waiting for a throttle slot.** Requests
  for a key that is queued behind the throttle coalesce with it instead of each
  queuing for their own fetch slot.
- **In-flight record on the fetcher's stack, with a waiter count.** This avoids a
  heap allocation per miss, but the record must outlive every waiter that holds a
  pointer to it. The fetcher therefore does not return until `waiters == 0`.
  Without that loop, waiters read a dead stack frame (see Verification).
- **One condition variable, `broadcast`, predicate loops everywhere.** Simple and
  hard to get wrong, at the cost of waking threads that go back to sleep
  (thundering herd). Per-key or per-throttle condition variables would avoid that.
- **PUT waits for an in-flight fetch of the same key.** Otherwise the fetch could
  complete afterwards and overwrite the newer PUT value. Oversized PUTs are
  rejected before the existing entry is touched.
- **Shutdown is a flag plus a broadcast.** Every wait loop includes
  `!shutdown` in its condition. A fetcher already inside `backing_fetch` finishes
  the call, sees the flag, and emits `ABORT` without inserting.

## Verification

| Check | What it demonstrates |
|---|---|
| `tests/check_p3.py` (provided) replays traces and checks the event log: no key in flight twice, `active_fetches <= max_fetches`, every request ends in exactly one terminal event, evictions free what was allocated, final `STATS` matches the events | Protocol invariants |
| Stampede trace, 4 clients | 6 requests, 2 backing fetches |
| Throttle trace, 6 distinct misses, `-f 2` | `peak_fetches=2/2`; never above 2 |
| Failure and oversize trace | Waiters on a failed fetch get `COALESCED_FAIL`, not a hang |
| Shutdown trace | Threads blocked on the throttle or on an in-flight key all exit |
| Stress trace x 2/4/8 clients x `-f 1/2/4`, with `--jitter` | Random backing latency shuffles interleavings |
| `valgrind --tool=helgrind` on stampede and stress | 0 errors reported |
| `valgrind --leak-check=full` on stress and shutdown | 0 errors, all heap blocks freed |

**Mutation checks** (reproduce in a scratch copy of `cache.c`):

- Delete the `while (fli.waiters > 0)` loop at the end of `handle_get`: Valgrind
  reports `Invalid read of size 4` from waiters reading the finished record.
- Hold the lock across `backing_fetch` (remove the unlock/relock pair): the
  stampede check fails with `coalesced_hits` of 0, because a waiter never gets to
  run while the lock is held.

### A real bug I hit: fetcher and waiters waiting on each other

Early on, threads hung on condition variables. The fetching thread was waiting for its
coalesced waiters to finish, while the waiters were waiting for the fetching thread, and
neither side was signaled. There are two handoffs and each needs a wakeup: the fetcher
sets `done = 1` and broadcasts (waiters wait on `!done`), and each waiter decrements
`waiters` and broadcasts (the fetcher waits on `waiters > 0`). The fix was to broadcast
after every state change another thread's predicate depends on, and to re-check
predicates in loops. Shutdown also broadcasts so no wait is unbreakable.

### Known flake in the provided `parallel_hits` check

`tests/check_p3.py` fails intermittently at the parallel-hits step on a
2-core Linux machine, roughly 1 run in 4 under `--stress`. The failing log shows the
slow `GET` starting after all six `HIT`s already finished. The thread that took that
request had not yet reached `handle_get`, which is scheduling in the provided
dispatcher, not a cache bug. The check measures overlap that the harness cannot
guarantee. A deterministic version would hold the hits until after `FETCH_START`.

## Event vocabulary

`HIT`, `MISS`, `COALESCED_WAIT`, `COALESCED_HIT`, `COALESCED_FAIL`, `FETCH_START`,
`FETCH_DONE`, `FETCH_FAIL`, `REJECT`, `ALLOC`, `EVICT`, `COALESCE` (pool free-block
merge), `PUT`, `UPDATE`, `ABORT`, `SHUTDOWN`, and a final `STATS` line.

## Limitations and what I would improve next

- One global lock. Fine for this workload, but a real cache would shard the lock
  by hash bucket and keep the pool allocator under its own lock.
- Single shared condition variable causes spurious wakeups under heavy contention.
- A coalesced waiter reports `COALESCED_HIT` when the fetch succeeded, even if
  the entry was evicted by another thread before the waiter woke. It is counted
  as a hit, but the data may already be gone.
- Fetch outcomes are magic integers (1 success, 2 fail/reject, 3 abort) in
  `cache.c`. They should be an `enum`.
- `cache_init` does not check `pthread_mutex_init` / `pthread_cond_init` return values.
- The in-flight table is a linked list, so lookup is O(number of in-flight keys).

## What I wrote vs. what was provided

**Written by me** (all in [`cache.c`](cache.c)):

- `struct cache_sync` (mutex, condition variable, in-flight table, active-fetch counter, shutdown flag)
- `cache_init`, `cache_shutdown`, `cache_destroy`
- `handle_get`: the hit, coalesced and fetcher paths, throttling, and in-flight lifetime
- `handle_put`: wait-behind-fetch, reject, update, insert

**Provided by the instructor** (included so the repo builds and runs out of the box;
published with the instructor's explicit permission):

- `main.c` (client threads, CLI), `trace.c` (trace parser), `backing.c` (simulated slow store with latency, failure injection, and throttle/stampede violation counters)
- `pool.c` (first-fit/best-fit allocator with split and coalesce), `index.c` (FNV-1a hash index and eviction list)
- `cachelab.h`, the `evict_fifo_select` / `evict_clock_select` / `evict_one` / `allocate_and_insert` helpers and `output_event` in `cache.c`
- `Makefile`, `tests/check_p3.py`, and the traces in `test_tr/`

## Layout

```
cache.c          my implementation + provided eviction helpers
cachelab.h       shared types and API (provided)
main.c trace.c backing.c pool.c index.c   (provided)
Makefile
tests/check_p3.py    trace verifier + stress runner (provided)
test_tr/*.trace      workloads (provided)
```
