# Mathematical Laws & Compliance Suites — `radoxv/tasks`

Each of the 8 modules in `radoxv/tasks` pairs its unit/boundary/concurrency
suite (`<mod>_test.v`) with a deterministic law and reference-oracle suite
(`<mod>_laws_test.v`) using pinned PRNG seeds (printed on failure) and
independent models (never reusing internal production predicates as oracles).

---

## 1. `tasks` (`tasks_laws_test.v`)

- **Structured join completeness (zero orphan law):** For any valid sequence of
  `n <= max_tasks` spawned tasks (including mixed successes, failures, and
  cancellations), after `TaskGroup.wait()` or `TaskGroup.destroy()` returns,
  `completed_threads == spawned_threads` identically.
- **Bounded concurrency invariant:** Under `max_concurrency = k`, an atomic
  high-water mark recorded inside running tasks satisfies
  `1 <= peak_active <= min(k, max_tasks)` across randomized task counts and
  durations.
- **Fail-fast propagation law:** Under `.fail_fast`, once task `i` returns
  error code `c`, sibling tasks checking `ctx.is_done()` observe cancellation
  and `group.report().failed >= 1`.
- **Collect-all accounting conservation:** Under `.collect_all`,
  `report.succeeded + report.failed + report.canceled == report.total` and
  `report.recorded_errors + report.dropped_errors == report.failed` with
  `report.recorded_errors <= cfg.max_errors`.
- **Single-consumption task law:** For every `Task[T]`, `wait()` / `try_take()`
  delivers the outcome at most once; subsequent calls fail with
  `err_already_consumed`.
- **Monotonic deadline clamping in `Scope`:** A child `Scope` derived from a
  parent with deadline `D_p` and requested deadline `D_c` always satisfies
  `effective_deadline <= min(D_p, D_c)`.

## 2. `tasks.workers` (`workers/workers_laws_test.v`)

- **Partition disjointness & exact coverage law:** For all `total_len >= 0` and
  `chunk_size >= 1`, `compute_partitions_into` yields contiguous half-open
  intervals `[start_i, end_i)` with `start_0 == 0`, `start_{i+1} == end_i`,
  `end_{k-1} == total_len`, `0 < end_i - start_i <= chunk_size`, and sum of
  lengths `== total_len` (verified against a brute-force index-coverage array).
- **Order-preserving parallel map refinement:** For fixed-seed random input
  arrays and deterministic pure transformations `f`, `map_into[I, O]` across
  varying `(worker_count, chunk_size)` produces bit-for-bit identical `out` to
  the sequential reference loop `for i, x in input { out[i] = f(x) }`, and
  rejects overlapping `input`/`out` backing ranges.
- **Shutdown conservation law:** Submitting `N` jobs to a running `Pool` and
  calling `stop(.drain)` completes all `N` admitted jobs (`completed + failed
  == submitted`, `discarded == 0`); calling `stop(.cancel_now)` satisfies
  `completed + failed + discarded == submitted` with zero orphan workers.
- **Nested-deadlock fail-closed law:** Any blocking `submit`, `for_each`,
  `map_into`, or `stop` invoked from inside a pool worker immediately returns
  `err_nested_deadlock`.

## 3. `tasks.workers.stealing` (`workers/stealing/stealing_laws_test.v`)

- **Single-threaded deque refinement:** Randomized sequences of
  `try_push_bottom`, `pop_bottom`, and `steal` on `WorkDeque[int]` (across
  capacities 2, 4, 8, 16) match an independent plain `[]int` double-ended model
  (`pop_bottom` = LIFO back, `steal` = FIFO front, `0 <= len <= cap`, error
  atomicity on full).
- **Multi-threaded Chase-Lev conservation law (under TSan):** One owner pushing
  and popping `N` distinct unique tokens concurrently with `K <= max_stealers`
  thief threads stealing yields every pushed token **at most once** and (after
  draining) **exactly once** (`popped_set ∩ stolen_set == ∅`,
  `popped_set ∪ stolen_set == pushed_set`).
- **Fork/join completeness & helping-wait law:** For randomized divide-and-conquer
  task trees forked through `JoinGroup` on 1-worker and multi-worker
  `Scheduler`s, `wait()` completes without worker starvation and matches the
  independent sequential recursion oracle; self-waiting returns
  `err_nested_deadlock`.

## 4. `tasks.byteio` (`byteio/byteio_laws_test.v`)

- **Chunk-splitting invariance (differential oracle):** For pinned-seed random
  payloads and adversarial random partial chunk sizes (1..17 bytes per `read` /
  `write` call), `read_exact_ctx`, `write_all_ctx`, `copy_bounded_ctx`,
  `LineReader`, and `ByteWriter` produce byte-for-byte identical output to an
  independent in-memory slice copy.
- **Line-framing & bound law:** Over random byte streams containing LF, CRLF,
  empty lines, and trailing unterminated lines, `LineReader.read_line_into`
  concatenates back to the exact source stream when all lines satisfy
  `len <= max_line_bytes`, and fails with `err_line_too_long` whenever any line
  exceeds `max_line_bytes`.
- **Copy ceiling law:** `copy_bounded_ctx` with finite `max_bytes = M` copies
  `min(src.len, M)` bytes cleanly when `src.len <= M` and returns
  `err_limit_exceeded` without writing byte `M + 1` when `src.len > M`.
- **BytePipe FIFO conservation:** Concurrent `write_ctx` and `read_ctx` across
  wrapping ring boundaries preserve exact byte order and return `io.Eof`
  strictly after `close_write()` and draining all buffered bytes.

## 5. `tasks.reactor` (`reactor/reactor_laws_test.v`)

- **Monotonic timer firing order (ManualClock oracle):** Inserting randomized
  delays into `Reactor.after` backed by `base.clock.ManualClock` and advancing
  virtual time in arbitrary steps fires timers in exact non-decreasing due
  order (matching an independent sorted reference list), unaffected by
  `ManualClock.set_wall` civil jumps.
- **Generational registration / timer stale rejection law:** Any `deregister`
  or `cancel_timer` followed by slot reuse rejects all old handles with
  `err_stale_handle` / `false` and never delivers events for canceled handles.
- **No lost wakeups:** Across repeated cross-thread `wake()` calls issued
  before and during `wait_into()`, the reactor always wakes promptly without
  blocking until timeout.
- **Completion lifecycle conservation:** Every accepted `CompletionOp` reaches
  exactly one terminal outcome: `.completion` event with matching
  `completion_id`, `cancel_completion() == true`, or cancellation on
  `Reactor.destroy()`.

## 6. `tasks.actors` (`actors/actors_laws_test.v`)

- **Order-sensitive single-writer FIFO refinement:** An `Actor[S, M]` receiving
  a sequence of non-commutative state-transition messages (`s = s * 10 + m`)
  from a producer converges to the exact same final state `S` as applying the
  transition sequentially in FIFO order, and satisfies conservation under
  multi-producer concurrency (under TSan).
- **Generational `ActorRef` invalidation law:** Stopping or restarting an
  `Actor` increments its generation and closes the prior incarnation mailbox so
  every old `ActorRef` fails closed with `err_stale_ref`.
- **Supervisor restart-budget automaton (ManualClock oracle):** Against an
  independent sliding-window timestamp reference model, `Supervisor` restarts
  strictly while `restarts_in_window < max_restarts`, expires old restarts once
  `now_ns - ts > window_ns`, escalates deterministically on the
  `(max_restarts + 1)`-th failure within `window_ns` (and returns
  `err_escalated` on subsequent calls), and resets all children under
  `.one_for_all`.

## 7. `tasks.schedule` (`schedule/schedule_laws_test.v`)

- **Timing wheel refinement (ManualClock oracle):** For pinned-seed random
  sequences of `after`, `every`, `cancel`, and `ManualClock.advance` steps
  across multi-round horizons (exceeding `wheel_slots * tick_ns`), fired jobs
  and timestamps match an independent exact priority-queue model.
- **Overrun policy law:**
  - `.fixed_delay`: next due is strictly `finish_ns + period_ns`.
  - `.fixed_rate_coalesce`: advancing across `k` missed periods fires once per
    tick, records `k - 1` `missed_runs`, and advances next due strictly past
    `now_ns`.
  - `.fixed_rate_catchup`: fires at most `max_catchup` runs per tick and counts
    any surplus as `missed_runs`.
- **Generational `JobId` cancellation law:** Canceling a pending job yields
  `.canceled`; a second cancel yields `.already_canceled`; canceling after
  firing yields `.already_fired`; canceling an evicted tombstone yields
  `.stale`; cross-scheduler `JobId` fails with `err_scheduler_mismatch`.
- **Cron & DST brute-force oracle & budget monotonicity law:** For valid
  5-field cron expressions, leap/non-leap century dates (Feb 29 across 2024,
  2096 -> 2104, 2400), fixed offsets, multi-year 200-transition DST tables,
  extreme synthetic `-23:00 -> +23:00` jumps, and overlapping synthetic
  transitions, `Schedule.next_after(t)` and `Schedule.next_after_bounded(t, b)`
  equal the earliest matching UTC occurrence found by an independent
  linear-scan minute-by-minute brute-force oracle. Sweeping `(max_day_probes,
  max_candidates)` satisfies monotonicity: every budget below the confirmation
  threshold fails closed with `err_limit_exceeded` and never returns a
  provisional best timestamp.

## 8. `tasks.resilience` (`resilience/resilience_laws_test.v`)

- **Backoff & seeded jitter bounds law:** Across all `BackoffKind`, `JitterKind`,
  attempt counts `1..64`, and pinned seeds:
  - `0 <= delay <= policy.max_delay_ns` (no `u64` overflow even at attempt 64).
  - Equal seeds produce bit-for-bit identical delay sequences (determinism).
  - `.none` jitter is monotonically non-decreasing in `attempt`.
  - `.equal` jitter lies strictly in `[capped / 2, capped]`.
- **Circuit breaker state-machine & epoch-isolation refinement (ManualClock
  oracle):** For pinned-seed random sequences of `allow`, `record_success`,
  `record_failure`, `cancel_probe`, `reset`, and `ManualClock.advance`,
  `Breaker` matches an independent 3-state reference automaton on every step,
  rejects duplicate/stale-epoch probes with `err_invalid_probe`, and reclaims
  abandoned half-open probes after `probe_timeout_ns`.
- **Token bucket conservation law (ManualClock oracle):** Over random
  `(advance, try_acquire)` sequences with integer arithmetic,
  `0 <= available <= burst`, total granted tokens never exceed
  `burst + floor(elapsed_ns * rate_per_sec / 1_000_000_000)`, and backwards
  clock inputs never corrupt token state.
- **Bulkhead bounded concurrency, FIFO grant handoff & release-on-error law:**
  Under multi-threaded contention (TSan), `0 <= in_use <= max_concurrent` at all
  times, `waiting <= max_waiters`, canceling a head waiter passes its grant on
  without lost wakeups, and releasing permits via `defer` returns `in_use == 0`
  even when operations fail or all `Bulkhead` handles are destroyed first.
