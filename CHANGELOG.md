# Changelog

User-visible changes, newest release first.

## [Unreleased]

## 0.5.2

- `tasks.workers.stealing`: isolate per-worker counters and deque indices on separate cache lines while preserving scheduler statistics.
- Require 60% line coverage per instrumented library source file in Linux CI. Add regression tests for BytePipe waiters, Linux reactor I/O and teardown, and periodic scheduling failures and overflow.

## 0.5.1

- **Release verification:** build the worker startup DRIFT test helper from a clean checkout, including when the release workflow runs the suite directly.

## 0.5.0

- Adopt the 96-rule `gc-none-v053` profile, pin DRIFT `0.19.0`, and use shared
  CI and release workflows `v1.0.11`.
- `tasks.workers`: fix `Pool.start()` startup error propagation so `pool_worker_entry` acquires `st.q.clone_handle()` before posting `start_sem`; any worker initialization failure is counted atomically, stops and joins all spawned threads cleanly, and returns `err_worker_startup_failed` (`30115`) instead of leaving a degraded pool running.
- `tasks.workers`: add persistent zero-alloc `ParallelRegion` (`WaitMode`, `RegionConfig`, `PhaseRange`, `PhaseFn`, `new_parallel_region`, `start`, `run_phase`, `stop`, `destroy`) with generation-based barrier synchronization (`parked_gen` / `coord_wait_gen` CAS + `sync.Semaphore`), deterministic lowest-lane error propagation, nested-deadlock detection, and explicit `new` (0 threads) / `start` / `stop` / `destroy` lifecycle.

## 0.4.0

- `tasks.reactor`: use a preallocated indexed heap for O(log N) timer updates and an intrusive FIFO for O(1) completion cancellation. Preserve events on a late poll failure and give Linux readiness a turn when local work fills the output.
- `tasks.reactor` (Linux): derive the epoll batch from `max_registrations` plus the wake fd. Use `Event.read_hangup` for peer write shutdown (TCP peer close need not set `hangup`). `close_registration()` now returns `!`, reports foreign handles, and leaves a live registration unchanged on an unexpected OS deletion failure.

## 0.3.2

- `tasks.reactor`: stop clearing the shared `user_wake_pending` coalescing bit on slow-path `platform_wake` OS errors (`reactor.v`), preserving previously accepted wakes from concurrent fast-path producers, with deterministic Linux fault-injection regression test `test_law_wake_slow_path_os_error_preserves_pending_wake`.
- `tasks.reactor` (tests): eliminate spurious `err_deadline_exceeded` (`30405`) race in `test_law_wakeup_coalescing_100k_burst_tsan` by publishing producer completion state before emitting an explicit terminal `wake()`, recording producer errors, draining residual wakes before verifying independent post-burst backend re-arming, and adding a bounded barrier regression test (`test_law_wakeup_terminal_publish_after_last_wake_tsan`).
- **Tooling (`vlint.toml` & CI):** enable `vlint 0.3.6` rules `mem-spawn-stack-addr-leak = "error"` (`vlang/v#35004`) and `mem-uninit-voidptr-hazard = "warn"` (76/76 rules), bump `tools/drift/cli-version` to `0.16.2`, and pin shared org workflows to `radoxv/.github` `v1.0.7`.

## 0.3.1
- `tasks.resilience`: remove unsafe immutable-to-mutable waiter cast in `BulkheadInternal.remove_waiter_locked`, check `retry_run` cumulative delay `u64` overflow before acquiring retry budget or sleeping in `wait_for_backoff`, preserve actual `base.context` cancellation causes (e.g., `err_deadline_exceeded`) in `bulkhead_cancel_cb`, and re-check atomic cancellation under the bulkhead mutex before accepting a permit grant.
- `tasks.reactor`: fix portable/Windows wakeup lost-wakeup and stale-token drain races in `reactor/reactor_default.c.v` by keeping `wake_pending` reset exclusive to `platform_drain_wake` under `wake_mtx` and draining all queued semaphore tokens with `try_wait()`, clarify last-handle `Reactor.destroy()` completion payload lifetime in docs, and remove unsafe mutable aliasing in `reactor_test.v`.
- `tasks.workers` & `tasks.workers.stealing`: reject incomplete `Pool.for_each` batches (`admitted_parts < n_parts`) on concurrent `stop(.cancel_now)` instead of reporting false success, close `Scheduler.global_q` strictly before publishing `closed_flag = 1` in `stop_scheduler_state` so concurrent `fork`/`submit` cannot strand tasks after workers exit, fail closed on `WorkDeque.try_push_bottom` `max_u64` index exhaustion, and dynamically preserve per-worker `JoinGroup` ancestry tracking during depth-64 helping waits so self-wait deadlock detection cannot be bypassed.
- `tasks.actors`: mark `Incarnation.alive = 0` and close the mailbox before canceling `root_cancel` in `Actor.stop(.immediate)` / `Actor.destroy()`, recheck immediate-stop after `receive()` before invoking the handler (accounting discarded messages), and make immediate-stop tests deterministic without sleep-based helper races.

## 0.3.0

- `tasks.workers`: add opt-in Guided Self-Scheduling (`GuidedOptions`, `compute_guided_chunk_size`, `Pool.for_each_guided`, and `map_into_guided[I, O]`) using a lock-free atomic iteration cursor that shrinks chunk sizes proportionally to remaining iterations (`min(remaining, max(min_chunk, ceil(remaining / (factor * worker_count))))`) while preserving exact indexed determinism, `ErrorPolicy` (`.fail_fast` / `.collect_all`), nested-deadlock checks, overlap rejection, and `base.context` cancellation.
- `tasks.workers.stealing`: add individually linearizable FIFO small-batch stealing (`WorkDeque.steal_batch_into`, `WorkStealer.steal_batch_into` capped at `min(out.len, max_batch, max(1, avail / 2))`), enable small-batch victim stealing with victim rotation, lock-free `JoinGroup` fast-path accounting, fail-closed `JoinGroup` nesting depth check (`err_limit_exceeded` at depth > 64), pre-allocated per-worker `WorkerLocal` handles, atomic `global_pending` fast-empty checks, and coalesced worker wakeups in `Scheduler` while preserving exact once-per-ID execution and quiescent stats conservation.
- `tasks.actors`: add opt-in zero-hidden-thread Deficit Round Robin multi-mailbox dispatcher (`DrrDispatcher[M]`, `DrrConfig`, `DrrQueueConfig`, `DrrQueueHandle`, `DrrDelivery[M]`, `DrrQueueStats`, `DrrStats` including `dropped` conservation) with explicit per-class quanta, variable message costs, O(active_queues) multi-round fast-forward, overflow-safe saturating credit caps, idle-queue deficit reset, generational handle retirement, and thread-safe ref-counted handles.
- `tasks.reactor`: add Dekker re-arm/re-check wakeup coalescing (`wake_notified` published only after successful backend write + `wake_seq`) to the Linux `epoll`/`eventfd` backend with full portable backend parity so burst `wake()`, `try_submit()`, and earlier-timer `after()` calls coalesce redundant `eventfd` writes with zero lost wakeups across completion, timer, wake, cancellation, and close paths.
- Expand DRIFT contract coverage across `tasks-workers`, `tasks-workers-stealing`, `tasks-actors`, and `tasks-reactor` (8 contracts / 100 cases).

## 0.2.0

- `tasks.schedule`: add `SearchBudget` and `Schedule.next_after_bounded(after, budget)` bounding both civil-day probes (`max_day_probes`, preventing 400-year scans on impossible expressions such as `0 0 30 2 *`) and minute-candidate evaluations (`max_candidates`), rejecting zero or negative bounds fail-closed (`err_invalid_input`), and failing closed with `err_limit_exceeded` (`30606`) without returning a provisional best candidate when either bound exhausts before the earliest UTC match is confirmed.
- `tasks.schedule`: upgrade DST transition resolution to `O(log T)` binary search on locally ordered tables and actual UTC-segment membership on overlapping synthetic tables, resolve active UTC offsets across chained spring-forward shifts, and derive initial search and confirmation bounds from validated transition offset extrema. Preserves `Schedule.next_after` signature and realistic-schedule behaviour identically while correcting earliest-UTC resolution on extreme/overlapping synthetic transition tables and honoring the 400-year window for timestamps more than 400 years before `0000-01-01`.
- CI & release: enable `attach_drift_evidence: true` in `.github/workflows/release.yml`, update CI and documentation runtime dependency pins to `radoxv/base@v0.2.4`, `radoxv/memory@v0.2.0`, and `radoxv/collections@v0.2.0`, and expand `tasks-schedule` DRIFT coverage to 14 cases (8 contracts / 84 cases).

## 0.1.1 — 2026-12-11

- Replaced the `JoinGroup` `on_cancel` parent-bridge workaround in `tasks.workers.stealing` with native `base.context.with_cancel(mut parent, ...)` derivation (consumes parent `max_children` instead of `max_callbacks`, preserves parent deadline cause in `jg_cancel_cb`, requires `radoxv/base >= 0.2.2`).
- Aligned CI and documentation dependency pins to `radoxv/base@v0.2.2` (upstream TSan sibling-release fix and two-phase BFS cancellation propagation).
- Migrated `vlint.toml` to policy schema v2 (`vlint 0.3.2`, all 68 semantic rules active, 0 disabled) and shared org CI defaults.

## 0.1.0 — 2026-12-11

Initial open-source release under the MIT License.

- `tasks`: structured concurrency root module with `Scope` (structured parent), single-value `Task[T]`, bounded `TaskGroup`, explicit `ErrorPolicy` (`.fail_fast` / `.collect_all`), cooperative `base.context` cancellation, and zero-orphan thread join on teardown.
- `tasks.workers`: bounded worker `Pool` with explicit `start()`/`stop(ShutdownMode)` lifecycle, backpressure (`try_submit` / `submit`), nested-pool deadlock detection (`err_nested_deadlock`), disjoint `compute_partitions_into`, `for_each`, order-preserving `map_into[I, O]`, and consistent `WorkerStats` (including `discarded`).
- `tasks.workers.stealing`: lock-free bounded Chase-Lev `WorkDeque[T]` (atomic slot-index ring + single-popper ABA-free tagged free-slot stack with explicit `max_stealers` slot headroom), `WorkStealer[T]`, `WorkerLocal`, work-stealing `Scheduler`, and fork/join `JoinGroup` with helping wait and self-wait rejection.
- `tasks.byteio`: native-first `vlib/io` cancelable `read_exact_ctx`, `write_all_ctx`, `copy_bounded_ctx`, bounded `LineReader` (`read_line_into` with `max_line_bytes`), `ByteWriter`, thread-safe `BytePipe` (`read_ctx`/`write_ctx`), `BoundedReader`, and zero-boxing `ReaderRef`/`WriterRef` adapters.
- `tasks.reactor`: single-waiter Linux `epoll` + `eventfd` (`reactor_linux.c.v`) and cross-platform portable wakeup `Reactor` (`reactor_default.c.v`) with generational `Registration` stale-event filtering, monotonic `base.context.MonotonicClockRef` timers, clock-domain validation, bounded `CompletionOp` dispatch with `completion_id`, and zero-lost-wakeup `wake()`.
- `tasks.actors`: self-contained bounded `Mailbox[M]`, incarnation-bound generational `ActorRef[M]`, single-writer `Actor[S, M]` with explicit `HandlerErrorPolicy` and `restart()`, and synchronous deterministic restart-budget `Supervisor` (`.one_for_one` / `.one_for_all`, generational `ChildHandle`, zero dependency on deferred `state`).
- `tasks.schedule`: monotonic hashed timing-wheel `WheelScheduler` with generational `JobId` cancellation outcomes (`.canceled`, `.already_fired`, `.already_canceled`, `.in_progress`, `.stale`), periodic `OverrunPolicy` + `JobFailurePolicy`, and strict 5-field civil cron `Schedule` (`next_after`) with explicit `TimezoneSpec` and `DstPolicy`.
- `tasks.resilience`: deterministic seeded `RetryPolicy` with backoff/jitter/idempotency attestation and `base.resources.Quota` retry budget, atomic `Breaker` (`.closed` / `.open` / `.half_open` with epoch+ID tracked `BreakerProbe` and `probe_timeout_ns`), integer token-bucket `Limiter`, and `Bulkhead` concurrency gate with FIFO grant transfer and idempotent `BulkheadPermit`.
- Enforces Phase-03 acyclic DAG (`radoxv/base` `v0.2.0`, `radoxv/memory` `v0.1.0`, `radoxv/collections` `v0.1.0` only), dual GC / `-gc none` (`make lsan`, `make tsan`, `vlint` `0.2.1`), and 8 DRIFT behaviour contracts (80 cases).
