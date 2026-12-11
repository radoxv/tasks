# Changelog

User-visible changes, newest release first.

## [Unreleased]

- Replace `JoinGroup` `on_cancel` parent-bridge workaround with native `base.context.with_cancel(mut parent, ...)` derivation (consumes parent `max_children` instead of `max_callbacks`, preserves parent deadline cause in `jg_cancel_cb`, requires `radoxv/base >= 0.2.2`).
- Align CI and documentation dependency pin to `radoxv/base@v0.2.2`.
- Align CI and documentation dependency pin to `radoxv/base@v0.2.1` (upstream TSan fix in `base.context` child release).
- Enable the 5 new `vlint` `0.3.1` rules in `vlint.toml` (`build-os-suffix-hazard`, `ffi-win-macro-conflict`, `mem-interface-box-leak`, `mem-io-break-hazard`, `mem-struct-ptr-eq-hazard`).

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
