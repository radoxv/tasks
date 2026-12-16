# Ownership, Lifetime (`-gc none`), Concurrency, and Error Atomicity

This document specifies the memory, ownership, thread-lifetime, quiescence,
memory-ordering, buffer-pinning, and error-atomicity contracts for
`radoxv/tasks` under both **V default GC** and **`-gc none`** (targeted for
**0 leaks** under Linux GCC ASan/LSan/UBSan via `make lsan` and **0 data
races** under GCC ThreadSanitizer via `make tsan`).

V does not provide static move-only borrow checking or automatic RAII
destructors. `radoxv/tasks` therefore enforces deterministic lifecycle through
single-owner handles, ref-counted shared concurrent states (`clone_handle()` +
per-handle `destroy()`), strict separation between construction (`new_*`, zero
background threads) and activation (`start()` / `stop()` / `destroy()`),
explicit quiescence fences before state or `user_data` deallocation,
generational handle retirement, static-literal `StructuredError` returns, and
sanitizer verification.

---

## 1. Dual-Mode Ownership & Concurrency Matrix (GC Default & `-gc none`)

| Category | Public types | Thread-safety | Cleanup under `-gc none` | Copy / sharing rule |
|---|---|---|---|---|
| **Value (0 heap)** | All `*Config`, `*Options`, `*Policy`, `*Stats`, `*Report`, `*Entry`, `Partition`, `CopyResult`, `LineResult`, `Interest`, `Event`, `BackendCapabilities`, `Registration`, `TimerHandle`, `CompletionHandle`, `CompletionOp`, `ChildHandle`, `DrrQueueHandle`, `DrrDelivery[M]`, `JobId`, `CancelOutcome`, `TickReport`, `DstTransition`, `SearchBudget`, `BreakerProbe`, `ReaderRef`, `WriterRef` | Value (no shared mutable state) | None (`RetryOutcome[T]` follows caller `T` domain; `Schedule` clones `TimezoneSpec.transitions` and frees in `Schedule.destroy()`) | Freely copyable (`BreakerProbe` is epoch+ID tracked server-side, so duplicate consumption fails closed) |
| **Single-owner externally synchronized / single-waiter** | `Scope`, `Task[T]`, `TaskGroup`, `LineReader`, `ByteWriter`, `BoundedReader`, `Supervisor`, `WheelScheduler`, `Schedule`, `Reactor` (single active waiter; `wake()` thread-safe), `JoinGroup` | Single owner (except documented thread-safe `Scope.cancel()`, `Task.cancel()`, `TaskGroup.cancel()`, `Reactor.wake()`) | Call `destroy()` idempotently | **Single owner only:** never destroy shallow copies |
| **Ref-counted shared-state concurrent handle** | `Pool`, `Scheduler` (`workers.stealing`), `WorkDeque[T]` / `WorkStealer[T]`, `BytePipe`, `Mailbox[M]`, `ActorRef[M]`, `Actor[S, M]`, `DrrDispatcher[M]`, `Breaker`, `Limiter`, `Bulkhead`, `BulkheadPermit` | Thread-safe across cloned handles (except `WorkDeque[T]` bottom ops = single owner; `Pool`/`Scheduler`/`Actor` lifecycle `start`/`stop`/`destroy` = single controller owner while `clone_handle()` / `actor_ref()` / `clone_stealer()` allow safe cross-thread submission/probing) | Call `destroy()` on every owned handle (or `release()` on `BulkheadPermit`); shared heap state frees when atomic/locked `ref_count == 0` | **Single owner per handle:** call `clone_handle()` / `clone_stealer()` / `actor_ref()` while source is live before cross-thread handoff; never destroy shallow copies |

---

## 2. Structured Thread Lifetimes, Quiescence Fences, and Payload Ownership

1. **`new_*` never spawns hidden threads:** `new_pool`, `new_scheduler`
   (`workers.stealing`), `new_actor`, `new_supervisor`, `new_reactor`, and
   `schedule.new_wheel_scheduler` perform only bounded local validation and
   allocation. Threads start strictly on explicit `start()` (or `spawn_task` /
   `TaskGroup.spawn`).
2. **Explicit quiescence point per API (when `user_data` / buffers may be freed):**
   - **`Task[T]`:** A canceled `Task.wait(mut wait_ctx)` returning `err_canceled`
     or `err_deadline_exceeded` does **NOT** join the worker thread and does
     **NOT** consume the task outcome — the worker may still access `user_data`!
     Quiescence is reached **only** when `Task.wait()` returns the task's own
     result/error OR when `Task.destroy()` returns (which cancels the task's
     child context and performs a private unconditional OS thread join before
     freeing `TaskState[T]`).
   - **`TaskGroup`:** `TaskGroup.wait(mut ctx)` closes admission, propagates
     `ctx` cancellation to the group scope, and **unconditionally joins every
     spawned thread** (without holding the worker completion mutex during OS
     joins) before returning. `TaskGroup.destroy()` likewise cancels and joins
     every spawned thread if `wait()` was not called. Both are full quiescence
     fences.
   - **`Pool` (`tasks.workers`):** `for_each` and `map_into` wait for every
     admitted chunk (including chunks canceled or discarded under `.cancel_now`)
     before returning. For `try_submit` / `submit`, quiescence for queued
     `user_data` is reached when `Pool.stop(mode)` or `Pool.destroy()` returns.
   - **`Scheduler` & `JoinGroup` (`tasks.workers.stealing`):** `JoinGroup.wait`
     and `JoinGroup.destroy` wait until every admitted fork reaches a terminal
     accounting state (executed, failed, or discarded by `stop(.cancel_now)`).
     For standalone `Scheduler.submit`, quiescence is `Scheduler.stop(mode)` /
     `Scheduler.destroy()`.
   - **`Reactor` (`tasks.reactor`):** For `CompletionOp`, quiescence for both
     `[buf_ptr .. buf_ptr + buf_len)` and `user_data` is reached when
     `wait_into()` delivers the `.completion` `Event` carrying matching
     `completion_id`, when `cancel_completion()` returns `true`, or when
     last-handle `Reactor.destroy()` returns.
   - **`WheelScheduler` (`tasks.schedule`):** `cancel(id)` returning `.canceled`
     or `.already_fired` / `.already_canceled` means the callback will not run
     again; returning `.in_progress` means `tick()` is currently executing the
     callback, so `user_data` MUST remain live until `tick()` (or `destroy()`)
     returns.
   - **`Actor[S, M]` (`tasks.actors`):** `Actor.stop(mode)` and `Actor.destroy()`
     join the single actor thread before returning.
   - **`Supervisor` (`tasks.actors`):** Synchronous deterministic controller
     (spawns 0 threads); `reset_fn`/`run_fn` execute synchronously on the caller's
     thread during `evaluate_failure` / `run_supervised`.
3. **Discarded & generic payload domain (`-gc none`):**
   - Generic values (`T`, `M`, `S`, `I`, `O`) and queued `user_data` follow the
     externally owned / POD value domain (identical to `radoxv/collections`):
     containers and executors do not run user destructors on `T`/`M`/`user_data`
     when discarding queued jobs under `stop(.cancel_now)` or `Actor.stop(.immediate)`
     (counted in `WorkerStats.discarded` / `ActorStats.discarded`), or on
     untaken `Task[T]` values on early `destroy()`. Callers storing heap
     pointers inside `T`/`M`/`user_data` must retain ownership externally until
     the quiescence fence above.
   - **`IError` handoff protocol (single owner, 0 leaks / 0 UAF):**
     - `Task[T]`: worker transfers its returned `IError` ownership into
       `TaskState[T]` once; `wait()` moves it out to the caller once; if
       unconsumed on `Task.destroy()`, `destroy()` frees it via
       `errors.destroy_error`.
     - `TaskGroup`, `Pool`, `JoinGroup`: worker extracts `(code, category)` from
       any task error and immediately frees the task's `IError` via
       `errors.destroy_error(err)` on the worker thread, storing only value-type
       `(code, category)` entries and returning a fresh `errors.new_literal` to
       the waiter.
     - `RetryPolicy` (`retry_run`): lends each intermediate attempt error to
       `pred(err, pred_data)` without transferring ownership, then destroys it
       via `errors.destroy_error(err)` before the next retry; the final
       unretried/exhausted error is returned to the caller (caller destroys it).

---

## 3. Synchronization, Wakeups, and Memory Ordering

1. **Strict lock order with `base.context` (zero self-deadlock on deadline):**
   Upstream `base.context.Context.cause_code()` and `remaining()` can evaluate
   an expired deadline and synchronously invoke registered callbacks, and
   `CancellationRegistration.close()` waits for callback quiescence. Therefore,
   every cooperative blocking operation (`Task.wait`, `Pool.submit`,
   `stealing.Scheduler.submit`, `BytePipe.read_ctx`/`write_ctx`,
   `Reactor.wait_into`, `Mailbox.send`/`receive`, `Bulkhead.acquire`) MUST:
   - Never call `ctx.check()`, `ctx.cause_code()`, `ctx.remaining()`,
     `ctx.on_cancel()`, or `reg.close()` while holding any component mutex.
   - Initialize the durable per-waiter signal before `ctx.on_cancel`.
   - Lock the component mutex only to inspect state and link/unlink the waiter;
     unlock before sleeping; unlink under lock and unlock before `reg.close()`
     and waiter deallocation.
2. **Chase-Lev `WorkDeque[T]` (`tasks.workers.stealing`) 5-step ownership protocol:**
   - Explicit `WorkDequeConfig{ capacity int, max_stealers int }` allocates
     `total_slots = capacity + max_stealers` payload slots and caps live
     `clone_stealer()` handles at `max_stealers` (`err_limit_exceeded` beyond
     cap), mathematically guaranteeing a free payload slot whenever
     `len < capacity` (zero transient slot starvation, zero spinning).
   - `top` and `bottom` start at `1` (preventing initial `u64` underflow on
     `bottom - 1`); all accesses to `top`, `bottom`, `ring[i]`, `free_head`,
     and `slot_next[s]` use `sync.stdatomic` `seq_cst` operations.
   - **Single-popper free stack:** only the owner pops from `free_head` (owner +
     thieves push returned slots); a 32-bit monotonic tag + single popper makes
     free-stack pop ABA-free.
   - **Step 1 (owner push):** check `bottom - top < capacity`, pop free slot `s`,
     write `slots[s] = value`, `store_u64(&ring[b & mask], u64(s))`,
     `store_u64(&bottom, b + 1)`.
   - **Step 2 (thief steal):** `t = load_u64(&top)`, `b = load_u64(&bottom)`;
     if `t >= b` return `none`; capture `s = load_u64(&ring[t & mask])`
     **BEFORE** CAS; run `compare_and_swap_u64(&top, t, t + 1)`; **ONLY AFTER**
     winning CAS read `val := slots[s]` and push `s` back to `free_head`.
   - **Step 3 (owner pop):** `b = load_u64(&bottom) - 1`; `store_u64(&bottom, b)`;
     `t = load_u64(&top)`. If `t > b`, restore `store_u64(&bottom, t)` and
     return `none`. Otherwise capture `s = load_u64(&ring[b & mask])`. If
     `t == b` (last-item race), run `won := compare_and_swap_u64(&top, t, t + 1)`
     and `store_u64(&bottom, b + 1)`; if `!won`, do NOT read `slots[s]` and
     return `none`. Only after winning read `val := slots[s]` and push `s` to
     `free_head`.
3. **Nested deadlock prevention (`Pool` & `JoinGroup`):**
   - `Pool.start()` synchronizes worker TID publication via a startup barrier
     before returning so the very first callback sees its own TID in
     `is_worker_thread()`. Calling blocking `submit`, `for_each`, `map_into`, or
     `stop()` from a pool worker fails closed with `err_nested_deadlock` BEFORE
     mutating admission/closed state. Non-blocking `try_submit` is always safe.
   - `JoinGroup.wait(mut ctx)` called from a worker of the same `Scheduler`
     rejects waiting on its own enclosing group (`err_nested_deadlock`) and
     helps execute other ready tasks when waiting on a child group (preventing
     1-worker starvation deadlock).
4. **Reactor single-waiter & fd-close quiescence:**
   - Only one thread may execute `Reactor.wait_into()` at a time (concurrent
     second caller fails closed with `err_busy`).
   - `wake()` acquires a dedicated `wake_mtx`, checks `!closed`, and writes to
     `eventfd` (or sets portable wake flag + posts semaphore). `close()` sets
     `closed = true`, sends one final wake under `wake_mtx`, and rejects new
     admissions; `destroy()` waits for any active `wait_into()` to exit before
     closing `epoll_fd` and `eventfd` (zero writes to recycled fds).
5. **Actor snapshot isolation & incarnation-bound `ActorRef[M]`:**
   - The actor thread copies committed `S` into a shadow snapshot under
     `snap_mtx` **between** message handler invocations (never holding
     `snap_mtx` across `handler`), so `state_copy()` never tears `S` and never
     deadlocks if called reentrantly. `S` must be an independently copyable
     value without external mutated aliases.
   - Each `Actor` start/restart incarnation owns a distinct ref-counted
     `Mailbox[M]` + `alive` flag bound to `ActorRef[M]`; stopping closes and
     marks that incarnation dead so blocked sends wake with `err_stale_ref` and
     can never enter a restarted incarnation.
6. **Bulkhead FIFO grant transfer:**
   - Under mutex, `BulkheadPermit.release()` directly transfers the permit slot
     to the head waiter (`waiter.granted = true`, `in_use` unchanged so no
     barger can steal it) and posts its semaphore. If the woken waiter already
     canceled before observing `granted`, it re-acquires the lock and forwards
     the grant to the next waiter (or decrements `in_use`). Shared bulkhead
     state is ref-counted across all `Bulkhead` handles AND live permits.

---

## 4. Platform FFI & Generational Handle Retirement

1. **Confined OS FFI (`reactor/reactor_linux.c.v` + `reactor/reactor_default.c.v`):**
   - Only `reactor/reactor_linux.c.v` includes `<sys/epoll.h>`,
     `<sys/eventfd.h>`, `<unistd.h>`, and `<errno.h>`. Non-Linux platforms
     compile V's recognized fallback `reactor/reactor_default.c.v` with zero
     POSIX headers.
   - `epoll_event.data.u64` packs `(u64(slot) << 32) | u64(gen)` (validated
     `u32` slot, non-zero `u32` generation); `u64(0xffff_ffff) << 32` is
     exclusively reserved for the `eventfd` wake cookie.
2. **Generational slot retirement (no silent wraparound):**
   - `Registration`, `TimerHandle`, `CompletionHandle`, `ChildHandle`, and
     `JobId` bind to process-unique non-zero instance IDs and retire exhausted
     slots at `max_generation` (using `collections.slots` `.retire_slot`
     discipline). `WheelScheduler` retains a bounded tombstone history and
     returns `CancelOutcome.stale` if a valid-instance `JobId`'s slot was
     reused past its generation.
3. **Borrowed monotonic clocks (`base.context.MonotonicClockRef`):**
   - When backed by `base.clock.ManualClock`, the caller MUST keep the
     `ManualClock` alive until every `Reactor`, `Supervisor`, `WheelScheduler`,
     `Breaker`, and `Limiter` borrowing its `monotonic_source()` has been
     destroyed.

---

## 5. Error Atomicity Matrix

| Module | Operations | State on Error |
|---|---|---|
| `tasks` | `new_scope`, `spawn_task`, `new_group`, `TaskGroup.spawn`, `Task.wait`/`try_take` | Rejected config/limit/context/already-consumed leaves task/group counters and handles unchanged |
| `tasks.workers` | `new_pool`, `start`, `try_submit`, `submit`, `for_each`, `map_into`, `stop` | Rejected config/state/nested-deadlock/length-mismatch/overlap leaves pool state and `out` untouched; mid-batch item error documents completed disjoint chunks |
| `tasks.workers.stealing` | `WorkDeque.try_push_bottom`, `clone_stealer`, `Scheduler.start`/`submit`/`stop`, `JoinGroup.fork` | Deque indices/slots and scheduler state unchanged on `err_full`, `err_closed`, `err_canceled`, `err_limit_exceeded`, `err_nested_deadlock` |
| `tasks.byteio` | Config validation, `LineReader.read_line_into` (`err_buffer_too_small` / `err_line_too_long`) | Config/bound validation before transfer leaves state untouched; `read_exact_ctx` / `write_all_ctx` / `copy_bounded_ctx` explicitly document partial byte progress on underlying I/O or ceiling error (caller receives progress via `TransferProgress` / `CopyResult`, no rollback of already-transferred bytes) |
| `tasks.reactor` | `register_fd`, `modify_fd`, `deregister`, `after`, `cancel_timer`, `try_submit`, `wait_into` (`err_buffer_too_small`/`err_busy`/`err_clock_domain_mismatch`) | Slot table, epoll registrations, timer table, completion queue, and `out` unchanged on error |
| `tasks.actors` | `Mailbox.try_send`/`send`, `ActorRef.try_send`/`send`, `Actor.start`/`stop`/`restart`, `Supervisor.add_child`/`evaluate_failure`, `DrrDispatcher.add_queue`/`remove_queue`/`try_enqueue`/`dispatch_into` | Mailbox contents, actor generation/state, supervisor child table, and DRR queue rings/deficits unchanged on error |
| `tasks.schedule` | `after`, `every`, `cancel`, `parse_cron`, `Schedule.next_after`, `Schedule.next_after_bounded` | Wheel buckets, job table, and stats unchanged on invalid/overflow/limit/mismatch error |
| `tasks.resilience` | `validate_retry_policy`, `compute_backoff_ns`, `Breaker.allow`/`record_*`, `Limiter.try_acquire`/`acquire`, `Bulkhead.try_acquire`/`acquire` | Circuit state, probe tracking, token balance, active permit count, and waiter queue unchanged on error |

---

## 6. V 0.5.3 `-gc none` and semantic `vlint` rules

1. **Static-literal errors only** (`base.errors.new_literal(...)`); free caught
   errors with `errors.destroy_error(err)` (`mem-or-err-leak`).
2. **No fixed-size array fields in generic structs with `mut` methods** and
   **no `io.Reader`/`io.Writer` interface-boxing calls** under `-gc none`.
3. **Isolate narrow-scalar Result unwraps (`vlang/v#33658`)** into `mut &T` /
   `&T` helpers when a function also owns stack-allocated resource structs.
4. **Avoid `os.stat` (`vlang/v#33522`) and free any `to_wide()` buffers
   (`vlang/v#33659`).**
5. **`vlint.toml`:** Uses schema v2 and semantic build, FFI, and memory rules
   with `gc_none = true` and `v_version = "0.5.3"`. `make lint` requires zero
   errors and warnings across all modules and examples.
