# Module `tasks.workers.stealing`

Import: `import tasks.workers.stealing`
Source: `workers/stealing/stealing.v`
Error codes: `30200..30299`
Runtime dependencies: `tasks`, `tasks.workers`, `collections.queue`, `memory`, `base.errors`, `base.context`, `sync`, `sync.stdatomic`, `time`.

## Responsibility

Specialized work-stealing execution backend for CPU-bound fork/join task graphs
(complements `tasks` and `tasks.workers` without replacing their APIs):
- `WorkDeque[T]` & `WorkStealer[T]`: bounded, lock-free Chase-Lev deque with
  atomic slot-index ring, single-popper tagged Treiber free-slot reclamation,
  and explicit `max_stealers` slot headroom guaranteeing zero transient slot
  starvation.
- `WorkerLocal`: callback-scoped, scheduler-bound owner-local LIFO push handle.
- `Scheduler`: fixed-worker stealing runtime with per-worker `WorkDeque`s and a
  bounded global injection queue.
- `JoinGroup`: structured fork/join group bound to a `Scheduler` with helping
  wait, self-wait deadlock rejection, and terminal accounting even under
  `stop(.cancel_now)`.

## Error Codes

| Constant | Code | `base.errors.Code` | Trigger |
|---|---|---|---|
| `err_invalid_config` | `30201` | `.invalid_input` | Non-power-of-two/too-small capacity, non-positive bounds (`worker_count`, `max_stealers`, `global_queue_capacity`, etc.), or `.unset` policy |
| `err_uninitialized` | `30202` | `.invalid_input` | Operation on zero-value or destroyed handle |
| `err_full` | `30203` | `.limit_exceeded` | `WorkerLocal.push` on full local deque |
| `err_not_started` | `30204` | `.conflict` | Submission or fork before `Scheduler.start()` |
| `err_already_started` | `30205` | `.conflict` | Second `Scheduler.start()` |
| `err_closed` | `30206` | `.closed` | Submission or fork after `Scheduler.stop()` |
| `err_canceled` | `30207` | `.canceled` | Wait or submission canceled via `ctx` |
| `err_deadline_exceeded` | `30208` | `.timeout` | Wait or submission deadline expired |
| `err_limit_exceeded` | `30209` | `.limit_exceeded` | `clone_stealer()` > `max_stealers` or `JoinGroup` `max_tasks` exceeded |
| `err_invalid_input` | `30210` | `.invalid_input` | Nil callback, cross-scheduler `WorkerLocal`, or invalid argument |
| `err_group_failed` | `30211` | `.internal` | One or more forked tasks failed under `.collect_all` in `JoinGroup.wait()` |
| `err_invalid_context` | `30212` | `.invalid_input` | Uninitialized `base.context.Context{}` |
| `err_nested_deadlock` | `30213` | `.conflict` | Worker self-`stop`, blocking worker `submit`, or task waiting on its own enclosing `JoinGroup` |
| `err_context_callbacks_full` | `30214` | `.limit_exceeded` | Context callback table full during blocking wait |

## Public API

### `WorkDeque[T]` & `WorkStealer[T]`
Thread-safety: single owner for `try_push_bottom`/`pop_bottom`; thread-safe
across up to `max_stealers` cloned `WorkStealer[T]` handles for `steal()`.

```v
pub struct WorkDequeConfig {
pub:
	capacity     int // power of two >= 2
	max_stealers int // >= 1; provisions total_slots = capacity + max_stealers
}
```
- `new_work_deque[T](cfg WorkDequeConfig) !WorkDeque[T]`
- `(d &WorkDeque[T]) clone_stealer() !WorkStealer[T]` (capped at `max_stealers` live stealers)
- `(mut d WorkDeque[T]) try_push_bottom(value T) !bool` (owner-only non-blocking LIFO push; `false` when full)
- `(mut d WorkDeque[T]) pop_bottom() ?T` (owner-only LIFO pop)
- `(mut d WorkDeque[T]) steal() ?T` (thread-safe FIFO steal)
- `(mut d WorkDeque[T]) steal_batch_into(mut out []T, max_batch int) !int` (thread-safe FIFO small-batch steal up to `min(out.len, max_batch, max(1, avail / 2))`)
- `(d &WorkDeque[T]) len() int` / `(d &WorkDeque[T]) cap() int`
- `(mut d WorkDeque[T]) destroy()`
- `(mut s WorkStealer[T]) steal() ?T`
- `(mut s WorkStealer[T]) steal_batch_into(mut out []T, max_batch int) !int`
- `(s &WorkStealer[T]) len() int` / `(s &WorkStealer[T]) cap() int`
- `(mut s WorkStealer[T]) destroy()`

### `Scheduler`, `WorkerLocal`, and `JoinGroup`
```v
pub type StealWorkFn = fn (mut WorkerLocal, mut bctx.Context, voidptr) !

pub struct SchedulerConfig {
pub:
	worker_count          int // >= 1
	deque_capacity        int // power of two >= 2
	global_queue_capacity int // >= 1
	max_callbacks         int // >= 1
	max_children          int // >= 1
}

pub struct SchedulerStats {
pub:
	worker_count int
	submitted    u64
	executed     u64
	failed       u64
	discarded    u64
	local_pops   u64
	global_pops  u64
	steals       u64
	running      bool
	closed       bool
}

pub struct JoinGroupConfig {
pub:
	max_tasks     int               // >= 1
	error_policy  tasks.ErrorPolicy // != .unset
	max_callbacks int               // >= 1
	max_children  int               // >= 1
}
```
- `new_scheduler(cfg SchedulerConfig) !Scheduler` (0 threads spawned)
- `(s &Scheduler) clone_handle() !Scheduler`
- `(mut s Scheduler) start() !`
- `(mut s Scheduler) try_submit(work StealWorkFn, user_data voidptr) !bool`
- `(mut s Scheduler) submit(mut ctx bctx.Context, work StealWorkFn, user_data voidptr) !`
- `(mut s Scheduler) new_join_group(mut parent bctx.Context, cfg JoinGroupConfig) !JoinGroup`
- `(mut s Scheduler) stop(mode workers.ShutdownMode) !`
- `(s &Scheduler) stats() SchedulerStats`
- `(mut s Scheduler) destroy()`
- `(mut l WorkerLocal) push(work StealWorkFn, user_data voidptr) !`
- `(l &WorkerLocal) worker_index() int` / `(l &WorkerLocal) local_len() int`
- `(mut jg JoinGroup) fork(work StealWorkFn, user_data voidptr) !`
- `(mut jg JoinGroup) fork_local(mut local WorkerLocal, work StealWorkFn, user_data voidptr) !`
- `(mut jg JoinGroup) wait(mut ctx bctx.Context) !`
- `(mut jg JoinGroup) cancel()`
- `(mut jg JoinGroup) destroy()`

## Key Invariants

1. **5-step Chase-Lev memory ordering & slot bound:** `WorkDeque[T]` captures
   `s = ring[t & mask]` before CAS on `top`, reads `slots[s]` only after winning
   CAS, uses a single-popper tagged atomic Treiber free stack, and provisions
   `capacity + max_stealers` slots so owner pushes never starve when
   `len < capacity`.
2. **Helping join & self-wait rejection:** Calling `JoinGroup.wait(mut ctx)` on
   a worker of the same `Scheduler` rejects waiting on its own enclosing group
   with `err_nested_deadlock`, and executes ready local/stolen/global work
   while waiting on child groups so even a 1-worker scheduler never starves.
3. **Uniform `ErrorPolicy` & `cancel_now` terminal accounting:** Every admitted
   fork reaches exactly one terminal state (executed, failed, or discarded by
   `stop(.cancel_now)`) so `JoinGroup.wait()` / `destroy()` never hangs. Under
   `.fail_fast`, `wait()` propagates the first failing task's code and category;
   under `.collect_all`, `wait()` returns `err_group_failed` (`30211`).
4. **Native parent context derivation (requires `radoxv/base >= 0.2.2`):**
   `new_join_group(mut parent, cfg)` derives a native `base.context` child from
   `parent` via `base.context.with_cancel`, inheriting `parent`'s clock domain,
   deadline, and cancellation/deadline cause, consuming one slot of `parent`'s
   `max_children` quota (not `max_callbacks`), and mapping limit exhaustion to
   `err_context_callbacks_full` (`30214`).
5. **Small-batch stealing & quiescent conservation:** `steal_batch_into`
   performs up to `min(out.len, max_batch, max(1, avail / 2))` individually
   linearizable FIFO Chase-Lev steals (concurrent thieves may interleave without
   drops or duplicates). `Scheduler` steals small batches (`max_batch = 4`) into
   the thief's visible local `WorkDeque` so stolen work remains stealable by
   peers, cancellation stops batching immediately, every task ID executes at
   most once, `new_join_group` fails closed with `err_limit_exceeded` beyond
   the 64-level nesting stack cap, and at quiescence after `stop()`, `steals +
   local_pops + global_pops == executed + failed + discarded`.
