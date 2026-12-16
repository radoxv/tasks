# Module `tasks.actors`

Import: `import tasks.actors`
Source: `actors/actors.v`, `actors/drr.v`
Error codes: `30500..30599`
Runtime dependencies: `collections.queue`, `collections.slots`, `memory`, `base.errors`, `base.context`, `sync`, `sync.stdatomic`, `time`.

## Responsibility

Self-contained actor concurrency with bounded FIFO mailboxes, single-writer
typed actor state (`S` with explicit `HandlerErrorPolicy` and `restart()`),
incarnation-bound generational `ActorRef[M]`, a synchronous deterministic
monotonic-clock `Supervisor` with generational `ChildHandle`s and restart
budgets, and an opt-in zero-hidden-thread Deficit Round Robin multi-mailbox
scheduler (`DrrDispatcher[M]`). Deliberately has **zero dependency** on the
deferred `state` repository.

## Error Codes

| Constant | Code | `base.errors.Code` | Trigger |
|---|---|---|---|
| `err_invalid_config` | `30501` | `.invalid_input` | Non-positive capacities/budgets, invalid clock, or `.unset` policy |
| `err_uninitialized` | `30502` | `.invalid_input` | Operation on zero-value or destroyed mailbox/actor/ref/supervisor |
| `err_not_started` | `30503` | `.conflict` | Operation requiring a running actor (e.g. `actor_ref()` before `start()`) |
| `err_already_started` | `30504` | `.conflict` | Calling `start()` on a running actor, or `restart()` while running |
| `err_closed` | `30505` | `.closed` | Send/receive on closed mailbox |
| `err_canceled` | `30506` | `.canceled` | Blocking send/receive canceled via `ctx` |
| `err_deadline_exceeded` | `30507` | `.timeout` | Blocking send/receive deadline expired |
| `err_stale_ref` | `30508` | `.conflict` | `ActorRef` incarnation closed/stopped/restarted |
| `err_system_mismatch` | `30509` | `.conflict` | `ChildHandle` belongs to a different `Supervisor` or invalid handle |
| `err_limit_exceeded` | `30510` | `.limit_exceeded` | `Supervisor` `max_children` capacity reached or generation exhausted |
| `err_invalid_input` | `30511` | `.invalid_input` | Nil handler/callback or invalid argument |
| `err_escalated` | `30512` | `.unavailable` | Operation invoked on a `Supervisor` that has already escalated |
| `err_invalid_context` | `30513` | `.invalid_input` | Uninitialized `base.context.Context{}` |
| `err_context_callbacks_full` | `30514` | `.limit_exceeded` | Context callback table full during blocking `send`/`receive` |

## Public API

```v
pub enum ActorStatus {
	unset
	idle
	running
	stopped
	failed
}

pub enum HandlerErrorPolicy {
	unset
	continue_running
	stop_actor
}

pub enum RestartPolicy {
	unset
	never
	on_failure
	always
}

pub enum SupervisionStrategy {
	unset
	one_for_one
	one_for_all
}

pub enum StopMode {
	unset
	drain
	immediate
}

pub enum SupervisionDecision {
	unset
	no_restart
	restarted_one
	restarted_all
	escalated
}

pub struct MailboxConfig {
pub:
	capacity    int  // >= 1
	zero_on_pop bool // opt-in best-effort scrubbing
}

pub type HandleFn[S, M] = fn (mut bctx.Context, mut S, M) !

pub struct ActorConfig {
pub:
	mailbox_capacity int                // >= 1
	max_callbacks    int                // >= 1
	max_children     int                // >= 1
	on_handler_error HandlerErrorPolicy // != .unset
	zero_on_pop      bool               // opt-in best-effort scrubbing
}

pub struct ActorStats {
pub:
	processed     u64
	failed        u64
	discarded     u64
	rejected_full u64
	restarts      u32
	generation    u32
	status        ActorStatus
}

pub struct SupervisorConfig {
pub:
	max_children int                    // >= 1
	max_restarts int                    // >= 1
	window_ns    u64                    // >= 1
	strategy     SupervisionStrategy    // != .unset
	clock        bctx.MonotonicClockRef // valid
}

pub type ChildStepFn = fn (mut bctx.Context, voidptr) !
pub type ChildResetFn = fn (voidptr)

pub struct ChildSpec {
pub:
	id        u64
	restart   RestartPolicy // != .unset
	run_fn    ChildStepFn  = unsafe { nil }
	reset_fn  ChildResetFn = unsafe { nil }
	user_data voidptr
}

pub struct SupervisorStats {
pub:
	child_count     int
	total_restarts  u64
	window_restarts int
	escalated       bool
}

pub struct DrrConfig {
pub:
	max_queues int // >= 1
}

pub struct DrrQueueConfig {
pub:
	class_id    u64 // caller-defined class/tenant tag
	capacity    int // >= 1
	quantum     u64 // >= 1 credit per active round
	max_cost    u64 // >= 1 maximum admitted single-message cost
	max_deficit u64 // >= max_cost && >= quantum explicit credit ceiling
}

pub struct DrrDelivery[M] {
pub:
	handle   DrrQueueHandle
	class_id u64
	msg      M
	cost     u64
}

pub struct DrrQueueStats {
pub:
	class_id      u64
	queued        int
	capacity      int
	quantum       u64
	deficit       u64
	rounds        u64
	enqueued      u64
	dispatched    u64
	served_cost   u64
	rejected_full u64
	active        bool
}

pub struct DrrStats {
pub:
	queue_count   int
	active_queues int
	enqueued      u64
	dispatched    u64
	dropped       u64
	served_cost   u64
	rejected_full u64
	closed        bool
}
```

Thread-safety:
- `Mailbox[M]`, `ActorRef[M]`, and `DrrDispatcher[M]` are ref-counted and
  thread-safe via `clone_handle()`.
- `Actor[S, M]` controller lifecycle (`start`, `stop`, `restart`, `destroy`) is
  single-owner; `state_copy()` and `stats()` are thread-safe.
- `Supervisor` is a single-owner synchronous deterministic controller (0 hidden threads).

- `Mailbox[M]`: `new_mailbox[M](cfg)!`, `clone_handle()!`, `try_send(msg)!`, `send(mut ctx, msg)!`, `try_receive()!`, `receive(mut ctx)!`, `close()`, `len()`, `cap()`, `is_closed()`, `destroy()`.
- `ActorRef[M]`: `is_valid()`, `actor_id()`, `generation()`, `clone_handle()!`, `try_send(msg)!`, `send(mut ctx, msg)!`, `destroy()`.
- `Actor[S, M]`: `new_actor[S, M](cfg, initial_state, handler)!` (0 threads spawned), `start()!`, `restart(initial_state S)!`, `actor_ref()!`, `stop(mode)!`, `state_copy()!`, `stats()`, `destroy()`.
- `ChildHandle`: `is_valid() bool`, `equals(other ChildHandle) bool`.
- `Supervisor`: `new_supervisor(cfg)!` (0 threads spawned), `add_child(spec)! ChildHandle`, `evaluate_failure(h ChildHandle) !SupervisionDecision`, `run_supervised(mut ctx bctx.Context, h ChildHandle) !SupervisionDecision`, `stats()`, `reset_budget()`, `destroy()`.
- `DrrQueueHandle`: `is_valid() bool`, `class_id() u64`, `equals(other DrrQueueHandle) bool`.
- `DrrDispatcher[M]`: `new_drr_dispatcher[M](cfg)!` (0 threads spawned), `clone_handle()!`, `add_queue(cfg)! DrrQueueHandle`, `remove_queue(mut h)!`, `try_enqueue(h, msg, cost)! bool`, `try_dispatch()! (DrrDelivery[M], bool)`, `dispatch_into(mut out)! int`, `close()`, `is_closed()`, `queue_stats(h)! DrrQueueStats`, `stats()`, `destroy()`.

## Key Invariants

1. **Single-writer state isolation & non-reentrant snapshot lock:** `Actor[S, M]`
   mutates `S` exclusively on its single actor thread; after each message
   completes, it publishes a copy of `S` under `snap_mtx` (never holding
   `snap_mtx` across `handler`) so `state_copy()` is tear-free and cannot
   deadlock. `S` must be an independently copyable value type.
2. **Explicit `HandlerErrorPolicy`:** `.continue_running` increments `failed`
   and keeps processing; `.stop_actor` increments `failed`, transitions status
   to `.failed`, closes the incarnation mailbox, and exits the actor thread.
3. **Incarnation-bound `ActorRef[M]`:** Each `start()` / `restart()` allocates
   a distinct ref-counted incarnation mailbox and increments `generation`
   (retiring on `u32` exhaustion). Stopping closes that incarnation so even
   already-blocked `send()` calls wake with `err_stale_ref` and never enter a
   restarted incarnation.
4. **Synchronous restart-budget `Supervisor`:** `evaluate_failure(h)` returns
   `.no_restart` / `.restarted_one` / `.restarted_all` / `.escalated` on the
   transitioning failure; once `escalated == true`, subsequent calls fail closed
   with `err_escalated` (`30512`) until `reset_budget()`.
5. **Deficit Round Robin (`DrrDispatcher[M]`):** implements Shreedhar-Varghese
   DRR across bounded generational FIFO mailboxes (`1 <= cost <= max_cost <=
   max_deficit`), resetting deficit to `0` when a mailbox drains to idle,
   conserving `served_cost + deficit == rounds * quantum` for continuously
   backlogged unsaturated mailboxes and `enqueued == dispatched + queued +
   dropped` across `remove_queue()` / `destroy()` (generic payload `M` follows
   the externally owned / POD domain under `-gc none`), fast-forwarding empty
   multi-round gaps in `O(active_queues)` with overflow-safe saturating `u64`
   credits, and never spawning hidden threads.
6. **Honest isolation boundary:** Single-writer discipline isolates memory
   in-process; OS process isolation for untrusted code is external.
