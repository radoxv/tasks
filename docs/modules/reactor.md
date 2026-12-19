# Module `tasks.reactor`

Import: `import tasks.reactor`
Source: `reactor/reactor.v`, `reactor/timer_heap.v`, `reactor/reactor_linux.c.v`, `reactor/reactor_default.c.v`
Error codes: `30400..30499`
Runtime dependencies: `collections.slots`, `memory`, `base.errors`, `base.context`, `sync`, `sync.stdatomic`, `time`.

## Responsibility

Single-waiter high-concurrency I/O readiness, monotonic timer, cross-thread
wakeup, and bounded completion event loop:
- **Linux (`reactor_linux.c.v`):** native `epoll_create1(EPOLL_CLOEXEC)` +
  `eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)` for O(1) level-triggered fd
  readiness multiplexing and lock-free wakeups.
- **Non-Linux / Windows (`reactor_default.c.v`):** V's recognized `_default.c.v`
  fallback providing an honest portable wakeup, monotonic timer, and completion
  backend reporting `BackendKind.portable` and `native_fd_readiness: false`
  (POSIX fd registration returns `err_unsupported`).
- **Generational `Registration`, `TimerHandle`, `CompletionHandle`:** slots
  retire upon generation exhaustion (`.retire_slot`); stale events after
  `deregister()` or `cancel_timer()` are deterministically discarded.
- **Monotonic timers with clock-domain checking:** driven by `cfg.clock`
  (`MonotonicClockRef`); `wait_into` rejects contexts on a mismatched clock
  domain (`err_clock_domain_mismatch`). The preallocated indexed timer heap
  peeks in O(1) and inserts, cancels, or pops in O(log N) for N live timers.
  Equal deadlines fire in submission order; cancellation removes the node.
- **Bounded `CompletionOp`:** executes on the `wait_into` thread and tags each
  delivered `Event` with its unique `completion_id` (`native_io_uring` honestly
  reports `false`). Work is dequeued FIFO. Canceling queued work unlinks it in
  O(1) without reordering survivors.

## Error Codes

| Constant | Code | `base.errors.Code` | Trigger |
|---|---|---|---|
| `err_invalid_config` | `30401` | `.invalid_input` | Non-positive or out-of-range capacities, `poll_step <= 0`, or invalid `MonotonicClockRef` |
| `err_uninitialized` | `30402` | `.invalid_input` | Operation on zero-value or destroyed `Reactor` |
| `err_closed` | `30403` | `.closed` | Operation on closed `Reactor` |
| `err_canceled` | `30404` | `.canceled` | `wait_into` canceled via `ctx` |
| `err_deadline_exceeded` | `30405` | `.timeout` | `wait_into` deadline expired before any event |
| `err_limit_exceeded` | `30406` | `.limit_exceeded` | Registration, timer, or completion capacity reached |
| `err_invalid_handle` | `30407` | `.invalid_input` | Zero-value or invalid handle |
| `err_stale_handle` | `30408` | `.conflict` | Handle generation no longer matches live slot |
| `err_store_mismatch` | `30409` | `.conflict` | Handle belongs to a different `Reactor` instance |
| `err_unsupported` | `30410` | `.unsupported` | Native fd registration on `.portable` backend |
| `err_os_failure` | `30411` | `.internal` | Underlying OS `epoll`/`eventfd` syscall error |
| `err_invalid_input` | `30412` | `.invalid_input` | Negative fd, empty `Interest`, nil completion callback, or negative `buf_len` |
| `err_buffer_too_small` | `30413` | `.invalid_input` | `wait_into` called with `out.len == 0` |
| `err_invalid_context` | `30414` | `.invalid_input` | Uninitialized `base.context.Context{}` |
| `err_overflow` | `30415` | `.invalid_input` | Monotonic timer `now_ns + delay_ns` `u64` overflow |
| `err_clock_domain_mismatch` | `30416` | `.invalid_input` | `wait_into` `ctx.clock_source().domain_id() != cfg.clock.domain_id()` |
| `err_busy` | `30417` | `.conflict` | Concurrent second caller entered `wait_into()` |
| `err_context_callbacks_full` | `30418` | `.limit_exceeded` | Context callback table full during `wait_into()` |

## Public API

```v
pub enum BackendKind {
	unset
	epoll
	portable
}

pub struct BackendCapabilities {
pub:
	backend             BackendKind
	native_fd_readiness bool
	native_wakeup_fd    bool
	native_io_uring     bool
}

pub struct Interest {
pub:
	readable bool
	writable bool
}

pub enum EventKind {
	unset
	readiness
	timer
	wake
	completion
}

pub struct Event {
pub:
	kind                  EventKind
	token                 u64
	completion_id         u64 // matches CompletionHandle.id() when kind == .completion
	readable              bool
	writable              bool
	read_hangup           bool // Linux EPOLLRDHUP: peer closed its write direction
	hangup                bool
	error_flag            bool
	completion_bytes      int
	completion_error_code int
}

pub type CompletionFn = fn (voidptr, &u8, int) !int

pub struct CompletionOp {
pub:
	token     u64
	buf_ptr   &u8          = unsafe { nil }
	buf_len   int // >= 0
	work      CompletionFn = unsafe { nil }
	user_data voidptr
}

pub struct ReactorConfig {
pub:
	max_registrations int                    // >= 1
	max_timers        int                    // >= 1
	max_completions   int                    // >= 1
	poll_step         time.Duration          // > 0 (bounded wake/manual-clock poll slice)
	clock             bctx.MonotonicClockRef // valid
}
```

Thread-safety: single active waiter for `wait_into()`; `wake()`, `after()`,
`cancel_timer()`, `try_submit()`, `cancel_completion()`, and `close()` are
mutex-synchronized and safe from other threads while `Reactor` is alive.

- `new_reactor(cfg ReactorConfig) !Reactor`
- `(r &Reactor) capabilities() BackendCapabilities`
- `(mut r Reactor) register_fd(fd int, interest Interest, token u64) !Registration`
- `(mut r Reactor) modify_fd(reg Registration, interest Interest) !`
- `(mut r Reactor) deregister(mut reg Registration) !`
- `(mut r Reactor) close_registration(mut reg Registration) !` (idempotent; preserves `reg` on error)
- `(mut r Reactor) after(delay_ns u64, token u64) !TimerHandle`
- `(mut r Reactor) cancel_timer(h TimerHandle) !bool`
- `(mut r Reactor) try_submit(op CompletionOp) !CompletionHandle` (non-blocking)
- `(mut r Reactor) cancel_completion(h CompletionHandle) !bool`
- `(r &Reactor) wake() !` (coalesced cross-thread wakeup)
- `(mut r Reactor) wait_into(mut ctx bctx.Context, mut out []Event) !int`
- `(mut r Reactor) close()` / `(r &Reactor) is_closed() bool`
- `(mut r Reactor) destroy()`
- Handle accessors: `(h Registration) is_valid() bool`, `fd() int`, `token() u64`; `(h TimerHandle) is_valid() bool`, `token() u64`; `(h CompletionHandle) is_valid() bool`, `id() u64`, `token() u64`.

## Key Invariants

1. **Single-waiter, coalesced wakeups & fd-close quiescence:** Only one
   `wait_into()` runs at a time (`err_busy` on concurrent entry). Producers
   publish logical work (queued completions, timers, `user_wake_pending`, context
   cancellation, or `closed`) followed by a `seq_cst` `wake_seq` increment, then
   coalesce redundant OS `eventfd` writes / semaphore posts via atomic
   `wake_notified` (published only after the backend write succeeds under
   `wake_mtx`). Before blocking in `epoll_wait` / portable wait, `wait_into()`
   drains & re-arms `wake_notified = 0` under `wake_mtx` and re-checks
   `wake_seq` and all logical work sources (Dekker protocol: zero lost wakeups
   under operational backend primitives, zero nested locks between `mtx` and
   `wake_mtx`). Concurrent threads calling `wake()` alongside teardown must
   hold an independent `clone_handle()`; last-handle `destroy()` waits for any
   in-flight `wait_into()` and `wake()` before closing OS fds.
2. **Level-triggered epoll & stale-event suppression:** Linux registrations are
   level-triggered; deregistering removes the fd via `EPOLL_CTL_DEL` and
   increments/retires the generation so any stale event already in kernel
   batches is discarded. `u64(0xffff_ffff) << 32` is reserved for the wake fd.
   Linux preallocates `max_registrations + 1` kernel entries (including the
   wake fd), subject to the kernel `epoll_wait` limit; caller output bounds
   each poll. The fd is borrowed: deregister before closing or replacing it.
   `close_registration()` also accepts empty or stale same-reactor handles.
   Linux retires a registration if the watched fd is already closed and still
   invalid. Do not retry after the fd number has been reused; an open duplicate
   can keep a closed fd's kernel watch alive until the duplicate is closed.
   Other OS deletion failures leave the live registration and handle unchanged;
   foreign handles return `err_store_mismatch`.
   `read_hangup` and `hangup` report `EPOLLRDHUP` and `EPOLLHUP` independently.
   Use `read_hangup` (and read through EOF) for peer write shutdown; on TCP
   even a peer `close()` need not produce `EPOLLHUP`. Unread bytes may remain,
   and the local write side can still be usable.
3. **Completion identity & buffer pinning:** `Event.completion_id` uniquely
   identifies the completed `CompletionHandle.id()` even when multiple ops
   share the same `token`. Callers keep `[buf_ptr .. buf_ptr + buf_len)` and
   `user_data` live until that `.completion` event, `cancel_completion() ==
   true`, or last-handle `Reactor.destroy()`.
   If polling fails after writing events, `wait_into()` returns their count
   and reports `err_os_failure` on the next open, non-canceled, valid wait,
   without dequeuing new work on that error return.
4. **Clock-domain honesty:** `wait_into()` rejects `ctx` from a different clock
   domain (`err_clock_domain_mismatch`). On `ManualClock`, timers fire
   deterministically on `advance()` + `wait_into()` without wall-clock jumps.
5. **Readiness under a full local batch:** If completions, timers or a wake
   fill the output without readiness, the next wait with live registrations
   reserves room for readiness. With a single output slot it probes
   non-blockingly before taking local work; with multiple slots it polls
   after completion callbacks and leaves a local slot for an already due timer.
   A delivered readiness event gives the following wait local-first priority
   again. Wake or stale kernel entries can delay the readiness turn but do not
   spend it. A reserved slot can go unused when nothing is ready. This does
   not give separate fairness guarantees between
   completions, timers, and user wakes.
