# Module `tasks.resilience`

Import: `import tasks.resilience`
Source: `resilience/resilience.v`
Error codes: `30700..30799`
Runtime dependencies: `base.errors`, `base.context`, `base.clock`, `base.resources`, `memory`, `sync`, `sync.stdatomic`, `time`.

## Responsibility

Composable fault-tolerance primitives with explicit policies, monotonic clocks,
deterministic PRNG seeding, and zero hidden defaults:
- `RetryPolicy`, `compute_backoff_ns`, `retry_run`, `retry_run_with_budget`:
  bounded retry loop with explicit caller idempotency attestation, backoff +
  seeded jitter, predicate classification, context deadline awareness,
  optional `RetryStats` tracking even on failure, and `base.resources.Quota`
  retry budget integration.
- `Breaker` & `BreakerProbe`: ref-counted thread-safe atomic Closed / Open /
  Half-Open circuit breaker with server-tracked `(epoch, probe_id)` probe
  isolation and `probe_timeout_ns` abandonment reclamation.
- `Limiter`: ref-counted thread-safe monotonic integer token-bucket rate
  limiter (zero float drift; rates `>= 1/sec`) with `try_acquire` and
  cooperative `acquire`.
- `Bulkhead` & `BulkheadPermit`: ref-counted thread-safe bounded concurrency
  gate with FIFO grant handoff (zero barging, zero lost wakeups) and
  idempotent release-on-error permits.

## Error Codes

| Constant | Code | `base.errors.Code` | Trigger |
|---|---|---|---|
| `err_invalid_config` | `30701` | `.invalid_input` | Zero/invalid bounds, `.unset` enum, `max_delay_ns < base_delay_ns`, or invalid clock |
| `err_uninitialized` | `30702` | `.invalid_input` | Operation on zero-value or destroyed controller |
| `err_closed` | `30703` | `.closed` | Acquisition on closed `Bulkhead` |
| `err_canceled` | `30704` | `.canceled` | Wait/retry canceled via `ctx` |
| `err_deadline_exceeded` | `30705` | `.timeout` | Context deadline expired |
| `err_circuit_open` | `30706` | `.unavailable` | `Breaker.allow()` rejected in `.open` or saturated `.half_open` |
| `err_bulkhead_full` | `30708` | `.limit_exceeded` | `Bulkhead` `max_waiters` queue saturated |
| `err_retry_budget_exhausted` | `30709` | `.limit_exceeded` | Retry `base.resources.Quota` denied retry token |
| `err_non_idempotent` | `30710` | `.invalid_input` | `RetryPolicy.idempotency == .unset` (caller attestation required before retrying) |
| `err_invalid_input` | `30711` | `.invalid_input` | Nil callback, `tokens == 0`, `tokens > burst`, or invalid attempt index |
| `err_invalid_context` | `30712` | `.invalid_input` | Uninitialized `base.context.Context{}` |
| `err_invalid_probe` | `30713` | `.conflict` | Stale-epoch, already-recorded, duplicate-copy, expired, or cross-breaker `BreakerProbe` |
| `err_overflow` | `30714` | `.invalid_input` | Checked arithmetic overflow |
| `err_context_callbacks_full` | `30715` | `.limit_exceeded` | Context callback table full during `Bulkhead.acquire` |

## Public API

### Retry
```v
pub enum BackoffKind {
	unset
	fixed
	linear
	exponential
}

pub enum JitterKind {
	unset
	none
	full
	equal
}

pub enum IdempotencyMode {
	unset
	idempotent_only
	deduplicated_key
}

pub struct RetryPolicy {
pub:
	max_attempts  int                    // >= 1
	base_delay_ns u64                    // >= 0
	max_delay_ns  u64                    // >= base_delay_ns
	backoff       BackoffKind            // != .unset
	jitter        JitterKind             // != .unset
	seed          u64                    // explicit PRNG seed (any u64 valid)
	idempotency   IdempotencyMode        // != .unset (explicit caller safety attestation)
	clock         bctx.MonotonicClockRef // valid
	poll_step     time.Duration          // > 0
}

pub type RetryPredicateFn = fn (IError, voidptr) bool
pub type RetryOpFn[T] = fn (mut bctx.Context, int, voidptr) !T

pub struct RetryStats {
pub mut:
	attempts       int
	total_delay_ns u64
}

pub struct RetryOutcome[T] {
pub:
	value          T
	attempts       int
	total_delay_ns u64
}
```
- `validate_retry_policy(policy RetryPolicy) !`
- `compute_backoff_ns(policy RetryPolicy, attempt int, rng_state u64) !(u64, u64)` (`attempt >= 1`)
- `retry_run[T](mut ctx bctx.Context, policy RetryPolicy, pred RetryPredicateFn, pred_data voidptr, op RetryOpFn[T], op_data voidptr, mut stats &RetryStats) !RetryOutcome[T]`
- `retry_run_with_budget[T](mut ctx bctx.Context, policy RetryPolicy, mut budget resources.Quota, pred RetryPredicateFn, pred_data voidptr, op RetryOpFn[T], op_data voidptr, mut stats &RetryStats) !RetryOutcome[T]`

### Circuit Breaker (thread-safe ref-counted handle)
```v
pub enum BreakerState {
	unset
	closed
	open
	half_open
}

pub struct BreakerConfig {
pub:
	failure_threshold    u32                    // >= 1
	success_threshold    u32                    // >= 1
	open_duration_ns     u64                    // >= 1
	half_open_max_probes u32                    // >= 1
	probe_timeout_ns     u64                    // >= 1 (reclaims abandoned half-open probes)
	clock                bctx.MonotonicClockRef // valid
}

pub struct BreakerStats {
pub:
	state                 BreakerState
	consecutive_failures  u32
	consecutive_successes u32
	half_open_in_flight   u32
	total_allowed         u64
	total_rejected        u64
	total_trips           u64
}
```
- `new_breaker(cfg BreakerConfig) !Breaker`
- `(b &Breaker) clone_handle() !Breaker`
- `(mut b Breaker) allow() !BreakerProbe`
- `(mut b Breaker) record_success(mut probe BreakerProbe) !`
- `(mut b Breaker) record_failure(mut probe BreakerProbe) !`
- `(mut b Breaker) cancel_probe(mut probe BreakerProbe)`
- `(b &Breaker) state() BreakerState`, `(b &Breaker) stats() BreakerStats`, `(mut b Breaker) reset()`, `(mut b Breaker) destroy()`

### Rate Limiter (`Limiter`, thread-safe ref-counted handle)
```v
pub struct LimiterConfig {
pub:
	rate_per_sec u64                    // >= 1 (integer tokens per second)
	burst        u64                    // >= 1
	clock        bctx.MonotonicClockRef // valid
	poll_step    time.Duration          // > 0
}

pub struct LimiterStats {
pub:
	available_tokens u64
	burst            u64
	rate_per_sec     u64
	total_acquired   u64
	total_rejected   u64
}
```
- `new_limiter(cfg LimiterConfig) !Limiter`
- `(l &Limiter) clone_handle() !Limiter`
- `(mut l Limiter) try_acquire(tokens u64) !bool` (`1 <= tokens <= burst`)
- `(mut l Limiter) acquire(mut ctx bctx.Context, tokens u64) !`
- `(l &Limiter) available() u64`, `(l &Limiter) stats() LimiterStats`, `(mut l Limiter) destroy()`

### Bulkhead (thread-safe ref-counted handle)
```v
pub struct BulkheadConfig {
pub:
	max_concurrent int // >= 1
	max_waiters    int // >= 0 (0 = immediate rejection when saturated)
	max_callbacks  int // >= 1
}

pub struct BulkheadStats {
pub:
	max_concurrent int
	in_use         int
	max_waiters    int
	waiting        int
	total_acquired u64
	total_rejected u64
	closed         bool
}
```
- `new_bulkhead(cfg BulkheadConfig) !Bulkhead`
- `(b &Bulkhead) clone_handle() !Bulkhead`
- `(mut b Bulkhead) try_acquire() !(BulkheadPermit, bool)`
- `(mut b Bulkhead) acquire(mut ctx bctx.Context) !BulkheadPermit`
- `(mut b Bulkhead) close()`, `(b &Bulkhead) in_use() int`, `(b &Bulkhead) stats() BulkheadStats`, `(mut b Bulkhead) destroy()`
- `(p &BulkheadPermit) is_active() bool`, `(mut p BulkheadPermit) release()`

## Key Invariants

1. **Safe retries & single-owner errors:** `RetryPolicy` requires explicit
   `idempotency != .unset` attestation (`err_non_idempotent`), never retries
   `.canceled`/`.timeout` context errors, clamps computed delays to
   `[0, max_delay_ns]`, destroys intermediate attempt errors via
   `errors.destroy_error`, updates `stats` (if non-nil) on every attempt, and
   returns the final attempt's error (owned by caller) when exhausted or
   non-retryable.
2. **Epoch+ID probe isolation & timeout reclamation:** `Breaker` tracks live
   half-open `(epoch, probe_id)` entries server-side; duplicate copies,
   already-recorded probes, and stale-epoch probes fail closed with
   `err_invalid_probe` without affecting the current round. Abandoned half-open
   probes older than `probe_timeout_ns` are reclaimed on `allow()`.
3. **Exact integer token bucket:** Refill tracks integer nanoseconds without
   float drift, clamps tokens to `[0, burst]`, and rejects `tokens == 0` or
   `tokens > burst`.
4. **FIFO grant handoff & ref-counted permits:** `BulkheadPermit.release()`
   transfers the permit slot directly to the head waiter under lock (preventing
   barging); canceled head waiters forward any received grant to the next
   waiter. Shared state stays alive until all `Bulkhead` handles and live
   `BulkheadPermit`s have been destroyed/released.
