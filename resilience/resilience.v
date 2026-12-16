// Module resilience provides idempotency-guarded seeded retries, epoch-isolated
// circuit breakers, exact integer token-bucket rate limiters, and FIFO bulkheads.
module resilience

import base.errors
import base.context as bctx
import base.resources
import memory
import sync
import sync.stdatomic
import time

pub const err_invalid_config = 30701
pub const err_uninitialized = 30702
pub const err_closed = 30703
pub const err_canceled = 30704
pub const err_deadline_exceeded = 30705
pub const err_circuit_open = 30706
pub const err_bulkhead_full = 30708
pub const err_retry_budget_exhausted = 30709
pub const err_non_idempotent = 30710
pub const err_invalid_input = 30711
pub const err_invalid_context = 30712
pub const err_invalid_probe = 30713
pub const err_overflow = 30714
pub const err_context_callbacks_full = 30715

const ns_per_sec = u64(1_000_000_000)
const closed_active_cap = 2048

struct BreakerIdCounter {
mut:
	next u64 = 1
}

const breaker_id_counter = BreakerIdCounter{}

fn next_breaker_id() !u64 {
	ptr := unsafe { &u64(&breaker_id_counter.next) }
	for {
		cur := stdatomic.load_u64(ptr)
		if cur == max_u64 {
			return errors.new_literal(err_overflow, .invalid_input, 'breaker id overflow')
		}
		if stdatomic.compare_and_swap_u64(ptr, cur, cur + 1) {
			return cur
		}
	}
	return 0
}

fn map_ctx_cause(cause int) IError {
	if cause == bctx.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'context deadline exceeded')
	}
	return errors.new_literal(err_canceled, .canceled, 'context canceled')
}

// --- Retry ---

// BackoffKind selects the delay growth strategy between retry attempts.
pub enum BackoffKind {
	unset
	fixed
	linear
	exponential
}

// JitterKind selects the deterministic PRNG jitter distribution applied to backoff.
pub enum JitterKind {
	unset
	none
	full
	equal
}

// IdempotencyMode records the caller's explicit idempotency attestation for retries.
pub enum IdempotencyMode {
	unset
	idempotent_only
	deduplicated_key
}

// RetryPolicy configures bounded, seeded, idempotency-guarded retries.
pub struct RetryPolicy {
pub:
	max_attempts  int
	base_delay_ns u64
	max_delay_ns  u64
	backoff       BackoffKind
	jitter        JitterKind
	seed          u64
	idempotency   IdempotencyMode
	clock         bctx.MonotonicClockRef
	poll_step     time.Duration
}

pub type RetryPredicateFn = fn (IError, voidptr) bool
pub type RetryOpFn[T] = fn (mut bctx.Context, int, voidptr) !T

// RetryStats records attempt count and cumulative backoff delay even when retries fail.
pub struct RetryStats {
pub mut:
	attempts       int
	total_delay_ns u64
}

// RetryOutcome[T] returns the successful operation value along with retry accounting.
pub struct RetryOutcome[T] {
pub:
	value          T
	attempts       int
	total_delay_ns u64
}

// validate_retry_policy verifies idempotency attestation and all RetryPolicy bounds.
pub fn validate_retry_policy(policy RetryPolicy) ! {
	if policy.idempotency == .unset {
		return errors.new_literal(err_non_idempotent, .invalid_input, 'retry policy requires explicit idempotency mode')
	}
	if policy.max_attempts < 1 || policy.max_delay_ns < policy.base_delay_ns
		|| policy.backoff == .unset || policy.jitter == .unset || !policy.clock.is_valid()
		|| policy.poll_step <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid retry policy')
	}
}

fn splitmix64(state u64) (u64, u64) {
	next_state := state + u64(0x9e3779b97f4a7c15)
	mut z := next_state
	z = (z ^ (z >> 30)) * u64(0xbf58476d1ce4e5b9)
	z = (z ^ (z >> 27)) * u64(0x94d049bb133111eb)
	z = z ^ (z >> 31)
	return z, next_state
}

// compute_backoff_ns computes the clamped backoff delay and next PRNG state for attempt (>= 1).
pub fn compute_backoff_ns(policy RetryPolicy, attempt int, rng_state u64) !(u64, u64) {
	validate_retry_policy(policy)!
	if attempt < 1 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'attempt must be >= 1')
	}
	mut raw := u64(0)
	match policy.backoff {
		.fixed {
			raw = policy.base_delay_ns
		}
		.linear {
			if policy.base_delay_ns == 0 {
				raw = 0
			} else if u64(attempt) > policy.max_delay_ns / policy.base_delay_ns {
				raw = policy.max_delay_ns
			} else {
				raw = policy.base_delay_ns * u64(attempt)
			}
		}
		.exponential {
			shift := attempt - 1
			if policy.base_delay_ns == 0 {
				raw = 0
			} else if shift >= 64 {
				raw = policy.max_delay_ns
			} else {
				mult := u64(1) << u32(shift)
				if mult > policy.max_delay_ns / policy.base_delay_ns {
					raw = policy.max_delay_ns
				} else {
					raw = policy.base_delay_ns * mult
				}
			}
		}
		.unset {
			return errors.new_literal(err_invalid_config, .invalid_input, 'unset backoff')
		}
	}
	capped := if raw > policy.max_delay_ns { policy.max_delay_ns } else { raw }
	match policy.jitter {
		.none {
			return capped, rng_state
		}
		.full {
			rnd, next_rng := splitmix64(rng_state)
			delay := if capped == max_u64 { rnd } else { rnd % (capped + 1) }
			return delay, next_rng
		}
		.equal {
			rnd, next_rng := splitmix64(rng_state)
			half := capped / 2
			span := capped - half
			delay := if span == max_u64 { half + rnd } else { half + (rnd % (span + 1)) }
			return delay, next_rng
		}
		.unset {
			return errors.new_literal(err_invalid_config, .invalid_input, 'unset jitter')
		}
	}
}

fn is_non_retryable_context_error(ctx &bctx.Context, err IError) bool {
	if ctx.cause_code() != 0 {
		return true
	}
	code := errors.code_of(err)
	return code == bctx.err_canceled || code == bctx.err_deadline_exceeded
		|| code == err_canceled || code == err_deadline_exceeded
}

fn wait_for_backoff(mut ctx bctx.Context, policy RetryPolicy, delay_ns u64) ! {
	if delay_ns == 0 {
		return
	}
	start_ns := policy.clock.now_ns()
	for {
		cause := ctx.cause_code()
		if cause != 0 {
			return map_ctx_cause(cause)
		}
		now_ns := policy.clock.now_ns()
		elapsed := if now_ns >= start_ns { now_ns - start_ns } else { u64(0) }
		if elapsed >= delay_ns {
			return
		}
		rem_delay := delay_ns - elapsed
		mut slice := u64(policy.poll_step)
		if rem_delay < slice {
			slice = rem_delay
		}
		if rem := ctx.remaining() {
			if rem <= 0 {
				c2 := ctx.cause_code()
				if c2 != 0 {
					return map_ctx_cause(c2)
				}
				return errors.new_literal(err_deadline_exceeded, .timeout, 'context deadline exceeded')
			}
			if u64(rem) < slice {
				slice = u64(rem)
			}
		}
		if slice > u64(max_i64) {
			slice = u64(max_i64)
		}
		time.sleep(time.Duration(i64(slice)))
	}
}

fn retry_run_impl[T](mut ctx bctx.Context, policy RetryPolicy, has_budget bool, mut budget resources.Quota, pred RetryPredicateFn, pred_data voidptr, op RetryOpFn[T], op_data voidptr, mut stats &RetryStats) !RetryOutcome[T] {
	if stats != unsafe { nil } {
		stats.attempts = 0
		stats.total_delay_ns = 0
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	validate_retry_policy(policy)!
	if op == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil retry operation callback')
	}
	cause0 := ctx.cause_code()
	if cause0 != 0 {
		return map_ctx_cause(cause0)
	}
	mut rng_state := policy.seed
	mut total_delay := u64(0)
	for attempt := 1; attempt <= policy.max_attempts; attempt++ {
		cause_att := ctx.cause_code()
		if cause_att != 0 {
			return map_ctx_cause(cause_att)
		}
		if stats != unsafe { nil } {
			stats.attempts = attempt
		}
		if val := op(mut ctx, attempt, op_data) {
			return RetryOutcome[T]{
				value:          val
				attempts:       attempt
				total_delay_ns: total_delay
			}
		} else {
			if is_non_retryable_context_error(&ctx, err) || attempt >= policy.max_attempts {
				return err
			}
			should_retry := if pred != unsafe { nil } { pred(err, pred_data) } else { false }
			if !should_retry {
				return err
			}
			errors.destroy_error(err)
			delay_ns, next_rng := compute_backoff_ns(policy, attempt, rng_state)!
			if delay_ns > max_u64 - total_delay {
				return errors.new_literal(err_overflow, .invalid_input, 'retry total delay overflow')
			}
			if has_budget {
				acquired := budget.try_acquire(1) or {
					code := errors.code_of(err)
					unsafe { err.free() }
					if code == resources.err_uninitialized {
						return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized retry budget')
					}
					return errors.new_literal(err_retry_budget_exhausted, .limit_exceeded, 'retry budget failed')
				}
				if !acquired {
					return errors.new_literal(err_retry_budget_exhausted, .limit_exceeded, 'retry budget exhausted')
				}
			}
			rng_state = next_rng
			wait_for_backoff(mut ctx, policy, delay_ns)!
			total_delay += delay_ns
			if stats != unsafe { nil } {
				stats.total_delay_ns = total_delay
			}
			continue
		}
	}
	return errors.new_literal(err_invalid_config, .internal, 'unreachable retry exit')
}

// retry_run executes op with bounded, seeded, idempotency-guarded retries.
pub fn retry_run[T](mut ctx bctx.Context, policy RetryPolicy, pred RetryPredicateFn, pred_data voidptr, op RetryOpFn[T], op_data voidptr, mut stats &RetryStats) !RetryOutcome[T] {
	mut dummy := resources.Quota{}
	return retry_run_impl[T](mut ctx, policy, false, mut dummy, pred, pred_data, op, op_data, mut
		stats)
}

// retry_run_with_budget executes op with bounded retries gated by a resources.Quota retry budget.
pub fn retry_run_with_budget[T](mut ctx bctx.Context, policy RetryPolicy, mut budget resources.Quota, pred RetryPredicateFn, pred_data voidptr, op RetryOpFn[T], op_data voidptr, mut stats &RetryStats) !RetryOutcome[T] {
	return retry_run_impl[T](mut ctx, policy, true, mut budget, pred, pred_data, op, op_data, mut
		stats)
}

// --- Circuit Breaker ---

// BreakerState identifies the current state of a Circuit Breaker.
pub enum BreakerState {
	unset
	closed
	open
	half_open
}

// BreakerConfig configures failure/success thresholds, open duration, and half-open probe limits.
pub struct BreakerConfig {
pub:
	failure_threshold    u32
	success_threshold    u32
	open_duration_ns     u64
	half_open_max_probes u32
	probe_timeout_ns     u64
	clock                bctx.MonotonicClockRef
}

// BreakerStats captures a consistent snapshot of circuit breaker counters and state.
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

// BreakerProbe is an epoch-and-ID-tracked admission token returned by Breaker.allow().
pub struct BreakerProbe {
	breaker_id   u64
	probe_id     u64
	epoch        u64
	is_half_open bool
mut:
	active bool
}

struct HalfOpenProbeEntry {
mut:
	probe_id   u64
	epoch      u64
	started_ns u64
	active     bool
}

struct BreakerInternal {
mut:
	mtx                   &sync.Mutex = unsafe { nil }
	ref_count             u64
	id                    u64
	cfg                   BreakerConfig
	state                 BreakerState
	epoch                 u64
	opened_at_ns          u64
	consecutive_failures  u32
	consecutive_successes u32
	next_probe_id         u64
	total_allowed         u64
	total_rejected        u64
	total_trips           u64
	half_open_probes      memory.Buffer[HalfOpenProbeEntry]
	closed_probes         memory.Buffer[u64]
	closed_active_len     int
}

// Breaker is a thread-safe, ref-counted circuit breaker handle.
// Call clone_handle() to share across threads; call destroy() on every owned handle.
pub struct Breaker {
mut:
	st &BreakerInternal = unsafe { nil }
}

fn free_breaker_internal(st &BreakerInternal) {
	if st == unsafe { nil } {
		return
	}
	mut s := unsafe { &BreakerInternal(st) }
	s.half_open_probes.destroy()
	s.closed_probes.destroy()
	if s.mtx != unsafe { nil } {
		s.mtx.destroy()
		unsafe { free(s.mtx) }
		s.mtx = unsafe { nil }
	}
	unsafe { free(s) }
}

// new_breaker constructs a Closed Breaker with explicit positive thresholds and valid clock.
pub fn new_breaker(cfg BreakerConfig) !Breaker {
	if cfg.failure_threshold < 1 || cfg.success_threshold < 1 || cfg.open_duration_ns < 1
		|| cfg.half_open_max_probes < 1 || cfg.probe_timeout_ns < 1 || !cfg.clock.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid breaker config')
	}
	bid := next_breaker_id()!
	mut st := &BreakerInternal{
		ref_count:     1
		id:            bid
		cfg:           cfg
		state:         .closed
		epoch:         1
		next_probe_id: 1
	}
	mut ok := false
	defer {
		if !ok {
			free_breaker_internal(st)
		}
	}
	st.mtx = sync.new_mutex()
	st.half_open_probes = memory.buffer[HalfOpenProbeEntry](int(cfg.half_open_max_probes))!
	st.closed_probes = memory.buffer[u64](closed_active_cap)!
	ok = true
	return Breaker{
		st: st
	}
}

// clone_handle returns a new owned Breaker handle sharing the same ref-counted state.
pub fn (b &Breaker) clone_handle() !Breaker {
	if b.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized breaker')
	}
	mut st := unsafe { &BreakerInternal(b.st) }
	st.mtx.lock()
	st.ref_count++
	st.mtx.unlock()
	return Breaker{
		st: st
	}
}

fn (st &BreakerInternal) count_half_open_in_flight() u32 {
	mut count := u32(0)
	for i := 0; i < int(st.cfg.half_open_max_probes); i++ {
		if p := st.half_open_probes.at(i) {
			if p.active {
				count++
			}
		} else {
			errors.destroy_error(err)
		}
	}
	return count
}

fn (mut st BreakerInternal) clear_half_open_probes() {
	for i := 0; i < int(st.cfg.half_open_max_probes); i++ {
		st.half_open_probes.set(i, HalfOpenProbeEntry{}) or { unsafe { err.free() } }
	}
}

fn (mut st BreakerInternal) insert_closed_probe(pid u64) ! {
	if st.closed_active_len >= closed_active_cap {
		return errors.new_literal(err_circuit_open, .limit_exceeded, 'too many in-flight closed probes')
	}
	st.closed_probes.set(st.closed_active_len, pid)!
	st.closed_active_len++
}

fn (mut st BreakerInternal) remove_closed_probe(pid u64) bool {
	for i := 0; i < st.closed_active_len; i++ {
		val := st.closed_probes.at(i) or {
			unsafe { err.free() }
			continue
		}
		if val == pid {
			last_idx := st.closed_active_len - 1
			if i != last_idx {
				last_val := st.closed_probes.at(last_idx) or {
					unsafe { err.free() }
					u64(0)
				}
				st.closed_probes.set(i, last_val) or { unsafe { err.free() } }
			}
			st.closed_probes.set(last_idx, 0) or { unsafe { err.free() } }
			st.closed_active_len--
			return true
		}
	}
	return false
}

// allow checks circuit state and returns an admission BreakerProbe or err_circuit_open.
pub fn (mut b Breaker) allow() !BreakerProbe {
	if b.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized breaker')
	}
	mut st := b.st
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	now_ns := st.cfg.clock.now_ns()
	if st.state == .open {
		if now_ns >= st.opened_at_ns && now_ns - st.opened_at_ns >= st.cfg.open_duration_ns {
			st.state = .half_open
			st.epoch++
			st.consecutive_failures = 0
			st.consecutive_successes = 0
			st.clear_half_open_probes()
		} else {
			st.total_rejected++
			return errors.new_literal(err_circuit_open, .unavailable, 'circuit breaker is open')
		}
	}
	if st.state == .half_open {
		mut free_slot := -1
		mut in_flight := u32(0)
		for i := 0; i < int(st.cfg.half_open_max_probes); i++ {
			mut p := st.half_open_probes.at(i) or {
				unsafe { err.free() }
				continue
			}
			if p.active && now_ns >= p.started_ns && now_ns - p.started_ns >= st.cfg.probe_timeout_ns {
				p.active = false
				st.half_open_probes.set(i, p) or { unsafe { err.free() } }
			}
			if p.active {
				in_flight++
			} else if free_slot < 0 {
				free_slot = i
			}
		}
		if in_flight >= st.cfg.half_open_max_probes || free_slot < 0 {
			st.total_rejected++
			return errors.new_literal(err_circuit_open, .unavailable, 'half-open probe limit reached')
		}
		pid := st.next_probe_id
		st.next_probe_id++
		st.half_open_probes.set(free_slot, HalfOpenProbeEntry{
			probe_id:   pid
			epoch:      st.epoch
			started_ns: now_ns
			active:     true
		})!
		st.total_allowed++
		return BreakerProbe{
			breaker_id:   st.id
			probe_id:     pid
			epoch:        st.epoch
			is_half_open: true
			active:       true
		}
	}
	pid := st.next_probe_id
	st.insert_closed_probe(pid) or {
		st.total_rejected++
		return err
	}
	st.next_probe_id++
	st.total_allowed++
	return BreakerProbe{
		breaker_id:   st.id
		probe_id:     pid
		epoch:        st.epoch
		is_half_open: false
		active:       true
	}
}

fn (mut st BreakerInternal) consume_probe_locked(mut probe BreakerProbe) ! {
	if probe.breaker_id != st.id || !probe.active || probe.epoch != st.epoch {
		return errors.new_literal(err_invalid_probe, .conflict, 'invalid or stale breaker probe')
	}
	if probe.is_half_open {
		now_ns := st.cfg.clock.now_ns()
		mut found := -1
		for i := 0; i < int(st.cfg.half_open_max_probes); i++ {
			p := st.half_open_probes.at(i) or {
				unsafe { err.free() }
				continue
			}
			if p.active && p.probe_id == probe.probe_id && p.epoch == probe.epoch {
				if now_ns >= p.started_ns && now_ns - p.started_ns >= st.cfg.probe_timeout_ns {
					st.half_open_probes.set(i, HalfOpenProbeEntry{}) or {
						unsafe { err.free() }
					}
					return errors.new_literal(err_invalid_probe, .conflict, 'half-open probe expired')
				}
				found = i
				break
			}
		}
		if found < 0 {
			return errors.new_literal(err_invalid_probe, .conflict, 'half-open probe expired or already consumed')
		}
		st.half_open_probes.set(found, HalfOpenProbeEntry{}) or { unsafe { err.free() } }
	} else {
		if !st.remove_closed_probe(probe.probe_id) {
			return errors.new_literal(err_invalid_probe, .conflict, 'breaker probe already consumed')
		}
	}
	probe.active = false
}

// record_success records a successful operation for probe, transitioning Half-Open -> Closed on threshold.
pub fn (mut b Breaker) record_success(mut probe BreakerProbe) ! {
	if b.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized breaker')
	}
	mut st := b.st
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	st.consume_probe_locked(mut probe)!
	if st.state == .closed {
		st.consecutive_failures = 0
	} else if st.state == .half_open {
		st.consecutive_successes++
		if st.consecutive_successes >= st.cfg.success_threshold {
			st.state = .closed
			st.epoch++
			st.consecutive_failures = 0
			st.consecutive_successes = 0
			st.clear_half_open_probes()
		}
	}
}

// record_failure records a failed operation for probe, tripping Closed -> Open or Half-Open -> Open.
pub fn (mut b Breaker) record_failure(mut probe BreakerProbe) ! {
	if b.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized breaker')
	}
	mut st := b.st
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	st.consume_probe_locked(mut probe)!
	now_ns := st.cfg.clock.now_ns()
	if st.state == .closed {
		st.consecutive_failures++
		if st.consecutive_failures >= st.cfg.failure_threshold {
			st.state = .open
			st.epoch++
			st.opened_at_ns = now_ns
			st.consecutive_failures = 0
			st.consecutive_successes = 0
			st.closed_active_len = 0
			st.total_trips++
		}
	} else if st.state == .half_open {
		st.state = .open
		st.epoch++
		st.opened_at_ns = now_ns
		st.consecutive_failures = 0
		st.consecutive_successes = 0
		st.total_trips++
		st.clear_half_open_probes()
	}
}

// cancel_probe releases an unused BreakerProbe without counting success or failure. Idempotent.
pub fn (mut b Breaker) cancel_probe(mut probe BreakerProbe) {
	if b.st == unsafe { nil } || !probe.active || probe.breaker_id != b.st.id {
		return
	}
	mut st := b.st
	st.mtx.lock()
	if probe.epoch == st.epoch {
		if probe.is_half_open {
			for i := 0; i < int(st.cfg.half_open_max_probes); i++ {
				p := st.half_open_probes.at(i) or {
					unsafe { err.free() }
					continue
				}
				if p.active && p.probe_id == probe.probe_id && p.epoch == probe.epoch {
					st.half_open_probes.set(i, HalfOpenProbeEntry{}) or { unsafe { err.free() } }
					break
				}
			}
		} else {
			_ = st.remove_closed_probe(probe.probe_id)
		}
	}
	st.mtx.unlock()
	probe.active = false
}

// state returns the current BreakerState (or .unset if uninitialized).
pub fn (b &Breaker) state() BreakerState {
	if b.st == unsafe { nil } {
		return .unset
	}
	mut st := unsafe { &BreakerInternal(b.st) }
	st.mtx.lock()
	s := st.state
	st.mtx.unlock()
	return s
}

// stats returns a snapshot of BreakerStats.
pub fn (b &Breaker) stats() BreakerStats {
	if b.st == unsafe { nil } {
		return BreakerStats{}
	}
	mut st := unsafe { &BreakerInternal(b.st) }
	st.mtx.lock()
	res := BreakerStats{
		state:                 st.state
		consecutive_failures:  st.consecutive_failures
		consecutive_successes: st.consecutive_successes
		half_open_in_flight:   st.count_half_open_in_flight()
		total_allowed:         st.total_allowed
		total_rejected:        st.total_rejected
		total_trips:           st.total_trips
	}
	st.mtx.unlock()
	return res
}

// reset forces the circuit breaker back to .closed and invalidates any in-flight probes.
pub fn (mut b Breaker) reset() {
	if b.st == unsafe { nil } {
		return
	}
	mut st := b.st
	st.mtx.lock()
	st.state = .closed
	st.epoch++
	st.consecutive_failures = 0
	st.consecutive_successes = 0
	st.closed_active_len = 0
	st.clear_half_open_probes()
	st.mtx.unlock()
}

// destroy drops this handle's reference and frees shared state when ref_count reaches 0. Idempotent.
pub fn (mut b Breaker) destroy() {
	if b.st == unsafe { nil } {
		return
	}
	mut st := b.st
	b.st = unsafe { nil }
	st.mtx.lock()
	if st.ref_count > 0 {
		st.ref_count--
	}
	should_free := st.ref_count == 0
	st.mtx.unlock()
	if should_free {
		free_breaker_internal(st)
	}
}

// --- Rate Limiter ---

// LimiterConfig configures an exact integer monotonic token-bucket rate limiter.
pub struct LimiterConfig {
pub:
	rate_per_sec u64
	burst        u64
	clock        bctx.MonotonicClockRef
	poll_step    time.Duration
}

// LimiterStats captures a consistent snapshot of token-bucket state and counters.
pub struct LimiterStats {
pub:
	available_tokens u64
	burst            u64
	rate_per_sec     u64
	total_acquired   u64
	total_rejected   u64
}

struct LimiterInternal {
mut:
	mtx            &sync.Mutex = unsafe { nil }
	ref_count      u64
	cfg            LimiterConfig
	tokens         u64
	rem_acc        u64
	last_ns        u64
	total_acquired u64
	total_rejected u64
}

// Limiter is a thread-safe, ref-counted monotonic integer token-bucket rate limiter.
pub struct Limiter {
mut:
	st &LimiterInternal = unsafe { nil }
}

fn free_limiter_internal(st &LimiterInternal) {
	if st == unsafe { nil } {
		return
	}
	mut s := unsafe { &LimiterInternal(st) }
	if s.mtx != unsafe { nil } {
		s.mtx.destroy()
		unsafe { free(s.mtx) }
		s.mtx = unsafe { nil }
	}
	unsafe { free(s) }
}

// new_limiter constructs a Limiter initialized to full burst capacity.
pub fn new_limiter(cfg LimiterConfig) !Limiter {
	if cfg.rate_per_sec < 1 || cfg.burst < 1 || !cfg.clock.is_valid() || cfg.poll_step <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid limiter config')
	}
	mut st := &LimiterInternal{
		mtx:       sync.new_mutex()
		ref_count: 1
		cfg:       cfg
		tokens:    cfg.burst
		rem_acc:   0
		last_ns:   cfg.clock.now_ns()
	}
	return Limiter{
		st: st
	}
}

// clone_handle returns a new owned Limiter handle sharing the same ref-counted state.
pub fn (l &Limiter) clone_handle() !Limiter {
	if l.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized limiter')
	}
	mut st := unsafe { &LimiterInternal(l.st) }
	st.mtx.lock()
	st.ref_count++
	st.mtx.unlock()
	return Limiter{
		st: st
	}
}

fn (mut st LimiterInternal) add_tokens_clamped(amount u64) {
	if amount == 0 || st.tokens >= st.cfg.burst {
		return
	}
	room := st.cfg.burst - st.tokens
	if amount >= room {
		st.tokens = st.cfg.burst
		st.rem_acc = 0
	} else {
		st.tokens += amount
	}
}

fn (mut st LimiterInternal) refill_locked() {
	now_ns := st.cfg.clock.now_ns()
	if now_ns <= st.last_ns {
		return
	}
	elapsed := now_ns - st.last_ns
	st.last_ns = now_ns
	if st.tokens >= st.cfg.burst {
		st.tokens = st.cfg.burst
		st.rem_acc = 0
		return
	}
	sec := elapsed / ns_per_sec
	ns_part := elapsed % ns_per_sec
	rate := st.cfg.rate_per_sec
	if sec > 0 {
		room := st.cfg.burst - st.tokens
		if rate >= room || sec > room / rate {
			st.tokens = st.cfg.burst
			st.rem_acc = 0
			return
		}
		st.add_tokens_clamped(sec * rate)
		if st.tokens >= st.cfg.burst {
			st.tokens = st.cfg.burst
			st.rem_acc = 0
			return
		}
	}
	q_rate := rate / ns_per_sec
	r_rate := rate % ns_per_sec
	if q_rate > 0 {
		room := st.cfg.burst - st.tokens
		if ns_part > room / q_rate {
			st.tokens = st.cfg.burst
			st.rem_acc = 0
			return
		}
		st.add_tokens_clamped(ns_part * q_rate)
		if st.tokens >= st.cfg.burst {
			st.tokens = st.cfg.burst
			st.rem_acc = 0
			return
		}
	}
	total_sub := st.rem_acc + ns_part * r_rate
	whole := total_sub / ns_per_sec
	if whole > 0 {
		st.add_tokens_clamped(whole)
	}
	if st.tokens >= st.cfg.burst {
		st.tokens = st.cfg.burst
		st.rem_acc = 0
	} else {
		st.rem_acc = total_sub % ns_per_sec
	}
}

// try_acquire attempts to consume tokens immediately without waiting.
pub fn (mut l Limiter) try_acquire(tokens u64) !bool {
	if l.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized limiter')
	}
	mut st := l.st
	if tokens == 0 || tokens > st.cfg.burst {
		return errors.new_literal(err_invalid_input, .invalid_input, 'tokens must be in 1..burst')
	}
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	st.refill_locked()
	if st.tokens < tokens {
		st.total_rejected++
		return false
	}
	st.tokens -= tokens
	st.total_acquired += tokens
	return true
}

// acquire cooperatively waits until tokens are available or ctx is canceled/expired.
pub fn (mut l Limiter) acquire(mut ctx bctx.Context, tokens u64) ! {
	if l.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized limiter')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	mut st := l.st
	if tokens == 0 || tokens > st.cfg.burst {
		return errors.new_literal(err_invalid_input, .invalid_input, 'tokens must be in 1..burst')
	}
	for {
		cause := ctx.cause_code()
		if cause != 0 {
			return map_ctx_cause(cause)
		}
		if l.try_acquire(tokens)! {
			return
		}
		mut sleep_ns := u64(st.cfg.poll_step)
		if rem := ctx.remaining() {
			if rem <= 0 {
				c2 := ctx.cause_code()
				if c2 != 0 {
					return map_ctx_cause(c2)
				}
				return errors.new_literal(err_deadline_exceeded, .timeout, 'context deadline exceeded')
			}
			if u64(rem) < sleep_ns {
				sleep_ns = u64(rem)
			}
		}
		if sleep_ns > u64(max_i64) {
			sleep_ns = u64(max_i64)
		}
		time.sleep(time.Duration(i64(sleep_ns)))
	}
}

// available returns the current refilled token count.
pub fn (l &Limiter) available() u64 {
	if l.st == unsafe { nil } {
		return 0
	}
	mut st := unsafe { &LimiterInternal(l.st) }
	st.mtx.lock()
	st.refill_locked()
	avail := st.tokens
	st.mtx.unlock()
	return avail
}

// stats returns a snapshot of LimiterStats.
pub fn (l &Limiter) stats() LimiterStats {
	if l.st == unsafe { nil } {
		return LimiterStats{}
	}
	mut st := unsafe { &LimiterInternal(l.st) }
	st.mtx.lock()
	st.refill_locked()
	res := LimiterStats{
		available_tokens: st.tokens
		burst:            st.cfg.burst
		rate_per_sec:     st.cfg.rate_per_sec
		total_acquired:   st.total_acquired
		total_rejected:   st.total_rejected
	}
	st.mtx.unlock()
	return res
}

// destroy drops this handle's reference and frees shared state when ref_count reaches 0. Idempotent.
pub fn (mut l Limiter) destroy() {
	if l.st == unsafe { nil } {
		return
	}
	mut st := l.st
	l.st = unsafe { nil }
	st.mtx.lock()
	if st.ref_count > 0 {
		st.ref_count--
	}
	should_free := st.ref_count == 0
	st.mtx.unlock()
	if should_free {
		free_limiter_internal(st)
	}
}

// --- Bulkhead ---

// BulkheadConfig configures bounded concurrency and FIFO waiter queue capacity.
pub struct BulkheadConfig {
pub:
	max_concurrent int
	max_waiters    int
	max_callbacks  int
}

// BulkheadStats captures a snapshot of bulkhead utilization and counters.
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

struct BulkheadWaiter {
mut:
	sem      &sync.Semaphore = unsafe { nil }
	canceled u64
	granted  bool
	closed   bool
	in_queue bool
}

struct BulkheadInternal {
mut:
	mtx            &sync.Mutex = unsafe { nil }
	ref_count      u64
	cfg            BulkheadConfig
	in_use         int
	closed         bool
	total_acquired u64
	total_rejected u64
	waiters        memory.Buffer[&BulkheadWaiter]
	waiters_head   int
	waiters_len    int
}

// Bulkhead is a thread-safe, ref-counted bounded concurrency gate with FIFO grant handoff.
pub struct Bulkhead {
mut:
	st &BulkheadInternal = unsafe { nil }
}

// BulkheadPermit represents an active concurrency slot; call release() idempotently.
pub struct BulkheadPermit {
mut:
	st     &BulkheadInternal = unsafe { nil }
	active bool
}

fn free_bulkhead_internal(st &BulkheadInternal) {
	if st == unsafe { nil } {
		return
	}
	mut s := unsafe { &BulkheadInternal(st) }
	s.waiters.destroy()
	if s.mtx != unsafe { nil } {
		s.mtx.destroy()
		unsafe { free(s.mtx) }
		s.mtx = unsafe { nil }
	}
	unsafe { free(s) }
}

fn release_bulkhead_ref_and_maybe_free(mut st BulkheadInternal, should_free bool) {
	if should_free {
		free_bulkhead_internal(st)
	}
}

// new_bulkhead constructs a Bulkhead with explicit concurrency and waiter bounds.
pub fn new_bulkhead(cfg BulkheadConfig) !Bulkhead {
	if cfg.max_concurrent < 1 || cfg.max_waiters < 0 || cfg.max_callbacks < 1 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid bulkhead config')
	}
	mut st := &BulkheadInternal{
		ref_count: 1
		cfg:       cfg
	}
	mut ok := false
	defer {
		if !ok {
			free_bulkhead_internal(st)
		}
	}
	st.mtx = sync.new_mutex()
	if cfg.max_waiters > 0 {
		st.waiters = memory.buffer[&BulkheadWaiter](cfg.max_waiters)!
	}
	ok = true
	return Bulkhead{
		st: st
	}
}

// clone_handle returns a new owned Bulkhead handle sharing the same ref-counted state.
pub fn (b &Bulkhead) clone_handle() !Bulkhead {
	if b.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bulkhead')
	}
	mut st := unsafe { &BulkheadInternal(b.st) }
	st.mtx.lock()
	st.ref_count++
	st.mtx.unlock()
	return Bulkhead{
		st: st
	}
}

// try_acquire attempts to acquire a BulkheadPermit immediately without waiting.
pub fn (mut b Bulkhead) try_acquire() !(BulkheadPermit, bool) {
	if b.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bulkhead')
	}
	mut st := b.st
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if st.closed {
		return errors.new_literal(err_closed, .closed, 'bulkhead is closed')
	}
	if st.in_use < st.cfg.max_concurrent && st.waiters_len == 0 {
		st.in_use++
		st.total_acquired++
		st.ref_count++
		return BulkheadPermit{
			st:     st
			active: true
		}, true
	}
	st.total_rejected++
	return BulkheadPermit{}, false
}

fn (mut st BulkheadInternal) push_waiter_locked(w &BulkheadWaiter) {
	idx := (st.waiters_head + st.waiters_len) % st.cfg.max_waiters
	st.waiters.set(idx, unsafe { w }) or { unsafe { err.free() } }
	st.waiters_len++
}

fn (mut st BulkheadInternal) pop_waiter_locked() &BulkheadWaiter {
	w := st.waiters.at(st.waiters_head) or {
		unsafe { err.free() }
		return unsafe { nil }
	}
	st.waiters.set(st.waiters_head, unsafe { nil }) or { unsafe { err.free() } }
	st.waiters_head = (st.waiters_head + 1) % st.cfg.max_waiters
	st.waiters_len--
	return w
}

fn (mut st BulkheadInternal) remove_waiter_locked(mut target BulkheadWaiter) {
	if !target.in_queue || st.waiters_len == 0 {
		return
	}
	mut found_pos := -1
	for i := 0; i < st.waiters_len; i++ {
		idx := (st.waiters_head + i) % st.cfg.max_waiters
		w := st.waiters.at(idx) or {
			unsafe { err.free() }
			continue
		}
		if voidptr(w) == voidptr(&target) {
			found_pos = i
			break
		}
	}
	if found_pos < 0 {
		return
	}
	for i := found_pos; i + 1 < st.waiters_len; i++ {
		dst_idx := (st.waiters_head + i) % st.cfg.max_waiters
		src_idx := (st.waiters_head + i + 1) % st.cfg.max_waiters
		nxt := st.waiters.at(src_idx) or {
			unsafe { err.free() }
			unsafe { nil }
		}
		st.waiters.set(dst_idx, nxt) or { unsafe { err.free() } }
	}
	last_idx := (st.waiters_head + st.waiters_len - 1) % st.cfg.max_waiters
	st.waiters.set(last_idx, unsafe { nil }) or { unsafe { err.free() } }
	st.waiters_len--
	target.in_queue = false
}

fn (mut st BulkheadInternal) forward_grant_locked() {
	if st.waiters_len > 0 {
		mut w := st.pop_waiter_locked()
		if w != unsafe { nil } {
			w.in_queue = false
			w.granted = true
			w.sem.post()
			return
		}
	}
	if st.in_use > 0 {
		st.in_use--
	}
}

fn select_bulkhead_cancel_cause(ctx_cause int, cb_cause int) int {
	return if ctx_cause != 0 { ctx_cause } else { cb_cause }
}

fn bulkhead_cancel_cb(cause int, user_data voidptr) {
	if user_data != unsafe { nil } {
		mut w := unsafe { &BulkheadWaiter(user_data) }
		stored_cause := if cause != 0 { cause } else { bctx.err_canceled }
		stdatomic.store_u64(&w.canceled, u64(stored_cause))
		if w.sem != unsafe { nil } {
			w.sem.post()
		}
	}
}

fn free_waiter(w &BulkheadWaiter) {
	if w == unsafe { nil } {
		return
	}
	mut ww := unsafe { &BulkheadWaiter(w) }
	if ww.sem != unsafe { nil } {
		ww.sem.destroy()
		unsafe { free(ww.sem) }
		ww.sem = unsafe { nil }
	}
	unsafe { free(ww) }
}

// acquire cooperatively waits for a BulkheadPermit in strict FIFO order.
pub fn (mut b Bulkhead) acquire(mut ctx bctx.Context) !BulkheadPermit {
	if b.st == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bulkhead')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	cause0 := ctx.cause_code()
	if cause0 != 0 {
		return map_ctx_cause(cause0)
	}
	mut st := b.st
	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'bulkhead is closed')
	}
	if st.in_use < st.cfg.max_concurrent && st.waiters_len == 0 {
		st.in_use++
		st.total_acquired++
		st.ref_count++
		st.mtx.unlock()
		return BulkheadPermit{
			st:     st
			active: true
		}
	}
	if st.waiters_len >= st.cfg.max_waiters {
		st.total_rejected++
		st.mtx.unlock()
		return errors.new_literal(err_bulkhead_full, .limit_exceeded, 'bulkhead waiter queue full')
	}
	mut w := &BulkheadWaiter{
		sem:      sync.new_semaphore()
		in_queue: true
	}
	st.push_waiter_locked(w)
	st.mtx.unlock()

	mut reg := ctx.on_cancel(bulkhead_cancel_cb, voidptr(w)) or {
		unsafe { err.free() }
		st.mtx.lock()
		if w.granted {
			st.forward_grant_locked()
		} else {
			st.remove_waiter_locked(mut w)
		}
		st.mtx.unlock()
		free_waiter(w)
		return errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context callback table full')
	}

	for {
		rem := ctx.remaining()
		cause := ctx.cause_code()
		cb_cause := int(stdatomic.load_u64(&w.canceled))
		eff_cause := select_bulkhead_cancel_cause(cause, cb_cause)
		st.mtx.lock()
		cb_locked := int(stdatomic.load_u64(&w.canceled))
		final_cause := select_bulkhead_cancel_cause(eff_cause, cb_locked)
		is_canceled := final_cause != 0
		if w.granted {
			if is_canceled {
				st.forward_grant_locked()
				st.mtx.unlock()
				reg.close()
				free_waiter(w)
				return map_ctx_cause(final_cause)
			}
			st.total_acquired++
			st.ref_count++
			st.mtx.unlock()
			reg.close()
			free_waiter(w)
			return BulkheadPermit{
				st:     st
				active: true
			}
		}
		if w.closed {
			st.mtx.unlock()
			reg.close()
			free_waiter(w)
			return errors.new_literal(err_closed, .closed, 'bulkhead is closed')
		}
		if is_canceled {
			st.remove_waiter_locked(mut w)
			st.mtx.unlock()
			reg.close()
			free_waiter(w)
			return map_ctx_cause(final_cause)
		}
		st.mtx.unlock()

		if r_dur := rem {
			if r_dur > 0 {
				max_slice := 20 * time.millisecond
				slice := if r_dur < max_slice { r_dur } else { max_slice }
				w.sem.timed_wait(slice)
			}
		} else {
			w.sem.wait()
		}
	}
	return BulkheadPermit{}
}

// close marks b closed and wakes all queued waiters with err_closed. Idempotent.
pub fn (mut b Bulkhead) close() {
	if b.st == unsafe { nil } {
		return
	}
	mut st := b.st
	st.mtx.lock()
	if !st.closed {
		st.closed = true
		for st.waiters_len > 0 {
			mut w := st.pop_waiter_locked()
			if w != unsafe { nil } {
				w.in_queue = false
				w.closed = true
				w.sem.post()
			}
		}
	}
	st.mtx.unlock()
}

// in_use returns the current number of active BulkheadPermits.
pub fn (b &Bulkhead) in_use() int {
	if b.st == unsafe { nil } {
		return 0
	}
	mut st := unsafe { &BulkheadInternal(b.st) }
	st.mtx.lock()
	n := st.in_use
	st.mtx.unlock()
	return n
}

// stats returns a snapshot of BulkheadStats.
pub fn (b &Bulkhead) stats() BulkheadStats {
	if b.st == unsafe { nil } {
		return BulkheadStats{}
	}
	mut st := unsafe { &BulkheadInternal(b.st) }
	st.mtx.lock()
	res := BulkheadStats{
		max_concurrent: st.cfg.max_concurrent
		in_use:         st.in_use
		max_waiters:    st.cfg.max_waiters
		waiting:        st.waiters_len
		total_acquired: st.total_acquired
		total_rejected: st.total_rejected
		closed:         st.closed
	}
	st.mtx.unlock()
	return res
}

// destroy drops this Bulkhead handle's reference; shared state lives until all handles and permits release. Idempotent.
pub fn (mut b Bulkhead) destroy() {
	if b.st == unsafe { nil } {
		return
	}
	mut st := b.st
	b.st = unsafe { nil }
	st.mtx.lock()
	if st.ref_count > 0 {
		st.ref_count--
	}
	should_free := st.ref_count == 0
	st.mtx.unlock()
	release_bulkhead_ref_and_maybe_free(mut st, should_free)
}

// is_active reports whether p holds an unreleased concurrency permit.
pub fn (p &BulkheadPermit) is_active() bool {
	return p.active && p.st != unsafe { nil }
}

// release idempotently returns the concurrency permit to the bulkhead and drops its reference.
pub fn (mut p BulkheadPermit) release() {
	if !p.active || p.st == unsafe { nil } {
		p.active = false
		p.st = unsafe { nil }
		return
	}
	mut st := p.st
	p.active = false
	p.st = unsafe { nil }
	st.mtx.lock()
	st.forward_grant_locked()
	if st.ref_count > 0 {
		st.ref_count--
	}
	should_free := st.ref_count == 0
	st.mtx.unlock()
	release_bulkhead_ref_and_maybe_free(mut st, should_free)
}
