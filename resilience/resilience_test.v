module resilience

import base.clock as bclock
import base.context as bctx
import base.errors
import base.resources
import sync
import sync.stdatomic
import time

struct RetryTestState {
mut:
	calls int
}

fn retry_always_true(err IError, _ voidptr) bool {
	_ = err
	return true
}

fn retry_is_91001(err IError, _ voidptr) bool {
	return errors.code_of(err) == 91001
}

fn op_succeed_third(mut _ bctx.Context, attempt int, data voidptr) !int {
	mut st := unsafe { &RetryTestState(data) }
	st.calls++
	if attempt < 3 {
		return errors.new_literal(91001, .unavailable, 'transient error')
	}
	return 99
}

fn op_non_retryable(mut _ bctx.Context, _ int, data voidptr) !int {
	mut st := unsafe { &RetryTestState(data) }
	st.calls++
	return errors.new_literal(91003, .conflict, 'permanent conflict')
}

fn op_always_transient(mut _ bctx.Context, _ int, data voidptr) !int {
	mut st := unsafe { &RetryTestState(data) }
	st.calls++
	return errors.new_literal(91001, .unavailable, 'always transient')
}

fn test_retry_unset_idempotency_and_invalid_config() {
	sys_clk := bctx.system_monotonic_source()
	p_unset := RetryPolicy{
		max_attempts:  3
		base_delay_ns: 100
		max_delay_ns:  1000
		backoff:       .fixed
		jitter:        .none
		seed:          1
		idempotency:   .unset
		clock:         sys_clk
		poll_step:     time.millisecond
	}
	if _ := validate_retry_policy(p_unset) {
		assert false
	} else {
		assert errors.code_of(err) == err_non_idempotent
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}

	p_bad_delay := RetryPolicy{
		max_attempts:  3
		base_delay_ns: 500
		max_delay_ns:  100
		backoff:       .fixed
		jitter:        .none
		seed:          1
		idempotency:   .idempotent_only
		clock:         sys_clk
		poll_step:     time.millisecond
	}
	if _ := validate_retry_policy(p_bad_delay) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
}

fn test_retry_succeeds_within_attempts_and_non_retryable() {
	mut ctx := bctx.background()
	policy := RetryPolicy{
		max_attempts:  4
		base_delay_ns: 1000
		max_delay_ns:  10_000
		backoff:       .exponential
		jitter:        .full
		seed:          42
		idempotency:   .idempotent_only
		clock:         bctx.system_monotonic_source()
		poll_step:     time.millisecond
	}
	mut st := RetryTestState{}
	mut stats := RetryStats{}
	out := retry_run[int](mut ctx, policy, retry_always_true, unsafe { nil }, op_succeed_third,
		&st, mut &stats) or { panic(err) }
	assert out.attempts == 3
	assert out.value == 99
	assert stats.attempts == 3
	assert stats.total_delay_ns == out.total_delay_ns

	mut st2 := RetryTestState{}
	mut stats2 := RetryStats{}
	if _ := retry_run[int](mut ctx, policy, retry_is_91001, unsafe { nil }, op_non_retryable,
		&st2, mut &stats2) {
		assert false
	} else {
		assert errors.code_of(err) == 91003
		assert errors.category_of(err) == .conflict
		errors.destroy_error(err)
	}
	assert stats2.attempts == 1
	assert st2.calls == 1
}

fn test_retry_budget_exhausted_stops_retries() {
	mut ctx := bctx.background()
	policy := RetryPolicy{
		max_attempts:  5
		base_delay_ns: 1000
		max_delay_ns:  10_000
		backoff:       .fixed
		jitter:        .none
		seed:          7
		idempotency:   .deduplicated_key
		clock:         bctx.system_monotonic_source()
		poll_step:     time.millisecond
	}
	mut budget := resources.new_quota(resources.finite_limit(1)) or { panic(err) }
	mut st := RetryTestState{}
	mut stats := RetryStats{}
	if _ := retry_run_with_budget[int](mut ctx, policy, mut budget, retry_always_true,
		unsafe { nil }, op_always_transient, &st, mut &stats) {
		assert false
	} else {
		assert errors.code_of(err) == err_retry_budget_exhausted
		assert errors.category_of(err) == .limit_exceeded
		errors.destroy_error(err)
	}
	assert stats.attempts == 2
}

fn make_manual_clock(mono_ns u64) bclock.ManualClock {
	wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual) or { panic(err) }
	return bclock.new_manual_clock(wall, mono_ns) or { panic(err) }
}

fn test_breaker_zero_uninitialized_and_lifecycle() {
	mut zero_b := Breaker{}
	assert zero_b.state() == .unset
	if _ := zero_b.allow() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}
	zero_b.destroy()

	mut mc := make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or { panic(err) }
	mut b := new_breaker(BreakerConfig{
		failure_threshold:    2
		success_threshold:    2
		open_duration_ns:     100
		half_open_max_probes: 1
		probe_timeout_ns:     50
		clock:                src
	}) or { panic(err) }
	defer {
		b.destroy()
	}

	assert b.state() == .closed
	mut p1 := b.allow() or { panic(err) }
	b.record_failure(mut p1) or { panic(err) }
	assert b.state() == .closed

	mut p2 := b.allow() or { panic(err) }
	b.record_failure(mut p2) or { panic(err) }
	assert b.state() == .open
	assert b.stats().total_trips == 1

	// Rejected while open
	if _ := b.allow() {
		assert false
	} else {
		assert errors.code_of(err) == err_circuit_open
		assert errors.category_of(err) == .unavailable
		errors.destroy_error(err)
	}

	// Advance past open_duration_ns -> Half-Open -> Closed
	mc.advance(100) or { panic(err) }
	mut p3 := b.allow() or { panic(err) }
	assert b.state() == .half_open
	// Excess half-open probe rejected
	if _ := b.allow() {
		assert false
	} else {
		assert errors.code_of(err) == err_circuit_open
		errors.destroy_error(err)
	}
	b.record_success(mut p3) or { panic(err) }
	assert b.state() == .half_open
	mut p4 := b.allow() or { panic(err) }
	b.record_success(mut p4) or { panic(err) }
	assert b.state() == .closed
}

fn test_breaker_half_open_reopen_and_probe_isolation() {
	mut mc := make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or { panic(err) }
	mut b := new_breaker(BreakerConfig{
		failure_threshold:    1
		success_threshold:    2
		open_duration_ns:     50
		half_open_max_probes: 1
		probe_timeout_ns:     30
		clock:                src
	}) or { panic(err) }
	defer {
		b.destroy()
	}

	mut p1 := b.allow() or { panic(err) }
	p1_copy := p1
	b.record_failure(mut p1) or { panic(err) }
	assert b.state() == .open

	// Double-record on original and copy rejected with err_invalid_probe
	if _ := b.record_failure(mut p1) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_probe
		assert errors.category_of(err) == .conflict
		errors.destroy_error(err)
	}
	mut p1_dup := p1_copy
	if _ := b.record_success(mut p1_dup) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_probe
		errors.destroy_error(err)
	}

	// Abandoned half-open probe timeout reclamation
	mc.advance(50) or { panic(err) }
	mut p_abandoned := b.allow() or { panic(err) }
	assert b.state() == .half_open
	mc.advance(30) or { panic(err) }
	mut p_reclaimed := b.allow() or { panic(err) }
	// Old abandoned probe must fail closed
	if _ := b.record_success(mut p_abandoned) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_probe
		errors.destroy_error(err)
	}
	// New probe failure reopens
	b.record_failure(mut p_reclaimed) or { panic(err) }
	assert b.state() == .open

	// Closed-state shallow-copy double-record check
	b.reset()
	assert b.state() == .closed
	mut pc := b.allow() or { panic(err) }
	mut pc_copy := pc
	b.record_success(mut pc) or { panic(err) }
	if _ := b.record_success(mut pc_copy) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_probe
		errors.destroy_error(err)
	}
}

fn test_limiter_burst_exhaust_and_monotonic_refill() {
	mut mc_box := &bclock.ManualClock{}
	mc_tmp := make_manual_clock(0)
	unsafe {
		*mc_box = mc_tmp
	}
	src := mc_box.monotonic_source() or { panic(err) }
	mut l_box := &Limiter{}
	l_tmp := new_limiter(LimiterConfig{
		rate_per_sec: 10
		burst:        5
		clock:        src
		poll_step:    time.millisecond
	}) or {
		unsafe { free(l_box) }
		panic(err)
	}
	unsafe {
		*l_box = l_tmp
	}
	assert l_box.available() == 5
	a1 := l_box.try_acquire(5) or { panic(err) }
	assert a1 == true
	a2 := l_box.try_acquire(1) or { panic(err) }
	assert a2 == false
	if _ := l_box.try_acquire(0) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	if _ := l_box.try_acquire(6) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}

	// Advance 200ms -> 10 * 0.2 = 2 tokens
	mc_box.advance(200_000_000) or { panic(err) }
	assert l_box.available() == 2
	a3 := l_box.try_acquire(2) or { panic(err) }
	assert a3 == true
	assert l_box.available() == 0
	l_box.destroy()
	unsafe { free(l_box) }
	mc_box.destroy()
	unsafe { free(mc_box) }
}

fn test_bulkhead_bounds_release_and_lifetime_after_destroy() {
	mut bh := new_bulkhead(BulkheadConfig{
		max_concurrent: 2
		max_waiters:    0
		max_callbacks:  4
	}) or { panic(err) }

	mut p1, ok1 := bh.try_acquire() or { panic(err) }
	mut p2, ok2 := bh.try_acquire() or { panic(err) }
	assert ok1 && ok2 && p1.is_active() && p2.is_active()
	assert bh.in_use() == 2

	mut ctx := bctx.background()
	if _ := bh.acquire(mut ctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_bulkhead_full
		assert errors.category_of(err) == .limit_exceeded
		errors.destroy_error(err)
	}

	// Destroy controller BEFORE releasing permits (ref-counted state must stay alive!)
	bh.destroy()
	p1.release()
	p1.release() // idempotent
	p2.release()
	assert !p1.is_active() && !p2.is_active()
}

fn head_waiter_worker(bh_ptr &Bulkhead, ctx_ptr &bctx.Context, sem_ptr &sync.Semaphore, got_code &u64) {
	mut bh := unsafe { &Bulkhead(bh_ptr) }
	mut ctx := unsafe { &bctx.Context(ctx_ptr) }
	mut sem := unsafe { &sync.Semaphore(sem_ptr) }
	sem.post()
	mut p := bh.acquire(mut ctx) or {
		stdatomic.store_u64(got_code, u64(errors.code_of(err)))
		unsafe { err.free() }
		return
	}
	p.release()
}

fn second_waiter_worker(bh_ptr &Bulkhead, sem_ptr &sync.Semaphore, got_ok &u64) {
	mut bh := unsafe { &Bulkhead(bh_ptr) }
	mut sem := unsafe { &sync.Semaphore(sem_ptr) }
	mut ctx := bctx.background()
	sem.post()
	mut p := bh.acquire(mut ctx) or {
		unsafe { err.free() }
		return
	}
	stdatomic.store_u64(got_ok, 1)
	p.release()
}

fn test_bulkhead_head_waiter_cancel_grant_forwarding() {
	mut bh := new_bulkhead(BulkheadConfig{
		max_concurrent: 1
		max_waiters:    2
		max_callbacks:  4
	}) or { panic(err) }
	mut p0, ok0 := bh.try_acquire() or { panic(err) }
	assert ok0

	mut root := bctx.background()
	mut c1_box := &bctx.Context{}
	c1_tmp, mut cancel1 := bctx.with_cancel_bounded(mut root, 4, 2) or {
		unsafe { free(c1_box) }
		panic(err)
	}
	unsafe {
		*c1_box = c1_tmp
	}
	mut s1 := sync.new_semaphore()
	mut s2 := sync.new_semaphore()
	mut code_arr := []u64{len: 1}
	mut ok2_arr := []u64{len: 1}

	mut bh_c1_box := &Bulkhead{}
	bh1_tmp := bh.clone_handle() or {
		unsafe { free(bh_c1_box) }
		panic(err)
	}
	unsafe {
		*bh_c1_box = bh1_tmp
	}
	mut bh_c2_box := &Bulkhead{}
	bh2_tmp := bh.clone_handle() or {
		unsafe { free(bh_c2_box) }
		panic(err)
	}
	unsafe {
		*bh_c2_box = bh2_tmp
	}

	t1 := spawn head_waiter_worker(bh_c1_box, c1_box, s1, unsafe { &code_arr[0] })
	s1.wait()
	for _ in 0 .. 500 {
		if bh.stats().waiting >= 1 {
			break
		}
		time.sleep(1 * time.millisecond)
	}
	assert bh.stats().waiting == 1

	t2 := spawn second_waiter_worker(bh_c2_box, s2, unsafe { &ok2_arr[0] })
	s2.wait()
	for _ in 0 .. 500 {
		if bh.stats().waiting >= 2 {
			break
		}
		time.sleep(1 * time.millisecond)
	}
	assert bh.stats().waiting == 2

	cancel1.cancel()
	p0.release()

	t1.wait()
	t2.wait()
	assert stdatomic.load_u64(unsafe { &code_arr[0] }) == u64(err_canceled)
	assert stdatomic.load_u64(unsafe { &ok2_arr[0] }) == 1
	assert bh.in_use() == 0

	bh_c1_box.destroy()
	bh_c2_box.destroy()
	unsafe {
		free(bh_c1_box)
		free(bh_c2_box)
		code_arr.free()
		ok2_arr.free()
	}
	s1.destroy()
	s2.destroy()
	unsafe {
		free(s1)
		free(s2)
	}
	cancel1.close()
	c1_box.destroy()
	unsafe { free(c1_box) }
	bh.destroy()
}

fn op_downstream_timeout(mut _ bctx.Context, attempt int, data voidptr) !int {
	mut st := unsafe { &RetryTestState(data) }
	st.calls++
	if attempt < 3 {
		return errors.new_literal(91005, .timeout, 'downstream timeout')
	}
	return 77
}

fn test_retry_exhaustion_and_downstream_timeout() {
	mut ctx := bctx.background()
	policy := RetryPolicy{
		max_attempts:  3
		base_delay_ns: 0
		max_delay_ns:  1000
		backoff:       .fixed
		jitter:        .none
		seed:          1
		idempotency:   .idempotent_only
		clock:         bctx.system_monotonic_source()
		poll_step:     time.millisecond
	}
	mut st := RetryTestState{}
	mut stats := RetryStats{}
	if _ := retry_run[int](mut ctx, policy, retry_always_true, unsafe { nil }, op_always_transient,
		&st, mut &stats) {
		assert false
	} else {
		assert errors.code_of(err) == 91001
		errors.destroy_error(err)
	}
	assert st.calls == 3
	assert stats.attempts == 3

	mut st2 := RetryTestState{}
	mut stats2 := RetryStats{}
	out := retry_run[int](mut ctx, policy, retry_always_true, unsafe { nil }, op_downstream_timeout,
		&st2, mut &stats2) or { panic(err) }
	assert out.value == 77
	assert out.attempts == 3
	assert st2.calls == 3
}

fn test_retry_exact_backoff_tables_and_full_jitter() {
	sys_clk := bctx.system_monotonic_source()
	p_fixed := RetryPolicy{
		max_attempts:  5
		base_delay_ns: 100
		max_delay_ns:  1000
		backoff:       .fixed
		jitter:        .none
		idempotency:   .idempotent_only
		clock:         sys_clk
		poll_step:     time.millisecond
	}
	for att in 1 .. 4 {
		d, _ := compute_backoff_ns(p_fixed, att, 0) or { panic(err) }
		assert d == 100
	}

	p_linear := RetryPolicy{
		max_attempts:  12
		base_delay_ns: 100
		max_delay_ns:  1000
		backoff:       .linear
		jitter:        .none
		idempotency:   .idempotent_only
		clock:         sys_clk
		poll_step:     time.millisecond
	}
	expected_linear := [u64(100), 200, 300, 400, 500, 600, 700, 800, 900, 1000, 1000]!
	for i, exp in expected_linear {
		d, _ := compute_backoff_ns(p_linear, i + 1, 0) or { panic(err) }
		assert d == exp
	}

	p_exp := RetryPolicy{
		max_attempts:  6
		base_delay_ns: 100
		max_delay_ns:  1000
		backoff:       .exponential
		jitter:        .none
		idempotency:   .idempotent_only
		clock:         sys_clk
		poll_step:     time.millisecond
	}
	expected_exp := [u64(100), 200, 400, 800, 1000, 1000]!
	for i, exp in expected_exp {
		d, _ := compute_backoff_ns(p_exp, i + 1, 0) or { panic(err) }
		assert d == exp
	}

	p_full := RetryPolicy{
		max_attempts:  5
		base_delay_ns: 100
		max_delay_ns:  1000
		backoff:       .exponential
		jitter:        .full
		seed:          12345
		idempotency:   .idempotent_only
		clock:         sys_clk
		poll_step:     time.millisecond
	}
	mut rng := p_full.seed
	first_d, nr0 := compute_backoff_ns(p_full, 3, rng) or { panic(err) }
	rng = nr0
	assert first_d <= 400
	mut distinct := 1
	for _ in 0 .. 63 {
		d, nr := compute_backoff_ns(p_full, 3, rng) or { panic(err) }
		rng = nr
		assert d <= 400
		if d != first_d {
			distinct++
		}
	}
	assert distinct >= 2
}

fn test_breaker_closed_replay_past_ring_and_foreign_cancel() {
	mut mc := make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or { panic(err) }
	mut b1 := new_breaker(BreakerConfig{
		failure_threshold:    5
		success_threshold:    1
		open_duration_ns:     100
		half_open_max_probes: 1
		probe_timeout_ns:     50
		clock:                src
	}) or { panic(err) }
	defer {
		b1.destroy()
	}
	mut b2 := new_breaker(BreakerConfig{
		failure_threshold:    5
		success_threshold:    1
		open_duration_ns:     100
		half_open_max_probes: 1
		probe_timeout_ns:     50
		clock:                src
	}) or { panic(err) }
	defer {
		b2.destroy()
	}

	mut p_old := b1.allow() or { panic(err) }
	mut p_old_copy := p_old
	b1.record_success(mut p_old) or { panic(err) }
	for _ in 0 .. 2500 {
		mut p_seq := b1.allow() or { panic(err) }
		b1.record_success(mut p_seq) or { panic(err) }
	}
	if _ := b1.record_success(mut p_old_copy) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_probe
		errors.destroy_error(err)
	}

	// Foreign cancel_probe leaves foreign probe intact.
	mut p_foreign := b2.allow() or { panic(err) }
	b1.cancel_probe(mut p_foreign)
	assert p_foreign.active
	b2.record_success(mut p_foreign) or { panic(err) }
}

fn test_limiter_fractional_carry_and_burst_discard() {
	mut mc_box := &bclock.ManualClock{}
	mc_tmp := make_manual_clock(0)
	unsafe {
		*mc_box = mc_tmp
	}
	src := mc_box.monotonic_source() or { panic(err) }
	mut l_box := &Limiter{}
	l_tmp := new_limiter(LimiterConfig{
		rate_per_sec: 10
		burst:        5
		clock:        src
		poll_step:    time.millisecond
	}) or {
		unsafe { free(l_box) }
		panic(err)
	}
	unsafe {
		*l_box = l_tmp
	}
	assert l_box.try_acquire(5) or { panic(err) }
	mc_box.advance(150_000_000) or { panic(err) }
	assert l_box.available() == 1
	mc_box.advance(150_000_000) or { panic(err) }
	assert l_box.available() == 3

	// Refill past burst, then drain and advance 150ms: must be 1 (no stale 0.5 carry!).
	mc_box.advance(1_000_000_000) or { panic(err) }
	assert l_box.available() == 5
	assert l_box.try_acquire(5) or { panic(err) }
	mc_box.advance(150_000_000) or { panic(err) }
	assert l_box.available() == 1
	l_box.destroy()
	unsafe { free(l_box) }
	mc_box.destroy()
	unsafe { free(mc_box) }
}

fn advance_limiter_clock_worker(mc_in &bclock.ManualClock) {
	mut mc := unsafe { &bclock.ManualClock(mc_in) }
	time.sleep(10 * time.millisecond)
	mc.advance(200_000_000) or { unsafe { err.free() } }
}

fn test_limiter_acquire_waits_validates_and_cancels() {
	mut z := Limiter{}
	mut bg := bctx.background()
	if _ := z.acquire(mut bg, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}

	mut mc_box := &bclock.ManualClock{}
	mc_tmp := make_manual_clock(1000)
	unsafe {
		*mc_box = mc_tmp
	}
	src := mc_box.monotonic_source() or { panic(err) }
	mut l := new_limiter(LimiterConfig{
		rate_per_sec: 10
		burst:        2
		clock:        src
		poll_step:    1 * time.millisecond
	}) or {
		mc_box.destroy()
		unsafe { free(mc_box) }
		panic(err)
	}
	defer {
		l.destroy()
		mc_box.destroy()
		unsafe { free(mc_box) }
	}

	mut uninit_ctx := bctx.Context{}
	if _ := l.acquire(mut uninit_ctx, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_context
		errors.destroy_error(err)
	}

	mut root := bctx.background_with_clock(src) or { panic(err) }
	if _ := l.acquire(mut root, 0) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	if _ := l.acquire(mut root, 3) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}

	l.acquire(mut root, 2) or { panic(err) }
	assert l.available() == 0

	t_adv := spawn advance_limiter_clock_worker(mc_box)
	l.acquire(mut root, 2) or { panic(err) }
	t_adv.wait()
	assert l.available() == 0

	mut cctx, mut ccan := bctx.with_cancel_bounded(mut root, 4, 4) or { panic(err) }
	defer {
		ccan.close()
		cctx.destroy()
	}
	ccan.cancel()
	if _ := l.acquire(mut cctx, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}

	mut sys_l := new_limiter(LimiterConfig{
		rate_per_sec: 1
		burst:        1
		clock:        bctx.system_monotonic_source()
		poll_step:    2 * time.millisecond
	}) or { panic(err) }
	defer {
		sys_l.destroy()
	}
	sys_l.acquire(mut bg, 1) or { panic(err) }
	mut dctx, mut dcan := bctx.with_timeout_bounded(mut bg, 12 * time.millisecond, 4,
		4) or { panic(err) }
	defer {
		dcan.close()
		dctx.destroy()
	}
	if _ := sys_l.acquire(mut dctx, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		errors.destroy_error(err)
	}
}

struct OverflowAdvanceCtx {
mut:
	mc       &bclock.ManualClock = unsafe { nil }
	start_s  &sync.Semaphore     = unsafe { nil }
	stop_adv u64
}

fn overflow_clock_advancer(ctx_in &OverflowAdvanceCtx) {
	mut c := unsafe { &OverflowAdvanceCtx(ctx_in) }
	c.start_s.wait()
	// Give wait_for_backoff time to capture start_ns, then advance in bounded 2e17 ns steps
	// (up to 85 steps = 1.7e19 ns < max_u64) so attempt 1 completes even under heavy scheduler load.
	time.sleep(10 * time.millisecond)
	step := time.Duration(200_000_000_000_000_000)
	for _ in 0 .. 85 {
		if stdatomic.load_u64(&c.stop_adv) != 0 {
			break
		}
		c.mc.advance(step) or {
			errors.destroy_error(err)
			break
		}
		time.sleep(1 * time.millisecond)
	}
}

fn overflow_op_cb(mut _ bctx.Context, attempt int, data voidptr) !int {
	mut c := unsafe { &OverflowAdvanceCtx(data) }
	if attempt >= 2 {
		stdatomic.store_u64(&c.stop_adv, 1)
	}
	return errors.new_literal(91001, .unavailable, 'always transient')
}

fn overflow_pred_cb(_ IError, data voidptr) bool {
	mut c := unsafe { &OverflowAdvanceCtx(data) }
	if stdatomic.load_u64(&c.stop_adv) == 0 {
		c.start_s.post()
	}
	return true
}

fn test_retry_total_delay_overflow_fails_before_sleeping_and_preserves_budget() {
	mut mc_box := &bclock.ManualClock{}
	mc_tmp := make_manual_clock(0)
	unsafe {
		*mc_box = mc_tmp
	}
	defer {
		mc_box.destroy()
		unsafe { free(mc_box) }
	}
	src := mc_box.monotonic_source() or { panic(err) }
	half_plus_100 := u64(max_i64) + 100
	policy := RetryPolicy{
		max_attempts:  3
		base_delay_ns: half_plus_100
		max_delay_ns:  half_plus_100
		backoff:       .fixed
		jitter:        .none
		seed:          1
		idempotency:   .idempotent_only
		clock:         src
		poll_step:     time.millisecond
	}
	mut bg := bctx.background()
	mut ctx, mut cancel := bctx.with_timeout_bounded(mut bg, 2 * time.second, 4, 4) or {
		panic(err)
	}
	defer {
		cancel.close()
		ctx.destroy()
	}
	mut budget := resources.new_quota(resources.finite_limit(2)) or { panic(err) }
	mut start_s := sync.new_semaphore()
	defer {
		start_s.destroy()
		unsafe { free(start_s) }
	}
	mut adv_ctx := &OverflowAdvanceCtx{
		mc:      mc_box
		start_s: start_s
	}
	defer {
		unsafe { free(adv_ctx) }
	}
	t := spawn overflow_clock_advancer(adv_ctx)
	mut stats := RetryStats{}
	if _ := retry_run_with_budget[int](mut ctx, policy, mut budget, overflow_pred_cb,
		voidptr(adv_ctx), overflow_op_cb, voidptr(adv_ctx), mut &stats)
	{
		stdatomic.store_u64(&adv_ctx.stop_adv, 1)
		start_s.post()
		t.wait()
		assert false
	} else {
		stdatomic.store_u64(&adv_ctx.stop_adv, 1)
		start_s.post()
		t.wait()
		assert errors.code_of(err) == err_overflow
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}
	assert stats.attempts == 2
	assert stats.total_delay_ns == half_plus_100
	assert budget.used() == 1
}

fn test_bulkhead_cancel_cb_preserves_deadline_exceeded_cause() {
	mut w := &BulkheadWaiter{
		sem:      sync.new_semaphore()
		in_queue: true
	}
	defer {
		free_waiter(w)
	}
	bulkhead_cancel_cb(bctx.err_deadline_exceeded, voidptr(w))
	assert stdatomic.load_u64(&w.canceled) == u64(bctx.err_deadline_exceeded)
	assert select_bulkhead_cancel_cause(0, bctx.err_deadline_exceeded) == bctx.err_deadline_exceeded
	assert select_bulkhead_cancel_cause(bctx.err_canceled, bctx.err_deadline_exceeded) == bctx.err_canceled
	assert select_bulkhead_cancel_cause(0, 0) == 0

	mut bh := new_bulkhead(BulkheadConfig{
		max_concurrent: 1
		max_waiters:    2
		max_callbacks:  4
	}) or { panic(err) }
	defer {
		bh.destroy()
	}
	mut p0, ok0 := bh.try_acquire() or { panic(err) }
	assert ok0
	defer {
		p0.release()
	}

	mut bg := bctx.background()
	mut tctx, mut tcan := bctx.with_timeout_bounded(mut bg, 15 * time.millisecond, 4,
		2) or { panic(err) }
	defer {
		tcan.close()
		tctx.destroy()
	}
	if mut p := bh.acquire(mut tctx) {
		p.release()
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		assert errors.category_of(err) == .timeout
		errors.destroy_error(err)
	}
	assert bh.stats().waiting == 0
}
