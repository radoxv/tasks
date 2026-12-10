module resilience

import base.clock as bclock
import base.context as bctx
import base.errors
import sync.stdatomic
import time

fn law_sm64(state u64) (u64, u64) {
	ns := state + u64(0x9e3779b97f4a7c15)
	mut z := ns
	z = (z ^ (z >> 30)) * u64(0xbf58476d1ce4e5b9)
	z = (z ^ (z >> 27)) * u64(0x94d049bb133111eb)
	z = z ^ (z >> 31)
	return z, ns
}

fn test_law_backoff_and_seeded_jitter_bounds() {
	sys_clk := bctx.system_monotonic_source()
	backoffs := [BackoffKind.fixed, .linear, .exponential]!
	jitters := [JitterKind.none, .full, .equal]!
	seed := u64(0x1234_5678_9abc_def0)

	for bk in backoffs {
		for jk in jitters {
			policy := RetryPolicy{
				max_attempts:  64
				base_delay_ns: 1000
				max_delay_ns:  500_000
				backoff:       bk
				jitter:        jk
				seed:          seed
				idempotency:   .idempotent_only
				clock:         sys_clk
				poll_step:     time.millisecond
			}
			mut rng_a := seed
			mut rng_b := seed
			mut prev_none := u64(0)
			for att := 1; att <= 64; att++ {
				da, na := compute_backoff_ns(policy, att, rng_a) or { panic(err) }
				db, nb := compute_backoff_ns(policy, att, rng_b) or { panic(err) }
				rng_a = na
				rng_b = nb
				assert da == db
				assert da <= policy.max_delay_ns
				if jk == .none {
					assert da >= prev_none
					prev_none = da
				}
				if jk == .equal {
					p_none := RetryPolicy{
						max_attempts:  64
						base_delay_ns: 1000
						max_delay_ns:  500_000
						backoff:       bk
						jitter:        .none
						seed:          seed
						idempotency:   .idempotent_only
						clock:         sys_clk
						poll_step:     time.millisecond
					}
					capped, _ := compute_backoff_ns(p_none, att, seed) or { panic(err) }
					assert da >= capped / 2 && da <= capped
				}
			}
		}
	}
}

struct OracleProbe {
	probe_id   u64
	epoch      u64
	started_ns u64
	half_open  bool
mut:
	active bool
}

struct BreakerOracle {
mut:
	state            BreakerState = .closed
	epoch            u64          = 1
	opened_at_ns     u64
	consec_failures  u32
	consec_successes u32
	fail_thresh      u32
	succ_thresh      u32
	open_dur_ns      u64
	half_open_max    u32
	probe_timeout    u64
	next_id          u64 = 1
	half_open_probes []OracleProbe
}

fn (mut o BreakerOracle) allow(now_ns u64) ?OracleProbe {
	if o.state == .open {
		if now_ns >= o.opened_at_ns && now_ns - o.opened_at_ns >= o.open_dur_ns {
			o.state = .half_open
			o.epoch++
			o.consec_failures = 0
			o.consec_successes = 0
			o.half_open_probes.clear()
		} else {
			return none
		}
	}
	if o.state == .half_open {
		mut kept := []OracleProbe{cap: int(o.half_open_max)}
		for p in o.half_open_probes {
			if !(now_ns >= p.started_ns && now_ns - p.started_ns >= o.probe_timeout) {
				kept << p
			}
		}
		unsafe { o.half_open_probes.free() }
		o.half_open_probes = kept
		if u32(o.half_open_probes.len) >= o.half_open_max {
			return none
		}
		pid := o.next_id
		o.next_id++
		pr := OracleProbe{
			probe_id:   pid
			epoch:      o.epoch
			started_ns: now_ns
			half_open:  true
			active:     true
		}
		o.half_open_probes << pr
		return pr
	}
	pid := o.next_id
	o.next_id++
	return OracleProbe{
		probe_id:   pid
		epoch:      o.epoch
		started_ns: now_ns
		half_open:  false
		active:     true
	}
}

fn (mut o BreakerOracle) consume(mut p OracleProbe) bool {
	if !p.active || p.epoch != o.epoch {
		return false
	}
	if p.half_open {
		mut idx := -1
		for i, hp in o.half_open_probes {
			if hp.probe_id == p.probe_id && hp.epoch == p.epoch {
				idx = i
				break
			}
		}
		if idx < 0 {
			return false
		}
		o.half_open_probes.delete(idx)
	}
	p.active = false
	return true
}

fn (mut o BreakerOracle) record_success(mut p OracleProbe) bool {
	if !o.consume(mut p) {
		return false
	}
	if o.state == .closed {
		o.consec_failures = 0
	} else if o.state == .half_open {
		o.consec_successes++
		if o.consec_successes >= o.succ_thresh {
			o.state = .closed
			o.epoch++
			o.consec_failures = 0
			o.consec_successes = 0
			o.half_open_probes.clear()
		}
	}
	return true
}

fn (mut o BreakerOracle) record_failure(mut p OracleProbe, now_ns u64) bool {
	if !o.consume(mut p) {
		return false
	}
	if o.state == .closed {
		o.consec_failures++
		if o.consec_failures >= o.fail_thresh {
			o.state = .open
			o.epoch++
			o.opened_at_ns = now_ns
			o.consec_failures = 0
			o.consec_successes = 0
		}
	} else if o.state == .half_open {
		o.state = .open
		o.epoch++
		o.opened_at_ns = now_ns
		o.consec_failures = 0
		o.consec_successes = 0
		o.half_open_probes.clear()
	}
	return true
}

fn law_make_manual_clock(mono_ns u64) bclock.ManualClock {
	wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual) or { panic(err) }
	return bclock.new_manual_clock(wall, mono_ns) or { panic(err) }
}

fn test_law_breaker_state_machine_refinement() {
	seed := u64(0xdead_beef_cafe_0001)
	mut rng := seed
	mut mc := law_make_manual_clock(1000)
	src := mc.monotonic_source() or { panic(err) }
	mut b_box := &Breaker{}
	b_tmp := new_breaker(BreakerConfig{
		failure_threshold:    3
		success_threshold:    2
		open_duration_ns:     100
		half_open_max_probes: 2
		probe_timeout_ns:     50
		clock:                src
	}) or {
		unsafe { free(b_box) }
		panic(err)
	}
	unsafe {
		*b_box = b_tmp
	}

	mut o_box := &BreakerOracle{
		fail_thresh:      3
		succ_thresh:      2
		open_dur_ns:      100
		half_open_max:    2
		probe_timeout:    50
		half_open_probes: []OracleProbe{cap: 2}
	}

	mut live_probes := []BreakerProbe{cap: 16}
	mut oracle_probes := []OracleProbe{cap: 16}
	for _ in 0 .. 120 {
		r, nr := law_sm64(rng)
		rng = nr
		op := r % 5
		if op == 0 {
			mc.advance(30) or { panic(err) }
		} else if op == 1 {
			now_ns := src.now_ns()
			if op_p := o_box.allow(now_ns) {
				mut p := b_box.allow() or { panic('seed=${seed}: expected allow, got ${err}') }
				if live_probes.len < live_probes.cap {
					live_probes << p
					oracle_probes << op_p
				} else {
					b_box.cancel_probe(mut p)
					mut op_mut := op_p
					_ = o_box.consume(mut op_mut)
				}
			} else {
				if _ := b_box.allow() {
					assert false
				} else {
					assert errors.code_of(err) == err_circuit_open
					errors.destroy_error(err)
				}
			}
		} else if op == 2 && live_probes.len > 0 {
			mut p := live_probes.pop()
			mut op_p := oracle_probes.pop()
			o_ok := o_box.record_success(mut op_p)
			if _ := b_box.record_success(mut p) {
				assert o_ok
			} else {
				assert !o_ok
				assert errors.code_of(err) == err_invalid_probe
				errors.destroy_error(err)
			}
		} else if op == 3 && live_probes.len > 0 {
			now_ns := src.now_ns()
			mut p := live_probes.pop()
			mut op_p := oracle_probes.pop()
			o_ok := o_box.record_failure(mut op_p, now_ns)
			if _ := b_box.record_failure(mut p) {
				assert o_ok
			} else {
				assert !o_ok
				assert errors.code_of(err) == err_invalid_probe
				errors.destroy_error(err)
			}
		} else if op == 4 && live_probes.len > 0 {
			mut p := live_probes.pop()
			mut op_p := oracle_probes.pop()
			_ = o_box.consume(mut op_p)
			b_box.cancel_probe(mut p)
		}
		assert b_box.state() == o_box.state
	}
	b_box.reset()
	assert b_box.state() == .closed
	unsafe {
		live_probes.free()
		oracle_probes.free()
		o_box.half_open_probes.free()
		free(o_box)
	}
	b_box.destroy()
	unsafe { free(b_box) }
	mc.destroy()
}

fn test_law_limiter_token_conservation() {
	seed := u64(0x9876_5432_10fe_dcba)
	mut rng := seed
	mut mc_box := &bclock.ManualClock{}
	mc_tmp := law_make_manual_clock(0)
	unsafe {
		*mc_box = mc_tmp
	}
	src := mc_box.monotonic_source() or { panic(err) }
	rate := u64(100)
	burst := u64(20)
	mut l_box := &Limiter{}
	l_tmp := new_limiter(LimiterConfig{
		rate_per_sec: rate
		burst:        burst
		clock:        src
		poll_step:    time.millisecond
	}) or {
		unsafe { free(l_box) }
		panic(err)
	}
	unsafe {
		*l_box = l_tmp
	}

	mut total_granted := u64(0)
	mut expected_tokens := burst
	mut expected_rem := u64(0)
	for _ in 0 .. 100 {
		r, nr := law_sm64(rng)
		rng = nr
		dt := (r % 200_000_000) + 1_000_000
		mc_box.advance(dt) or { panic(err) }

		// Exact integer token-bucket reference model.
		sec := dt / 1_000_000_000
		ns_part := dt % 1_000_000_000
		if expected_tokens >= burst {
			expected_tokens = burst
			expected_rem = 0
		} else {
			sub := expected_rem + sec * 1_000_000_000 * rate + ns_part * rate
			whole := sub / 1_000_000_000
			if expected_tokens + whole >= burst {
				expected_tokens = burst
				expected_rem = 0
			} else {
				expected_tokens += whole
				expected_rem = sub % 1_000_000_000
			}
		}

		req := (r % 10) + 1
		acq := l_box.try_acquire(req) or { panic(err) }
		if acq {
			assert expected_tokens >= req
			expected_tokens -= req
			total_granted += req
		} else {
			assert expected_tokens < req
		}
		avail := l_box.available()
		assert avail == expected_tokens
		assert avail <= burst
	}
	assert total_granted > 0
	l_box.destroy()
	unsafe { free(l_box) }
	mc_box.destroy()
	unsafe { free(mc_box) }
}

fn bulkhead_contention_worker(bh_ptr &Bulkhead, iters int, active_cnt &u64, max_seen &u64) {
	mut bh := unsafe { &Bulkhead(bh_ptr) }
	mut ctx := bctx.background()
	for _ in 0 .. iters {
		mut p := bh.acquire(mut ctx) or {
			errors.destroy_error(err)
			continue
		}
		cur := stdatomic.add_u64(active_cnt, 1)
		for {
			prev := stdatomic.load_u64(max_seen)
			if cur <= prev || stdatomic.compare_and_swap_u64(max_seen, prev, cur) {
				break
			}
		}
		time.sleep(100 * time.microsecond)
		stdatomic.sub_u64(active_cnt, 1)
		p.release()
	}
}

fn test_law_bulkhead_bounded_concurrency_tsan() {
	mut bh_box := &Bulkhead{}
	bh_tmp := new_bulkhead(BulkheadConfig{
		max_concurrent: 3
		max_waiters:    16
		max_callbacks:  4
	}) or {
		unsafe { free(bh_box) }
		panic(err)
	}
	unsafe {
		*bh_box = bh_tmp
	}
	mut counters := []u64{len: 2}
	mut handles := []Bulkhead{cap: 6}
	mut threads := []thread{cap: 6}
	for _ in 0 .. 6 {
		mut h := bh_box.clone_handle() or { panic(err) }
		handles << h
	}
	for i := 0; i < 6; i++ {
		threads << spawn bulkhead_contention_worker(unsafe { &handles[i] }, 15, unsafe { &counters[0] },
			unsafe { &counters[1] })
	}
	for t in threads {
		t.wait()
	}
	for i := 0; i < handles.len; i++ {
		handles[i].destroy()
	}
	assert stdatomic.load_u64(unsafe { &counters[1] }) >= 1
	assert stdatomic.load_u64(unsafe { &counters[1] }) <= 3
	assert bh_box.in_use() == 0
	bh_box.destroy()
	unsafe {
		free(bh_box)
		counters.free()
		handles.free()
		threads.free()
	}
}
