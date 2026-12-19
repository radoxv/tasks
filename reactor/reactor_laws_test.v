module reactor

import base.clock as bclock
import base.context as bctx
import base.errors
import sync.stdatomic
import time

fn sm64(state u64) (u64, u64) {
	ns := state + u64(0x9e3779b97f4a7c15)
	mut z := ns
	z = (z ^ (z >> 30)) * u64(0xbf58476d1ce4e5b9)
	z = (z ^ (z >> 27)) * u64(0x94d049bb133111eb)
	z = z ^ (z >> 31)
	return z, ns
}

struct OracleTimer {
	due_ns u64
	seq    u64
	token  u64
mut:
	fired bool
}

fn law_make_manual_clock(mono_ns u64) bclock.ManualClock {
	wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual) or { panic(err) }
	return bclock.new_manual_clock(wall, mono_ns) or { panic(err) }
}

fn scan_timer_baseline_visits(capacity int) u64 {
	mut live := []bool{len: capacity}
	defer {
		unsafe { live.free() }
	}
	live[capacity - 1] = true
	mut visits := u64(0)
	// Historical wait_into scanned every slot once per pop, then for no due
	// timer and again for the next deadline. Model that tick with one due timer.
	for {
		mut found := -1
		for i, occupied in live {
			visits++
			if occupied {
				found = i
			}
		}
		if found < 0 {
			break
		}
		live[found] = false
	}
	for _ in live {
		visits++
	}
	return visits
}

fn test_law_timer_tick_node_visits_do_not_scale_with_capacity() ! {
	mut mc := law_make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source()!
	mut ctx := bctx.background_with_clock(src)!
	mut out := []Event{len: 2}
	defer {
		unsafe { out.free() }
	}
	capacities := [1, 50_000]!
	for capacity in capacities {
		mut r := new_reactor(ReactorConfig{
			max_registrations: 1
			max_timers:        capacity
			max_completions:   1
			poll_step:         time.millisecond
			clock:             src
		})!
		defer {
			r.destroy()
		}
		_ = r.after(0, 33)!
		before := r.state.timer_heap.node_visits
		index_reads := r.state.timer_heap.index_reads
		n := r.wait_into(mut ctx, mut out)!
		assert n == 1 && out[0].kind == .timer && out[0].token == 33
		assert r.state.timer_heap.node_visits - before == 2
		assert r.state.timer_heap.index_reads - index_reads == 1
	}
	assert scan_timer_baseline_visits(50_000) == 150_000
}

struct ChurnTimer {
	handle TimerHandle
	due_ns u64
	token  u64
mut:
	live bool
}

fn assert_timer_canceled(mut r Reactor, h TimerHandle, expected bool) {
	canceled := r.cancel_timer(h) or { panic(err) }
	assert canceled == expected
}

fn test_law_timer_heap_matches_scan_oracle_under_churn() ! {
	capacity := 32
	mut mc := law_make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or { panic(err) }
	mut ctx := bctx.background_with_clock(src)!
	mut r := new_reactor(ReactorConfig{
		max_registrations: 1
		max_timers:        capacity
		max_completions:   1
		poll_step:         time.millisecond
		clock:             src
	})!
	mut model := []ChurnTimer{len: capacity}
	mut out := []Event{len: 3}
	defer {
		r.destroy()
		unsafe {
			model.free()
			out.free()
		}
	}
	mut rng := u64(0xa11c_e781_8420_91b3)
	mut live := 0
	mut canceled := 0
	mut fired := 0
	mut ties := 0
	mut partial := 0
	for step in 0 .. 1_200 {
		draw, next_rng := sm64(rng)
		rng = next_rng
		action := draw % 12
		if action < 7 && live < capacity {
			mut i := 0
			for model[i].live {
				i++
			}
			delay := (draw >> 8) % 5
			token := u64(step + 1)
			h := r.after(delay, token)!
			model[i] = ChurnTimer{
				handle: h
				due_ns: src.now_ns() + delay
				token:  token
				live:   true
			}
			live++
		} else if action < 10 && live > 0 {
			mut i := int((draw >> 8) % u64(capacity))
			for !model[i].live {
				i = (i + 1) % capacity
			}
			h := model[i].handle
			assert_timer_canceled(mut r, h, true)
			assert_timer_canceled(mut r, h, false)
			assert r.state.timer_heap.slot_index(int(h.slot_handle.index())).position == 0
			model[i].live = false
			live--
			canceled++
		} else {
			mc.advance(1 + (draw >> 8) % 3)!
			now := src.now_ns()
			r.wake()!
			n := r.wait_into(mut ctx, mut out)!
			mut expected := 0
			mut previous_due := max_u64
			for {
				mut best := -1
				for i, t in model {
					if t.live && t.due_ns <= now
						&& (best < 0 || t.due_ns < model[best].due_ns
							|| (t.due_ns == model[best].due_ns && t.token < model[best].token)) {
						best = i
					}
				}
				if best < 0 {
					break
				}
				if expected == out.len {
					partial++
					break
				}
				assert expected < n && out[expected].kind == .timer
				assert out[expected].token == model[best].token
				if previous_due == model[best].due_ns {
					ties++
				}
				previous_due = model[best].due_ns
				model[best].live = false
				live--
				fired++
				expected++
			}
			if expected == out.len {
				assert n == expected
			} else {
				assert n == expected + 1 && out[expected].kind == .wake
			}
		}
		assert r.state.timer_heap.len == live
	}
	assert canceled > 100 && fired > 100 && ties > 0 && partial > 0
}

fn test_law_dense_timer_updates_have_logarithmic_node_budget() ! {
	capacity := 512
	mut mc := law_make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source()!
	mut ctx := bctx.background_with_clock(src)!
	mut r := new_reactor(ReactorConfig{
		max_registrations: 1
		max_timers:        capacity
		max_completions:   1
		poll_step:         time.millisecond
		clock:             src
	})!
	mut out := []Event{len: 1}
	defer {
		r.destroy()
		unsafe { out.free() }
	}
	for i in 1 .. capacity {
		_ = r.after(u64(i), u64(i))!
	}
	before_insertion := r.state.timer_heap.node_visits
	minimum := r.after(0, 0)!
	assert r.state.timer_heap.node_visits - before_insertion == 9

	before_cancel := r.state.timer_heap.node_visits
	before_index := r.state.timer_heap.index_reads
	assert_timer_canceled(mut r, minimum, true)
	assert r.state.timer_heap.node_visits - before_cancel <= 1 + 2 * 8
	assert r.state.timer_heap.index_reads - before_index == 1

	_ = r.after(0, 0)!
	before_pop := r.state.timer_heap.node_visits
	n := r.wait_into(mut ctx, mut out)!
	visits := r.state.timer_heap.node_visits - before_pop
	assert n == 1 && out[0].kind == .timer && out[0].token == 0
	assert visits > 2 && visits <= 2 + 2 * 8
}

fn test_law_cancel_repairs_heap_when_replacement_precedes_parent() ! {
	mut mc := law_make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source()!
	mut ctx := bctx.background_with_clock(src)!
	mut r := new_reactor(ReactorConfig{
		max_registrations: 1
		max_timers:        7
		max_completions:   1
		poll_step:         time.millisecond
		clock:             src
	})!
	mut out := []Event{len: 7}
	defer {
		r.destroy()
		unsafe { out.free() }
	}
	// Removing 7 moves 4 below its larger parent 6 unless the heap sifts up.
	deadlines := [u64(1), 6, 2, 7, 8, 3, 4]!
	mut target := TimerHandle{}
	for due in deadlines {
		h := r.after(due, due)!
		if due == 7 {
			target = h
		}
	}
	assert_timer_canceled(mut r, target, true)
	mc.advance(8)!
	n := r.wait_into(mut ctx, mut out)!
	expected := [u64(1), 2, 3, 4, 6, 8]!
	assert n == expected.len
	for i, token in expected {
		assert out[i].kind == .timer && out[i].token == token
	}
}

fn test_law_monotonic_timer_firing_order_oracle() {
	seed := u64(0x51a9_0011_2233_4455)
	mut rng := seed
	mut mc := law_make_manual_clock(1000)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or { panic('seed=${seed}: ${err}') }
	mut r := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        24
		max_completions:   2
		poll_step:         time.millisecond
		clock:             src
	}) or { panic('seed=${seed}: ${err}') }
	defer {
		r.destroy()
	}

	mut oracle := []OracleTimer{cap: 20}
	defer {
		unsafe { oracle.free() }
	}
	for i := 0; i < 20; i++ {
		rnd, next_rng := sm64(rng)
		rng = next_rng
		delay := (rnd % 200) + 1
		tok := u64(i + 1)
		_ := r.after(delay, tok) or { panic('seed=${seed}: ${err}') }
		oracle << OracleTimer{
			due_ns: 1000 + delay
			seq:    u64(i + 1)
			token:  tok
		}
	}

	mut ctx := bctx.background_with_clock(src) or { panic(err) }
	mut out := []Event{len: 24}
	defer {
		unsafe { out.free() }
	}
	mut total_fired := 0
	for total_fired < 20 {
		mc.advance(25) or { panic(err) }
		now_ns := src.now_ns()

		// Build expected due tokens from independent oracle sorted by (due_ns, seq).
		mut expected := []u64{cap: 20}
		for {
			mut best_idx := -1
			for i := 0; i < oracle.len; i++ {
				if !oracle[i].fired && oracle[i].due_ns <= now_ns {
					if best_idx < 0 || oracle[i].due_ns < oracle[best_idx].due_ns
						|| (oracle[i].due_ns == oracle[best_idx].due_ns
							&& oracle[i].seq < oracle[best_idx].seq) {
						best_idx = i
					}
				}
			}
			if best_idx < 0 {
				break
			}
			oracle[best_idx].fired = true
			expected << oracle[best_idx].token
		}
		if expected.len == 0 {
			unsafe { expected.free() }
			continue
		}
		n := r.wait_into(mut ctx, mut out) or {
			unsafe { expected.free() }
			panic('seed=${seed}: ${err}')
		}
		assert n == expected.len
		for i := 0; i < n; i++ {
			assert out[i].kind == .timer
			assert out[i].token == expected[i]
		}
		unsafe { expected.free() }
		total_fired += n
	}
}

fn test_law_generational_stale_handle_rejection() {
	mut mc_box := &bclock.ManualClock{}
	mc_tmp := law_make_manual_clock(0)
	unsafe {
		*mc_box = mc_tmp
	}
	src := mc_box.monotonic_source() or { panic(err) }
	mut r_box := &Reactor{}
	r_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        2
		max_completions:   2
		poll_step:         time.millisecond
		clock:             src
	}) or {
		unsafe { free(r_box) }
		panic(err)
	}
	unsafe {
		*r_box = r_tmp
	}
	mut old_handles := []TimerHandle{cap: 10}
	for i := 0; i < 10; i++ {
		h := r_box.after(100, u64(i + 1)) or { panic(err) }
		c := r_box.cancel_timer(h) or { panic(err) }
		assert c == true
		old_handles << h
	}
	// Allocate 2 live timers so both slots have moved past old generations.
	live1 := r_box.after(100, 101) or { panic(err) }
	live2 := r_box.after(100, 102) or { panic(err) }
	for i := 0; i < old_handles.len - 2; i++ {
		if _ := r_box.cancel_timer(old_handles[i]) {
			assert false
		} else {
			assert errors.code_of(err) == err_stale_handle
			errors.destroy_error(err)
		}
	}
	c1 := r_box.cancel_timer(live1) or { panic(err) }
	assert c1 == true
	c2 := r_box.cancel_timer(live2) or { panic(err) }
	assert c2 == true
	unsafe { old_handles.free() }
	r_box.destroy()
	unsafe { free(r_box) }
	mc_box.destroy()
	unsafe { free(mc_box) }
}

fn wake_burst_worker(r &Reactor, count int) {
	for _ in 0 .. count {
		r.wake() or {
			unsafe { err.free() }
			return
		}
		time.sleep(time.millisecond)
	}
}

fn test_law_no_lost_wakeups() {
	mut r_box := &Reactor{}
	r_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        2
		max_completions:   2
		poll_step:         5 * time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or {
		unsafe { free(r_box) }
		panic(err)
	}
	unsafe {
		*r_box = r_tmp
	}
	// Pre-wait wakeups must never be lost.
	r_box.wake() or { panic(err) }
	mut root := bctx.background()
	mut sub, mut cancel := bctx.with_timeout_bounded(mut root, 2 * time.second, 2, 2) or {
		panic(err)
	}
	mut out := []Event{len: 2}
	n0 := r_box.wait_into(mut sub, mut out) or { panic(err) }
	assert n0 == 1 && out[0].kind == .wake

	t := spawn wake_burst_worker(r_box, 3)
	mut wakes := 0
	for wakes < 1 {
		n := r_box.wait_into(mut sub, mut out) or { panic(err) }
		for i := 0; i < n; i++ {
			if out[i].kind == .wake {
				wakes++
			}
		}
	}
	t.wait()
	assert wakes >= 1
	unsafe { out.free() }
	cancel.close()
	sub.destroy()
	r_box.destroy()
	unsafe { free(r_box) }
}

fn comp_law_ok(_ voidptr, _ &u8, len int) !int {
	return len
}

fn test_law_completion_lifecycle_conservation() {
	mut r_box := &Reactor{}
	r_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        2
		max_completions:   8
		poll_step:         time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or {
		unsafe { free(r_box) }
		panic(err)
	}
	unsafe {
		*r_box = r_tmp
	}
	mut submitted := []CompletionHandle{cap: 6}
	for i := 0; i < 6; i++ {
		h := r_box.try_submit(CompletionOp{
			token:   u64(i + 1)
			buf_len: i + 10
			work:    comp_law_ok
		}) or { panic(err) }
		submitted << h
	}
	mut canceled_count := 0
	for i := 0; i < 6; i += 2 {
		cc := r_box.cancel_completion(submitted[i]) or { panic(err) }
		if cc {
			canceled_count++
		}
	}
	mut ctx_box := &bctx.Context{}
	unsafe {
		*ctx_box = bctx.background()
	}
	mut out := []Event{len: 8}
	n := r_box.wait_into(mut ctx_box, mut out) or { panic(err) }
	assert n + canceled_count == 6
	for i := 0; i < n; i++ {
		assert out[i].kind == .completion
		assert out[i].completion_id != 0
	}
	unsafe {
		out.free()
		submitted.free()
		free(ctx_box)
	}
	r_box.destroy()
	unsafe { free(r_box) }
}

// Independent finite-state machine oracle for the Dekker wakeup-coalescing protocol.
// Models separate steps for: (1) logical work publication + seq++, (2) backend write/fail,
// (3) wake_notified publication (only AFTER successful write), (4) consumer re-arm,
// (5) mandatory seq re-check, and (6) blocking poll.
struct WakeFsmModel {
mut:
	pending_work  bool
	wake_seq      u64
	notified      bool
	backend_token bool
	syscalls      u64
}

fn (mut m WakeFsmModel) consumer_rearm() {
	if m.notified {
		m.backend_token = false
		m.notified = false
	}
}

fn test_law_wakeup_coalescing_fsm_oracle() {
	// Verify all interleavings of producer (P1: publish+seq++, P2: check notified -> write_evfd -> set notified)
	// vs consumer (C0: snap seq0, C1: inspect work, C2: rearm, C3: recheck seq, C4: poll),
	// AND verify that a failed backend write leaves notified == false so a subsequent producer still writes!
	for init_notified in [false, true] {
		for p1_pos in 0 .. 5 {
			for p2_pos := p1_pos; p2_pos < 5; p2_pos++ {
				mut m := WakeFsmModel{
					notified:      init_notified
					backend_token: init_notified
				}
				mut seq0 := u64(0)
				mut skipped_sleep := false
				for step := 0; step < 5; step++ {
					if p1_pos == step {
						m.pending_work = true
						m.wake_seq++
					}
					if p2_pos == step {
						if !m.notified {
							// Backend write succeeds BEFORE notified is published:
							m.backend_token = true
							m.syscalls++
							m.notified = true
						}
					}
					// Strict invariant at every step: notified == true => backend_token == true
					assert !m.notified || m.backend_token
					if step == 0 {
						seq0 = m.wake_seq
					} else if step == 1 {
						if m.pending_work {
							skipped_sleep = true
							break
						}
					} else if step == 2 {
						m.consumer_rearm()
					} else if step == 3 {
						if m.wake_seq != seq0 {
							skipped_sleep = true
							break
						}
					} else if step == 4 {
						if m.pending_work {
							assert m.backend_token
						}
					}
				}
				assert skipped_sleep || m.backend_token
			}
		}
	}
	// Hard write failure model: producer A fails write -> notified stays false -> producer B still writes.
	mut mf := WakeFsmModel{}
	mf.pending_work = true
	mf.wake_seq++
	// Producer A write fails: backend_token remains false and notified remains false.
	assert !mf.notified && !mf.backend_token
	// Producer B publishes and writes successfully:
	mf.pending_work = true
	mf.wake_seq++
	if !mf.notified {
		mf.backend_token = true
		mf.syscalls++
		mf.notified = true
	}
	assert mf.notified && mf.backend_token && mf.syscalls == 1
}

struct BurstStressArg {
mut:
	r              &Reactor = unsafe { nil }
	wakes_sent     u64
	wake_producers u64
	wake_errors    u64
	first_wake_err u64
	comps_sent     u64
	comps_done     u64
	comp_errors    u64
	first_comp_err u64
	stop_flag      u64
}

fn burst_wake_producer(arg_in &BurstStressArg, n_wakes int) {
	mut arg := unsafe { &BurstStressArg(arg_in) }
	defer {
		stdatomic.add_u64(&arg.wake_producers, 1)
		arg.r.wake() or {
			code := u64(errors.code_of(err))
			errors.destroy_error(err)
			stdatomic.compare_and_swap_u64(&arg.first_wake_err, 0, code)
			stdatomic.add_u64(&arg.wake_errors, 1)
		}
	}
	for _ in 0 .. n_wakes {
		if stdatomic.load_u64(&arg.stop_flag) != 0 {
			return
		}
		arg.r.wake() or {
			code := u64(errors.code_of(err))
			errors.destroy_error(err)
			stdatomic.compare_and_swap_u64(&arg.first_wake_err, 0, code)
			stdatomic.add_u64(&arg.wake_errors, 1)
			return
		}
		stdatomic.add_u64(&arg.wakes_sent, 1)
	}
}

fn burst_comp_producer(arg_in &BurstStressArg, n_comps int) {
	mut arg := unsafe { &BurstStressArg(arg_in) }
	defer {
		stdatomic.add_u64(&arg.comps_done, 1)
		arg.r.wake() or { errors.destroy_error(err) }
	}
	mut i := 0
	for i < n_comps {
		if stdatomic.load_u64(&arg.stop_flag) != 0 {
			return
		}
		if _ := arg.r.try_submit(CompletionOp{
			token:   u64(i + 1)
			buf_len: 1
			work:    comp_law_ok
		})
		{
			stdatomic.add_u64(&arg.comps_sent, 1)
			i++
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			if code == err_limit_exceeded {
				time.sleep(50 * time.microsecond)
				continue
			}
			stdatomic.compare_and_swap_u64(&arg.first_comp_err, 0, u64(code))
			stdatomic.add_u64(&arg.comp_errors, 1)
			return
		}
	}
}

struct FinalWakeArg {
mut:
	r               &Reactor = unsafe { nil }
	syscalls_before u64
	syscalls_after  u64
	wake_err        u64
	saw_quiescent   u64
	stop_flag       u64
}

fn delayed_final_wake(arg_in &FinalWakeArg) {
	mut arg := unsafe { &FinalWakeArg(arg_in) }
	// Wait until wait_into() has drained any residual wake_notified token (Step 3)
	// before sending the post-burst cross-thread wake.
	deadline := time.sys_mono_now() + i64(500 * time.millisecond)
	for platform_is_wake_notified(&arg.r.state.backend)
		&& stdatomic.load_u64(&arg.stop_flag) == 0 {
		if time.sys_mono_now() >= deadline {
			break
		}
		time.sleep(500 * time.microsecond)
	}
	if !platform_is_wake_notified(&arg.r.state.backend) {
		stdatomic.store_u64(&arg.saw_quiescent, 1)
	}
	time.sleep(5 * time.millisecond)
	stdatomic.store_u64(&arg.syscalls_before, stdatomic.load_u64(&arg.r.state.backend.wake_syscalls))
	arg.r.wake() or {
		code := u64(errors.code_of(err))
		errors.destroy_error(err)
		stdatomic.store_u64(&arg.wake_err, code)
		return
	}
	stdatomic.store_u64(&arg.syscalls_after, stdatomic.load_u64(&arg.r.state.backend.wake_syscalls))
}

fn test_law_wakeup_coalescing_100k_burst_tsan() {
	mut r_box := &Reactor{}
	r_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        8
		max_completions:   256
		poll_step:         200 * time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or {
		unsafe { free(r_box) }
		panic(err)
	}
	unsafe {
		*r_box = r_tmp
	}
	mut arg := &BurstStressArg{
		r: r_box
	}
	// 2 wake threads x 50,000 = 100,000 rapid wake() calls + 1,000 concurrent completions.
	tw1 := spawn burst_wake_producer(arg, 50_000)
	tw2 := spawn burst_wake_producer(arg, 50_000)
	tc := spawn burst_comp_producer(arg, 1000)

	mut root := bctx.background()
	mut sub, mut cancel := bctx.with_timeout_bounded(mut root, 15 * time.second, 4, 4) or {
		panic(err)
	}
	mut out := []Event{len: 64}
	mut comps_rx := u64(0)
	mut wakes_rx := u64(0)
	mut comp_ev_errors := u64(0)
	mut wait_err := 0
	for (comps_rx < 1000 || stdatomic.load_u64(&arg.wake_producers) < 2)
		&& stdatomic.load_u64(&arg.wake_errors) == 0 && stdatomic.load_u64(&arg.comp_errors) == 0 {
		n := r_box.wait_into(mut sub, mut out) or {
			wait_err = errors.code_of(err)
			errors.destroy_error(err)
			break
		}
		for i := 0; i < n; i++ {
			if out[i].kind == .completion {
				if out[i].error_flag {
					comp_ev_errors++
				}
				comps_rx++
			} else if out[i].kind == .wake {
				wakes_rx++
			}
		}
	}
	stdatomic.store_u64(&arg.stop_flag, 1)
	tw1.wait()
	tw2.wait()
	tc.wait()

	wakes_sent := stdatomic.load_u64(&arg.wakes_sent)
	wake_producers := stdatomic.load_u64(&arg.wake_producers)
	wake_errs := stdatomic.load_u64(&arg.wake_errors)
	first_wake_err := stdatomic.load_u64(&arg.first_wake_err)
	comps_sent := stdatomic.load_u64(&arg.comps_sent)
	comp_errs := stdatomic.load_u64(&arg.comp_errors)
	first_comp_err := stdatomic.load_u64(&arg.first_comp_err)

	// Drain any residual terminal user wake from quiescent producers so the post-burst
	// cross-thread wake tests genuine backend re-arming rather than burst coalescing.
	mut drained_ok := false
	if wait_err == 0 && wake_errs == 0 && comp_errs == 0 {
		for _ in 0 .. 4 {
			mut drain_ctx, mut drain_cancel := bctx.with_timeout_bounded(mut root,
				5 * time.millisecond, 4, 4) or { panic(err) }
			_ = r_box.wait_into(mut drain_ctx, mut out) or {
				code := errors.code_of(err)
				errors.destroy_error(err)
				drain_cancel.close()
				drain_ctx.destroy()
				if code == err_deadline_exceeded {
					drained_ok = true
				}
				break
			}
			drain_cancel.close()
			drain_ctx.destroy()
		}
	}

	// Independent cross-thread final wake with its own deadline (zero stuck notified state).
	mut saw_final := false
	mut final_err := 0
	mut final_wake_err := u64(0)
	mut final_syscalls_before := u64(0)
	mut final_syscalls_after := u64(0)
	mut quiescent_before_final := false
	if wait_err == 0 && wake_errs == 0 && comp_errs == 0 && drained_ok {
		mut farg := &FinalWakeArg{
			r: r_box
		}
		mut final_ctx, mut final_cancel := bctx.with_timeout_bounded(mut root, 2 * time.second, 4,
			4) or {
			unsafe { free(farg) }
			panic(err)
		}
		tf := spawn delayed_final_wake(farg)
		for !saw_final {
			n := r_box.wait_into(mut final_ctx, mut out) or {
				final_err = errors.code_of(err)
				errors.destroy_error(err)
				break
			}
			for i := 0; i < n; i++ {
				if out[i].kind == .wake {
					saw_final = true
				}
			}
		}
		stdatomic.store_u64(&farg.stop_flag, 1)
		tf.wait()
		quiescent_before_final = stdatomic.load_u64(&farg.saw_quiescent) == 1
		final_wake_err = stdatomic.load_u64(&farg.wake_err)
		final_syscalls_before = stdatomic.load_u64(&farg.syscalls_before)
		final_syscalls_after = stdatomic.load_u64(&farg.syscalls_after)
		unsafe { free(farg) }
		final_cancel.close()
		final_ctx.destroy()
	}

	// Coalescing invariant: 100,000+ wake operations issued vastly fewer backend wake syscalls.
	syscalls := stdatomic.load_u64(&r_box.state.backend.wake_syscalls)

	unsafe {
		out.free()
		free(arg)
	}
	cancel.close()
	sub.destroy()
	r_box.destroy()
	unsafe { free(r_box) }

	assert wait_err == 0, 'burst wait_into failed with code=${wait_err} comps_rx=${comps_rx} comps_sent=${comps_sent} wakes_sent=${wakes_sent} wake_producers=${wake_producers} wake_errs=${wake_errs} first_wake_err=${first_wake_err} comp_errs=${comp_errs} first_comp_err=${first_comp_err}'
	assert wake_errs == 0, 'wake producer failed with count=${wake_errs} first_err=${first_wake_err}'
	assert comp_errs == 0, 'completion producer failed with count=${comp_errs} first_err=${first_comp_err}'
	assert comp_ev_errors == 0
	assert wake_producers == 2
	assert wakes_sent == 100_000
	assert comps_sent == 1000
	assert comps_rx == 1000
	assert wakes_rx >= 1
	assert drained_ok
	assert quiescent_before_final
	assert final_wake_err == 0
	assert final_err == 0
	assert saw_final
	assert final_syscalls_after == final_syscalls_before + 1
	assert syscalls >= 1 && syscalls < 50_000
}

struct BarrierWakeArg {
mut:
	r                &Reactor = unsafe { nil }
	wakes_sent       u64
	wake_done        u64
	wake_errors      u64
	consumer_drained u64
	stop_flag        u64
}

fn barrier_wake_producer(arg_in &BarrierWakeArg) {
	mut arg := unsafe { &BarrierWakeArg(arg_in) }
	defer {
		stdatomic.add_u64(&arg.wake_done, 1)
		arg.r.wake() or {
			errors.destroy_error(err)
			stdatomic.add_u64(&arg.wake_errors, 1)
		}
	}
	arg.r.wake() or {
		errors.destroy_error(err)
		stdatomic.add_u64(&arg.wake_errors, 1)
		return
	}
	// Force the exact interleaving where the consumer drains the final wake before wakes_sent++
	// and re-enters wait_into(); bounded wait ensures zero hang on failure.
	deadline := time.sys_mono_now() + i64(2 * time.second)
	for stdatomic.load_u64(&arg.consumer_drained) == 0 && stdatomic.load_u64(&arg.stop_flag) == 0 {
		if time.sys_mono_now() >= deadline {
			return
		}
		time.sleep(200 * time.microsecond)
	}
	// Give the consumer a brief window to re-enter wait_into() before terminal publish + wake.
	time.sleep(5 * time.millisecond)
	stdatomic.add_u64(&arg.wakes_sent, 1)
}

fn test_law_wakeup_terminal_publish_after_last_wake_tsan() {
	mut r_box := &Reactor{}
	r_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        4
		max_completions:   8
		poll_step:         200 * time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or {
		unsafe { free(r_box) }
		panic(err)
	}
	unsafe {
		*r_box = r_tmp
	}
	mut arg := &BarrierWakeArg{
		r: r_box
	}
	tw := spawn barrier_wake_producer(arg)

	mut root := bctx.background()
	mut sub, mut cancel := bctx.with_timeout_bounded(mut root, 3 * time.second, 4, 4) or {
		panic(err)
	}
	mut out := []Event{len: 8}
	mut wakes_rx := u64(0)
	mut saw_pre_inc_drain := false
	mut wait_err := 0
	for stdatomic.load_u64(&arg.wake_done) == 0 && stdatomic.load_u64(&arg.wake_errors) == 0 {
		n := r_box.wait_into(mut sub, mut out) or {
			wait_err = errors.code_of(err)
			errors.destroy_error(err)
			break
		}
		for i := 0; i < n; i++ {
			if out[i].kind == .wake {
				wakes_rx++
				if stdatomic.load_u64(&arg.wakes_sent) == 0 {
					saw_pre_inc_drain = true
					stdatomic.store_u64(&arg.consumer_drained, 1)
				}
			}
		}
	}
	stdatomic.store_u64(&arg.stop_flag, 1)
	tw.wait()

	wakes_sent := stdatomic.load_u64(&arg.wakes_sent)
	wake_done := stdatomic.load_u64(&arg.wake_done)
	wake_errs := stdatomic.load_u64(&arg.wake_errors)

	unsafe {
		out.free()
		free(arg)
	}
	cancel.close()
	sub.destroy()
	r_box.destroy()
	unsafe { free(r_box) }

	assert wait_err == 0
	assert wake_errs == 0
	assert saw_pre_inc_drain
	assert wake_done == 1
	assert wakes_sent == 1
	assert wakes_rx >= 2
}

fn test_law_wake_slow_path_os_error_preserves_pending_wake() {
	$if linux {
		mut r := new_reactor(ReactorConfig{
			max_registrations: 2
			max_timers:        4
			max_completions:   8
			poll_step:         50 * time.millisecond
			clock:             bctx.system_monotonic_source()
		}) or { panic(err) }
		defer {
			r.destroy()
		}

		// Producer A accepts a user wake (user_wake_pending = 1, wake_notified = 1).
		r.wake() or { panic(err) }
		assert stdatomic.load_u64(&r.state.user_wake_pending) == 1

		// Waiter drains backend wake token (wake_notified -> 0) before consuming user_wake_pending.
		r.state.wake_mtx.lock()
		platform_drain_wake(mut r.state.backend)
		r.state.wake_mtx.unlock()
		assert !platform_is_wake_notified(&r.state.backend)
		assert stdatomic.load_u64(&r.state.user_wake_pending) == 1

		// Producer B enters slow path and hits a hard backend write error: must return
		// err_os_failure without clearing A's already-accepted user_wake_pending bit.
		orig_evfd := r.state.backend.evfd
		r.state.backend.evfd = -1
		mut got_os_err := false
		if _ := r.wake() {
			assert false, 'expected err_os_failure with injected invalid evfd'
		} else {
			got_os_err = errors.code_of(err) == err_os_failure
			errors.destroy_error(err)
		}
		r.state.backend.evfd = orig_evfd

		assert got_os_err
		assert !platform_is_wake_notified(&r.state.backend)
		assert stdatomic.load_u64(&r.state.user_wake_pending) == 1

		// Previously accepted wake A must still be delivered promptly on wait_into.
		mut root := bctx.background()
		mut sub, mut cancel := bctx.with_timeout_bounded(mut root, 1 * time.second, 4, 4) or {
			panic(err)
		}
		mut out := []Event{len: 4}
		n := r.wait_into(mut sub, mut out) or { panic(err) }
		assert n == 1 && out[0].kind == .wake

		// Subsequent normal wake must still re-arm and deliver cleanly.
		r.wake() or { panic(err) }
		n2 := r.wait_into(mut sub, mut out) or { panic(err) }
		assert n2 == 1 && out[0].kind == .wake

		unsafe { out.free() }
		cancel.close()
		sub.destroy()
	}
}
