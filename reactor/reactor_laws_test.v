module reactor

import base.clock as bclock
import base.context as bctx
import base.errors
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
			errors.destroy_error(err)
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
