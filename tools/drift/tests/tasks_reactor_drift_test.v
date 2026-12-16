module main

import drift_v
import tasks.reactor
import base.clock as bclock
import base.context as bctx
import base.errors
import time
import x.json2

fn decode_reactor_samples(any_val json2.Any) ![]int {
	arr := any_val as []json2.Any
	mut out := []int{cap: arr.len}
	for item in arr {
		match item {
			i64 { out << int(item) }
			int { out << item }
			f64 { out << int(item) }
			else { return error('sample item is not an integer') }
		}
	}
	return out
}

fn drift_comp_ok(_ voidptr, buf &u8, len int) !int {
	if buf != unsafe { nil } && len > 0 {
		unsafe {
			mut p := &u8(buf)
			p[0] = 1
		}
	}
	return len
}

fn wake_worker(r_ptr &reactor.Reactor) {
	time.sleep(2 * time.millisecond)
	r_ptr.wake() or { errors.destroy_error(err) }
}

struct DriftRearmArg {
	token u64
mut:
	r &reactor.Reactor = unsafe { nil }
}

fn drift_rearm_comp_worker(arg_in &DriftRearmArg) {
	mut arg := unsafe { &DriftRearmArg(arg_in) }
	time.sleep(3 * time.millisecond)
	_ = arg.r.try_submit(reactor.CompletionOp{
		token:   arg.token
		buf_len: 4
		work:    drift_comp_ok
	}) or {
		errors.destroy_error(err)
		return
	}
}

fn drift_rearm_timer_worker(arg_in &DriftRearmArg) {
	mut arg := unsafe { &DriftRearmArg(arg_in) }
	time.sleep(3 * time.millisecond)
	_ = arg.r.after(u64(1 * time.millisecond), arg.token) or {
		errors.destroy_error(err)
		return
	}
}

fn run_reactor_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut int_tert := i64(0)
	mut bool_out := false
	mut bool_sec := false
	mut items_out := []json2.Any{}

	match op {
		'reactor_zero_uninitialized' {
			mut r := reactor.Reactor{}
			if _ := r.after(10, 1) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'reactor_timers_order' {
			samples := decode_reactor_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut r := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        samples.len + 2
				max_completions:   2
				poll_step:         time.millisecond
				clock:             src
			})!
			defer {
				r.destroy()
			}
			mut max_ms := 0
			for i, ms in samples {
				if ms > max_ms {
					max_ms = ms
				}
				_ = r.after(u64(ms) * u64(time.millisecond), u64(i + 1))!
			}
			mc.advance(u64(max_ms) * u64(time.millisecond))!
			mut wctx := bctx.background_with_clock(src)!
			mut evs := []reactor.Event{len: samples.len}
			defer {
				unsafe { evs.free() }
			}
			n := r.wait_into(mut wctx, mut evs)!
			int_out = i64(n)
			items_out = []json2.Any{cap: n}
			for i := 0; i < n; i++ {
				items_out << json2.Any(i64(evs[i].token))
			}
		}
		'reactor_timer_wall_jump' {
			delay_ms := ctx.when_int(case_id, 'int_input')!
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			jump_ts := bclock.new_timestamp(9_999_999, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut r := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        4
				max_completions:   2
				poll_step:         time.millisecond
				clock:             src
			})!
			defer {
				r.destroy()
			}
			_ = r.after(u64(delay_ms) * u64(time.millisecond), 1)!
			mc.set_wall(jump_ts)!
			mc.advance(u64(delay_ms - 1) * u64(time.millisecond))!
			mut root := bctx.background_with_clock(src)!
			mut tctx, mut tcancel := bctx.with_timeout_bounded(mut root, 1 * time.nanosecond,
				4, 4)!
			defer {
				tcancel.close()
				tctx.destroy()
			}
			mc.advance(2 * time.nanosecond)!
			mut evs := []reactor.Event{len: 2}
			defer {
				unsafe { evs.free() }
			}
			mut not_fired_early := false
			if _ := r.wait_into(mut tctx, mut evs) {
			} else {
				not_fired_early = errors.code_of(err) == reactor.err_deadline_exceeded
				errors.destroy_error(err)
			}
			bool_out = not_fired_early
			mc.advance(1 * time.millisecond)!
			n := r.wait_into(mut root, mut evs)!
			int_out = i64(n)
		}
		'reactor_cancel_timer' {
			delay_ms := ctx.when_int(case_id, 'int_input')!
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut r := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        4
				max_completions:   2
				poll_step:         time.millisecond
				clock:             src
			})!
			defer {
				r.destroy()
			}
			th := r.after(u64(delay_ms) * u64(time.millisecond), 1)!
			bool_out = r.cancel_timer(th)!
			bool_sec = r.cancel_timer(th)!
			mc.advance(u64(delay_ms) * u64(time.millisecond))!
			mut root := bctx.background_with_clock(src)!
			mut tctx, mut tcancel := bctx.with_timeout_bounded(mut root, 1 * time.nanosecond,
				4, 4)!
			defer {
				tcancel.close()
				tctx.destroy()
			}
			mc.advance(2 * time.nanosecond)!
			mut evs := []reactor.Event{len: 2}
			defer {
				unsafe { evs.free() }
			}
			if n := r.wait_into(mut tctx, mut evs) {
				int_out = i64(n)
			} else {
				assert errors.code_of(err) == reactor.err_deadline_exceeded
				errors.destroy_error(err)
				int_out = 0
			}
		}
		'reactor_store_mismatch' {
			src := bctx.system_monotonic_source()
			mut r1 := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        2
				max_completions:   2
				poll_step:         time.millisecond
				clock:             src
			})!
			defer {
				r1.destroy()
			}
			mut r2 := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        2
				max_completions:   2
				poll_step:         time.millisecond
				clock:             src
			})!
			defer {
				r2.destroy()
			}
			th := r1.after(u64(100 * time.millisecond), 1)!
			if _ := r2.cancel_timer(th) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'reactor_stale_handle' {
			src := bctx.system_monotonic_source()
			mut r := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        1
				max_completions:   2
				poll_step:         time.millisecond
				clock:             src
			})!
			defer {
				r.destroy()
			}
			th1 := r.after(u64(100 * time.millisecond), 1)!
			_ = r.cancel_timer(th1)!
			_ = r.after(u64(100 * time.millisecond), 2)!
			if _ := r.cancel_timer(th1) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'reactor_wake' {
			mut r_box := &reactor.Reactor{}
			r_tmp := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        2
				max_completions:   2
				poll_step:         10 * time.millisecond
				clock:             bctx.system_monotonic_source()
			}) or {
				unsafe { free(r_box) }
				return err
			}
			unsafe {
				*r_box = r_tmp
			}
			defer {
				r_box.destroy()
				unsafe { free(r_box) }
			}
			mut bg := bctx.background()
			mut evs := []reactor.Event{len: 2}
			defer {
				unsafe { evs.free() }
			}
			th := spawn wake_worker(r_box)
			n := r_box.wait_into(mut bg, mut evs)!
			th.wait()
			int_out = i64(n)
			bool_out = n > 0 && evs[0].kind == .wake
		}
		'reactor_clock_mismatch' {
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut r := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        2
				max_completions:   2
				poll_step:         time.millisecond
				clock:             src
			})!
			defer {
				r.destroy()
			}
			mut sys_bg := bctx.background()
			mut evs := []reactor.Event{len: 2}
			defer {
				unsafe { evs.free() }
			}
			if _ := r.wait_into(mut sys_bg, mut evs) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'reactor_completion_deliver' {
			tok := u64(ctx.when_int(case_id, 'int_input')!)
			buf_len := int(ctx.when_int(case_id, 'int_arg')!)
			src := bctx.system_monotonic_source()
			mut r := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        2
				max_completions:   4
				poll_step:         time.millisecond
				clock:             src
			})!
			defer {
				r.destroy()
			}
			mut buf := []u8{len: buf_len}
			defer {
				unsafe { buf.free() }
			}
			ch := r.try_submit(reactor.CompletionOp{
				token:   tok
				buf_ptr: unsafe { &buf[0] }
				buf_len: buf_len
				work:    drift_comp_ok
			})!
			mut bg := bctx.background()
			mut evs := []reactor.Event{len: 2}
			defer {
				unsafe { evs.free() }
			}
			n := r.wait_into(mut bg, mut evs)!
			int_out = i64(n)
			if n > 0 {
				int_sec = i64(evs[0].token)
				int_tert = i64(evs[0].completion_bytes)
				bool_out = evs[0].kind == .completion && evs[0].completion_id == ch.id()
			}
		}
		'reactor_closed' {
			mut r := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        2
				max_completions:   2
				poll_step:         time.millisecond
				clock:             bctx.system_monotonic_source()
			})!
			defer {
				r.destroy()
			}
			r.close()
			if _ := r.after(10, 1) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'reactor_wake_coalesced' {
			burst := int(ctx.when_int(case_id, 'int_input')!)
			mut r_box := &reactor.Reactor{}
			r_tmp := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        2
				max_completions:   2
				poll_step:         200 * time.millisecond
				clock:             bctx.system_monotonic_source()
			}) or {
				unsafe { free(r_box) }
				return err
			}
			unsafe {
				*r_box = r_tmp
			}
			defer {
				r_box.destroy()
				unsafe { free(r_box) }
			}
			for _ in 0 .. burst {
				r_box.wake()!
			}
			mut bg := bctx.background()
			mut evs := []reactor.Event{len: 4}
			defer {
				unsafe { evs.free() }
			}
			n1 := r_box.wait_into(mut bg, mut evs)!
			int_out = i64(n1)
			// After re-arm, a fresh cross-thread wake must still deliver promptly.
			th := spawn wake_worker(r_box)
			n2 := r_box.wait_into(mut bg, mut evs)!
			th.wait()
			bool_out = n1 == 1 && evs[0].kind == .wake && n2 == 1
		}
		'reactor_rearm_completion_timer' {
			comp_tok := u64(ctx.when_int(case_id, 'int_input')!)
			timer_tok := u64(ctx.when_int(case_id, 'int_arg')!)
			mut r_box := &reactor.Reactor{}
			r_tmp := reactor.new_reactor(reactor.ReactorConfig{
				max_registrations: 2
				max_timers:        4
				max_completions:   4
				poll_step:         400 * time.millisecond
				clock:             bctx.system_monotonic_source()
			}) or {
				unsafe { free(r_box) }
				return err
			}
			unsafe {
				*r_box = r_tmp
			}
			defer {
				r_box.destroy()
				unsafe { free(r_box) }
			}
			mut bg := bctx.background()
			mut evs := []reactor.Event{len: 4}
			defer {
				unsafe { evs.free() }
			}
			// Prime and drain wake before testing re-armed paths.
			r_box.wake()!
			_ = r_box.wait_into(mut bg, mut evs)!

			mut c_arg := DriftRearmArg{
				token: comp_tok
				r:     r_box
			}
			t1 := spawn drift_rearm_comp_worker(&c_arg)
			n1 := r_box.wait_into(mut bg, mut evs)!
			t1.wait()
			mut got_comp := false
			if n1 == 1 && evs[0].kind == .completion {
				int_out = i64(evs[0].token)
				got_comp = true
			}

			_ = r_box.after(u64(5 * time.second), 9999)!
			mut tm_arg := DriftRearmArg{
				token: timer_tok
				r:     r_box
			}
			t2 := spawn drift_rearm_timer_worker(&tm_arg)
			n2 := r_box.wait_into(mut bg, mut evs)!
			t2.wait()
			mut got_timer := false
			if n2 == 1 && evs[0].kind == .timer {
				int_sec = i64(evs[0].token)
				got_timer = true
			}
			bool_out = got_comp && got_timer
		}
		else {
			return error('unsupported operation: ${op}')
		}
	}

	mut obs_map := map[string]json2.Any{}
	obs_map['ok'] = json2.Any(ok)
	obs_map['error_code'] = json2.Any(err_code)
	obs_map['category'] = json2.Any(category)
	obs_map['int_output'] = json2.Any(int_out)
	obs_map['int_secondary'] = json2.Any(int_sec)
	obs_map['int_tertiary'] = json2.Any(int_tert)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs_map['items'] = json2.Any(items_out)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			if items_out.cap > 0 {
				items_out.free()
			}
			obs.free()
			if err_code != '' {
				err_code.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_tasks_reactor_contract() ! {
	cases := [
		'reactor-zero-value-uninitialized-rejected',
		'reactor-monotonic-timers-fire-in-due-order',
		'reactor-timer-unaffected-by-wall-clock-jump',
		'reactor-cancel-timer-prevents-firing',
		'reactor-cross-store-handle-rejected',
		'reactor-stale-handle-rejected',
		'reactor-cross-thread-wake-delivers-wake-event',
		'reactor-wait-into-canceled-and-domain-mismatch',
		'reactor-completion-submit-and-deliver-with-id',
		'reactor-close-rejects-subsequent-operations',
		'reactor-wake-burst-coalesced-single-delivery',
		'reactor-rearm-delivers-post-wake-completion-and-timer',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'tasks-reactor'
		test:     'tools.drift.tests.tasks_reactor_drift_test#test_tasks_reactor_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_reactor_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
