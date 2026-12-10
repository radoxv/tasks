module main

import drift_v
import tasks.actors
import base.clock as bclock
import base.context as bctx
import base.errors
import time
import x.json2

fn decode_actor_samples(any_val json2.Any) ![]int {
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

struct AccState {
mut:
	val int
}

fn actor_append_digit(mut ctx bctx.Context, mut state AccState, msg int) ! {
	_ = ctx
	state.val = state.val * 10 + msg
}

struct SupResetCounter {
mut:
	count int
}

fn sup_reset_counter(user_data voidptr) {
	if user_data != unsafe { nil } {
		mut p := unsafe { &SupResetCounter(user_data) }
		p.count++
	}
}

fn run_actors_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut bool_out := false
	mut text_out := ''
	mut items_out := []json2.Any{}

	match op {
		'mailbox_fifo_full' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			samples := decode_actor_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			mut mb := actors.new_mailbox[int](actors.MailboxConfig{
				capacity: limit
			})!
			defer {
				mb.destroy()
			}
			for i := 0; i < limit; i++ {
				_ = mb.try_send(samples[i])!
			}
			bool_out = mb.try_send(samples[limit])!
			items_out = []json2.Any{cap: limit}
			for _ in 0 .. limit {
				v, got := mb.try_receive()!
				if got {
					items_out << json2.Any(i64(v))
				}
			}
		}
		'mailbox_close_drain' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			samples := decode_actor_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			mut mb := actors.new_mailbox[int](actors.MailboxConfig{
				capacity: limit
			})!
			defer {
				mb.destroy()
			}
			for s in samples {
				_ = mb.try_send(s)!
			}
			mb.close()
			if _ := mb.try_send(999) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			items_out = []json2.Any{cap: samples.len}
			for _ in 0 .. samples.len {
				v, got := mb.try_receive()!
				if got {
					items_out << json2.Any(i64(v))
				}
			}
		}
		'actor_zero_uninitialized' {
			mut a := actors.Actor[AccState, int]{}
			if _ := a.start() {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'actor_fifo_state' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			samples := decode_actor_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			mut a := actors.new_actor[AccState, int](actors.ActorConfig{
				mailbox_capacity: limit
				max_callbacks:    4
				max_children:     4
				on_handler_error: .continue_running
			}, AccState{}, actor_append_digit)!
			defer {
				a.destroy()
			}
			a.start()!
			mut r := a.actor_ref()!
			defer {
				r.destroy()
			}
			mut bg := bctx.background()
			for s in samples {
				r.send(mut bg, s)!
			}
			a.stop(.drain)!
			int_out = i64(a.state_copy()!.val)
			int_sec = i64(a.stats().processed)
		}
		'actor_stale_ref' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut a := actors.new_actor[AccState, int](actors.ActorConfig{
				mailbox_capacity: limit
				max_callbacks:    4
				max_children:     4
				on_handler_error: .continue_running
			}, AccState{}, actor_append_digit)!
			defer {
				a.destroy()
			}
			a.start()!
			mut r := a.actor_ref()!
			defer {
				r.destroy()
			}
			a.stop(.immediate)!
			if _ := r.try_send(1) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'actor_stop_unset' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut a := actors.new_actor[AccState, int](actors.ActorConfig{
				mailbox_capacity: limit
				max_callbacks:    4
				max_children:     4
				on_handler_error: .continue_running
			}, AccState{}, actor_append_digit)!
			defer {
				a.destroy()
			}
			a.start()!
			if _ := a.stop(.unset) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'supervisor_one_for_one_budget' {
			max_restarts := int(ctx.when_int(case_id, 'int_limit')!)
			win_ms := u64(ctx.when_int(case_id, 'int_arg')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut sup := actors.new_supervisor(actors.SupervisorConfig{
				max_children: 2
				max_restarts: max_restarts
				window_ns:    win_ms * u64(time.millisecond)
				strategy:     .one_for_one
				clock:        src
			})!
			defer {
				sup.destroy()
			}
			ch := sup.add_child(actors.ChildSpec{
				id:      1
				restart: .on_failure
			})!
			mut decs := []string{cap: max_restarts + 1}
			defer {
				unsafe { decs.free() }
			}
			for _ in 0 .. max_restarts + 1 {
				d := sup.evaluate_failure(ch)!
				decs << '${d}'
			}
			st := sup.stats()
			int_out = i64(st.total_restarts)
			bool_out = st.escalated
			text_out = decs.join(',')
		}
		'supervisor_post_escalation' {
			max_restarts := int(ctx.when_int(case_id, 'int_limit')!)
			win_ms := u64(ctx.when_int(case_id, 'int_arg')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut sup := actors.new_supervisor(actors.SupervisorConfig{
				max_children: 2
				max_restarts: max_restarts
				window_ns:    win_ms * u64(time.millisecond)
				strategy:     .one_for_one
				clock:        src
			})!
			defer {
				sup.destroy()
			}
			ch := sup.add_child(actors.ChildSpec{
				id:      1
				restart: .on_failure
			})!
			for _ in 0 .. max_restarts + 1 {
				_ = sup.evaluate_failure(ch)!
			}
			if _ := sup.evaluate_failure(ch) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'supervisor_window_expiry' {
			max_restarts := int(ctx.when_int(case_id, 'int_limit')!)
			win_ms := u64(ctx.when_int(case_id, 'int_arg')!)
			adv_ms := u64(ctx.when_int(case_id, 'int_extra')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut sup := actors.new_supervisor(actors.SupervisorConfig{
				max_children: 2
				max_restarts: max_restarts
				window_ns:    win_ms * u64(time.millisecond)
				strategy:     .one_for_one
				clock:        src
			})!
			defer {
				sup.destroy()
			}
			ch := sup.add_child(actors.ChildSpec{
				id:      1
				restart: .on_failure
			})!
			_ = sup.evaluate_failure(ch)!
			mc.advance(adv_ms * u64(time.millisecond))!
			_ = sup.evaluate_failure(ch)!
			st := sup.stats()
			int_out = i64(st.total_restarts)
			bool_out = st.escalated
		}
		'supervisor_one_for_all' {
			n_children := int(ctx.when_int(case_id, 'int_limit')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut sup := actors.new_supervisor(actors.SupervisorConfig{
				max_children: n_children
				max_restarts: 2
				window_ns:    100 * u64(time.millisecond)
				strategy:     .one_for_all
				clock:        src
			})!
			defer {
				sup.destroy()
			}
			mut reset_counter := SupResetCounter{}
			mut first_ch := actors.ChildHandle{}
			for i in 0 .. n_children {
				ch := sup.add_child(actors.ChildSpec{
					id:        u64(i + 1)
					restart:   .on_failure
					reset_fn:  sup_reset_counter
					user_data: voidptr(&reset_counter)
				})!
				if i == 0 {
					first_ch = ch
				}
			}
			dec := sup.evaluate_failure(first_ch)!
			int_out = i64(reset_counter.count)
			text_out = '${dec}'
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
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['text_output'] = json2.Any(text_out)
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
			if text_out != '' {
				text_out.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_tasks_actors_contract() ! {
	cases := [
		'mailbox-bounded-fifo-and-full-non-error',
		'mailbox-close-rejects-send-and-drains',
		'actor-zero-value-uninitialized-rejected',
		'actor-single-writer-fifo-order-sensitive',
		'actor-ref-stale-after-stop-rejected',
		'actor-stop-unset-mode-rejected',
		'supervisor-one-for-one-restarts-within-budget-then-escalates',
		'supervisor-after-escalation-returns-err-escalated',
		'supervisor-window-expiry-replenishes-budget',
		'supervisor-one-for-all-resets-all-children',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'tasks-actors'
		test:     'tools.drift.tests.tasks_actors_drift_test#test_tasks_actors_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_actors_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
