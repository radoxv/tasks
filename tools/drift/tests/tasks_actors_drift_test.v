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
		'drr_zero_uninitialized' {
			mut d := actors.DrrDispatcher[int]{}
			if _, _ := d.try_dispatch() {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'drr_invalid_queue_cfg' {
			max_cost := u64(ctx.when_int(case_id, 'int_input')!)
			max_def := u64(ctx.when_int(case_id, 'int_arg')!)
			mut d := actors.new_drr_dispatcher[int](actors.DrrConfig{ max_queues: 2 })!
			defer {
				d.destroy()
			}
			if _ := d.add_queue(actors.DrrQueueConfig{
				class_id:    1
				capacity:    4
				quantum:     10
				max_cost:    max_cost
				max_deficit: max_def
			})
			{
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'drr_fairness_1to100' {
			quantum := u64(ctx.when_int(case_id, 'int_limit')!)
			budget := u64(ctx.when_int(case_id, 'int_input')!)
			mut d := actors.new_drr_dispatcher[int](actors.DrrConfig{ max_queues: 2 })!
			defer {
				d.destroy()
			}
			qh := d.add_queue(actors.DrrQueueConfig{
				class_id:    1
				capacity:    64
				quantum:     quantum
				max_cost:    100
				max_deficit: 1000
			})!
			qi := d.add_queue(actors.DrrQueueConfig{
				class_id:    2
				capacity:    1024
				quantum:     quantum
				max_cost:    100
				max_deficit: 1000
			})!
			for i := 0; i < 32; i++ {
				_ = d.try_enqueue(qh, i, 100)!
			}
			for i := 0; i < 1000; i++ {
				_ = d.try_enqueue(qi, i, 1)!
			}
			mut sh := u64(0)
			mut si := u64(0)
			for sh + si < budget {
				deliv, got := d.try_dispatch()!
				if !got {
					break
				}
				if deliv.class_id == 1 {
					sh += deliv.cost
				} else {
					si += deliv.cost
				}
			}
			qsh := d.queue_stats(qh)!
			qsi := d.queue_stats(qi)!
			int_out = i64(sh)
			int_sec = i64(si)
			bool_out = (qsh.served_cost + qsh.deficit == qsh.rounds * qsh.quantum)
				&& (qsi.served_cost + qsi.deficit == qsi.rounds * qsi.quantum)
		}
		'drr_stale_handle' {
			mut d := actors.new_drr_dispatcher[int](actors.DrrConfig{ max_queues: 2 })!
			defer {
				d.destroy()
			}
			mut h := d.add_queue(actors.DrrQueueConfig{
				class_id:    1
				capacity:    4
				quantum:     10
				max_cost:    10
				max_deficit: 100
			})!
			old_h := h
			d.remove_queue(mut h)!
			if _ := d.try_enqueue(old_h, 7, 5) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'drr_cost_above_max' {
			max_c := u64(ctx.when_int(case_id, 'int_limit')!)
			req_c := u64(ctx.when_int(case_id, 'int_input')!)
			mut d := actors.new_drr_dispatcher[int](actors.DrrConfig{ max_queues: 2 })!
			defer {
				d.destroy()
			}
			h := d.add_queue(actors.DrrQueueConfig{
				class_id:    1
				capacity:    4
				quantum:     10
				max_cost:    max_c
				max_deficit: 100
			})!
			if _ := d.try_enqueue(h, 1, req_c) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'drr_close_drain' {
			samples := decode_actor_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			mut d := actors.new_drr_dispatcher[int](actors.DrrConfig{ max_queues: 2 })!
			defer {
				d.destroy()
			}
			h := d.add_queue(actors.DrrQueueConfig{
				class_id:    1
				capacity:    4
				quantum:     10
				max_cost:    10
				max_deficit: 100
			})!
			for s in samples {
				_ = d.try_enqueue(h, s, 5)!
			}
			d.close()
			if _ := d.try_enqueue(h, 99, 5) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			items_out = []json2.Any{cap: samples.len}
			for {
				deliv, got := d.try_dispatch()!
				if !got {
					break
				}
				items_out << json2.Any(i64(deliv.msg))
			}
		}
		'drr_remove_active_head' {
			mut d := actors.new_drr_dispatcher[int](actors.DrrConfig{ max_queues: 2 })!
			defer {
				d.destroy()
			}
			mut h1 := d.add_queue(actors.DrrQueueConfig{
				class_id:    101
				capacity:    4
				quantum:     20
				max_cost:    20
				max_deficit: 100
			})!
			h2 := d.add_queue(actors.DrrQueueConfig{
				class_id:    202
				capacity:    4
				quantum:     20
				max_cost:    20
				max_deficit: 100
			})!
			_ = d.try_enqueue(h1, 1, 5)!
			_ = d.try_enqueue(h1, 2, 5)!
			_ = d.try_enqueue(h2, 3, 5)!
			// Dispatch 1 from h1 so h1 is active head mid-turn (turn_credited == true, 1 left)
			_, _ = d.try_dispatch()!
			// Remove h1 mid-turn: must reset turn_credited, count 1 dropped, and advance to h2
			d.remove_queue(mut h1)!
			deliv, got := d.try_dispatch()!
			st := d.stats()
			int_out = i64(deliv.class_id)
			int_sec = i64(st.dropped)
			bool_out = got && deliv.msg == 3 && st.enqueued == st.dispatched + st.dropped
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
		'drr-zero-value-uninitialized-rejected',
		'drr-invalid-deficit-below-max-cost-rejected',
		'drr-heterogeneous-cost-fairness-and-conservation',
		'drr-removed-queue-stale-handle-rejected',
		'drr-cost-above-max-cost-rejected',
		'drr-close-rejects-enqueue-and-drains',
		'drr-remove-active-head-mid-turn-advances-cleanly',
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
