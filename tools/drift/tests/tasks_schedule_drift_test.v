module main

import drift_v
import tasks.schedule
import base.clock as bclock
import base.context as bctx
import base.errors
import time
import x.json2

struct OrderLog {
mut:
	items []int
}

struct OrderItemCtx {
mut:
	log &OrderLog = unsafe { nil }
	id  int
}

fn decode_sched_samples(any_val json2.Any) ![]int {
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

fn sched_record_order(_ &bctx.Context, user_data voidptr) ! {
	mut o := unsafe { &OrderItemCtx(user_data) }
	o.log.items << o.id
}

fn sched_noop_job(_ &bctx.Context, _ voidptr) ! {}

fn run_schedule_case(mut ctx drift_v.DriftContext, case_id string) ! {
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
		'scheduler_zero_uninitialized' {
			mut s := schedule.WheelScheduler{}
			if _ := s.after(10, sched_noop_job, unsafe { nil }) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'scheduler_after_order' {
			wheel_slots := int(ctx.when_int(case_id, 'int_limit')!)
			samples := decode_sched_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut s := schedule.new_wheel_scheduler(schedule.WheelSchedulerConfig{
				max_jobs:    samples.len + 2
				wheel_slots: wheel_slots
				tick_ns:     10 * u64(time.millisecond)
				max_catchup: 4
				clock:       src
			})!
			defer {
				s.destroy()
			}
			mut log := OrderLog{
				items: []int{cap: samples.len}
			}
			defer {
				unsafe { log.items.free() }
			}
			mut item_ctxs := []OrderItemCtx{len: samples.len}
			defer {
				unsafe { item_ctxs.free() }
			}
			mut max_ms := 0
			for i, ms in samples {
				if ms > max_ms {
					max_ms = ms
				}
				item_ctxs[i] = OrderItemCtx{
					log: &log
					id:  i + 1
				}
				_ = s.after(u64(ms) * u64(time.millisecond), sched_record_order, unsafe { voidptr(&item_ctxs[i]) })!
			}
			mc.advance(u64(max_ms) * u64(time.millisecond))!
			mut wctx := bctx.background_with_clock(src)!
			rep := s.tick(mut wctx)!
			int_out = i64(rep.fired)
			items_out = []json2.Any{cap: log.items.len}
			for v in log.items {
				items_out << json2.Any(i64(v))
			}
		}
		'scheduler_cancel_outcomes' {
			delay_ms := u64(ctx.when_int(case_id, 'int_input')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut s1 := schedule.new_wheel_scheduler(schedule.WheelSchedulerConfig{
				max_jobs:    4
				wheel_slots: 8
				tick_ns:     5 * u64(time.millisecond)
				max_catchup: 2
				clock:       src
			})!
			defer {
				s1.destroy()
			}
			mut s2 := schedule.new_wheel_scheduler(schedule.WheelSchedulerConfig{
				max_jobs:    4
				wheel_slots: 8
				tick_ns:     5 * u64(time.millisecond)
				max_catchup: 2
				clock:       src
			})!
			defer {
				s2.destroy()
			}
			id1 := s1.after(delay_ms * u64(time.millisecond), sched_noop_job, unsafe { nil })!
			id2 := s1.after(delay_ms * u64(time.millisecond), sched_noop_job, unsafe { nil })!
			o1 := s1.cancel(id1)!
			o2 := s1.cancel(id1)!
			mc.advance(delay_ms * u64(time.millisecond))!
			mut wctx := bctx.background_with_clock(src)!
			_ = s1.tick(mut wctx)!
			o3 := s1.cancel(id2)!
			text_out = '${o1},${o2},${o3}'
			if _ := s2.cancel(id1) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'scheduler_overrun_coalesce' {
			period_ms := u64(ctx.when_int(case_id, 'int_input')!)
			adv_ms := u64(ctx.when_int(case_id, 'int_arg')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut s := schedule.new_wheel_scheduler(schedule.WheelSchedulerConfig{
				max_jobs:    4
				wheel_slots: 8
				tick_ns:     5 * u64(time.millisecond)
				max_catchup: 3
				clock:       src
			})!
			defer {
				s.destroy()
			}
			_ = s.every(period_ms * u64(time.millisecond), .fixed_rate_coalesce, .continue_periodic,
				sched_noop_job, unsafe { nil })!
			mc.advance(adv_ms * u64(time.millisecond))!
			mut wctx := bctx.background_with_clock(src)!
			rep := s.tick(mut wctx)!
			int_out = i64(rep.fired)
			int_sec = i64(rep.missed_runs)
		}
		'scheduler_overrun_catchup' {
			period_ms := u64(ctx.when_int(case_id, 'int_input')!)
			adv_ms := u64(ctx.when_int(case_id, 'int_arg')!)
			max_catchup := int(ctx.when_int(case_id, 'int_limit')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut s := schedule.new_wheel_scheduler(schedule.WheelSchedulerConfig{
				max_jobs:    4
				wheel_slots: 8
				tick_ns:     5 * u64(time.millisecond)
				max_catchup: max_catchup
				clock:       src
			})!
			defer {
				s.destroy()
			}
			_ = s.every(period_ms * u64(time.millisecond), .fixed_rate_catchup, .continue_periodic,
				sched_noop_job, unsafe { nil })!
			mc.advance(adv_ms * u64(time.millisecond))!
			mut wctx := bctx.background_with_clock(src)!
			rep := s.tick(mut wctx)!
			int_out = i64(rep.fired)
			int_sec = i64(rep.missed_runs)
		}
		'scheduler_overflow_and_limit' {
			max_jobs := int(ctx.when_int(case_id, 'int_limit')!)
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 1000)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut s := schedule.new_wheel_scheduler(schedule.WheelSchedulerConfig{
				max_jobs:    max_jobs
				wheel_slots: 4
				tick_ns:     u64(time.millisecond)
				max_catchup: 1
				clock:       src
			})!
			defer {
				s.destroy()
			}
			if _ := s.after(max_u64, sched_noop_job, unsafe { nil }) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			for _ in 0 .. max_jobs {
				_ = s.after(10 * u64(time.millisecond), sched_noop_job, unsafe { nil })!
			}
			if _ := s.after(10 * u64(time.millisecond), sched_noop_job, unsafe { nil }) {
			} else {
				bool_out = errors.code_of(err) == schedule.err_limit_exceeded
				errors.destroy_error(err)
			}
		}
		'cron_leap_year' {
			expr := ctx.when_str(case_id, 'text_arg')!
			after_str := ctx.when_str(case_id, 'text_extra')!
			mut sched := schedule.parse_cron(expr, schedule.TimezoneSpec{
				offset_minutes: 0
				dst_policy:     .fixed_offset
			})!
			defer {
				sched.destroy()
			}
			after := bclock.parse(after_str)!
			next_ts := sched.next_after(after)!
			text_out = next_ts.format_rfc3339()!
		}
		'cron_dst_spring' {
			expr := ctx.when_str(case_id, 'text_arg')!
			after_str := ctx.when_str(case_id, 'text_extra')!
			after := bclock.parse(after_str)!
			// 2026-03-29T01:00:00Z = 1774746000
			tr_ts := bclock.parse('2026-03-29T01:00:00Z')!
			tr := schedule.DstTransition{
				utc_epoch_sec:      tr_ts.unix_seconds()
				old_offset_minutes: 60
				new_offset_minutes: 120
			}
			mut s_skip := schedule.parse_cron(expr, schedule.TimezoneSpec{
				offset_minutes: 60
				dst_policy:     .skip_nonexistent_and_first_ambiguous
				transitions:    [tr]
			})!
			defer {
				s_skip.destroy()
			}
			next_skip := s_skip.next_after(after)!
			skip_str := next_skip.format_rfc3339()!
			defer {
				unsafe { skip_str.free() }
			}
			bool_out = skip_str == '2027-03-29T02:30:00+02:00'

			mut s_shift := schedule.parse_cron(expr, schedule.TimezoneSpec{
				offset_minutes: 60
				dst_policy:     .shift_forward_and_first_ambiguous
				transitions:    [tr]
			})!
			defer {
				s_shift.destroy()
			}
			next_shift := s_shift.next_after(after)!
			text_out = next_shift.format_rfc3339()!
		}
		'cron_invalid' {
			expr := ctx.when_str(case_id, 'text_arg')!
			if mut s := schedule.parse_cron(expr, schedule.TimezoneSpec{
				offset_minutes: 0
				dst_policy:     .fixed_offset
			}) {
				s.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			if mut s2 := schedule.parse_cron('0 * * * *', schedule.TimezoneSpec{
				offset_minutes: 0
				dst_policy:     .unset
			}) {
				s2.destroy()
			} else {
				bool_out = errors.code_of(err) == schedule.err_invalid_schedule
				errors.destroy_error(err)
			}
		}
		'cron_impossible_date' {
			expr := ctx.when_str(case_id, 'text_arg')!
			after_str := ctx.when_str(case_id, 'text_extra')!
			mut sched := schedule.parse_cron(expr, schedule.TimezoneSpec{
				offset_minutes: 0
				dst_policy:     .fixed_offset
			})!
			defer {
				sched.destroy()
			}
			after := bclock.parse(after_str)!
			if _ := sched.next_after(after) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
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

fn test_tasks_schedule_contract() ! {
	cases := [
		'scheduler-zero-value-uninitialized-rejected',
		'scheduler-after-multi-round-deterministic-order',
		'scheduler-cancel-outcomes-and-mismatch',
		'scheduler-every-fixed-delay-and-coalesce',
		'scheduler-every-fixed-rate-catchup-bounded',
		'scheduler-after-overflow-and-limit-rejected',
		'cron-parse-and-next-utc-leap-year',
		'cron-dst-spring-forward-skip-and-shift',
		'cron-invalid-syntax-and-unset-dst-rejected',
		'cron-impossible-date-no-next-run',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'tasks-schedule'
		test:     'tools.drift.tests.tasks_schedule_drift_test#test_tasks_schedule_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_schedule_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
