module main

import drift_v
import tasks
import base.clock as bclock
import base.context as bctx
import base.errors
import sync.stdatomic
import time
import x.json2

struct GroupConcCtx {
mut:
	active     u64
	max_active u64
}

struct GroupFailFastCtx {
	fail_code int
mut:
	idx u64
}

fn task_return_int(_ &bctx.Context, user_data voidptr) !int {
	p := unsafe { &int(user_data) }
	return *p
}

fn task_wait_until_cancel(mut ctx bctx.Context, user_data voidptr) !int {
	p := unsafe { &int(user_data) }
	for !ctx.is_done() {
		time.sleep(1 * time.millisecond)
	}
	return *p
}

fn group_conc_work(mut ctx bctx.Context, user_data voidptr) ! {
	_ = ctx
	mut gctx := unsafe { &GroupConcCtx(user_data) }
	cur := stdatomic.add_u64(&gctx.active, 1)
	for {
		prev := stdatomic.load_u64(&gctx.max_active)
		if cur <= prev {
			break
		}
		if stdatomic.compare_and_swap_u64(&gctx.max_active, prev, cur) {
			break
		}
	}
	time.sleep(2 * time.millisecond)
	stdatomic.sub_u64(&gctx.active, 1)
}

fn group_fail_fast_work(mut ctx bctx.Context, user_data voidptr) ! {
	mut fctx := unsafe { &GroupFailFastCtx(user_data) }
	my_idx := stdatomic.add_u64(&fctx.idx, 1) - 1
	if my_idx == 0 {
		return errors.new_literal(fctx.fail_code, .unavailable, 'injected group failure')
	}
	for !ctx.is_done() {
		time.sleep(1 * time.millisecond)
	}
	return errors.new_literal(tasks.err_canceled, .canceled, 'sibling canceled')
}

fn group_always_fail_work(mut ctx bctx.Context, user_data voidptr) ! {
	_ = ctx
	_ = user_data
	return errors.new_literal(91002, .internal, 'collect_all failure')
}

fn group_noop_work(mut ctx bctx.Context, user_data voidptr) ! {
	_ = ctx
	_ = user_data
}

fn run_core_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut int_tert := i64(0)
	mut bool_out := false
	mut bool_sec := false

	match op {
		'scope_cancel_propagate' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut root := bctx.background()
			mut parent := tasks.new_scope(mut root, tasks.ScopeConfig{
				max_callbacks: limit
				max_children:  limit
			})!
			defer {
				parent.destroy()
			}
			mut child := parent.child(tasks.ScopeConfig{
				max_callbacks: limit
				max_children:  limit
			})!
			defer {
				child.destroy()
			}
			parent.cancel()
			bool_out = child.is_done()
			int_out = i64(child.cause_code())
			if _ := child.check() {
				bool_sec = false
			} else {
				bool_sec = true
				errors.destroy_error(err)
			}
		}
		'scope_deadline_clamp' {
			parent_ms := ctx.when_int(case_id, 'int_input')!
			child_ms := ctx.when_int(case_id, 'int_arg')!
			wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
			mut mc := bclock.new_manual_clock(wall, 0)!
			defer {
				mc.destroy()
			}
			src := mc.monotonic_source()!
			mut root := bctx.background_with_clock(src)!
			mut parent := tasks.new_scope_with_timeout(mut root, parent_ms * time.millisecond,
				tasks.ScopeConfig{
					max_callbacks: 4
					max_children:  4
				})!
			defer {
				parent.destroy()
			}
			mut derived_ctx, mut derived_cancel := parent.derive_context(tasks.ScopeConfig{
				max_callbacks: 4
				max_children:  4
			})!
			defer {
				derived_cancel.close()
				derived_ctx.destroy()
			}
			mut child := tasks.new_scope_with_timeout(mut derived_ctx, child_ms * time.millisecond,
				tasks.ScopeConfig{
					max_callbacks: 4
					max_children:  4
				})!
			defer {
				child.destroy()
			}
			if rem := child.remaining() {
				rem_ms := i64(rem / time.millisecond)
				bool_out = rem_ms <= parent_ms
				int_out = rem_ms
			}
		}
		'scope_zero_uninitialized' {
			s := tasks.Scope{}
			if _ := s.check() {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'task_wait_single_consume' {
			mut val_in := int(ctx.when_int(case_id, 'int_input')!)
			mut root := bctx.background()
			mut t := tasks.spawn_task[int](mut root, tasks.TaskConfig{
				max_callbacks: 4
				max_children:  4
			}, task_return_int, voidptr(&val_in))!
			defer {
				t.destroy()
			}
			int_out = i64(t.wait(mut root)!)
			if _ := t.wait(mut root) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'task_wait_canceled' {
			mut val_in := int(ctx.when_int(case_id, 'int_input')!)
			mut root := bctx.background()
			mut t := tasks.spawn_task[int](mut root, tasks.TaskConfig{
				max_callbacks: 4
				max_children:  4
			}, task_wait_until_cancel, voidptr(&val_in))!
			defer {
				t.destroy()
			}
			mut wait_ctx, mut wait_cancel := bctx.with_cancel_bounded(mut root, 4, 4)!
			defer {
				wait_cancel.close()
				wait_ctx.destroy()
			}
			wait_cancel.cancel()
			if _ := t.wait(mut wait_ctx) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_out = !t.is_done()
		}
		'group_bounded_join' {
			total := int(ctx.when_int(case_id, 'int_limit')!)
			max_conc := int(ctx.when_int(case_id, 'int_arg')!)
			mut root := bctx.background()
			mut g := tasks.new_group(mut root, tasks.GroupConfig{
				max_tasks:       total
				max_concurrency: max_conc
				max_errors:      total
				error_policy:    .fail_fast
				max_callbacks:   8
				max_children:    8
			})!
			defer {
				g.destroy()
			}
			mut gctx := GroupConcCtx{}
			for _ in 0 .. total {
				_ = g.spawn(group_conc_work, voidptr(&gctx))!
			}
			rep := g.wait(mut root)!
			int_out = i64(rep.total)
			int_sec = i64(rep.succeeded)
			bool_out = gctx.max_active <= u64(max_conc)
		}
		'group_fail_fast' {
			total := int(ctx.when_int(case_id, 'int_limit')!)
			fail_code := int(ctx.when_int(case_id, 'int_input')!)
			mut root := bctx.background()
			mut g := tasks.new_group(mut root, tasks.GroupConfig{
				max_tasks:       total
				max_concurrency: total
				max_errors:      total
				error_policy:    .fail_fast
				max_callbacks:   8
				max_children:    8
			})!
			defer {
				g.destroy()
			}
			mut fctx := GroupFailFastCtx{
				fail_code: fail_code
			}
			for _ in 0 .. total {
				_ = g.spawn(group_fail_fast_work, voidptr(&fctx))!
			}
			if _ := g.wait(mut root) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			rep := g.report()
			bool_out = rep.canceled > 0
		}
		'group_collect_all' {
			total := int(ctx.when_int(case_id, 'int_limit')!)
			max_errs := int(ctx.when_int(case_id, 'int_arg')!)
			mut root := bctx.background()
			mut g := tasks.new_group(mut root, tasks.GroupConfig{
				max_tasks:       total
				max_concurrency: total
				max_errors:      max_errs
				error_policy:    .collect_all
				max_callbacks:   8
				max_children:    8
			})!
			defer {
				g.destroy()
			}
			for _ in 0 .. total {
				_ = g.spawn(group_always_fail_work, unsafe { nil })!
			}
			if _ := g.wait(mut root) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			rep := g.report()
			int_out = i64(rep.failed)
			int_sec = i64(rep.recorded_errors)
			int_tert = i64(rep.dropped_errors)
		}
		'group_max_tasks' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut root := bctx.background()
			mut g := tasks.new_group(mut root, tasks.GroupConfig{
				max_tasks:       limit
				max_concurrency: limit
				max_errors:      limit
				error_policy:    .fail_fast
				max_callbacks:   4
				max_children:    4
			})!
			defer {
				g.destroy()
			}
			for _ in 0 .. limit {
				_ = g.spawn(group_noop_work, unsafe { nil })!
			}
			if _ := g.spawn(group_noop_work, unsafe { nil }) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			rep := g.wait(mut root)!
			int_out = i64(rep.total)
		}
		'group_closed' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut root := bctx.background()
			mut g := tasks.new_group(mut root, tasks.GroupConfig{
				max_tasks:       limit
				max_concurrency: limit
				max_errors:      limit
				error_policy:    .fail_fast
				max_callbacks:   4
				max_children:    4
			})!
			defer {
				g.destroy()
			}
			_ = g.wait(mut root)!
			if _ := g.spawn(group_noop_work, unsafe { nil }) {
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
	obs_map['int_tertiary'] = json2.Any(int_tert)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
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

fn test_tasks_core_contract() ! {
	cases := [
		'scope-parent-cancel-propagates-to-child',
		'scope-child-deadline-clamped-to-parent',
		'scope-zero-value-uninitialized-rejected',
		'task-spawn-wait-and-single-consumption',
		'task-wait-canceled-context-and-clean-destroy',
		'group-bounded-concurrency-and-join-all',
		'group-fail-fast-cancels-siblings-and-propagates-foreign-code',
		'group-collect-all-bounds-errors-and-counts-dropped',
		'group-max-tasks-limit-exceeded-atomic',
		'group-spawn-after-wait-closed-rejected',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'tasks-core'
		test:     'tools.drift.tests.tasks_core_drift_test#test_tasks_core_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_core_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
