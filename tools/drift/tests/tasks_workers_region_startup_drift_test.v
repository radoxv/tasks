module main

import drift_v
import tasks.workers
import base.errors
import os
import sync.stdatomic
import x.json2

const workers_region_test_bin = '.build/drift-workers-region-test'

struct DriftRegionAcc {
mut:
	out     []int
	touched []u64
}

fn drift_region_fill_task(worker_idx int, r workers.PhaseRange, user_data voidptr) ! {
	mut acc := unsafe { &DriftRegionAcc(user_data) }
	for i := r.start; i < r.end; i++ {
		acc.out[i] = i * 3 + 1
		stdatomic.add_u64(unsafe { &acc.touched[i] }, 1)
	}
	_ = worker_idx
}

fn drift_region_fail_by_lane_task(worker_idx int, _ workers.PhaseRange, _ voidptr) ! {
	if worker_idx == 2 {
		return errors.new_literal(30902, .conflict, 'lane 2 failed')
	}
	if worker_idx == 1 {
		return errors.new_literal(30901, .invalid_input, 'lane 1 failed')
	}
}

struct DriftRegionNestedCtx {
mut:
	region   &workers.ParallelRegion = unsafe { nil }
	saw_code u64
	saw_cat  u64
}

fn drift_region_nested_task(worker_idx int, _ workers.PhaseRange, user_data voidptr) ! {
	if worker_idx == 0 {
		return
	}
	mut d := unsafe { &DriftRegionNestedCtx(user_data) }
	if _ := d.region.run_phase(workers.PhaseRange{ start: 0, end: 1 }, drift_region_fail_by_lane_task,
		unsafe { nil })
	{
		stdatomic.store_u64(&d.saw_code, 1)
	} else {
		code := errors.code_of(err)
		cat := errors.category_of(err)
		errors.destroy_error(err)
		stdatomic.store_u64(&d.saw_code, u64(code))
		stdatomic.store_u64(&d.saw_cat, u64(int(cat)))
	}
}

fn build_workers_region_whitebox() ! {
	os.mkdir_all('.build')!
	args := [@VEXE, '-nocache', '-skip-running', '-gc', 'none', '-o', workers_region_test_bin,
		'workers/region_test.v']
	res := os.exec(args)
	defer {
		unsafe {
			(&array(&args)).free()
			res.output.free()
		}
	}
	if res.exit_code != 0 {
		eprintln(res.output)
		return error('failed to build the workers region DRIFT helper')
	}
}

fn run_workers_region_whitebox(mut ctx drift_v.DriftContext) !int {
	if !ctx.in_mutation {
		for path in ['Makefile', 'workers/workers.v', 'workers/region.v', 'workers/region_test.v',
			workers_region_test_bin] {
			raw := os.read_bytes(path)!
			defer {
				unsafe { raw.free() }
			}
			ctx.record_input(path, drift_v.hash_fixture_bytes(raw))
		}
	}
	args := [workers_region_test_bin]
	res := os.exec(args)
	defer {
		unsafe {
			(&array(&args)).free()
			res.output.free()
		}
	}
	if res.exit_code != 0 {
		eprintln(res.output)
	}
	return res.exit_code
}

fn run_region_startup_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut bool_out := false

	match op {
		'pool_start_clone_failure' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: 8
				max_callbacks:  8
				max_children:   8
			})!
			p.destroy()
			rc := run_workers_region_whitebox(mut ctx)!
			if rc == 0 {
				ok = false
				err_code = '${workers.err_worker_startup_failed}'
				category = errors.code_name(.internal)
				bool_out = true
			} else {
				ok = true
				bool_out = false
			}
		}
		'region_unset_wait_mode' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			if mut r := workers.new_parallel_region(workers.RegionConfig{
				worker_count:    limit
				wait_mode:       .unset
				spin_iterations: 0
			})
			{
				r.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'region_not_started' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut r := workers.new_parallel_region(workers.RegionConfig{
				worker_count:    limit
				wait_mode:       .park_only
				spin_iterations: 0
			})!
			defer {
				r.destroy()
			}
			if _ := r.run_phase(workers.PhaseRange{ start: 0, end: 8 }, drift_region_fail_by_lane_task,
				unsafe { nil })
			{
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'region_multi_gen' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			gens := int(ctx.when_int(case_id, 'int_arg')!)
			mut r := workers.new_parallel_region(workers.RegionConfig{
				worker_count:    limit
				wait_mode:       .spin_then_park
				spin_iterations: 64
			})!
			defer {
				r.destroy()
			}
			r.start()!
			n := 64
			mut acc := DriftRegionAcc{
				out:     []int{len: n}
				touched: []u64{len: n}
			}
			defer {
				unsafe {
					acc.out.free()
					acc.touched.free()
				}
			}
			for _ in 0 .. gens {
				r.run_phase(workers.PhaseRange{ start: 0, end: n }, drift_region_fill_task,
					voidptr(&acc))!
			}
			mut exact := r.generation() == u64(gens)
			for i := 0; i < n; i++ {
				if acc.out[i] != i * 3 + 1 || acc.touched[i] != u64(gens) {
					exact = false
					break
				}
			}
			r.stop()!
			int_out = i64(r.generation())
			bool_out = exact && !r.is_running()
		}
		'region_lowest_lane_error' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut r := workers.new_parallel_region(workers.RegionConfig{
				worker_count:    limit
				wait_mode:       .park_only
				spin_iterations: 0
			})!
			defer {
				r.destroy()
			}
			r.start()!
			if _ := r.run_phase(workers.PhaseRange{ start: 0, end: 16 }, drift_region_fail_by_lane_task,
				unsafe { nil })
			{
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			// Region must remain reusable after a failed phase.
			mut acc := DriftRegionAcc{
				out:     []int{len: 8}
				touched: []u64{len: 8}
			}
			defer {
				unsafe {
					acc.out.free()
					acc.touched.free()
				}
			}
			mut reusable := true
			r.run_phase(workers.PhaseRange{ start: 0, end: 8 }, drift_region_fill_task,
				voidptr(&acc)) or {
				errors.destroy_error(err)
				reusable = false
			}
			for i := 0; i < 8; i++ {
				if acc.touched[i] != 1 {
					reusable = false
				}
			}
			r.stop()!
			bool_out = reusable
		}
		'region_nested_deadlock' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut r := workers.new_parallel_region(workers.RegionConfig{
				worker_count:    limit
				wait_mode:       .park_only
				spin_iterations: 0
			})!
			defer {
				r.destroy()
			}
			r.start()!
			mut nested := DriftRegionNestedCtx{
				region: &r
			}
			r.run_phase(workers.PhaseRange{ start: 0, end: 16 }, drift_region_nested_task,
				voidptr(&nested))!
			code := int(stdatomic.load_u64(&nested.saw_code))
			cat_i := int(stdatomic.load_u64(&nested.saw_cat))
			if code == workers.err_nested_deadlock {
				ok = false
				err_code = '${code}'
				category = errors.code_name(unsafe { errors.Code(cat_i) })
			}
			r.stop()!
			bool_out = !r.is_running()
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
	obs_map['bool_output'] = json2.Any(bool_out)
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

fn test_tasks_workers_region_startup_contract() ! {
	build_workers_region_whitebox()!
	cases := [
		'pool-start-propagates-worker-clone-failure',
		'region-unset-wait-mode-rejected',
		'region-run-phase-before-start-rejected',
		'region-multi-generation-exact-coverage',
		'region-lowest-lane-error-deterministic-and-reusable',
		'region-nested-run-phase-deadlock-rejected',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'tasks-workers-region-startup'
		test:     'tools.drift.tests.tasks_workers_region_startup_drift_test#test_tasks_workers_region_startup_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_region_startup_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
