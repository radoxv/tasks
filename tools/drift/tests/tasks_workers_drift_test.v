module main

import drift_v
import tasks.workers
import base.context as bctx
import base.errors
import sync
import sync.stdatomic
import x.json2

struct DrainCtx {
mut:
	ready_sem &sync.Semaphore = unsafe { nil }
	gate_sem  &sync.Semaphore = unsafe { nil }
	ran       u64
}

struct NestedCtx {
mut:
	pool     workers.Pool
	done_sem &sync.Semaphore = unsafe { nil }
	err_code int
	cat_name string
}

fn worker_noop(mut ctx bctx.Context, user_data voidptr) ! {
	_ = ctx
	_ = user_data
}

fn worker_block_then_count(mut ctx bctx.Context, user_data voidptr) ! {
	_ = ctx
	mut d := unsafe { &DrainCtx(user_data) }
	d.ready_sem.post()
	d.gate_sem.wait()
	stdatomic.add_u64(&d.ran, 1)
}

fn worker_count_only(mut ctx bctx.Context, user_data voidptr) ! {
	_ = ctx
	mut d := unsafe { &DrainCtx(user_data) }
	stdatomic.add_u64(&d.ran, 1)
}

fn worker_nested_submit(mut ctx bctx.Context, user_data voidptr) ! {
	mut n := unsafe { &NestedCtx(user_data) }
	if _ := n.pool.submit(mut ctx, worker_noop, unsafe { nil }) {
	} else {
		n.err_code = errors.code_of(err)
		n.cat_name = errors.code_name(errors.category_of(err))
		errors.destroy_error(err)
	}
	n.done_sem.post()
}

fn worker_mul_map(mut ctx bctx.Context, x int, user_data voidptr) !int {
	_ = ctx
	factor := unsafe { &int(user_data) }
	return x * (*factor)
}

struct GuidedDriftFailCtx {
	fail_code int
mut:
	ok_chunks u64
}

fn worker_guided_fail_first(mut _ bctx.Context, part workers.Partition, ud voidptr) ! {
	mut g := unsafe { &GuidedDriftFailCtx(ud) }
	if part.start == 0 {
		return errors.new_literal(g.fail_code, .unavailable, 'guided drift failure')
	}
	stdatomic.add_u64(&g.ok_chunks, 1)
}

fn decode_worker_samples(any_val json2.Any) ![]int {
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

fn run_workers_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut bool_out := false
	mut items_out := []json2.Any{}

	mut bg := bctx.background()

	match op {
		'pool_zero_uninitialized' {
			mut p := workers.Pool{}
			if _ := p.start() {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'pool_not_started' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: limit
				max_callbacks:  4
				max_children:   4
			})!
			defer {
				p.destroy()
			}
			if _ := p.try_submit(worker_noop, unsafe { nil }) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'pool_drain_conservation' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			total := int(ctx.when_int(case_id, 'int_arg')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: limit
				max_callbacks:  4
				max_children:   4
			})!
			defer {
				p.destroy()
			}
			p.start()!
			mut ready_sem := sync.new_semaphore()
			mut gate_sem := sync.new_semaphore()
			defer {
				ready_sem.destroy()
				gate_sem.destroy()
				unsafe {
					free(ready_sem)
					free(gate_sem)
				}
			}
			mut d := DrainCtx{
				ready_sem: ready_sem
				gate_sem:  gate_sem
			}
			for _ in 0 .. limit {
				p.submit(mut bg, worker_block_then_count, voidptr(&d))!
			}
			for _ in 0 .. limit {
				ready_sem.wait()
			}
			mut all_pushed := true
			for _ in 0 .. limit {
				pushed := p.try_submit(worker_count_only, voidptr(&d))!
				if !pushed {
					all_pushed = false
				}
			}
			rejected := p.try_submit(worker_count_only, voidptr(&d))!
			for _ in 0 .. limit {
				gate_sem.post()
			}
			rem := total - (limit * 2)
			for _ in 0 .. rem {
				p.submit(mut bg, worker_count_only, voidptr(&d))!
			}
			p.stop(.drain)!
			st := p.stats()
			int_out = i64(st.submitted)
			int_sec = i64(st.completed)
			bool_out = all_pushed && !rejected && st.rejected_full >= 1 && st.discarded == 0
				&& stdatomic.load_u64(&d.ran) == u64(total)
		}
		'pool_stop_closed' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: limit
				max_callbacks:  4
				max_children:   4
			})!
			defer {
				p.destroy()
			}
			p.start()!
			p.stop(.cancel_now)!
			st := p.stats()
			bool_out = st.closed && !st.running
			if _ := p.try_submit(worker_noop, unsafe { nil }) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'pool_stop_unset' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: limit
				max_callbacks:  4
				max_children:   4
			})!
			defer {
				p.destroy()
			}
			p.start()!
			if _ := p.stop(.unset) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'pool_nested_deadlock' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: 4
				max_callbacks:  4
				max_children:   4
			})!
			defer {
				p.destroy()
			}
			p.start()!
			mut done_sem := sync.new_semaphore()
			defer {
				done_sem.destroy()
				unsafe { free(done_sem) }
			}
			mut nctx := NestedCtx{
				pool:     p.clone_handle()!
				done_sem: done_sem
			}
			defer {
				nctx.pool.destroy()
			}
			p.submit(mut bg, worker_nested_submit, voidptr(&nctx))!
			done_sem.wait()
			p.stop(.drain)!
			if nctx.err_code != 0 {
				ok = false
				err_code = '${nctx.err_code}'
				category = nctx.cat_name
			}
		}
		'pool_submit_canceled' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: 4
				max_callbacks:  4
				max_children:   4
			})!
			defer {
				p.destroy()
			}
			p.start()!
			mut cctx, mut ch := bctx.with_cancel_bounded(mut bg, 4, 4)!
			defer {
				ch.close()
				cctx.destroy()
			}
			ch.cancel()
			if _ := p.submit(mut cctx, worker_noop, unsafe { nil }) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'compute_partitions' {
			total_len := int(ctx.when_int(case_id, 'int_input')!)
			chunk_size := int(ctx.when_int(case_id, 'int_arg')!)
			mut parts := []workers.Partition{len: 8, cap: 8}
			defer {
				unsafe { parts.free() }
			}
			n := workers.compute_partitions_into(total_len, chunk_size, mut parts)!
			int_out = i64(n)
			items_out = []json2.Any{cap: n + 1}
			for i := 0; i < n; i++ {
				items_out << json2.Any(i64(parts[i].start))
			}
			if n > 0 {
				items_out << json2.Any(i64(parts[n - 1].end))
			}
		}
		'pool_map_into' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut factor := int(ctx.when_int(case_id, 'int_arg')!)
			samples := decode_worker_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: 8
				max_callbacks:  8
				max_children:   8
			})!
			defer {
				p.destroy()
			}
			p.start()!
			mut out := []int{len: samples.len, cap: samples.len}
			defer {
				unsafe { out.free() }
			}
			workers.map_into[int, int](mut p, mut bg, workers.BatchOptions{
				chunk_size:    2
				error_policy:  .fail_fast
				max_callbacks: 4
				max_children:  4
			}, samples, mut out, worker_mul_map, voidptr(&factor))!
			p.stop(.drain)!
			items_out = []json2.Any{cap: out.len}
			for v in out {
				items_out << json2.Any(i64(v))
			}
		}
		'pool_map_mismatch' {
			samples := decode_worker_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			out_len := int(ctx.when_int(case_id, 'int_input')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   2
				queue_capacity: 8
				max_callbacks:  4
				max_children:   4
			})!
			defer {
				p.destroy()
			}
			p.start()!
			mut out := []int{len: out_len, cap: out_len}
			defer {
				unsafe { out.free() }
			}
			if out_len >= 2 {
				out[0] = 77
				out[1] = 88
			}
			if _ := workers.map_into[int, int](mut p, mut bg, workers.BatchOptions{
				chunk_size:    2
				error_policy:  .fail_fast
				max_callbacks: 4
				max_children:  4
			}, samples, mut out, worker_mul_map, unsafe { nil }) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			items_out = []json2.Any{cap: out.len}
			for v in out {
				items_out << json2.Any(i64(v))
			}
		}
		'pool_guided_map_into' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut factor := int(ctx.when_int(case_id, 'int_arg')!)
			samples := decode_worker_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: 8
				max_callbacks:  8
				max_children:   8
			})!
			defer {
				p.destroy()
			}
			p.start()!
			mut out := []int{len: samples.len, cap: samples.len}
			defer {
				unsafe { out.free() }
			}
			workers.map_into_guided[int, int](mut p, mut bg, workers.GuidedOptions{
				min_chunk:     2
				factor:        2
				error_policy:  .fail_fast
				max_callbacks: 4
				max_children:  4
			}, samples, mut out, worker_mul_map, voidptr(&factor))!
			p.stop(.drain)!
			items_out = []json2.Any{cap: out.len}
			for v in out {
				items_out << json2.Any(i64(v))
			}
		}
		'pool_guided_unset_policy' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: 8
				max_callbacks:  4
				max_children:   4
			})!
			defer {
				p.destroy()
			}
			p.start()!
			mut g := GuidedDriftFailCtx{
				fail_code: 91077
			}
			if _ := p.for_each_guided(mut bg, workers.GuidedOptions{
				min_chunk:     2
				factor:        2
				error_policy:  .unset
				max_callbacks: 4
				max_children:  4
			}, 8, worker_guided_fail_first, voidptr(&g))
			{
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			p.stop(.drain)!
		}
		'pool_guided_fail_fast' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			fcode := int(ctx.when_int(case_id, 'int_input')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: 8
				max_callbacks:  8
				max_children:   8
			})!
			defer {
				p.destroy()
			}
			p.start()!
			mut g := GuidedDriftFailCtx{
				fail_code: fcode
			}
			if _ := p.for_each_guided(mut bg, workers.GuidedOptions{
				min_chunk:     2
				factor:        2
				error_policy:  .fail_fast
				max_callbacks: 4
				max_children:  4
			}, 16, worker_guided_fail_first, voidptr(&g))
			{
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			p.stop(.drain)!
		}
		'pool_guided_collect_all' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			total := int(ctx.when_int(case_id, 'int_input')!)
			mut p := workers.new_pool(workers.PoolConfig{
				worker_count:   limit
				queue_capacity: 8
				max_callbacks:  8
				max_children:   8
			})!
			defer {
				p.destroy()
			}
			p.start()!
			mut g := GuidedDriftFailCtx{
				fail_code: 91088
			}
			if _ := p.for_each_guided(mut bg, workers.GuidedOptions{
				min_chunk:     2
				factor:        2
				error_policy:  .collect_all
				max_callbacks: 4
				max_children:  4
			}, total, worker_guided_fail_first, voidptr(&g))
			{
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_out = stdatomic.load_u64(&g.ok_chunks) >= 1
			p.stop(.drain)!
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
	obs_map['items'] = json2.Any(items_out)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			obs.free()
			if err_code != '' {
				err_code.free()
			}
			if items_out.cap > 0 {
				items_out.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_tasks_workers_contract() ! {
	cases := [
		'pool-zero-value-uninitialized-rejected',
		'pool-submit-before-start-rejected',
		'pool-try-submit-backpressure-and-drain-conservation',
		'pool-stop-cancel-now-rejects-new-submissions',
		'pool-stop-unset-mode-rejected',
		'pool-nested-submit-deadlock-rejected',
		'pool-submit-canceled-context-rejected',
		'partitions-disjoint-exact-coverage',
		'pool-map-into-order-preserving',
		'pool-map-into-length-mismatch-atomic',
		'pool-guided-map-into-order-preserving',
		'pool-guided-unset-policy-rejected',
		'pool-guided-fail-fast-propagates-error',
		'pool-guided-collect-all-runs-remaining-chunks',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'tasks-workers'
		test:     'tools.drift.tests.tasks_workers_drift_test#test_tasks_workers_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_workers_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
