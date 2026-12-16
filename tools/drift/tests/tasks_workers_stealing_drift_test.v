module main

import drift_v
import tasks.workers.stealing
import base.context as bctx
import base.errors
import sync
import sync.stdatomic
import time
import x.json2

struct ThiefCollector {
mut:
	mtx   &sync.Mutex = unsafe { nil }
	items []int
}

struct ThiefArgs {
mut:
	stealer   stealing.WorkStealer[int]
	collector &ThiefCollector = unsafe { nil }
}

struct StealFailCtx {
	fail_code int
mut:
	idx u64
}

fn thief_worker(args_in &ThiefArgs) {
	mut args := unsafe { &ThiefArgs(args_in) }
	for {
		if v := args.stealer.steal() {
			args.collector.mtx.lock()
			args.collector.items << v
			args.collector.mtx.unlock()
		} else {
			if args.stealer.len() == 0 {
				break
			}
			time.sleep(100 * time.microsecond)
		}
	}
	args.stealer.destroy()
}

fn steal_noop(mut local stealing.WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	_ = local
	_ = ctx
	_ = user_data
}

fn steal_count(mut local stealing.WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	_ = local
	_ = ctx
	mut cnt := unsafe { &u64(user_data) }
	stdatomic.add_u64(cnt, 1)
}

struct AddTaskArg {
	val int
mut:
	sum &u64 = unsafe { nil }
}

struct DriftFanoutLeaf {
	id int
mut:
	seen &u64 = unsafe { nil }
}

fn steal_drift_leaf(mut _ stealing.WorkerLocal, mut _ bctx.Context, ud voidptr) ! {
	leaf := unsafe { &DriftFanoutLeaf(ud) }
	unsafe {
		stdatomic.add_u64(&leaf.seen[leaf.id], 1)
	}
}

struct DriftFanoutRoot {
	n int
mut:
	jg     &stealing.JoinGroup = unsafe { nil }
	leaves &DriftFanoutLeaf    = unsafe { nil }
}

fn steal_drift_root(mut local stealing.WorkerLocal, mut ctx bctx.Context, ud voidptr) ! {
	mut r := unsafe { &DriftFanoutRoot(ud) }
	for i := 0; i < r.n; i++ {
		r.jg.fork_local(mut local, steal_drift_leaf, unsafe { voidptr(&r.leaves[i]) })!
	}
	r.jg.wait(mut ctx)!
}

fn steal_add_val(mut local stealing.WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	_ = local
	_ = ctx
	arg := unsafe { &AddTaskArg(user_data) }
	stdatomic.add_u64(arg.sum, arg.val)
}

fn steal_fail_fast_work(mut local stealing.WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	_ = local
	mut fctx := unsafe { &StealFailCtx(user_data) }
	my_idx := stdatomic.add_u64(&fctx.idx, 1) - 1
	if my_idx == 0 {
		return errors.new_literal(fctx.fail_code, .unavailable, 'injected join group failure')
	}
	for !ctx.is_done() {
		time.sleep(1 * time.millisecond)
	}
	return errors.new_literal(stealing.err_canceled, .canceled, 'sibling canceled')
}

fn decode_stealing_samples(any_val json2.Any) ![]int {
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

fn run_stealing_case(mut ctx drift_v.DriftContext, case_id string) ! {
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
		'deque_invalid_config' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			if mut dq := stealing.new_work_deque[int](stealing.WorkDequeConfig{
				capacity:     limit
				max_stealers: 1
			}) {
				dq.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'deque_zero_uninitialized' {
			mut dq := stealing.WorkDeque[int]{}
			if _ := dq.try_push_bottom(1) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'deque_lifo_fifo' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			samples := decode_stealing_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			mut dq := stealing.new_work_deque[int](stealing.WorkDequeConfig{
				capacity:     limit
				max_stealers: 1
			})!
			defer {
				dq.destroy()
			}
			mut stealer := dq.clone_stealer()!
			defer {
				stealer.destroy()
			}
			for s in samples {
				_ = dq.try_push_bottom(s)!
			}
			if bot := dq.pop_bottom() {
				int_out = i64(bot)
			}
			if top := stealer.steal() {
				int_sec = i64(top)
			}
			items_out = []json2.Any{cap: 2}
			for {
				if v := stealer.steal() {
					items_out << json2.Any(i64(v))
				} else {
					break
				}
			}
		}
		'deque_full_atomic' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			samples := decode_stealing_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			mut dq := stealing.new_work_deque[int](stealing.WorkDequeConfig{
				capacity:     limit
				max_stealers: 1
			})!
			defer {
				dq.destroy()
			}
			mut pushed_last := true
			for s in samples {
				pushed_last = dq.try_push_bottom(s)!
			}
			bool_out = pushed_last
			int_out = i64(dq.len())
			items_out = []json2.Any{cap: limit}
			for {
				if v := dq.steal() {
					items_out << json2.Any(i64(v))
				} else {
					break
				}
			}
		}
		'deque_concurrent_conservation' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			samples := decode_stealing_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			mut dq := stealing.new_work_deque[int](stealing.WorkDequeConfig{
				capacity:     limit
				max_stealers: 2
			})!
			defer {
				dq.destroy()
			}
			for s in samples {
				_ = dq.try_push_bottom(s)!
			}
			mut mtx := sync.new_mutex()
			defer {
				mtx.destroy()
				unsafe { free(mtx) }
			}
			mut collector := ThiefCollector{
				mtx:   mtx
				items: []int{cap: samples.len}
			}
			defer {
				unsafe { collector.items.free() }
			}
			mut args1 := ThiefArgs{
				stealer:   dq.clone_stealer()!
				collector: &collector
			}
			mut args2 := ThiefArgs{
				stealer:   dq.clone_stealer()!
				collector: &collector
			}
			t1 := spawn thief_worker(&args1)
			t2 := spawn thief_worker(&args2)
			for {
				if v := dq.pop_bottom() {
					mtx.lock()
					collector.items << v
					mtx.unlock()
				} else {
					break
				}
			}
			t1.wait()
			t2.wait()
			collector.items.sort()
			int_out = i64(collector.items.len)
			items_out = []json2.Any{cap: collector.items.len}
			for v in collector.items {
				items_out << json2.Any(i64(v))
			}
		}
		'scheduler_not_started' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut sched := stealing.new_scheduler(stealing.SchedulerConfig{
				worker_count:          limit
				deque_capacity:        4
				global_queue_capacity: 8
				max_callbacks:         4
				max_children:          4
			})!
			defer {
				sched.destroy()
			}
			if _ := sched.try_submit(steal_noop, unsafe { nil }) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'scheduler_drain' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			n_jobs := int(ctx.when_int(case_id, 'int_input')!)
			mut sched := stealing.new_scheduler(stealing.SchedulerConfig{
				worker_count:          limit
				deque_capacity:        8
				global_queue_capacity: n_jobs + 4
				max_callbacks:         4
				max_children:          4
			})!
			defer {
				sched.destroy()
			}
			sched.start()!
			mut ran := u64(0)
			for _ in 0 .. n_jobs {
				sched.submit(mut bg, steal_count, voidptr(&ran))!
			}
			sched.stop(.drain)!
			st := sched.stats()
			int_out = i64(st.executed)
			int_sec = i64(stdatomic.load_u64(&ran))
		}
		'scheduler_closed' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			mut sched := stealing.new_scheduler(stealing.SchedulerConfig{
				worker_count:          limit
				deque_capacity:        4
				global_queue_capacity: 8
				max_callbacks:         4
				max_children:          4
			})!
			defer {
				sched.destroy()
			}
			sched.start()!
			sched.stop(.drain)!
			if _ := sched.try_submit(steal_noop, unsafe { nil }) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'join_group_complete' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			n_tasks := int(ctx.when_int(case_id, 'int_input')!)
			mut sched := stealing.new_scheduler(stealing.SchedulerConfig{
				worker_count:          limit
				deque_capacity:        8
				global_queue_capacity: n_tasks + 4
				max_callbacks:         8
				max_children:          8
			})!
			defer {
				sched.destroy()
			}
			sched.start()!
			mut jg := sched.new_join_group(mut bg, stealing.JoinGroupConfig{
				max_tasks:     n_tasks
				error_policy:  .fail_fast
				max_callbacks: 8
				max_children:  8
			})!
			defer {
				jg.destroy()
			}
			mut sum := u64(0)
			mut args := []AddTaskArg{cap: n_tasks}
			defer {
				unsafe { args.free() }
			}
			for i := 1; i <= n_tasks; i++ {
				args << AddTaskArg{
					val: i
					sum: &sum
				}
			}
			for i := 0; i < n_tasks; i++ {
				jg.fork(steal_add_val, unsafe { voidptr(&args[i]) })!
			}
			jg.wait(mut bg)!
			sched.stop(.drain)!
			int_out = i64(stdatomic.load_u64(&sum))
		}
		'join_group_fail_fast' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			fail_code := int(ctx.when_int(case_id, 'int_input')!)
			mut sched := stealing.new_scheduler(stealing.SchedulerConfig{
				worker_count:          limit
				deque_capacity:        8
				global_queue_capacity: 8
				max_callbacks:         8
				max_children:          8
			})!
			defer {
				sched.destroy()
			}
			sched.start()!
			mut jg := sched.new_join_group(mut bg, stealing.JoinGroupConfig{
				max_tasks:     4
				error_policy:  .fail_fast
				max_callbacks: 8
				max_children:  8
			})!
			defer {
				jg.destroy()
			}
			mut fctx := StealFailCtx{
				fail_code: fail_code
			}
			jg.fork(steal_fail_fast_work, voidptr(&fctx))!
			jg.fork(steal_fail_fast_work, voidptr(&fctx))!
			if _ := jg.wait(mut bg) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			sched.stop(.drain)!
		}
		'deque_steal_batch' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			max_batch := int(ctx.when_int(case_id, 'int_arg')!)
			samples := decode_stealing_samples(ctx.when_any(case_id, 'samples')!)!
			defer {
				unsafe { samples.free() }
			}
			mut dq := stealing.new_work_deque[int](stealing.WorkDequeConfig{
				capacity:     limit
				max_stealers: 1
			})!
			defer {
				dq.destroy()
			}
			mut st := dq.clone_stealer()!
			defer {
				st.destroy()
			}
			for s in samples {
				_ = dq.try_push_bottom(s)!
			}
			mut buf := []int{len: max_batch, cap: max_batch}
			defer {
				unsafe { buf.free() }
			}
			n := st.steal_batch_into(mut buf, max_batch)!
			int_out = i64(n)
			int_sec = i64(dq.len())
			items_out = []json2.Any{cap: n}
			for i := 0; i < n; i++ {
				items_out << json2.Any(i64(buf[i]))
			}
		}
		'deque_steal_batch_invalid' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			max_batch := int(ctx.when_int(case_id, 'int_arg')!)
			mut dq := stealing.new_work_deque[int](stealing.WorkDequeConfig{
				capacity:     limit
				max_stealers: 1
			})!
			defer {
				dq.destroy()
			}
			mut st := dq.clone_stealer()!
			defer {
				st.destroy()
			}
			mut buf := []int{len: 4, cap: 4}
			defer {
				unsafe { buf.free() }
			}
			if _ := st.steal_batch_into(mut buf, max_batch) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'scheduler_batch_fanout' {
			limit := int(ctx.when_int(case_id, 'int_limit')!)
			n_tasks := int(ctx.when_int(case_id, 'int_input')!)
			mut sched := stealing.new_scheduler(stealing.SchedulerConfig{
				worker_count:          limit
				deque_capacity:        128
				global_queue_capacity: 128
				max_callbacks:         8
				max_children:          8
			})!
			defer {
				sched.destroy()
			}
			sched.start()!
			mut seen := []u64{len: n_tasks, cap: n_tasks}
			mut leaves := []DriftFanoutLeaf{len: n_tasks, cap: n_tasks}
			defer {
				unsafe {
					seen.free()
					leaves.free()
				}
			}
			for i := 0; i < n_tasks; i++ {
				leaves[i] = DriftFanoutLeaf{
					id:   i
					seen: unsafe { &u64(seen.data) }
				}
			}
			mut jg := sched.new_join_group(mut bg, stealing.JoinGroupConfig{
				max_tasks:     n_tasks
				error_policy:  .fail_fast
				max_callbacks: 8
				max_children:  8
			})!
			defer {
				jg.destroy()
			}
			mut outer := sched.new_join_group(mut bg, stealing.JoinGroupConfig{
				max_tasks:     2
				error_policy:  .fail_fast
				max_callbacks: 8
				max_children:  8
			})!
			defer {
				outer.destroy()
			}
			mut root := DriftFanoutRoot{
				n:      n_tasks
				jg:     &jg
				leaves: unsafe { &DriftFanoutLeaf(leaves.data) }
			}
			outer.fork(steal_drift_root, voidptr(&root))!
			outer.wait(mut bg)!
			sched.stop(.drain)!
			mut exact_cnt := 0
			mut all_once := true
			for i := 0; i < n_tasks; i++ {
				if seen[i] == 1 {
					exact_cnt++
				} else {
					all_once = false
				}
			}
			st := sched.stats()
			int_out = i64(exact_cnt)
			int_sec = i64(st.executed)
			bool_out = all_once && st.failed == 0 && st.discarded == 0
				&& st.steals + st.local_pops + st.global_pops == st.executed + st.failed + st.discarded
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

fn test_tasks_workers_stealing_contract() ! {
	cases := [
		'deque-invalid-non-power-of-two-rejected',
		'deque-zero-value-uninitialized-rejected',
		'deque-owner-lifo-and-thief-fifo',
		'deque-try-push-full-non-error-atomic',
		'deque-concurrent-owner-and-thieves-exact-tokens',
		'scheduler-not-started-rejected',
		'scheduler-submit-and-drain-all-jobs',
		'scheduler-submit-after-stop-rejected',
		'join-group-fork-and-wait-complete',
		'join-group-fail-fast-propagates-foreign-error',
		'deque-steal-batch-into-fifo-half-bound',
		'deque-steal-batch-into-invalid-batch-rejected',
		'scheduler-small-batch-fanout-exact-once-per-id',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'tasks-workers-stealing'
		test:     'tools.drift.tests.tasks_workers_stealing_drift_test#test_tasks_workers_stealing_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_stealing_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
