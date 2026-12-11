module stealing

import base.context as bctx
import base.errors
import sync
import sync.stdatomic
import time

struct MultiWordToken {
	id  u64
	chk u64
	tag u64
	seq u64
}

struct ThiefArg {
mut:
	stealer   WorkStealer[MultiWordToken]
	done_flag &u64 = unsafe { nil }
	seen      &u64 = unsafe { nil }
	max_n     int
	bad_word  &u64 = unsafe { nil }
}

fn thief_worker(arg_in &ThiefArg) {
	mut arg := unsafe { &ThiefArg(arg_in) }
	for {
		if tok := arg.stealer.steal() {
			if tok.chk != tok.id ^ 0x5a5a_5a5a_1234_5678 || tok.tag != tok.id * 3
				|| tok.seq != tok.id + 100 {
				stdatomic.store_u64(arg.bad_word, 1)
			}
			if tok.id < u64(arg.max_n) {
				stdatomic.add_u64(unsafe { &arg.seen[tok.id] }, 1)
			}
			continue
		}
		if stdatomic.load_u64(arg.done_flag) == 1 && arg.stealer.len() == 0 {
			break
		}
		time.sleep(100 * time.microsecond)
	}
}

struct SchedSumData {
mut:
	sum   u64
	count u64
}

fn sched_add_work(mut _ WorkerLocal, mut _ bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &SchedSumData(user_data) }
	stdatomic.add_u64(&d.sum, 1)
	stdatomic.add_u64(&d.count, 1)
}

struct JoinSumItem {
	val int
	sum &u64 = unsafe { nil }
}

fn join_add_work(mut _ WorkerLocal, mut _ bctx.Context, user_data voidptr) ! {
	item := unsafe { &JoinSumItem(user_data) }
	stdatomic.add_u64(item.sum, item.val)
}

fn join_fail_foreign_work(mut _ WorkerLocal, mut _ bctx.Context, user_data voidptr) ! {
	code := unsafe { *&int(user_data) }
	return errors.new_literal(code, .unavailable, 'foreign join error')
}

fn join_ok_work(mut _ WorkerLocal, mut _ bctx.Context, _ voidptr) ! {}

struct NestedHelpData {
mut:
	sched         Scheduler
	outer_err     int
	inner_sum     u64
	outer_group   &JoinGroup = unsafe { nil }
	self_wait_err int
}

fn nested_help_child(mut _ WorkerLocal, mut _ bctx.Context, user_data voidptr) ! {
	mut sum := unsafe { &u64(user_data) }
	stdatomic.add_u64(sum, 10)
}

fn nested_help_parent(mut local WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &NestedHelpData(user_data) }
	// Self-wait on enclosing group must fail with err_nested_deadlock
	if d.outer_group != unsafe { nil } {
		d.outer_group.wait(mut ctx) or {
			d.self_wait_err = errors.code_of(err)
			errors.destroy_error(err)
		}
	}
	// Child group wait on 1-worker scheduler must succeed via helping loop
	mut child_jg := d.sched.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     8
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	})!
	defer {
		child_jg.destroy()
	}
	for _ in 0 .. 4 {
		child_jg.fork_local(mut local, nested_help_child, voidptr(&d.inner_sum))!
	}
	child_jg.wait(mut ctx)!
}

struct WorkerNestedData {
mut:
	sched      Scheduler
	stop_err   int
	submit_err int
	push_full  int
	worker_idx int
	done_sem   &sync.Semaphore = unsafe { nil }
}

fn worker_nested_probe(mut local WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &WorkerNestedData(user_data) }
	d.worker_idx = local.worker_index()
	d.sched.stop(.drain) or {
		d.stop_err = errors.code_of(err)
		errors.destroy_error(err)
	}
	d.sched.submit(mut ctx, join_ok_work, unsafe { nil }) or {
		d.submit_err = errors.code_of(err)
		errors.destroy_error(err)
	}
	// Fill local deque (capacity 2) and expect err_full on 3rd push
	local.push(join_ok_work, unsafe { nil }) or { errors.destroy_error(err) }
	local.push(join_ok_work, unsafe { nil }) or { errors.destroy_error(err) }
	local.push(join_ok_work, unsafe { nil }) or {
		d.push_full = errors.code_of(err)
		errors.destroy_error(err)
	}
	d.done_sem.post()
}

fn slow_cancel_work(mut _ WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	mut entered := unsafe { &sync.Semaphore(user_data) }
	if entered != unsafe { nil } {
		entered.post()
	}
	for i := 0; i < 200; i++ {
		if ctx.is_done() {
			return
		}
		time.sleep(2 * time.millisecond)
	}
}

fn test_work_deque_validation_lifo_fifo_and_atomic_full() {
	mut zd := unsafe { &WorkDeque[int](voidptr(vcalloc(int(sizeof(WorkDeque[int]))))) }
	assert zd.len() == 0
	assert zd.cap() == 0
	if _ := zd.try_push_bottom(1) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}
	zd.destroy()
	unsafe { free(zd) }

	if _ := new_work_deque[int](WorkDequeConfig{
		capacity:     3
		max_stealers: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	mut dq := unsafe { &WorkDeque[int](voidptr(vcalloc(int(sizeof(WorkDeque[int]))))) }
	unsafe {
		*dq = new_work_deque[int](WorkDequeConfig{
			capacity:     4
			max_stealers: 1
		}) or {
			errors.destroy_error(err)
			free(dq)
			assert false
			return
		}
	}

	vals := [10, 20, 30, 40]
	for v in vals {
		ok := dq.try_push_bottom(v) or {
			errors.destroy_error(err)
			assert false
			false
		}
		assert ok
	}
	unsafe { vals.free() }
	mut st := unsafe { &WorkStealer[int](voidptr(vcalloc(int(sizeof(WorkStealer[int]))))) }
	unsafe {
		*st = dq.clone_stealer() or {
			errors.destroy_error(err)
			free(st)
			assert false
			return
		}
	}
	// Exceeding max_stealers fails closed with err_limit_exceeded
	if _ := dq.clone_stealer() {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	if p := dq.pop_bottom() {
		assert p == 40
	} else {
		assert false
	}
	if s := st.steal() {
		assert s == 10
	} else {
		assert false
	}
	assert dq.len() == 2
	st.destroy()
	dq.destroy()
	unsafe {
		free(st)
		free(dq)
	}

	// Full deque returns false atomically without mutating state
	mut dq2 := unsafe { &WorkDeque[int](voidptr(vcalloc(int(sizeof(WorkDeque[int]))))) }
	unsafe {
		*dq2 = new_work_deque[int](WorkDequeConfig{
			capacity:     2
			max_stealers: 1
		}) or {
			errors.destroy_error(err)
			free(dq2)
			assert false
			return
		}
	}
	assert dq2.try_push_bottom(5) or {
		errors.destroy_error(err)
		false
	}
	assert dq2.try_push_bottom(6) or {
		errors.destroy_error(err)
		false
	}
	assert !(dq2.try_push_bottom(7) or {
		errors.destroy_error(err)
		true
	})
	assert dq2.len() == 2
	if s1 := dq2.steal() {
		assert s1 == 5
	} else {
		assert false
	}
	if s2 := dq2.steal() {
		assert s2 == 6
	} else {
		assert false
	}
	dq2.destroy()
	unsafe { free(dq2) }
}

fn test_work_deque_multiword_payload_owner_vs_thieves() {
	n_items := 64
	mut dq := unsafe {
		&WorkDeque[MultiWordToken](voidptr(vcalloc(int(sizeof(WorkDeque[MultiWordToken])))))
	}
	unsafe {
		*dq = new_work_deque[MultiWordToken](WorkDequeConfig{
			capacity:     16
			max_stealers: 3
		}) or {
			errors.destroy_error(err)
			free(dq)
			assert false
			return
		}
	}
	defer {
		dq.destroy()
		unsafe { free(dq) }
	}
	mut seen := []u64{len: n_items, cap: n_items}
	defer {
		unsafe { seen.free() }
	}
	mut done_flag := unsafe { &u64(voidptr(vcalloc(int(sizeof(u64))))) }
	mut bad_word := unsafe { &u64(voidptr(vcalloc(int(sizeof(u64))))) }
	defer {
		unsafe {
			free(done_flag)
			free(bad_word)
		}
	}

	mut thieves := []thread{cap: 2}
	mut args := []ThiefArg{cap: 2}
	for _ in 0 .. 2 {
		st := dq.clone_stealer() or {
			errors.destroy_error(err)
			assert false
			return
		}
		args << ThiefArg{
			stealer:   st
			done_flag: done_flag
			seen:      seen.data
			max_n:     n_items
			bad_word:  bad_word
		}
	}
	for i in 0 .. 2 {
		thieves << spawn thief_worker(unsafe { &args[i] })
	}

	for i := 0; i < n_items; i++ {
		tok := MultiWordToken{
			id:  u64(i)
			chk: u64(i) ^ 0x5a5a_5a5a_1234_5678
			tag: u64(i) * 3
			seq: u64(i) + 100
		}
		for {
			pushed := dq.try_push_bottom(tok) or {
				errors.destroy_error(err)
				false
			}
			if pushed {
				break
			}
			if popped := dq.pop_bottom() {
				if popped.chk != popped.id ^ 0x5a5a_5a5a_1234_5678
					|| popped.tag != popped.id * 3 || popped.seq != popped.id + 100 {
					stdatomic.store_u64(bad_word, 1)
				}
				stdatomic.add_u64(unsafe { &seen[popped.id] }, 1)
			}
		}
		if (i % 3) == 0 {
			if popped := dq.pop_bottom() {
				if popped.chk != popped.id ^ 0x5a5a_5a5a_1234_5678
					|| popped.tag != popped.id * 3 || popped.seq != popped.id + 100 {
					stdatomic.store_u64(bad_word, 1)
				}
				stdatomic.add_u64(unsafe { &seen[popped.id] }, 1)
			}
		}
	}
	for {
		if popped := dq.pop_bottom() {
			if popped.chk != popped.id ^ 0x5a5a_5a5a_1234_5678
				|| popped.tag != popped.id * 3 || popped.seq != popped.id + 100 {
				stdatomic.store_u64(bad_word, 1)
			}
			stdatomic.add_u64(unsafe { &seen[popped.id] }, 1)
		} else {
			break
		}
	}
	stdatomic.store_u64(done_flag, 1)
	for i in 0 .. 2 {
		thieves[i].wait()
		args[i].stealer.destroy()
	}
	unsafe {
		thieves.free()
		args.free()
	}
	assert stdatomic.load_u64(bad_word) == 0
	for i := 0; i < n_items; i++ {
		assert stdatomic.load_u64(unsafe { &seen[i] }) == 1
	}
}

fn test_scheduler_lifecycle_drain_closed_and_nested_guards() {
	mut s := new_scheduler(SchedulerConfig{
		worker_count:          2
		deque_capacity:        2
		global_queue_capacity: 16
		max_callbacks:         4
		max_children:          4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}

	mut d := SchedSumData{}
	if _ := s.try_submit(sched_add_work, voidptr(&d)) {
		assert false
	} else {
		assert errors.code_of(err) == err_not_started
		assert errors.category_of(err) == .conflict
		errors.destroy_error(err)
	}

	s.start() or {
		errors.destroy_error(err)
		assert false
	}
	if _ := s.start() {
		assert false
	} else {
		assert errors.code_of(err) == err_already_started
		errors.destroy_error(err)
	}

	mut ctx := bctx.background()
	for _ in 0 .. 12 {
		s.submit(mut ctx, sched_add_work, voidptr(&d)) or {
			errors.destroy_error(err)
			assert false
		}
	}
	s.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
	st := s.stats()
	assert st.submitted == 12
	assert st.executed == 12
	assert st.failed == 0
	assert st.discarded == 0
	assert stdatomic.load_u64(&d.sum) == 12

	if _ := s.try_submit(sched_add_work, voidptr(&d)) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		assert errors.category_of(err) == .closed
		errors.destroy_error(err)
	}

	// Nested guard & WorkerLocal.push full check on 1-worker scheduler
	mut s1 := new_scheduler(SchedulerConfig{
		worker_count:          1
		deque_capacity:        2
		global_queue_capacity: 4
		max_callbacks:         4
		max_children:          4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s1.destroy()
	}
	s1.start() or {
		errors.destroy_error(err)
		assert false
	}
	mut sem := sync.new_semaphore()
	defer {
		sem.destroy()
		unsafe { free(sem) }
	}
	mut nd := WorkerNestedData{
		sched:    s1
		done_sem: sem
	}
	s1.submit(mut ctx, worker_nested_probe, voidptr(&nd)) or {
		errors.destroy_error(err)
		assert false
	}
	sem.wait()
	assert nd.worker_idx == 0
	assert nd.stop_err == err_nested_deadlock
	assert nd.submit_err == err_nested_deadlock
	assert nd.push_full == err_full
	s1.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
}

fn test_join_group_helping_wait_self_wait_fail_fast_and_cancel_now() {
	mut s1 := new_scheduler(SchedulerConfig{
		worker_count:          1
		deque_capacity:        8
		global_queue_capacity: 16
		max_callbacks:         4
		max_children:          4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s1.destroy()
	}
	s1.start() or {
		errors.destroy_error(err)
		assert false
	}

	mut ctx := bctx.background()
	mut jg := s1.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     16
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut sum := unsafe { &u64(voidptr(vcalloc(int(sizeof(u64))))) }
	defer {
		unsafe { free(sum) }
	}
	mut items := []JoinSumItem{cap: 8}
	for i := 1; i <= 8; i++ {
		items << JoinSumItem{
			val: i
			sum: sum
		}
	}
	for i := 0; i < 8; i++ {
		jg.fork(join_add_work, unsafe { voidptr(&items[i]) }) or {
			errors.destroy_error(err)
			assert false
		}
	}
	jg.wait(mut ctx) or {
		errors.destroy_error(err)
		assert false
	}
	assert stdatomic.load_u64(sum) == 36
	jg.destroy()
	unsafe { items.free() }

	// 1-worker helping wait + self-wait err_nested_deadlock
	mut outer_jg := s1.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     4
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut nhd := NestedHelpData{
		sched:       s1
		outer_group: &outer_jg
	}
	outer_jg.fork(nested_help_parent, voidptr(&nhd)) or {
		errors.destroy_error(err)
		assert false
	}
	outer_jg.wait(mut ctx) or {
		errors.destroy_error(err)
		assert false
	}
	assert nhd.self_wait_err == err_nested_deadlock
	assert stdatomic.load_u64(&nhd.inner_sum) == 40
	outer_jg.destroy()
	s1.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}

	// fail_fast propagates foreign error code + stop(.cancel_now) vs JoinGroup.destroy()
	mut s2 := new_scheduler(SchedulerConfig{
		worker_count:          2
		deque_capacity:        8
		global_queue_capacity: 16
		max_callbacks:         4
		max_children:          4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s2.destroy()
	}
	s2.start() or {
		errors.destroy_error(err)
		assert false
	}
	mut fail_jg := s2.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     4
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut foreign_code := 91002
	fail_jg.fork(join_fail_foreign_work, voidptr(&foreign_code)) or {
		errors.destroy_error(err)
		assert false
	}
	fail_jg.fork(join_ok_work, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
	}
	if _ := fail_jg.wait(mut ctx) {
		assert false
	} else {
		assert errors.code_of(err) == 91002
		assert errors.category_of(err) == .unavailable
		errors.destroy_error(err)
	}
	fail_jg.destroy()

	// Concurrent stop(.cancel_now) vs JoinGroup.destroy()
	mut entered := sync.new_semaphore()
	defer {
		entered.destroy()
		unsafe { free(entered) }
	}
	mut c_jg := s2.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     8
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	c_jg.fork(slow_cancel_work, voidptr(entered)) or {
		errors.destroy_error(err)
		assert false
	}
	for _ in 0 .. 4 {
		c_jg.fork(slow_cancel_work, unsafe { nil }) or {
			errors.destroy_error(err)
			assert false
		}
	}
	entered.wait()
	s2.stop(.cancel_now) or {
		errors.destroy_error(err)
		assert false
	}
	c_jg.destroy()
}

fn join_plain_err_work(mut _ WorkerLocal, mut _ bctx.Context, _ voidptr) ! {
	return error('plain stealing error')
}

fn join_deadline_work(mut _ WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	mut saw_done := unsafe { &u64(user_data) }
	for i := 0; i < 400; i++ {
		if ctx.is_done() {
			stdatomic.store_u64(saw_done, 1)
			return errors.new_literal(err_canceled, .canceled, 'deadline propagated')
		}
		time.sleep(1 * time.millisecond)
	}
}

struct AncestorCycleData {
mut:
	sched    Scheduler
	jg_a     &JoinGroup = unsafe { nil }
	cycle_rc int
}

fn ancestor_inner_task(mut _ WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &AncestorCycleData(user_data) }
	d.jg_a.wait(mut ctx) or {
		d.cycle_rc = errors.code_of(err)
		errors.destroy_error(err)
	}
}

fn ancestor_outer_task(mut local WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &AncestorCycleData(user_data) }
	mut jg_b := d.sched.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	})!
	defer {
		jg_b.destroy()
	}
	jg_b.fork_local(mut local, ancestor_inner_task, user_data)!
	jg_b.wait(mut ctx)!
}

fn test_join_group_edge_cases_and_stats_accounting() {
	mut s := new_scheduler(SchedulerConfig{
		worker_count:          2
		deque_capacity:        8
		global_queue_capacity: 16
		max_callbacks:         8
		max_children:          8
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	s.start() or {
		errors.destroy_error(err)
		assert false
	}
	mut ctx := bctx.background()

	// 1. .collect_all with failing task -> err_group_failed / .internal
	mut ca_jg := s.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     4
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut code_val := 92001
	ca_jg.fork(join_fail_foreign_work, voidptr(&code_val)) or {
		errors.destroy_error(err)
		assert false
	}
	ca_jg.fork(join_ok_work, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
	}
	if _ := ca_jg.wait(mut ctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_group_failed
		assert errors.category_of(err) == .internal
		errors.destroy_error(err)
	}
	ca_jg.destroy()

	// 2. Plain error('plain stealing error') (code 0) fails cleanly
	mut pl_jg := s.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	pl_jg.fork(join_plain_err_work, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
	}
	if _ := pl_jg.wait(mut ctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_group_failed
		assert errors.category_of(err) == .internal
		errors.destroy_error(err)
	}
	pl_jg.destroy()

	// 3. max_tasks exceeded -> err_limit_exceeded + subsequent wait() succeeds
	mut lim_jg := s.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     1
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	lim_jg.fork(join_ok_work, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
	}
	if _ := lim_jg.fork(join_ok_work, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	lim_jg.wait(mut ctx) or {
		errors.destroy_error(err)
		assert false
	}
	lim_jg.destroy()

	// 4. Canceled wait_ctx cancels group and returns err_canceled
	mut c_ctx, mut c_h := bctx.with_cancel(mut ctx, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut c_jg := s.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		c_h.close()
		c_ctx.destroy()
		assert false
		return
	}
	c_h.cancel()
	c_jg.fork(join_ok_work, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
	}
	if _ := c_jg.wait(mut c_ctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	c_jg.destroy()
	c_h.close()
	c_ctx.destroy()

	// 5. Deadline on wait_ctx propagates to long task
	mut dl_ctx, mut dl_h := bctx.with_timeout(mut ctx, 15 * time.millisecond, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut dl_jg := s.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		dl_h.close()
		dl_ctx.destroy()
		assert false
		return
	}
	mut saw_done := u64(0)
	dl_jg.fork(join_deadline_work, voidptr(&saw_done)) or {
		errors.destroy_error(err)
		assert false
	}
	if _ := dl_jg.wait(mut dl_ctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		errors.destroy_error(err)
	}
	assert stdatomic.load_u64(&saw_done) == 1
	dl_jg.destroy()
	dl_h.close()
	dl_ctx.destroy()

	// 6. Cross-scheduler fork_local -> err_invalid_input
	mut other_local := WorkerLocal{
		state:      s.state
		sched_id:   999999
		worker_idx: 0
	}
	mut x_jg := s.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := x_jg.fork_local(mut other_local, join_ok_work, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	x_jg.destroy()

	// 7. Nested A -> B -> A group wait rejected with err_nested_deadlock
	mut jg_a := s.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut acd := AncestorCycleData{
		sched: s
		jg_a:  &jg_a
	}
	jg_a.fork(ancestor_outer_task, voidptr(&acd)) or {
		errors.destroy_error(err)
		assert false
	}
	jg_a.wait(mut ctx) or {
		errors.destroy_error(err)
		assert false
	}
	assert acd.cycle_rc == err_nested_deadlock
	jg_a.destroy()

	s.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
	st := s.stats()
	assert st.steals + st.local_pops + st.global_pops == st.executed + st.failed + st.discarded
	assert st.local_pops + st.steals > 0

	// 8. stop(.cancel_now) with pending fork -> JoinGroup.wait() returns without hanging
	mut s_stop := new_scheduler(SchedulerConfig{
		worker_count:          1
		deque_capacity:        8
		global_queue_capacity: 8
		max_callbacks:         4
		max_children:          4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s_stop.destroy()
	}
	s_stop.start() or {
		errors.destroy_error(err)
		assert false
	}
	mut s_jg := s_stop.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     4
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut stop_entered := sync.new_semaphore()
	defer {
		stop_entered.destroy()
		unsafe { free(stop_entered) }
	}
	s_jg.fork(slow_cancel_work, voidptr(stop_entered)) or {
		errors.destroy_error(err)
		assert false
	}
	stop_entered.wait()
	s_stop.stop(.cancel_now) or {
		errors.destroy_error(err)
		assert false
	}
	if _ := s_jg.wait(mut ctx) {
	} else {
		errors.destroy_error(err)
	}
	s_jg.destroy()
}

fn local_len_probe_work(mut local WorkerLocal, mut _ bctx.Context, user_data voidptr) ! {
	mut out_len := unsafe { &i64(user_data) }
	local.push(join_ok_work, unsafe { nil })!
	stdatomic.store_i64(out_len, i64(local.local_len()))
}

fn test_scheduler_clone_handle_and_worker_local_len() {
	mut s := new_scheduler(SchedulerConfig{
		worker_count:          1
		deque_capacity:        8
		global_queue_capacity: 8
		max_callbacks:         4
		max_children:          4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s.destroy()
	}
	s.start() or {
		errors.destroy_error(err)
		assert false
	}
	mut s_clone := s.clone_handle() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s_clone.destroy()
	}
	mut bg := bctx.background()
	mut observed_len := i64(-1)
	s_clone.submit(mut bg, local_len_probe_work, voidptr(&observed_len)) or {
		errors.destroy_error(err)
		assert false
	}
	s.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
	assert stdatomic.load_i64(&observed_len) >= 0
	assert s.stats().local_pops >= 1
	assert s.stats().executed >= 2
}
