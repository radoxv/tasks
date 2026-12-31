module stealing

import base.clock as bclock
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
			unsafe { err.free() }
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
		unsafe { err.free() }
	}
	d.sched.submit(mut ctx, join_ok_work, unsafe { nil }) or {
		d.submit_err = errors.code_of(err)
		unsafe { err.free() }
	}
	// Fill local deque (capacity 2) and expect err_full on 3rd push
	local.push(join_ok_work, unsafe { nil }) or { unsafe { err.free() } }
	local.push(join_ok_work, unsafe { nil }) or { unsafe { err.free() } }
	local.push(join_ok_work, unsafe { nil }) or {
		d.push_full = errors.code_of(err)
		unsafe { err.free() }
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
	assert !isnil(zd)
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
	assert !isnil(dq)
	unsafe {
		*dq = new_work_deque[int](WorkDequeConfig{
			capacity:     4
			max_stealers: 1
		}) or {
			err.free()
			free(dq)
			assert false
			return
		}
	}

	vals := [10, 20, 30, 40]
	for v in vals {
		ok := dq.try_push_bottom(v) or {
			unsafe { err.free() }
			assert false
			false
		}
		assert ok
	}
	unsafe { vals.free() }
	mut st := unsafe { &WorkStealer[int](voidptr(vcalloc(int(sizeof(WorkStealer[int]))))) }
	assert !isnil(st)
	unsafe {
		*st = dq.clone_stealer() or {
			err.free()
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
	assert !isnil(dq2)
	unsafe {
		*dq2 = new_work_deque[int](WorkDequeConfig{
			capacity:     2
			max_stealers: 1
		}) or {
			err.free()
			free(dq2)
			assert false
			return
		}
	}
	assert dq2.try_push_bottom(5) or {
		unsafe { err.free() }
		false
	}
	assert dq2.try_push_bottom(6) or {
		unsafe { err.free() }
		false
	}
	assert !(dq2.try_push_bottom(7) or {
		unsafe { err.free() }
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
	assert !isnil(dq)
	unsafe {
		*dq = new_work_deque[MultiWordToken](WorkDequeConfig{
			capacity:     16
			max_stealers: 3
		}) or {
			err.free()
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
	assert !isnil(done_flag)
	mut bad_word := unsafe { &u64(voidptr(vcalloc(int(sizeof(u64))))) }
	assert !isnil(bad_word)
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
			unsafe { err.free() }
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
				unsafe { err.free() }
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
		unsafe { err.free() }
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
		unsafe { err.free() }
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
			unsafe { err.free() }
			assert false
		}
	}
	s.stop(.drain) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		s1.destroy()
	}
	s1.start() or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
	}
	sem.wait()
	assert nd.worker_idx == 0
	assert nd.stop_err == err_nested_deadlock
	assert nd.submit_err == err_nested_deadlock
	assert nd.push_full == err_full
	s1.stop(.drain) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		s1.destroy()
	}
	s1.start() or {
		unsafe { err.free() }
		assert false
	}

	mut ctx := bctx.background()
	mut jg := s1.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     16
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut sum := unsafe { &u64(voidptr(vcalloc(int(sizeof(u64))))) }
	assert !isnil(sum)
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
			unsafe { err.free() }
			assert false
		}
	}
	jg.wait(mut ctx) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	mut nhd := NestedHelpData{
		sched:       s1
		outer_group: &outer_jg
	}
	outer_jg.fork(nested_help_parent, voidptr(&nhd)) or {
		unsafe { err.free() }
		assert false
	}
	outer_jg.wait(mut ctx) or {
		unsafe { err.free() }
		assert false
	}
	assert nhd.self_wait_err == err_nested_deadlock
	assert stdatomic.load_u64(&nhd.inner_sum) == 40
	outer_jg.destroy()
	s1.stop(.drain) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		s2.destroy()
	}
	s2.start() or {
		unsafe { err.free() }
		assert false
	}
	mut fail_jg := s2.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     4
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut foreign_code := 91002
	fail_jg.fork(join_fail_foreign_work, voidptr(&foreign_code)) or {
		unsafe { err.free() }
		assert false
	}
	fail_jg.fork(join_ok_work, unsafe { nil }) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	c_jg.fork(slow_cancel_work, voidptr(entered)) or {
		unsafe { err.free() }
		assert false
	}
	for _ in 0 .. 4 {
		c_jg.fork(slow_cancel_work, unsafe { nil }) or {
			unsafe { err.free() }
			assert false
		}
	}
	entered.wait()
	s2.stop(.cancel_now) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		s.destroy()
	}
	s.start() or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	mut code_val := 92001
	ca_jg.fork(join_fail_foreign_work, voidptr(&code_val)) or {
		unsafe { err.free() }
		assert false
	}
	ca_jg.fork(join_ok_work, unsafe { nil }) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	pl_jg.fork(join_plain_err_work, unsafe { nil }) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	lim_jg.fork(join_ok_work, unsafe { nil }) or {
		unsafe { err.free() }
		assert false
	}
	if _ := lim_jg.fork(join_ok_work, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	lim_jg.wait(mut ctx) or {
		unsafe { err.free() }
		assert false
	}
	lim_jg.destroy()

	// 4. Canceled wait_ctx cancels group and returns err_canceled
	mut c_ctx, mut c_h := bctx.with_cancel(mut ctx, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut c_jg := s.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		unsafe { err.free() }
		c_h.close()
		c_ctx.destroy()
		assert false
		return
	}
	c_h.cancel()
	c_jg.fork(join_ok_work, unsafe { nil }) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	mut dl_jg := s.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}) or {
		unsafe { err.free() }
		dl_h.close()
		dl_ctx.destroy()
		assert false
		return
	}
	mut saw_done := u64(0)
	dl_jg.fork(join_deadline_work, voidptr(&saw_done)) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	mut acd := AncestorCycleData{
		sched: s
		jg_a:  &jg_a
	}
	jg_a.fork(ancestor_outer_task, voidptr(&acd)) or {
		unsafe { err.free() }
		assert false
	}
	jg_a.wait(mut ctx) or {
		unsafe { err.free() }
		assert false
	}
	assert acd.cycle_rc == err_nested_deadlock
	jg_a.destroy()

	s.stop(.drain) or {
		unsafe { err.free() }
		assert false
	}
	st := s.stats()
	assert st.submitted == st.executed + st.failed + st.discarded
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
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		s_stop.destroy()
	}
	s_stop.start() or {
		unsafe { err.free() }
		assert false
	}
	mut s_jg := s_stop.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     4
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut stop_entered := sync.new_semaphore()
	defer {
		stop_entered.destroy()
		unsafe { free(stop_entered) }
	}
	s_jg.fork(slow_cancel_work, voidptr(stop_entered)) or {
		unsafe { err.free() }
		assert false
	}
	stop_entered.wait()
	s_stop.stop(.cancel_now) or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		s.destroy()
	}
	s.start() or {
		unsafe { err.free() }
		assert false
	}
	mut s_clone := s.clone_handle() or {
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		s_clone.destroy()
	}
	mut bg := bctx.background()
	live := s.stats()
	assert live.running && !live.closed && live.submitted == 0
	mut observed_len := i64(-1)
	s_clone.submit(mut bg, local_len_probe_work, voidptr(&observed_len)) or {
		unsafe { err.free() }
		assert false
	}
	s.stop(.drain) or {
		unsafe { err.free() }
		assert false
	}
	assert stdatomic.load_i64(&observed_len) == 1
	st := s_clone.stats()
	assert !st.running && st.closed && st.worker_count == 1
	assert st.submitted == 2 && st.executed == 2 && st.failed == 0 && st.discarded == 0
	assert st.local_pops == 1 && st.global_pops == 1 && st.steals == 0
}

const stats_poll_leaves = 32

struct StatsPollWork {
mut:
	ingress Scheduler
	release &sync.Semaphore = unsafe { nil }
}

fn stats_poll_fail(mut _ WorkerLocal, mut _ bctx.Context, _ voidptr) ! {
	return errors.new_literal(err_group_failed, .internal, 'expected leaf failure')
}

fn stats_poll_fanout(mut local WorkerLocal, mut _ bctx.Context, data voidptr) ! {
	mut work := unsafe { &StatsPollWork(data) }
	if !work.ingress.try_submit(join_ok_work, unsafe { nil })! {
		return errors.new_literal(err_full, .limit_exceeded, 'stats test injection failed')
	}
	local.push(stats_poll_fail, unsafe { nil })!
	for _ in 1 .. stats_poll_leaves {
		local.push(join_ok_work, unsafe { nil })!
	}
	// Keep the owner occupied so the other worker must steal to finish the leaves.
	work.release.wait()
}

fn test_scheduler_stats_polling_during_fanout() ! {
	mut scheduler := new_scheduler(SchedulerConfig{
		worker_count:          2
		deque_capacity:        64
		global_queue_capacity: 4
		max_callbacks:         4
		max_children:          4
	})!
	defer {
		scheduler.destroy()
	}
	mut observer := scheduler.clone_handle()!
	defer {
		observer.destroy()
	}
	mut work := &StatsPollWork{
		ingress: scheduler.clone_handle()!
		release: sync.new_semaphore()
	}
	defer {
		work.ingress.destroy()
		work.release.destroy()
		unsafe {
			free(work.release)
			free(work)
		}
	}
	scheduler.start()!
	mut previous := observer.stats()
	assert previous.running && !previous.closed && previous.submitted == 0
	mut bg := bctx.background()
	scheduler.submit(mut bg, stats_poll_fanout, work)!
	deadline := time.sys_mono_now() + 5 * time.second
	mut monotonic := true
	for time.sys_mono_now() < deadline {
		current := observer.stats()
		monotonic = monotonic && current.submitted >= previous.submitted
			&& current.executed >= previous.executed && current.failed >= previous.failed
			&& current.discarded >= previous.discarded && current.local_pops >= previous.local_pops
			&& current.global_pops >= previous.global_pops && current.steals >= previous.steals
		previous = current
		if current.submitted == stats_poll_leaves + 2 && current.executed == stats_poll_leaves
			&& current.failed == 1 {
			break
		}
		time.sleep(time.microsecond)
	}
	work.release.post()
	scheduler.stop(.drain)!

	assert monotonic
	assert previous.running && !previous.closed && previous.steals > 0
	assert previous.submitted == stats_poll_leaves + 2
	assert previous.executed == stats_poll_leaves && previous.failed == 1
	final := observer.stats()
	assert final.worker_count == 2 && !final.running && final.closed
	assert final.submitted == stats_poll_leaves + 2 && final.executed == stats_poll_leaves + 1
	assert final.failed == 1 && final.discarded == 0 && final.global_pops == 2
	assert final.local_pops + final.steals == stats_poll_leaves
}

fn noop_parent_cb(_ int, _ voidptr) {}

fn test_join_group_parent_quota_uses_max_children() {
	mut s := new_scheduler(SchedulerConfig{
		worker_count:          1
		deque_capacity:        8
		global_queue_capacity: 8
		max_callbacks:         4
		max_children:          4
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		s.destroy()
	}
	s.start() or {
		unsafe { err.free() }
		assert false
	}

	mut bg := bctx.background()

	// Case (a): max_children: 1, max_callbacks: 4 admits 1 live JoinGroup, rejects 2nd, admits after destroy.
	mut parent_a, mut cancel_a := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  1
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		cancel_a.close()
		parent_a.destroy()
	}
	mut jg1 := s.new_join_group(mut parent_a, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 2
		max_children:  2
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	if _ := s.new_join_group(mut parent_a, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 2
		max_children:  2
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_context_callbacks_full
		errors.destroy_error(err)
	}
	jg1.destroy()
	mut jg2 := s.new_join_group(mut parent_a, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 2
		max_children:  2
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	jg2.destroy()

	// Case (b): max_children: 2, max_callbacks: 1 with callback slot occupied still admits 2 JoinGroups.
	mut parent_b, mut cancel_b := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 1
		max_children:  2
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		cancel_b.close()
		parent_b.destroy()
	}
	mut reg := parent_b.on_cancel(noop_parent_cb, unsafe { nil }) or {
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		reg.close()
	}
	mut jg_b1 := s.new_join_group(mut parent_b, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 2
		max_children:  2
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut jg_b2 := s.new_join_group(mut parent_b, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 2
		max_children:  2
	}) or {
		jg_b1.destroy()
		unsafe { err.free() }
		assert false
		return
	}
	jg_b2.destroy()
	jg_b1.destroy()

	s.stop(.drain) or {
		unsafe { err.free() }
		assert false
	}
}

struct DeadlineCauseData {
mut:
	entered      &sync.Semaphore = unsafe { nil }
	worker_cause &i64            = unsafe { nil }
}

fn deadline_cause_worker(mut _ WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &DeadlineCauseData(user_data) }
	d.entered.post()
	for i := 0; i < 2000; i++ {
		if ctx.is_done() {
			stdatomic.store_i64(d.worker_cause, i64(ctx.cause_code()))
			return
		}
		time.sleep(1 * time.millisecond)
	}
}

fn advance_manual_clock_worker(mc_in &bclock.ManualClock) {
	mut mc := unsafe { &bclock.ManualClock(mc_in) }
	time.sleep(10 * time.millisecond)
	mc.advance(100_000_000) or { unsafe { err.free() } }
}

fn test_join_group_parent_deadline_preserves_worker_cause() {
	wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut mc_box := &bclock.ManualClock{}
	mc_tmp := bclock.new_manual_clock(wall, 0) or {
		errors.destroy_error(err)
		unsafe { free(mc_box) }
		assert false
		return
	}
	unsafe {
		*mc_box = mc_tmp
	}
	src := mc_box.monotonic_source() or {
		errors.destroy_error(err)
		mc_box.destroy()
		unsafe { free(mc_box) }
		assert false
		return
	}
	mut root := bctx.background_with_clock(src) or {
		errors.destroy_error(err)
		mc_box.destroy()
		unsafe { free(mc_box) }
		assert false
		return
	}
	mut parent, mut p_cancel := bctx.with_timeout(mut root, 50 * time.millisecond, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		root.destroy()
		mc_box.destroy()
		unsafe { free(mc_box) }
		assert false
		return
	}

	mut s := new_scheduler(SchedulerConfig{
		worker_count:          1
		deque_capacity:        8
		global_queue_capacity: 8
		max_callbacks:         4
		max_children:          4
	}) or {
		errors.destroy_error(err)
		p_cancel.close()
		parent.destroy()
		root.destroy()
		mc_box.destroy()
		unsafe { free(mc_box) }
		assert false
		return
	}
	s.start() or {
		errors.destroy_error(err)
		s.destroy()
		p_cancel.close()
		parent.destroy()
		root.destroy()
		mc_box.destroy()
		unsafe { free(mc_box) }
		assert false
		return
	}

	mut jg := s.new_join_group(mut parent, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		s.stop(.drain) or { errors.destroy_error(err) }
		s.destroy()
		p_cancel.close()
		parent.destroy()
		root.destroy()
		mc_box.destroy()
		unsafe { free(mc_box) }
		assert false
		return
	}

	mut entered := sync.new_semaphore()
	mut worker_cause := i64(0)
	mut d := DeadlineCauseData{
		entered:      entered
		worker_cause: &worker_cause
	}
	jg.fork(deadline_cause_worker, voidptr(&d)) or {
		errors.destroy_error(err)
		assert false
	}
	entered.wait()
	adv_th := spawn advance_manual_clock_worker(mc_box)
	if _ := jg.wait(mut parent) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		errors.destroy_error(err)
	}
	adv_th.wait()
	assert stdatomic.load_i64(&worker_cause) == i64(bctx.err_deadline_exceeded)

	jg.destroy()
	entered.destroy()
	unsafe { free(entered) }
	s.stop(.drain) or { errors.destroy_error(err) }
	s.destroy()
	p_cancel.close()
	parent.destroy()
	root.destroy()
	mc_box.destroy()
	unsafe { free(mc_box) }
}

struct CallbackWaitData {
mut:
	jg        &JoinGroup = unsafe { nil }
	done_flag &u64       = unsafe { nil }
	wait_rc   &i64       = unsafe { nil }
}

fn cb_wait_on_join_group(_ int, user_data voidptr) {
	mut d := unsafe { &CallbackWaitData(user_data) }
	mut bg := bctx.background()
	d.jg.wait(mut bg) or {
		stdatomic.store_i64(d.wait_rc, i64(errors.code_of(err)))
		errors.destroy_error(err)
		stdatomic.store_u64(d.done_flag, 1)
		return
	}
	stdatomic.store_i64(d.wait_rc, 0)
	stdatomic.store_u64(d.done_flag, 1)
}

struct PollDoneData {
mut:
	entered &sync.Semaphore = unsafe { nil }
}

fn poll_done_worker(mut _ WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &PollDoneData(user_data) }
	d.entered.post()
	for i := 0; i < 2000; i++ {
		if ctx.is_done() {
			return
		}
		time.sleep(1 * time.millisecond)
	}
}

fn test_join_group_parent_callback_wait_no_deadlock() {
	mut s := new_scheduler(SchedulerConfig{
		worker_count:          2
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

	mut bg := bctx.background()
	mut parent, mut p_cancel := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p_cancel.close()
		parent.destroy()
	}

	mut jg := s.new_join_group(mut parent, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		jg.destroy()
	}

	mut entered := sync.new_semaphore()
	defer {
		entered.destroy()
		unsafe { free(entered) }
	}
	mut pd := PollDoneData{
		entered: entered
	}
	jg.fork(poll_done_worker, voidptr(&pd)) or {
		errors.destroy_error(err)
		assert false
	}
	entered.wait()

	mut cb_done := u64(0)
	mut cb_rc := i64(-1)
	mut cbd := CallbackWaitData{
		jg:        &jg
		done_flag: &cb_done
		wait_rc:   &cb_rc
	}
	mut reg := parent.on_cancel(cb_wait_on_join_group, voidptr(&cbd)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		reg.close()
	}

	p_cancel.cancel()
	assert stdatomic.load_u64(&cb_done) == 1
	assert stdatomic.load_i64(&cb_rc) == 0

	s.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
}

struct SiblingNestedData {
mut:
	sched     Scheduler
	entered   &sync.Semaphore = unsafe { nil }
	nested_ok &u64            = unsafe { nil }
	saw_cause &i64            = unsafe { nil }
}

fn sibling_nested_worker(mut _ WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &SiblingNestedData(user_data) }
	d.entered.post()
	mut child_jg := d.sched.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		return
	}
	child_jg.fork(join_ok_work, unsafe { nil }) or { errors.destroy_error(err) }
	mut bg := bctx.background()
	child_jg.wait(mut bg) or { errors.destroy_error(err) }
	child_jg.destroy()
	stdatomic.store_u64(d.nested_ok, 1)

	for i := 0; i < 2000; i++ {
		if ctx.is_done() {
			stdatomic.store_i64(d.saw_cause, i64(ctx.cause_code()))
			return
		}
		time.sleep(1 * time.millisecond)
	}
}

fn test_join_group_concurrent_sibling_and_nested_tsan() {
	mut s := new_scheduler(SchedulerConfig{
		worker_count:          2
		deque_capacity:        16
		global_queue_capacity: 32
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

	mut bg := bctx.background()
	mut parent, mut p_cancel := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 16
		max_children:  16
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p_cancel.close()
		parent.destroy()
	}

	mut jg1 := s.new_join_group(mut parent, JoinGroupConfig{
		max_tasks:     4
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut entered := sync.new_semaphore()
	defer {
		entered.destroy()
		unsafe { free(entered) }
	}
	mut nested_ok := u64(0)
	mut saw_cause := i64(0)
	mut snd := SiblingNestedData{
		sched:     s
		entered:   entered
		nested_ok: &nested_ok
		saw_cause: &saw_cause
	}
	jg1.fork(sibling_nested_worker, voidptr(&snd)) or {
		errors.destroy_error(err)
		assert false
	}
	entered.wait()

	for i := 0; i < 100; i++ {
		if i == 50 {
			p_cancel.cancel()
		}
		mut jg2 := s.new_join_group(mut parent, JoinGroupConfig{
			max_tasks:     2
			error_policy:  .collect_all
			max_callbacks: 2
			max_children:  2
		}) or {
			errors.destroy_error(err)
			assert false
			return
		}
		jg2.fork(join_ok_work, unsafe { nil }) or {
			errors.destroy_error(err)
			assert false
		}
		jg2.wait(mut bg) or { errors.destroy_error(err) }
		jg2.destroy()
	}

	jg1.wait(mut bg) or { errors.destroy_error(err) }
	jg1.destroy()

	s.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
	assert stdatomic.load_u64(&nested_ok) == 1
	assert stdatomic.load_i64(&saw_cause) == i64(bctx.err_canceled)
	st := s.stats()
	assert st.steals + st.local_pops + st.global_pops == st.executed + st.failed + st.discarded
}

fn test_steal_batch_into_validates_handles_and_preserves_batch_order() {
	// Zero-value handles fail closed
	mut zero_dq := unsafe { &WorkDeque[int](voidptr(vcalloc(int(sizeof(WorkDeque[int]))))) }
	mut zero_st := unsafe { &WorkStealer[int](voidptr(vcalloc(int(sizeof(WorkStealer[int]))))) }
	assert !isnil(zero_dq) && !isnil(zero_st)
	mut buf := []int{len: 8, cap: 8}
	if _ := zero_dq.steal_batch_into(mut buf, 4) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	if _ := zero_st.steal_batch_into(mut buf, 4) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	unsafe {
		free(voidptr(zero_dq))
		free(voidptr(zero_st))
	}

	mut dq := unsafe { &WorkDeque[int](voidptr(vcalloc(int(sizeof(WorkDeque[int]))))) }
	assert !isnil(dq)
	unsafe {
		*dq = new_work_deque[int](WorkDequeConfig{
			capacity:     16
			max_stealers: 2
		}) or {
			errors.destroy_error(err)
			buf.free()
			free(voidptr(dq))
			assert false
			return
		}
	}
	mut stealer := unsafe { &WorkStealer[int](voidptr(vcalloc(int(sizeof(WorkStealer[int]))))) }
	assert !isnil(stealer)
	unsafe {
		*stealer = dq.clone_stealer() or {
			errors.destroy_error(err)
			buf.free()
			dq.destroy()
			free(voidptr(dq))
			free(voidptr(stealer))
			assert false
			return
		}
	}

	// Non-positive max_batch and empty buffer fail closed
	if _ := stealer.steal_batch_into(mut buf, 0) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	mut empty := []int{}
	if _ := stealer.steal_batch_into(mut empty, 4) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}

	// Empty deque steals 0
	assert (stealer.steal_batch_into(mut buf, 4) or { -1 }) == 0

	// 10 items -> half_available == 5, capped by max_batch=8 -> steals 5 oldest in exact FIFO order
	for i := 1; i <= 10; i++ {
		assert dq.try_push_bottom(i * 10) or { false }
	}
	n1 := stealer.steal_batch_into(mut buf, 8) or {
		errors.destroy_error(err)
		assert false
		0
	}
	assert n1 == 5
	assert buf[0] == 10 && buf[1] == 20 && buf[2] == 30 && buf[3] == 40 && buf[4] == 50
	assert dq.len() == 5

	// Next steal with max_batch=2 caps at min(2, 5/2=2) -> steals [60, 70]
	n2 := dq.steal_batch_into(mut buf, 2) or {
		errors.destroy_error(err)
		assert false
		0
	}
	assert n2 == 2 && buf[0] == 60 && buf[1] == 70
	assert dq.len() == 3

	// Remaining 3 -> steals 1 ([80]), then 1 ([90]), then 1 ([100])
	assert (stealer.steal_batch_into(mut buf, 4) or { -1 }) == 1 && buf[0] == 80
	assert (stealer.steal_batch_into(mut buf, 4) or { -1 }) == 1 && buf[0] == 90
	assert (stealer.steal_batch_into(mut buf, 4) or { -1 }) == 1 && buf[0] == 100
	assert (stealer.steal_batch_into(mut buf, 4) or { -1 }) == 0
	stealer.destroy()
	dq.destroy()
	unsafe {
		buf.free()
		free(voidptr(stealer))
		free(voidptr(dq))
	}
}

struct NestDepthCtx {
	depth     int
	max_depth int
mut:
	sched       Scheduler
	reached_max u64
	overflow_rc int
}

fn nest_depth_task(mut local WorkerLocal, mut ctx bctx.Context, ud voidptr) ! {
	mut nd := unsafe { &NestDepthCtx(ud) }
	if nd.depth >= nd.max_depth {
		stdatomic.store_u64(&nd.reached_max, 1)
		// Depth 64 is occupied: creating depth 65 MUST fail closed with err_limit_exceeded.
		if mut bad_jg := nd.sched.new_join_group(mut ctx, JoinGroupConfig{
			max_tasks:     1
			error_policy:  .fail_fast
			max_callbacks: 2
			max_children:  2
		})
		{
			bad_jg.destroy()
		} else {
			nd.overflow_rc = errors.code_of(err)
			errors.destroy_error(err)
		}
		return
	}
	mut child_jg := nd.sched.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     1
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	})!
	defer {
		child_jg.destroy()
	}
	mut next_nd := NestDepthCtx{
		depth:     nd.depth + 1
		max_depth: nd.max_depth
		sched:     nd.sched
	}
	child_jg.fork_local(mut local, nest_depth_task, voidptr(&next_nd))!
	child_jg.wait(mut ctx)!
	if stdatomic.load_u64(&next_nd.reached_max) == 1 {
		stdatomic.store_u64(&nd.reached_max, 1)
	}
	if next_nd.overflow_rc != 0 {
		nd.overflow_rc = next_nd.overflow_rc
	}
}

fn test_join_group_nesting_depth_limit_fails_closed() {
	mut s := new_scheduler(SchedulerConfig{
		worker_count:          1
		deque_capacity:        128
		global_queue_capacity: 128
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
	mut bg := bctx.background()
	mut root_jg := s.new_join_group(mut bg, JoinGroupConfig{
		max_tasks:     1
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		root_jg.destroy()
	}
	mut nd := NestDepthCtx{
		depth:     1
		max_depth: max_worker_group_depth
		sched:     s
	}
	root_jg.fork(nest_depth_task, voidptr(&nd)) or {
		errors.destroy_error(err)
		assert false
	}
	root_jg.wait(mut bg) or {
		errors.destroy_error(err)
		assert false
	}
	assert stdatomic.load_u64(&nd.reached_max) == 1
	assert nd.overflow_rc == err_limit_exceeded
	s.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
}

struct ConcForkStopShared {
mut:
	sched        Scheduler
	jg           JoinGroup
	admitted_ok  u64
	ran_count    u64
	stop_flag    u64
	bad_order    &u64 = unsafe { nil }
	unexpected_e u64
}

struct ConcForkStopData {
mut:
	shared      &ConcForkStopShared = unsafe { nil }
	started_sem &sync.Semaphore     = unsafe { nil }
}

fn conc_stop_noop_work(mut _ WorkerLocal, mut _ bctx.Context, ud voidptr) ! {
	mut cnt := unsafe { &u64(ud) }
	stdatomic.add_u64(cnt, 1)
}

fn conc_forker_worker(arg_in &ConcForkStopData) {
	mut d := unsafe { &ConcForkStopData(arg_in) }
	mut sh := d.shared
	d.started_sem.post()
	for i := 0; i < 64; i++ {
		if stdatomic.load_u64(&sh.sched.state.closed_flag) == 1 {
			if !sh.sched.state.global_q.is_closed() {
				stdatomic.store_u64(sh.bad_order, 1)
			}
			break
		}
		if stdatomic.load_u64(&sh.stop_flag) != 0 {
			break
		}
		if _ := sh.jg.fork(conc_stop_noop_work, voidptr(&sh.ran_count)) {
			stdatomic.add_u64(&sh.admitted_ok, 1)
		} else {
			code := errors.code_of(err)
			errors.destroy_error(err)
			if code == err_closed {
				break
			}
			if code != err_full {
				stdatomic.store_u64(&sh.unexpected_e, u64(code))
				break
			}
			time.sleep(100 * time.microsecond)
		}
	}
}

fn conc_close_order_observer(arg_in &ConcForkStopData) {
	mut d := unsafe { &ConcForkStopData(arg_in) }
	mut sh := d.shared
	d.started_sem.post()
	for stdatomic.load_u64(&sh.sched.state.closed_flag) == 0 {
		if stdatomic.load_u64(&sh.stop_flag) != 0 {
			return
		}
	}
	if !sh.sched.state.global_q.is_closed() {
		stdatomic.store_u64(sh.bad_order, 1)
	}
}

fn test_scheduler_stop_concurrent_fork_no_lost_task_or_deadlock() {
	mut bg := bctx.background()
	mut bad_order_arr := []u64{len: 1, cap: 1}
	defer {
		unsafe { bad_order_arr.free() }
	}
	mut total_admitted := u64(0)
	for _ in 0 .. 48 {
		mut sh := &ConcForkStopShared{
			bad_order: unsafe { &bad_order_arr[0] }
		}
		sh.sched = new_scheduler(SchedulerConfig{
			worker_count:          1
			deque_capacity:        8
			global_queue_capacity: 64
			max_callbacks:         8
			max_children:          8
		}) or {
			errors.destroy_error(err)
			unsafe { free(sh) }
			assert false
			return
		}
		sh.sched.start() or {
			errors.destroy_error(err)
			sh.sched.destroy()
			unsafe { free(sh) }
			assert false
			return
		}
		sh.jg = sh.sched.new_join_group(mut bg, JoinGroupConfig{
			max_tasks:     128
			error_policy:  .collect_all
			max_callbacks: 8
			max_children:  8
		}) or {
			errors.destroy_error(err)
			sh.sched.destroy()
			unsafe { free(sh) }
			assert false
			return
		}
		mut sem1 := sync.new_semaphore()
		mut sem2 := sync.new_semaphore()
		mut sem3 := sync.new_semaphore()
		mut d1 := &ConcForkStopData{
			shared:      sh
			started_sem: sem1
		}
		mut d2 := &ConcForkStopData{
			shared:      sh
			started_sem: sem2
		}
		mut d3 := &ConcForkStopData{
			shared:      sh
			started_sem: sem3
		}
		t1 := spawn conc_forker_worker(d1)
		t2 := spawn conc_forker_worker(d2)
		t3 := spawn conc_close_order_observer(d3)
		sem1.wait()
		sem2.wait()
		sem3.wait()
		sh.sched.stop(.drain) or {
			errors.destroy_error(err)
			assert false
		}
		stdatomic.store_u64(&sh.stop_flag, 1)
		t1.wait()
		t2.wait()
		t3.wait()

		// All workers have joined after stop(.drain); any stranded task leaves pending > 0.
		assert stdatomic.load_u64(&sh.unexpected_e) == 0
		assert stdatomic.load_u64(&sh.jg.state.pending) == 0

		mut wctx, mut wcan := bctx.with_timeout(mut bg, 2 * time.second, bctx.ContextOptions{
			max_callbacks: 4
			max_children:  4
		}) or {
			errors.destroy_error(err)
			assert false
			return
		}
		sh.jg.wait(mut wctx) or {
			errors.destroy_error(err)
			assert false
		}
		wcan.close()
		wctx.destroy()

		ok_n := stdatomic.load_u64(&sh.admitted_ok)
		total_admitted += ok_n
		ran_n := stdatomic.load_u64(&sh.ran_count)
		assert ran_n == ok_n
		st := sh.sched.stats()
		assert st.executed == ok_n
		assert st.submitted == st.executed + st.failed + st.discarded

		sh.jg.destroy()
		sh.sched.destroy()
		sem1.destroy()
		sem2.destroy()
		sem3.destroy()
		unsafe {
			free(d1)
			free(d2)
			free(d3)
			free(sem1)
			free(sem2)
			free(sem3)
			free(sh)
		}
	}
	assert total_admitted > 0
	assert stdatomic.load_u64(unsafe { &bad_order_arr[0] }) == 0
}

fn test_work_deque_index_exhaustion_fails_closed() {
	mut dq := unsafe { &WorkDeque[int](voidptr(vcalloc(int(sizeof(WorkDeque[int]))))) }
	assert !isnil(dq)
	unsafe {
		*dq = new_work_deque[int](WorkDequeConfig{
			capacity:     2
			max_stealers: 1
		}) or {
			errors.destroy_error(err)
			free(voidptr(dq))
			assert false
			return
		}
	}
	stdatomic.store_u64(&dq.state.top, max_u64)
	stdatomic.store_u64(&dq.state.bottom, max_u64)
	if _ := dq.try_push_bottom(42) {
		dq.destroy()
		unsafe { free(voidptr(dq)) }
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		assert errors.category_of(err) == .limit_exceeded
		errors.destroy_error(err)
	}
	assert stdatomic.load_u64(&dq.state.top) == max_u64
	assert stdatomic.load_u64(&dq.state.bottom) == max_u64
	dq.destroy()
	unsafe { free(voidptr(dq)) }
}

struct Depth64SelfWaitCtx {
	depth     int
	max_depth int
mut:
	sched        Scheduler
	ext_jg       &JoinGroup = unsafe { nil }
	self_wait_rc u64
}

fn depth64_ext_self_wait_task(mut _ WorkerLocal, mut ctx bctx.Context, ud voidptr) ! {
	mut d := unsafe { &Depth64SelfWaitCtx(ud) }
	if _ := d.ext_jg.wait(mut ctx) {
	} else {
		stdatomic.store_u64(&d.self_wait_rc, u64(errors.code_of(err)))
		errors.destroy_error(err)
	}
}

fn depth64_chain_task(mut local WorkerLocal, mut ctx bctx.Context, ud voidptr) ! {
	mut d := unsafe { &Depth64SelfWaitCtx(ud) }
	if d.depth >= d.max_depth {
		// Worker group stack is now at max_worker_group_depth (64).
		// Forking into a pre-existing unrelated group and helping wait on it MUST NOT
		// silently drop ext_jg.group_id from the stack; ext_jg's task calling ext_jg.wait()
		// must still be rejected with err_nested_deadlock instead of deadlocking.
		d.ext_jg.fork_local(mut local, depth64_ext_self_wait_task, ud)!
		d.ext_jg.wait(mut ctx)!
		return
	}
	mut child_jg := d.sched.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     1
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	})!
	defer {
		child_jg.destroy()
	}
	mut next_d := &Depth64SelfWaitCtx{
		depth:     d.depth + 1
		max_depth: d.max_depth
		sched:     d.sched
		ext_jg:    d.ext_jg
	}
	defer {
		unsafe { free(next_d) }
	}
	child_jg.fork_local(mut local, depth64_chain_task, voidptr(next_d))!
	child_jg.wait(mut ctx)!
	rc := stdatomic.load_u64(&next_d.self_wait_rc)
	if rc != 0 {
		stdatomic.store_u64(&d.self_wait_rc, rc)
	}
}

fn test_join_group_depth_64_helping_unrelated_group_detects_self_wait_deadlock() {
	mut s := new_scheduler(SchedulerConfig{
		worker_count:          1
		deque_capacity:        128
		global_queue_capacity: 128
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
	mut bg := bctx.background()
	mut ext_jg := s.new_join_group(mut bg, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		ext_jg.destroy()
	}
	mut root_jg := s.new_join_group(mut bg, JoinGroupConfig{
		max_tasks:     1
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		root_jg.destroy()
	}
	mut d := &Depth64SelfWaitCtx{
		depth:     1
		max_depth: max_worker_group_depth
		sched:     s
		ext_jg:    &ext_jg
	}
	defer {
		unsafe { free(d) }
	}
	root_jg.fork(depth64_chain_task, voidptr(d)) or {
		errors.destroy_error(err)
		assert false
	}
	root_jg.wait(mut bg) or {
		errors.destroy_error(err)
		assert false
	}
	assert stdatomic.load_u64(&d.self_wait_rc) == u64(err_nested_deadlock)
	s.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
}
