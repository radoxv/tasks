module tasks

import base.clock as bclock
import base.context as bctx
import base.errors
import sync
import sync.stdatomic
import time

struct TaskBarrierData {
mut:
	entered_sem &sync.Semaphore = unsafe { nil }
	release_sem &sync.Semaphore = unsafe { nil }
	saw_cancel  i64
	finished    i64
}

fn barrier_task_fn(mut ctx bctx.Context, user_data voidptr) !int {
	mut d := unsafe { &TaskBarrierData(user_data) }
	d.entered_sem.post()
	for {
		if ctx.is_done() {
			stdatomic.store_i64(&d.saw_cancel, 1)
			break
		}
		if d.release_sem.timed_wait(5 * time.millisecond) {
			break
		}
	}
	stdatomic.store_i64(&d.finished, 1)
	if ctx.is_done() {
		return errors.new_literal(err_canceled, .canceled, 'barrier task canceled')
	}
	return 77
}

fn simple_val_task_fn(mut _ bctx.Context, user_data voidptr) !int {
	if user_data == unsafe { nil } {
		return 0
	}
	return unsafe { *&int(user_data) }
}

fn err_task_fn(mut _ bctx.Context, _ voidptr) !int {
	return errors.new_literal(91002, .unavailable, 'task failed')
}

struct GroupConcData {
mut:
	active      i64
	peak_active i64
	completed   i64
	mtx         &sync.Mutex = unsafe { nil }
}

fn conc_group_fn(mut _ bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &GroupConcData(user_data) }
	cur := stdatomic.add_i64(&d.active, 1)
	d.mtx.lock()
	if cur > d.peak_active {
		d.peak_active = cur
	}
	d.mtx.unlock()
	time.sleep(10 * time.millisecond)
	stdatomic.sub_i64(&d.active, 1)
	stdatomic.add_i64(&d.completed, 1)
}

struct FailFastData {
mut:
	entered_sem  &sync.Semaphore = unsafe { nil }
	saw_sibling  i64
	fail_code    int
	fail_started i64
}

fn fail_fast_first_fn(mut _ bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &FailFastData(user_data) }
	d.entered_sem.wait()
	stdatomic.store_i64(&d.fail_started, 1)
	return errors.new_literal(d.fail_code, .unavailable, 'foreign failure')
}

fn fail_fast_sibling_fn(mut ctx bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &FailFastData(user_data) }
	d.entered_sem.post()
	for i := 0; i < 200; i++ {
		if ctx.is_done() {
			stdatomic.store_i64(&d.saw_sibling, 1)
			return errors.new_literal(err_canceled, .canceled, 'sibling canceled')
		}
		time.sleep(2 * time.millisecond)
	}
}

fn collect_all_fail_fn(mut _ bctx.Context, _ voidptr) ! {
	return errors.new_literal(92001, .internal, 'collect_all failure')
}

fn test_scope_zero_value_and_validation() {
	assert version == '0.1.0'
	mut zero := Scope{}
	assert zero.is_done()
	assert zero.cause_code() == err_uninitialized
	assert zero.remaining() == none
	if _ := zero.check() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	zero.cancel()
	zero.close()
	zero.destroy()

	mut uninit_ctx := bctx.Context{}
	if mut s := new_scope(mut uninit_ctx, ScopeConfig{ max_callbacks: 2, max_children: 2 }) {
		s.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_context
		errors.destroy_error(err)
	}

	mut root := bctx.background()
	if mut s := new_scope(mut root, ScopeConfig{ max_callbacks: 0, max_children: 2 }) {
		s.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	if mut s := new_scope_with_timeout(mut root, -time.millisecond, ScopeConfig{
		max_callbacks: 2
		max_children:  2
	})
	{
		s.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
}

fn test_scope_cancel_propagation_and_deadline_clamp() {
	mut root := bctx.background()
	mut parent := new_scope(mut root, ScopeConfig{ max_callbacks: 4, max_children: 4 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		parent.destroy()
	}
	mut child := parent.child(ScopeConfig{ max_callbacks: 4, max_children: 4 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		child.destroy()
	}
	assert !child.is_done()
	assert child.cause_code() == 0
	parent.cancel()
	assert child.is_done()
	assert child.cause_code() == err_canceled
	if _ := child.check() {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}

	now_ns := time.sys_mono_now()
	mut p_dl := new_scope_with_deadline(mut root, now_ns + u64(100 * time.millisecond), ScopeConfig{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p_dl.destroy()
	}
	mut c_ctx, mut c_cancel := p_dl.derive_context(ScopeConfig{ max_callbacks: 2, max_children: 2 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		c_cancel.close()
		c_ctx.destroy()
	}
	rem := c_ctx.remaining() or {
		assert false
		return
	}
	assert rem <= 100 * time.millisecond
}

fn test_task_spawn_wait_single_consumption_and_error() {
	mut zero := Task[int]{}
	assert zero.status() == .unset
	assert !zero.is_done()
	zero.cancel()
	zero.destroy()

	mut bg := bctx.background()
	if mut t := zero.wait(mut bg) {
		_ = t
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}

	mut val := 42
	mut t := spawn_task[int](mut bg, TaskConfig{ max_callbacks: 4, max_children: 4 },
		simple_val_task_fn, voidptr(&val)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		t.destroy()
	}
	res := t.wait(mut bg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert res == 42
	assert t.status() == .succeeded
	assert t.is_done()

	if _ := t.wait(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == err_already_consumed
		assert errors.category_of(err) == .conflict
		errors.destroy_error(err)
	}
	if _, _ := t.try_take() {
		assert false
	} else {
		assert errors.code_of(err) == err_already_consumed
		errors.destroy_error(err)
	}

	mut et := spawn_task[int](mut bg, TaskConfig{ max_callbacks: 2, max_children: 2 },
		err_task_fn, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		et.destroy()
	}
	if _ := et.wait(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == 91002
		errors.destroy_error(err)
	}
	assert et.status() == .failed
}

fn test_task_wait_canceled_context_and_clean_destroy() {
	mut bg := bctx.background()
	mut entered := sync.new_semaphore()
	mut release := sync.new_semaphore()
	defer {
		entered.destroy()
		release.destroy()
		unsafe {
			free(entered)
			free(release)
		}
	}
	mut data := TaskBarrierData{
		entered_sem: entered
		release_sem: release
	}
	mut t := spawn_task[int](mut bg, TaskConfig{ max_callbacks: 4, max_children: 4 },
		barrier_task_fn, voidptr(&data)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	entered.wait()

	mut w_ctx, mut w_cancel := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		t.destroy()
		assert false
		return
	}
	defer {
		w_cancel.close()
		w_ctx.destroy()
	}
	w_cancel.cancel()
	if _ := t.wait(mut w_ctx) {
		t.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		assert errors.category_of(err) == .canceled
		errors.destroy_error(err)
	}
	// Task must still be alive/unconsumed until destroy() cancels and joins it.
	t.destroy()
	assert stdatomic.load_i64(&data.saw_cancel) == 1
	assert stdatomic.load_i64(&data.finished) == 1
}

fn test_group_bounded_concurrency_and_join_all() {
	mut bg := bctx.background()
	mut g := new_group(mut bg, GroupConfig{
		max_tasks:       6
		max_concurrency: 2
		max_errors:      4
		error_policy:    .collect_all
		max_callbacks:   4
		max_children:    4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		g.destroy()
	}
	mut data := GroupConcData{
		mtx: sync.new_mutex()
	}
	defer {
		data.mtx.destroy()
		unsafe { free(data.mtx) }
	}
	for _ in 0 .. 6 {
		_ = g.spawn(conc_group_fn, voidptr(&data)) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	if _ := g.spawn(conc_group_fn, voidptr(&data)) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	rep := g.wait(mut bg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert rep.total == 6
	assert rep.succeeded == 6
	assert rep.failed == 0
	assert rep.canceled == 0
	assert data.peak_active >= 1 && data.peak_active <= 2
	assert stdatomic.load_i64(&data.completed) == 6

	if _ := g.spawn(conc_group_fn, voidptr(&data)) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
}

fn test_group_fail_fast_and_collect_all() {
	mut bg := bctx.background()
	mut ff := new_group(mut bg, GroupConfig{
		max_tasks:       4
		max_concurrency: 4
		max_errors:      4
		error_policy:    .fail_fast
		max_callbacks:   4
		max_children:    4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		ff.destroy()
	}
	mut sem := sync.new_semaphore()
	defer {
		sem.destroy()
		unsafe { free(sem) }
	}
	mut fdata := FailFastData{
		entered_sem: sem
		fail_code:   91001
	}
	_ = ff.spawn(fail_fast_sibling_fn, voidptr(&fdata)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	_ = ff.spawn(fail_fast_first_fn, voidptr(&fdata)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := ff.wait(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == 91001
		assert errors.category_of(err) == .unavailable
		errors.destroy_error(err)
	}
	assert stdatomic.load_i64(&fdata.saw_sibling) == 1

	mut ca := new_group(mut bg, GroupConfig{
		max_tasks:       5
		max_concurrency: 2
		max_errors:      2
		error_policy:    .collect_all
		max_callbacks:   4
		max_children:    4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		ca.destroy()
	}
	for _ in 0 .. 5 {
		_ = ca.spawn(collect_all_fail_fn, unsafe { nil }) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	if _ := ca.wait(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == err_group_failed
		assert errors.category_of(err) == .internal
		errors.destroy_error(err)
	}
	rep := ca.report()
	assert rep.total == 5
	assert rep.failed == 5
	assert rep.recorded_errors == 2
	assert rep.dropped_errors == 3
	assert ca.error_at(0) != none
	assert ca.error_at(1) != none
	assert ca.error_at(2) == none
}

struct MidWaitData {
mut:
	task     Task[int]
	wait_ctx bctx.Context
	entered  &sync.Semaphore = unsafe { nil }
	done     &sync.Semaphore = unsafe { nil }
	err_code int
	err_cat  errors.Code
	did_err  bool
}

fn mid_wait_thread_fn(d_in &MidWaitData) {
	mut d := unsafe { &MidWaitData(d_in) }
	d.entered.post()
	if _ := d.task.wait(mut d.wait_ctx) {
		d.did_err = false
	} else {
		d.did_err = true
		d.err_code = errors.code_of(err)
		d.err_cat = errors.category_of(err)
		errors.destroy_error(err)
	}
	d.done.post()
}

fn plain_err_group_fn(mut _ bctx.Context, _ voidptr) ! {
	return error('plain')
}

struct TwoPartyBarrierData {
mut:
	arrived_sem &sync.Semaphore = unsafe { nil }
	release_sem &sync.Semaphore = unsafe { nil }
	active      i64
	peak        i64
	mtx         &sync.Mutex = unsafe { nil }
}

fn two_party_barrier_fn(mut _ bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &TwoPartyBarrierData(user_data) }
	cur := stdatomic.add_i64(&d.active, 1)
	d.mtx.lock()
	if cur > d.peak {
		d.peak = cur
	}
	d.mtx.unlock()
	d.arrived_sem.post()
	d.release_sem.wait()
	stdatomic.sub_i64(&d.active, 1)
}

fn long_cancelable_group_fn(mut ctx bctx.Context, user_data voidptr) ! {
	mut saw := unsafe { &i64(user_data) }
	for i := 0; i < 400; i++ {
		if ctx.is_done() {
			stdatomic.store_i64(saw, 1)
			return errors.new_literal(err_canceled, .canceled, 'group task canceled')
		}
		time.sleep(2 * time.millisecond)
	}
}

fn test_task_mid_wait_cancel_timeout_try_take_and_status() {
	mut bg := bctx.background()
	mut entered := sync.new_semaphore()
	mut release := sync.new_semaphore()
	mut w_entered := sync.new_semaphore()
	mut w_done := sync.new_semaphore()
	defer {
		entered.destroy()
		release.destroy()
		w_entered.destroy()
		w_done.destroy()
		unsafe {
			free(entered)
			free(release)
			free(w_entered)
			free(w_done)
		}
	}
	mut data := &TaskBarrierData{
		entered_sem: entered
		release_sem: release
	}
	defer {
		unsafe { free(data) }
	}
	mut t := spawn_task[int](mut bg, TaskConfig{ max_callbacks: 4, max_children: 4 },
		barrier_task_fn, voidptr(data)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		t.destroy()
	}
	entered.wait()

	// try_take while running must return (0, false) without consuming.
	tt_val, tt_ok := t.try_take() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert tt_val == 0
	assert !tt_ok

	// Mid-wait cancellation from another thread.
	mut w_ctx, mut w_cancel := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		w_cancel.close()
		w_ctx.destroy()
	}
	mut mw := &MidWaitData{
		task:     t
		wait_ctx: w_ctx
		entered:  w_entered
		done:     w_done
	}
	defer {
		unsafe { free(mw) }
	}
	th := spawn mid_wait_thread_fn(mw)
	w_entered.wait()
	time.sleep(10 * time.millisecond)
	w_cancel.cancel()
	w_done.wait()
	th.wait()
	assert mw.did_err
	assert mw.err_code == err_canceled
	assert mw.err_cat == .canceled

	// Timeout wait on still-blocked task -> err_deadline_exceeded / .timeout.
	mut to_ctx, mut to_cancel := bctx.with_timeout(mut bg, 15 * time.millisecond, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		to_cancel.close()
		to_ctx.destroy()
	}
	if _ := t.wait(mut to_ctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		assert errors.category_of(err) == .timeout
		errors.destroy_error(err)
	}

	// Release barrier and verify outcome was NOT consumed by canceled/timed-out waits.
	release.post()
	for !t.is_done() {
		time.sleep(2 * time.millisecond)
	}
	tk_val, tk_ok := t.try_take() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert tk_ok
	assert tk_val == 77

	// Verify TaskStatus.canceled after t.cancel() + wait().
	mut entered2 := sync.new_semaphore()
	mut release2 := sync.new_semaphore()
	defer {
		entered2.destroy()
		release2.destroy()
		unsafe {
			free(entered2)
			free(release2)
		}
	}
	mut data2 := &TaskBarrierData{
		entered_sem: entered2
		release_sem: release2
	}
	defer {
		unsafe { free(data2) }
	}
	mut t2 := spawn_task[int](mut bg, TaskConfig{ max_callbacks: 4, max_children: 4 },
		barrier_task_fn, voidptr(data2)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		t2.destroy()
	}
	entered2.wait()
	t2.cancel()
	if _ := t2.wait(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	assert t2.status() == .canceled
}

fn test_scope_manual_clock_expiry_and_group_hardening() {
	// Scope expiry with ManualClock -> err_deadline_exceeded / .timeout.
	wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut mc := bclock.new_manual_clock(wall, 0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut root := bctx.background_with_clock(src) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut sc := new_scope_with_timeout(mut root, 25 * time.millisecond, ScopeConfig{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		sc.destroy()
	}
	assert sc.cause_code() == 0
	mc.advance(30 * time.millisecond) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert sc.cause_code() == err_deadline_exceeded
	if _ := sc.check() {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		assert errors.category_of(err) == .timeout
		errors.destroy_error(err)
	}

	// TaskGroup.wait with with_timeout deadline propagating cancellation to a long task.
	mut bg := bctx.background()
	mut g_to := new_group(mut bg, GroupConfig{
		max_tasks:       2
		max_concurrency: 2
		max_errors:      2
		error_policy:    .fail_fast
		max_callbacks:   4
		max_children:    4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		g_to.destroy()
	}
	mut saw_to := i64(0)
	_ = g_to.spawn(long_cancelable_group_fn, voidptr(&saw_to)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut w_to, mut w_to_cancel := bctx.with_timeout(mut bg, 20 * time.millisecond, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		w_to_cancel.close()
		w_to.destroy()
	}
	if _ := g_to.wait(mut w_to) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		assert errors.category_of(err) == .timeout
		errors.destroy_error(err)
	}
	assert stdatomic.load_i64(&saw_to) == 1

	// TaskGroup task returning plain error('plain') (code 0) normalized under .fail_fast
	// and never overwritten under .collect_all.
	mut g_plain := new_group(mut bg, GroupConfig{
		max_tasks:       1
		max_concurrency: 1
		max_errors:      1
		error_policy:    .fail_fast
		max_callbacks:   4
		max_children:    4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		g_plain.destroy()
	}
	_ = g_plain.spawn(plain_err_group_fn, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := g_plain.wait(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == err_group_failed
		assert errors.category_of(err) == .internal
		errors.destroy_error(err)
	}
	rep_p := g_plain.report()
	assert rep_p.failed == 1
	assert rep_p.first_error_code == 0

	mut g_plain_ca := new_group(mut bg, GroupConfig{
		max_tasks:       2
		max_concurrency: 1
		max_errors:      2
		error_policy:    .collect_all
		max_callbacks:   4
		max_children:    4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		g_plain_ca.destroy()
	}
	mut first_done_sem := sync.new_semaphore()
	defer {
		first_done_sem.destroy()
		unsafe { free(first_done_sem) }
	}
	_ = g_plain_ca.spawn(fn (_ &bctx.Context, ud voidptr) ! {
		mut s := unsafe { &sync.Semaphore(ud) }
		s.post()
		return error('plain boom')
	}, voidptr(first_done_sem)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	first_done_sem.wait()
	for g_plain_ca.report().failed < 1 {
		time.sleep(100 * time.microsecond)
	}
	_ = g_plain_ca.spawn(collect_all_fail_fn, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := g_plain_ca.wait(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == err_group_failed
		errors.destroy_error(err)
	}
	rep_pca := g_plain_ca.report()
	assert rep_pca.failed == 2
	assert rep_pca.first_error_code == 0

	// TaskGroup report().first_error_code, first_error_category, error_at(0) fields.
	mut g_err := new_group(mut bg, GroupConfig{
		max_tasks:       2
		max_concurrency: 1
		max_errors:      2
		error_policy:    .collect_all
		max_callbacks:   4
		max_children:    4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		g_err.destroy()
	}
	_ = g_err.spawn(collect_all_fail_fn, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := g_err.wait(mut bg) {
		assert false
	} else {
		errors.destroy_error(err)
	}
	rep_e := g_err.report()
	assert rep_e.first_error_code == 92001
	assert rep_e.first_error_category == .internal
	e0 := g_err.error_at(0) or {
		assert false
		return
	}
	assert e0.code == 92001
	assert e0.category == .internal
	assert e0.task_index == 0

	// g.cancel() + wait with canceled wait_ctx.
	mut g_can := new_group(mut bg, GroupConfig{
		max_tasks:       2
		max_concurrency: 2
		max_errors:      2
		error_policy:    .fail_fast
		max_callbacks:   4
		max_children:    4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		g_can.destroy()
	}
	mut saw_can := i64(0)
	_ = g_can.spawn(long_cancelable_group_fn, voidptr(&saw_can)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	g_can.cancel()
	mut wc, mut wc_cancel := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		wc_cancel.close()
		wc.destroy()
	}
	wc_cancel.cancel()
	if _ := g_can.wait(mut wc) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	assert g_can.report().canceled == 1

	// Two-party barrier proving true concurrency (peak >= 2).
	mut g_conc := new_group(mut bg, GroupConfig{
		max_tasks:       2
		max_concurrency: 2
		max_errors:      2
		error_policy:    .fail_fast
		max_callbacks:   4
		max_children:    4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		g_conc.destroy()
	}
	mut arrived_sem := sync.new_semaphore()
	mut release_sem := sync.new_semaphore()
	mut b_mtx := sync.new_mutex()
	defer {
		arrived_sem.destroy()
		release_sem.destroy()
		b_mtx.destroy()
		unsafe {
			free(arrived_sem)
			free(release_sem)
			free(b_mtx)
		}
	}
	mut bdata := TwoPartyBarrierData{
		arrived_sem: arrived_sem
		release_sem: release_sem
		mtx:         b_mtx
	}
	_ = g_conc.spawn(two_party_barrier_fn, voidptr(&bdata)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	_ = g_conc.spawn(two_party_barrier_fn, voidptr(&bdata)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	arrived_sem.wait()
	arrived_sem.wait()
	release_sem.post()
	release_sem.post()
	rep_c := g_conc.wait(mut bg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert rep_c.succeeded == 2
	assert bdata.peak >= 2
}
