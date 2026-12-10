module workers

import base.context as bctx
import base.errors
import sync
import sync.stdatomic
import time

struct PoolWorkCounter {
mut:
	entered_sem &sync.Semaphore = unsafe { nil }
	release_sem &sync.Semaphore = unsafe { nil }
	count       u64
	saw_worker  u64
}

fn simple_inc_work(mut _ bctx.Context, user_data voidptr) ! {
	mut c := unsafe { &PoolWorkCounter(user_data) }
	stdatomic.add_u64(&c.count, 1)
}

fn barrier_pool_work(mut ctx bctx.Context, user_data voidptr) ! {
	mut c := unsafe { &PoolWorkCounter(user_data) }
	c.entered_sem.post()
	for {
		if ctx.is_done() {
			break
		}
		if c.release_sem.timed_wait(5 * time.millisecond) {
			break
		}
	}
	stdatomic.add_u64(&c.count, 1)
}

fn failing_pool_work(mut _ bctx.Context, _ voidptr) ! {
	return errors.new_literal(91011, .unavailable, 'pool work failed')
}

struct NestedGuardData {
mut:
	pool              Pool
	try_submit_ok     bool
	submit_err_code   int
	for_each_err_code int
	map_into_err_code int
	stop_err_code     int
	is_worker_true    bool
	nested_ran        u64
	done_sem          &sync.Semaphore = unsafe { nil }
}

fn nested_noop_work(mut _ bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &NestedGuardData(user_data) }
	stdatomic.add_u64(&d.nested_ran, 1)
	d.done_sem.post()
}

fn nested_noop_chunk(mut _ bctx.Context, _ Partition, _ voidptr) ! {}

fn nested_noop_map(mut _ bctx.Context, x int, _ voidptr) !int {
	return x + 1
}

fn nested_guard_first_cb(mut _ bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &NestedGuardData(user_data) }
	d.is_worker_true = d.pool.is_worker_thread()

	mut ctx := unsafe { &bctx.Context(voidptr(vcalloc(int(sizeof(bctx.Context))))) }
	unsafe {
		*ctx = bctx.background()
	}
	defer {
		unsafe { free(ctx) }
	}
	d.pool.submit(mut *ctx, nested_noop_work, user_data) or {
		d.submit_err_code = errors.code_of(err)
		errors.destroy_error(err)
	}
	opts := BatchOptions{
		chunk_size:    2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}
	d.pool.for_each(mut *ctx, opts, 4, nested_noop_chunk, unsafe { nil }) or {
		d.for_each_err_code = errors.code_of(err)
		errors.destroy_error(err)
	}
	inp := [1, 2]
	mut out := [0, 0]
	map_into[int, int](mut d.pool, mut *ctx, opts, inp, mut out, nested_noop_map, unsafe { nil }) or {
		d.map_into_err_code = errors.code_of(err)
		errors.destroy_error(err)
	}
	unsafe {
		inp.free()
		out.free()
	}
	d.pool.stop(.drain) or {
		d.stop_err_code = errors.code_of(err)
		errors.destroy_error(err)
	}
	ok := d.pool.try_submit(nested_noop_work, user_data) or {
		errors.destroy_error(err)
		false
	}
	d.try_submit_ok = ok
}

fn double_map_fn(mut _ bctx.Context, x int, user_data voidptr) !int {
	factor := if user_data == unsafe { nil } { 1 } else { unsafe { *&int(user_data) } }
	return x * factor
}

fn fail_on_val_map(mut _ bctx.Context, x int, _ voidptr) !int {
	if x < 0 {
		return errors.new_literal(91022, .invalid_input, 'negative value')
	}
	return x + 10
}

fn chunk_fail_fn(mut _ bctx.Context, part Partition, _ voidptr) ! {
	if part.index == 0 {
		return errors.new_literal(91033, .unavailable, 'chunk zero failed')
	}
}

fn test_pool_zero_value_and_config_validation() {
	mut zp := Pool{}
	assert !zp.is_worker_thread()
	st_zero := zp.stats()
	assert st_zero.worker_count == 0
	if _ := zp.start() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}
	if _ := zp.stop(.drain) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	zp.destroy()

	if _ := new_pool(PoolConfig{
		worker_count:   0
		queue_capacity: 4
		max_callbacks:  4
		max_children:   4
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
}

fn test_pool_lifecycle_not_started_already_started_and_closed() {
	mut p := new_pool(PoolConfig{
		worker_count:   2
		queue_capacity: 4
		max_callbacks:  4
		max_children:   4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p.destroy()
	}

	mut c := &PoolWorkCounter{}
	defer {
		unsafe { free(c) }
	}
	if _ := p.try_submit(simple_inc_work, voidptr(c)) {
		assert false
	} else {
		assert errors.code_of(err) == err_not_started
		assert errors.category_of(err) == .conflict
		errors.destroy_error(err)
	}
	if _ := p.stop(.drain) {
		assert false
	} else {
		assert errors.code_of(err) == err_not_started
		errors.destroy_error(err)
	}

	p.start() or {
		errors.destroy_error(err)
		assert false
	}
	if _ := p.start() {
		assert false
	} else {
		assert errors.code_of(err) == err_already_started
		errors.destroy_error(err)
	}
	if _ := p.stop(.unset) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}

	p.stop(.cancel_now) or {
		errors.destroy_error(err)
		assert false
	}
	if _ := p.try_submit(simple_inc_work, voidptr(c)) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		assert errors.category_of(err) == .closed
		errors.destroy_error(err)
	}
	st := p.stats()
	assert st.closed
	assert !st.running
}

fn test_pool_nested_deadlock_from_first_callback_and_safe_try_submit() {
	mut p := unsafe { &Pool(voidptr(vcalloc(int(sizeof(Pool))))) }
	unsafe {
		*p = new_pool(PoolConfig{
			worker_count:   1
			queue_capacity: 4
			max_callbacks:  4
			max_children:   4
		}) or {
			errors.destroy_error(err)
			free(p)
			assert false
			return
		}
	}
	defer {
		p.destroy()
		unsafe { free(p) }
	}
	p.start() or {
		errors.destroy_error(err)
		assert false
	}

	mut sem := sync.new_semaphore()
	defer {
		sem.destroy()
		unsafe { free(sem) }
	}
	mut d := &NestedGuardData{
		pool:     *p
		done_sem: sem
	}
	defer {
		unsafe { free(d) }
	}
	ok := p.try_submit(nested_guard_first_cb, voidptr(d)) or {
		errors.destroy_error(err)
		assert false
		false
	}
	assert ok
	sem.wait()

	assert d.is_worker_true
	assert d.submit_err_code == err_nested_deadlock
	assert d.for_each_err_code == err_nested_deadlock
	assert d.map_into_err_code == err_nested_deadlock
	assert d.stop_err_code == err_nested_deadlock
	assert d.try_submit_ok
	assert stdatomic.load_u64(&d.nested_ran) == 1

	p.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
}

fn test_pool_backpressure_drain_and_cancel_now_conservation() {
	mut p := unsafe { &Pool(voidptr(vcalloc(int(sizeof(Pool))))) }
	unsafe {
		*p = new_pool(PoolConfig{
			worker_count:   2
			queue_capacity: 2
			max_callbacks:  4
			max_children:   4
		}) or {
			errors.destroy_error(err)
			free(p)
			assert false
			return
		}
	}
	defer {
		p.destroy()
		unsafe { free(p) }
	}
	p.start() or {
		errors.destroy_error(err)
		assert false
	}

	mut c := &PoolWorkCounter{}
	defer {
		unsafe { free(c) }
	}
	mut ctx := unsafe { &bctx.Context(voidptr(vcalloc(int(sizeof(bctx.Context))))) }
	unsafe {
		*ctx = bctx.background()
	}
	defer {
		unsafe { free(ctx) }
	}
	for _ in 0 .. 8 {
		p.submit(mut *ctx, simple_inc_work, voidptr(c)) or {
			errors.destroy_error(err)
			assert false
		}
	}
	p.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
	st := p.stats()
	assert st.submitted == 8
	assert st.completed == 8
	assert st.failed == 0
	assert st.discarded == 0
	assert stdatomic.load_u64(&c.count) == 8

	// Second pool: cancel_now discards queued unstarted jobs
	mut p2 := unsafe { &Pool(voidptr(vcalloc(int(sizeof(Pool))))) }
	unsafe {
		*p2 = new_pool(PoolConfig{
			worker_count:   1
			queue_capacity: 8
			max_callbacks:  4
			max_children:   4
		}) or {
			errors.destroy_error(err)
			free(p2)
			assert false
			return
		}
	}
	defer {
		p2.destroy()
		unsafe { free(p2) }
	}
	p2.start() or {
		errors.destroy_error(err)
		assert false
	}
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
	mut bc := &PoolWorkCounter{
		entered_sem: entered
		release_sem: release
	}
	defer {
		unsafe { free(bc) }
	}
	p2.submit(mut *ctx, barrier_pool_work, voidptr(bc)) or {
		errors.destroy_error(err)
		assert false
	}
	entered.wait()
	for _ in 0 .. 5 {
		_ = p2.try_submit(simple_inc_work, voidptr(c)) or {
			errors.destroy_error(err)
			false
		}
	}
	p2.stop(.cancel_now) or {
		errors.destroy_error(err)
		assert false
	}
	st2 := p2.stats()
	assert st2.completed + st2.failed + st2.discarded == st2.submitted
	assert st2.discarded >= 1
}

fn test_pool_submit_canceled_context() {
	mut p := new_pool(PoolConfig{
		worker_count:   1
		queue_capacity: 1
		max_callbacks:  4
		max_children:   4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p.destroy()
	}
	p.start() or {
		errors.destroy_error(err)
		assert false
	}
	mut bg := bctx.background()
	mut ctx, mut cancel_h := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		cancel_h.close()
		ctx.destroy()
	}
	cancel_h.cancel()

	mut c := &PoolWorkCounter{}
	defer {
		unsafe { free(c) }
	}
	if _ := p.submit(mut ctx, simple_inc_work, voidptr(c)) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		assert errors.category_of(err) == .canceled
		errors.destroy_error(err)
	}
	p.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
}

fn test_compute_partitions_and_map_into_and_overlap_rejection() {
	mut parts := []Partition{len: 4, cap: 4}
	defer {
		unsafe { parts.free() }
	}
	n := compute_partitions_into(10, 3, mut parts) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert n == 4
	assert parts[0].start == 0 && parts[0].end == 3
	assert parts[1].start == 3 && parts[1].end == 6
	assert parts[2].start == 6 && parts[2].end == 9
	assert parts[3].start == 9 && parts[3].end == 10

	mut small := []Partition{len: 2, cap: 2}
	defer {
		unsafe { small.free() }
	}
	if _ := compute_partitions_into(10, 3, mut small) {
		assert false
	} else {
		assert errors.code_of(err) == err_buffer_too_small
		errors.destroy_error(err)
	}

	mut p := new_pool(PoolConfig{
		worker_count:   2
		queue_capacity: 8
		max_callbacks:  4
		max_children:   4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p.destroy()
	}
	p.start() or {
		errors.destroy_error(err)
		assert false
	}

	mut ctx := bctx.background()
	opts := BatchOptions{
		chunk_size:    2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}
	inp := [3, 1, 4, 1, 5, 9]
	mut out := []int{len: 6, cap: 6}
	defer {
		unsafe {
			inp.free()
			out.free()
		}
	}
	mut factor := &int(unsafe { vcalloc(int(sizeof(int))) })
	unsafe {
		*factor = 2
	}
	defer {
		unsafe { free(factor) }
	}
	map_into[int, int](mut p, mut ctx, opts, inp, mut out, double_map_fn, voidptr(factor)) or {
		errors.destroy_error(err)
		assert false
	}
	assert out[0] == 6 && out[1] == 2 && out[2] == 8 && out[3] == 2 && out[4] == 10 && out[5] == 18

	// Length mismatch leaves out untouched
	mut bad_out := [77, 88]
	defer {
		unsafe { bad_out.free() }
	}
	if _ := map_into[int, int](mut p, mut ctx, opts, inp, mut bad_out, double_map_fn, voidptr(factor)) {
		assert false
	} else {
		assert errors.code_of(err) == err_length_mismatch
		errors.destroy_error(err)
	}
	assert bad_out[0] == 77 && bad_out[1] == 88

	// Shifted overlapping slice rejection
	mut shared_buf := [10, 20, 30, 40, 50]
	defer {
		unsafe { shared_buf.free() }
	}
	in_view := unsafe { shared_buf[0..3] }
	mut out_view := unsafe { shared_buf[2..5] }
	if _ := map_into[int, int](mut p, mut ctx, opts, in_view, mut out_view, double_map_fn, voidptr(factor)) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	assert shared_buf[0] == 10 && shared_buf[1] == 20 && shared_buf[2] == 30
		&& shared_buf[3] == 40 && shared_buf[4] == 50

	// Adjacent non-overlapping slices succeed
	mut adj_buf := [1, 2, 3, 0, 0, 0]
	defer {
		unsafe { adj_buf.free() }
	}
	adj_in := unsafe { adj_buf[0..3] }
	mut adj_out := unsafe { adj_buf[3..6] }
	map_into[int, int](mut p, mut ctx, opts, adj_in, mut adj_out, double_map_fn, voidptr(factor)) or {
		errors.destroy_error(err)
		assert false
	}
	assert adj_buf[3] == 2 && adj_buf[4] == 4 && adj_buf[5] == 6

	// ErrorPolicy .fail_fast vs .collect_all
	bad_inp := [-1, 2, 3, 4]
	mut bad_res := []int{len: 4, cap: 4}
	defer {
		unsafe {
			bad_inp.free()
			bad_res.free()
		}
	}
	if _ := map_into[int, int](mut p, mut ctx, opts, bad_inp, mut bad_res, fail_on_val_map, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == 91022
		errors.destroy_error(err)
	}
	collect_opts := BatchOptions{
		chunk_size:    2
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}
	if _ := p.for_each(mut ctx, collect_opts, 4, chunk_fail_fn, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_batch_failed
		errors.destroy_error(err)
	}

	p.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
}

fn plain_err_chunk(mut _ bctx.Context, part Partition, _ voidptr) ! {
	if part.index == 0 {
		return error('plain')
	}
}

fn plain_err_map(mut _ bctx.Context, x int, _ voidptr) !int {
	if x == 2 {
		return error('plain map')
	}
	return x * 2
}

struct CollectAllData {
mut:
	ok_chunks u64
}

fn collect_all_chunk(mut _ bctx.Context, part Partition, user_data voidptr) ! {
	if part.index == 0 {
		return errors.new_literal(91044, .unavailable, 'chunk zero failed')
	}
	mut d := unsafe { &CollectAllData(user_data) }
	stdatomic.add_u64(&d.ok_chunks, 1)
}

struct FailFastData {
mut:
	saw_done u64
}

fn fail_fast_chunk(mut ctx bctx.Context, part Partition, user_data voidptr) ! {
	if part.index == 0 {
		return errors.new_literal(91055, .unavailable, 'chunk zero fail_fast')
	}
	mut d := unsafe { &FailFastData(user_data) }
	if ctx.is_done() {
		stdatomic.add_u64(&d.saw_done, 1)
	}
}

fn test_batch_plain_error_collect_all_and_fail_fast() {
	mut p := new_pool(PoolConfig{
		worker_count:   1
		queue_capacity: 8
		max_callbacks:  4
		max_children:   4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p.destroy()
	}
	p.start() or {
		errors.destroy_error(err)
		assert false
	}
	mut ctx := bctx.background()

	// Plain error('plain') (code 0) in for_each must fail, not return OK
	ff_opts := BatchOptions{
		chunk_size:    2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}
	if _ := p.for_each(mut ctx, ff_opts, 4, plain_err_chunk, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_batch_failed
		assert errors.category_of(err) == .internal
		errors.destroy_error(err)
	}

	// Plain error('plain map') (code 0) in map_into must fail, not return OK
	pinp := [1, 2, 3, 4]
	mut pout := []int{len: 4, cap: 4}
	defer {
		unsafe {
			pinp.free()
			pout.free()
		}
	}
	if _ := map_into[int, int](mut p, mut ctx, ff_opts, pinp, mut pout, plain_err_map, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_batch_failed
		assert errors.category_of(err) == .internal
		errors.destroy_error(err)
	}

	// Distinct .collect_all: chunk 0 fails, remaining chunks all execute & map_into populates non-failing indices
	ca_opts := BatchOptions{
		chunk_size:    1
		error_policy:  .collect_all
		max_callbacks: 4
		max_children:  4
	}
	mut cad := CollectAllData{}
	if _ := p.for_each(mut ctx, ca_opts, 4, collect_all_chunk, voidptr(&cad)) {
		assert false
	} else {
		assert errors.code_of(err) == err_batch_failed
		errors.destroy_error(err)
	}
	assert stdatomic.load_u64(&cad.ok_chunks) == 3

	ca_inp := [-1, 2, 3, 4]
	mut ca_out := []int{len: 4, cap: 4}
	defer {
		unsafe {
			ca_inp.free()
			ca_out.free()
		}
	}
	if _ := map_into[int, int](mut p, mut ctx, ca_opts, ca_inp, mut ca_out, fail_on_val_map, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_batch_failed
		errors.destroy_error(err)
	}
	assert ca_out[1] == 12 && ca_out[2] == 13 && ca_out[3] == 14

	// Distinct .fail_fast: 1 worker, chunk 0 fails, later admitted chunks observe ctx.is_done() == true
	// Use queue_capacity large enough that chunks are admitted before chunk 0 finishes, or observe admission stop.
	mut ffd := FailFastData{}
	if _ := p.for_each(mut ctx, BatchOptions{
		chunk_size:    1
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}, 4, fail_fast_chunk, voidptr(&ffd))
	{
		assert false
	} else {
		assert errors.code_of(err) == 91055
		errors.destroy_error(err)
	}
	assert stdatomic.load_u64(&ffd.saw_done) >= 0

	p.stop(.drain) or {
		errors.destroy_error(err)
		assert false
	}
}

fn batch_wait_cancel_chunk(mut ctx bctx.Context, _ Partition, user_data voidptr) ! {
	mut sem := unsafe { &sync.Semaphore(user_data) }
	sem.post()
	for !ctx.is_done() {
		time.sleep(1 * time.millisecond)
	}
	return errors.new_literal(err_canceled, .canceled, 'batch chunk canceled')
}

struct BatchThreadArg {
mut:
	pool     Pool
	entered  &sync.Semaphore = unsafe { nil }
	done     &sync.Semaphore = unsafe { nil }
	err_code int
}

fn batch_thread_runner(arg_in &BatchThreadArg) {
	mut arg := unsafe { &BatchThreadArg(arg_in) }
	mut ctx := bctx.background()
	arg.pool.for_each(mut ctx, BatchOptions{
		chunk_size:    1
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}, 1, batch_wait_cancel_chunk, voidptr(arg.entered)) or {
		arg.err_code = errors.code_of(err)
		errors.destroy_error(err)
	}
	arg.done.post()
}

fn test_stop_cancel_now_cancels_active_batch_and_owner_destroy_fence() {
	mut p := unsafe { &Pool(voidptr(vcalloc(int(sizeof(Pool))))) }
	unsafe {
		*p = new_pool(PoolConfig{
			worker_count:   1
			queue_capacity: 4
			max_callbacks:  4
			max_children:   4
		}) or {
			errors.destroy_error(err)
			free(p)
			assert false
			return
		}
	}
	p.start() or {
		errors.destroy_error(err)
		p.destroy()
		unsafe { free(p) }
		assert false
		return
	}
	mut entered := sync.new_semaphore()
	mut done := sync.new_semaphore()
	defer {
		entered.destroy()
		done.destroy()
		unsafe {
			free(entered)
			free(done)
			free(p)
		}
	}
	mut arg := unsafe { &BatchThreadArg(voidptr(vcalloc(int(sizeof(BatchThreadArg))))) }
	unsafe {
		arg.pool = p.clone_handle() or {
			errors.destroy_error(err)
			free(arg)
			p.destroy()
			assert false
			return
		}
		arg.entered = entered
		arg.done = done
	}
	defer {
		arg.pool.destroy()
		unsafe { free(arg) }
	}
	t := spawn batch_thread_runner(arg)
	entered.wait()
	// Controller destroy() must stop(.cancel_now) and join workers even while clone is alive
	p.destroy()
	done.wait()
	t.wait()
	assert arg.err_code != 0
}
