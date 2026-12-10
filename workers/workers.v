// Module workers provides a fixed-size bounded worker Pool with explicit lifecycle
// separation, bounded queue backpressure, nested-pool deadlock detection,
// disjoint Partition computation, for_each, and order-preserving map_into[I, O].
module workers

import tasks
import base.errors
import base.context as bctx
import collections.queue
import memory
import sync
import sync.stdatomic

pub const err_invalid_config = 30101
pub const err_uninitialized = 30102
pub const err_not_started = 30103
pub const err_already_started = 30104
pub const err_closed = 30105
pub const err_canceled = 30106
pub const err_deadline_exceeded = 30107
pub const err_nested_deadlock = 30108
pub const err_invalid_input = 30109
pub const err_length_mismatch = 30110
pub const err_batch_failed = 30111
pub const err_context_callbacks_full = 30112
pub const err_buffer_too_small = 30113
pub const err_invalid_context = 30114

pub enum ShutdownMode {
	unset
	drain
	cancel_now
}

pub struct PoolConfig {
pub:
	worker_count   int
	queue_capacity int
	max_callbacks  int
	max_children   int
	zero_on_pop    bool
}

pub type WorkFn = fn (mut bctx.Context, voidptr) !

pub struct Partition {
pub:
	index int
	start int
	end   int
}

pub type ChunkFn = fn (mut bctx.Context, Partition, voidptr) !
pub type MapFn[I, O] = fn (mut bctx.Context, I, voidptr) !O

pub struct BatchOptions {
pub:
	chunk_size    int
	error_policy  tasks.ErrorPolicy
	max_callbacks int
	max_children  int
}

pub struct WorkerStats {
pub:
	worker_count   int
	queue_len      int
	queue_cap      int
	active_workers int
	submitted      u64
	completed      u64
	failed         u64
	discarded      u64
	rejected_full  u64
	running        bool
	closed         bool
}

enum JobKind {
	work
	chunk
}

struct BatchState {
mut:
	mtx             &sync.Mutex     = unsafe { nil }
	done_sem        &sync.Semaphore = unsafe { nil }
	ctx             bctx.Context
	cancel_h        bctx.Cancel
	error_policy    tasks.ErrorPolicy
	pending         int
	has_err         bool
	has_first_error bool
	first_code      int
	first_cat       errors.Code
	any_discarded   bool
	ref_count       u64
	in_active_list  bool
	next_active     &BatchState = unsafe { nil }
	prev_active     &BatchState = unsafe { nil }
}

struct PoolJob {
	kind       JobKind
	work       WorkFn  = unsafe { nil }
	chunk_work ChunkFn = unsafe { nil }
	part       Partition
	user_data  voidptr
	batch      &BatchState = unsafe { nil }
}

struct PoolState {
mut:
	mtx                 &sync.Mutex     = unsafe { nil }
	tid_mtx             &sync.Mutex     = unsafe { nil }
	start_sem           &sync.Semaphore = unsafe { nil }
	cfg                 PoolConfig
	ctx                 bctx.Context
	cancel_h            bctx.Cancel
	q                   queue.Queue[PoolJob]
	worker_tids         []u64
	threads             []thread
	joined              []bool
	started             bool
	running             bool
	closed              bool
	cancel_now          u64
	ref_count           u64
	active_count        u64
	submitted           u64
	completed           u64
	failed              u64
	discarded           u64
	rejected_full       u64
	active_batches_head &BatchState = unsafe { nil }
}

// Pool is a ref-counted handle to a bounded fixed-size worker pool.
// Use clone_handle() before cross-thread handoff and destroy() on every handle.
pub struct Pool {
mut:
	state    &PoolState = unsafe { nil }
	is_owner bool
}

fn map_ctx_err(code int) IError {
	if code == bctx.err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'operation canceled')
	}
	if code == bctx.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'operation deadline exceeded')
	}
	if code == bctx.err_limit_exceeded {
		return errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context limit exceeded')
	}
	return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
}

fn map_queue_err(code int) IError {
	if code == queue.err_closed {
		return errors.new_literal(err_closed, .closed, 'pool is closed')
	}
	if code == queue.err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'operation canceled')
	}
	if code == queue.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'operation deadline exceeded')
	}
	if code == queue.err_context_callbacks_full {
		return errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context callback capacity exceeded')
	}
	return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
}

fn validate_pool_cfg(cfg PoolConfig) ! {
	if cfg.worker_count <= 0 || cfg.queue_capacity <= 0 || cfg.max_callbacks <= 0
		|| cfg.max_children <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'pool capacities must be positive')
	}
}

fn validate_batch_opts(opts BatchOptions) ! {
	if opts.chunk_size <= 0 || opts.error_policy == .unset || opts.max_callbacks <= 0
		|| opts.max_children <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid batch options')
	}
}

fn release_batch_state(mut bs BatchState) {
	if stdatomic.sub_u64(&bs.ref_count, 1) > 0 {
		return
	}
	bs.cancel_h.close()
	bs.ctx.destroy()
	bs.done_sem.destroy()
	bs.mtx.destroy()
	unsafe {
		free(bs.done_sem)
		free(bs.mtx)
		free(bs)
	}
}

fn finish_batch_chunk(bs_in &BatchState, discarded bool, failed bool, err_code int, err_cat errors.Code) {
	if bs_in == unsafe { nil } {
		return
	}
	mut bs := unsafe { &BatchState(bs_in) }
	mut trigger_fail_fast := false
	bs.mtx.lock()
	if discarded {
		bs.any_discarded = true
	} else if failed {
		bs.has_err = true
		if !bs.has_first_error {
			bs.has_first_error = true
			bs.first_code = if err_code == 0 { err_batch_failed } else { err_code }
			bs.first_cat = if err_code == 0 { errors.Code.internal } else { err_cat }
		}
		if bs.error_policy == .fail_fast {
			trigger_fail_fast = true
		}
	}
	if trigger_fail_fast {
		bs.mtx.unlock()
		bs.cancel_h.cancel()
		bs.mtx.lock()
	}
	bs.pending--
	if bs.pending == 0 {
		bs.done_sem.post()
	}
	bs.mtx.unlock()
}

fn pool_worker_entry(st_in &PoolState, worker_idx int) {
	mut st := unsafe { &PoolState(st_in) }
	tid := sync.thread_id()
	st.tid_mtx.lock()
	st.worker_tids[worker_idx] = tid
	st.tid_mtx.unlock()
	st.start_sem.post()

	mut q := st.q.clone_handle() or {
		errors.destroy_error(err)
		st.tid_mtx.lock()
		st.worker_tids[worker_idx] = 0
		st.tid_mtx.unlock()
		return
	}
	defer {
		q.destroy()
		st.tid_mtx.lock()
		st.worker_tids[worker_idx] = 0
		st.tid_mtx.unlock()
	}

	mut pop_ctx := bctx.background()
	for {
		job := q.pop(mut pop_ctx) or {
			errors.destroy_error(err)
			break
		}
		if stdatomic.load_u64(&st.cancel_now) == 1 {
			stdatomic.add_u64(&st.discarded, 1)
			finish_batch_chunk(job.batch, true, false, 0, .internal)
			continue
		}
		stdatomic.add_u64(&st.active_count, 1)
		if job.kind == .work {
			job.work(mut st.ctx, job.user_data) or {
				errors.destroy_error(err)
				stdatomic.add_u64(&st.failed, 1)
				stdatomic.sub_u64(&st.active_count, 1)
				continue
			}
			stdatomic.add_u64(&st.completed, 1)
		} else {
			if job.batch != unsafe { nil } {
				mut bs := unsafe { &BatchState(job.batch) }
				job.chunk_work(mut bs.ctx, job.part, job.user_data) or {
					raw_code := errors.code_of(err)
					raw_cat := errors.category_of(err)
					errors.destroy_error(err)
					code := if raw_code == 0 { err_batch_failed } else { raw_code }
					cat := if raw_code == 0 { errors.Code.internal } else { raw_cat }
					stdatomic.add_u64(&st.failed, 1)
					finish_batch_chunk(job.batch, false, true, code, cat)
					stdatomic.sub_u64(&st.active_count, 1)
					continue
				}
			} else {
				job.chunk_work(mut st.ctx, job.part, job.user_data) or {
					raw_code := errors.code_of(err)
					raw_cat := errors.category_of(err)
					errors.destroy_error(err)
					code := if raw_code == 0 { err_batch_failed } else { raw_code }
					cat := if raw_code == 0 { errors.Code.internal } else { raw_cat }
					stdatomic.add_u64(&st.failed, 1)
					finish_batch_chunk(job.batch, false, true, code, cat)
					stdatomic.sub_u64(&st.active_count, 1)
					continue
				}
			}
			stdatomic.add_u64(&st.completed, 1)
			finish_batch_chunk(job.batch, false, false, 0, .internal)
		}
		stdatomic.sub_u64(&st.active_count, 1)
	}
}

// new_pool constructs a Pool without spawning any OS threads until start().
pub fn new_pool(cfg PoolConfig) !Pool {
	validate_pool_cfg(cfg)!
	if !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(u64)))
		|| !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(voidptr)))
		|| !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(bool))) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'worker_count exceeds array metadata capacity')
	}
	_ = memory.checked_mul_u64(u64(cfg.worker_count), u64(sizeof(voidptr))) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'worker_count overflow')
	}
	mut bg := bctx.background()
	ctx, cancel_h := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: cfg.max_callbacks
		max_children:  cfg.max_children
	}) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		return map_ctx_err(code)
	}
	q := queue.new_queue[PoolJob](queue.QueueConfig{
		capacity:    cfg.queue_capacity
		zero_on_pop: cfg.zero_on_pop
	}) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		mut c_h := cancel_h
		c_h.close()
		mut c_ctx := ctx
		c_ctx.destroy()
		if code == queue.err_overflow || code == queue.err_invalid_config {
			return errors.new_literal(err_invalid_config, .invalid_input, 'invalid queue configuration')
		}
		return errors.new_literal(err_invalid_config, .invalid_input, 'pool queue creation failed')
	}
	st := &PoolState{
		mtx:         sync.new_mutex()
		tid_mtx:     sync.new_mutex()
		start_sem:   sync.new_semaphore()
		cfg:         cfg
		ctx:         ctx
		cancel_h:    cancel_h
		q:           q
		worker_tids: []u64{len: cfg.worker_count, cap: cfg.worker_count}
		threads:     []thread{cap: cfg.worker_count}
		joined:      []bool{cap: cfg.worker_count}
		ref_count:   1
	}
	return Pool{
		state:    st
		is_owner: true
	}
}

// clone_handle increments the shared reference count and returns an independent Pool handle.
// Source handle must remain live during the call.
pub fn (p &Pool) clone_handle() !Pool {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pool')
	}
	mut st := unsafe { &PoolState(p.state) }
	st.mtx.lock()
	st.ref_count++
	st.mtx.unlock()
	return Pool{
		state:    st
		is_owner: false
	}
}

fn is_worker_thread_state(st_in &PoolState) bool {
	if st_in == unsafe { nil } {
		return false
	}
	tid := sync.thread_id()
	if tid == 0 {
		return false
	}
	mut st := unsafe { &PoolState(st_in) }
	st.tid_mtx.lock()
	mut found := false
	for wt in st.worker_tids {
		if wt == tid {
			found = true
			break
		}
	}
	st.tid_mtx.unlock()
	return found
}

// is_worker_thread reports whether the calling OS thread is a live worker of p.
pub fn (p &Pool) is_worker_thread() bool {
	return is_worker_thread_state(p.state)
}

// start spawns worker_count OS threads and waits for all workers to publish their TIDs.
pub fn (mut p Pool) start() ! {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pool')
	}
	mut st := p.state
	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'pool is closed')
	}
	if st.started {
		st.mtx.unlock()
		return errors.new_literal(err_already_started, .conflict, 'pool already started')
	}
	st.started = true
	st.running = true
	for i := 0; i < st.cfg.worker_count; i++ {
		st.threads << spawn pool_worker_entry(st, i)
		st.joined << false
	}
	st.mtx.unlock()

	for _ in 0 .. st.cfg.worker_count {
		st.start_sem.wait()
	}
}

// try_submit enqueues work without blocking; returns false if the bounded queue is full.
// Safe to call from inside pool worker threads.
pub fn (mut p Pool) try_submit(work WorkFn, user_data voidptr) !bool {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pool')
	}
	if work == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil work callback')
	}
	mut st := p.state
	st.mtx.lock()
	if !st.started {
		st.mtx.unlock()
		return errors.new_literal(err_not_started, .conflict, 'pool not started')
	}
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'pool is closed')
	}
	ok := st.q.try_push(PoolJob{
		kind:      .work
		work:      work
		user_data: user_data
	}) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		st.mtx.unlock()
		return map_queue_err(code)
	}
	if ok {
		stdatomic.add_u64(&st.submitted, 1)
	} else {
		stdatomic.add_u64(&st.rejected_full, 1)
	}
	st.mtx.unlock()
	return ok
}

// submit enqueues work, waiting cooperatively until space is available, pool closes,
// or ctx cancels / expires. Fails closed with err_nested_deadlock from a pool worker.
pub fn (mut p Pool) submit(mut ctx bctx.Context, work WorkFn, user_data voidptr) ! {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pool')
	}
	if p.is_worker_thread() {
		return errors.new_literal(err_nested_deadlock, .conflict, 'nested blocking submit from pool worker')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	if work == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil work callback')
	}
	mut st := p.state
	st.mtx.lock()
	if !st.started {
		st.mtx.unlock()
		return errors.new_literal(err_not_started, .conflict, 'pool not started')
	}
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'pool is closed')
	}
	st.mtx.unlock()

	st.q.push(mut ctx, PoolJob{
		kind:      .work
		work:      work
		user_data: user_data
	}) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		return map_queue_err(code)
	}
	stdatomic.add_u64(&st.submitted, 1)
}

// compute_partitions_into writes contiguous disjoint [start, end) partitions for total_len
// into out and returns the partition count. Fails atomically with err_buffer_too_small if out.len is insufficient.
pub fn compute_partitions_into(total_len int, chunk_size int, mut out []Partition) !int {
	if total_len < 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'total_len must be non-negative')
	}
	if chunk_size <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'chunk_size must be positive')
	}
	n := if total_len == 0 { 0 } else { (total_len - 1) / chunk_size + 1 }
	if out.len < n {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'partition buffer too small')
	}
	for i := 0; i < n; i++ {
		start := i * chunk_size
		rem := total_len - start
		end := if rem < chunk_size { start + rem } else { start + chunk_size }
		out[i] = Partition{
			index: i
			start: start
			end:   end
		}
	}
	return n
}

// for_each partitions [0, total_len) into disjoint chunks and executes work across pool workers,
// waiting for all admitted chunks to reach terminal accounting before returning.
pub fn (mut p Pool) for_each(mut ctx bctx.Context, opts BatchOptions, total_len int, work ChunkFn, user_data voidptr) ! {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pool')
	}
	if p.is_worker_thread() {
		return errors.new_literal(err_nested_deadlock, .conflict, 'nested blocking for_each from pool worker')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	validate_batch_opts(opts)!
	if total_len < 0 || work == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid for_each input')
	}
	mut st := p.state
	st.mtx.lock()
	if !st.started {
		st.mtx.unlock()
		return errors.new_literal(err_not_started, .conflict, 'pool not started')
	}
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'pool is closed')
	}
	st.mtx.unlock()

	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		return map_ctx_err(code)
	}
	if total_len == 0 {
		return
	}

	n_parts := (total_len - 1) / opts.chunk_size + 1

	batch_ctx, mut batch_cancel := bctx.with_cancel(mut ctx, bctx.ContextOptions{
		max_callbacks: opts.max_callbacks
		max_children:  opts.max_children
	}) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		return map_ctx_err(code)
	}
	mut bs := &BatchState{
		mtx:          sync.new_mutex()
		done_sem:     sync.new_semaphore()
		ctx:          batch_ctx
		cancel_h:     batch_cancel
		error_policy: opts.error_policy
		pending:      1
		ref_count:    1
	}

	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		release_batch_state(mut bs)
		return errors.new_literal(err_closed, .closed, 'pool is closed')
	}
	bs.next_active = st.active_batches_head
	bs.prev_active = unsafe { nil }
	if st.active_batches_head != unsafe { nil } {
		st.active_batches_head.prev_active = bs
	}
	st.active_batches_head = bs
	bs.in_active_list = true
	st.mtx.unlock()

	defer {
		st.mtx.lock()
		if bs.in_active_list {
			if bs.prev_active != unsafe { nil } {
				bs.prev_active.next_active = bs.next_active
			} else {
				st.active_batches_head = bs.next_active
			}
			if bs.next_active != unsafe { nil } {
				bs.next_active.prev_active = bs.prev_active
			}
			bs.next_active = unsafe { nil }
			bs.prev_active = unsafe { nil }
			bs.in_active_list = false
		}
		st.mtx.unlock()
		release_batch_state(mut bs)
	}

	mut submit_err_code := 0
	for i := 0; i < n_parts; i++ {
		if bs.ctx.is_done() {
			break
		}
		start := i * opts.chunk_size
		rem_len := total_len - start
		end := if rem_len < opts.chunk_size { start + rem_len } else { start + opts.chunk_size }
		part := Partition{
			index: i
			start: start
			end:   end
		}
		bs.mtx.lock()
		bs.pending++
		bs.mtx.unlock()
		st.q.push(mut bs.ctx, PoolJob{
			kind:       .chunk
			chunk_work: work
			part:       part
			user_data:  user_data
			batch:      bs
		}) or {
			code := errors.code_of(err)
			errors.destroy_error(err)
			bs.mtx.lock()
			bs.pending--
			bs.mtx.unlock()
			submit_err_code = code
			bs.cancel_h.cancel()
			break
		}
		stdatomic.add_u64(&st.submitted, 1)
	}

	bs.mtx.lock()
	bs.pending--
	if bs.pending == 0 {
		bs.done_sem.post()
	}
	bs.mtx.unlock()

	bs.done_sem.wait()
	bs.mtx.lock()
	bs.mtx.unlock()

	ctx_code := ctx.cause_code()
	if ctx_code != 0 {
		return map_ctx_err(ctx_code)
	}
	if bs.has_err {
		if opts.error_policy == .fail_fast {
			return errors.new_literal(bs.first_code, bs.first_cat, 'batch chunk failed')
		}
		return errors.new_literal(err_batch_failed, .internal, 'one or more batch chunks failed')
	}
	if submit_err_code != 0 {
		return map_queue_err(submit_err_code)
	}
	if bs.any_discarded {
		return errors.new_literal(err_closed, .closed, 'pool stopped before batch completed')
	}
}

struct MapBatchData[I, O] {
mut:
	in_ptr    &I          = unsafe { nil }
	out_ptr   &O          = unsafe { nil }
	map_fn    MapFn[I, O] = unsafe { nil }
	user_data voidptr
}

fn map_chunk_adapter[I, O](mut ctx bctx.Context, part Partition, user_data voidptr) ! {
	mut d := unsafe { &MapBatchData[I, O](user_data) }
	for i := part.start; i < part.end; i++ {
		if ctx.is_done() {
			return errors.new_literal(err_canceled, .canceled, 'map_into canceled')
		}
		elem := unsafe { d.in_ptr[i] }
		val := d.map_fn(mut ctx, elem, d.user_data)!
		unsafe {
			d.out_ptr[i] = val
		}
	}
}

// map_into applies map_fn across disjoint partitions of input into out in index-preserving order.
// Rejects length mismatch (err_length_mismatch) and overlapping input/out buffers (err_invalid_input).
pub fn map_into[I, O](mut p Pool, mut ctx bctx.Context, opts BatchOptions, input []I, mut out []O, map_fn MapFn[I, O], user_data voidptr) ! {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pool')
	}
	if p.is_worker_thread() {
		return errors.new_literal(err_nested_deadlock, .conflict, 'nested blocking map_into from pool worker')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	validate_batch_opts(opts)!
	if map_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil map function')
	}
	if input.len != out.len {
		return errors.new_literal(err_length_mismatch, .invalid_input, 'input and out lengths must match')
	}
	if input.len > 0 {
		in_start := u64(input.data)
		in_bytes := u64(input.len) * u64(sizeof(I))
		out_start := u64(out.data)
		out_bytes := u64(out.len) * u64(sizeof(O))
		if in_bytes > 0 && out_bytes > 0 {
			in_end := in_start + in_bytes
			out_end := out_start + out_bytes
			if in_start < out_end && out_start < in_end {
				return errors.new_literal(err_invalid_input, .invalid_input, 'overlapping input and out buffers')
			}
		}
	}
	mut mdata := &MapBatchData[I, O]{
		in_ptr:    unsafe { &I(input.data) }
		out_ptr:   unsafe { &O(out.data) }
		map_fn:    map_fn
		user_data: user_data
	}
	defer {
		unsafe { free(mdata) }
	}
	p.for_each(mut ctx, opts, input.len, map_chunk_adapter[I, O], voidptr(mdata))!
}

fn stop_pool_state(mut st PoolState, mode ShutdownMode) {
	st.mtx.lock()
	already_closed := st.closed
	st.closed = true
	st.running = false
	if mode == .cancel_now {
		stdatomic.store_u64(&st.cancel_now, 1)
	}
	if !already_closed {
		st.q.close()
	}
	n_threads := st.threads.len
	st.mtx.unlock()

	if mode == .cancel_now {
		st.cancel_h.cancel()
		st.mtx.lock()
		for st.active_batches_head != unsafe { nil } {
			mut b := st.active_batches_head
			st.active_batches_head = b.next_active
			if st.active_batches_head != unsafe { nil } {
				st.active_batches_head.prev_active = unsafe { nil }
			}
			b.next_active = unsafe { nil }
			b.prev_active = unsafe { nil }
			b.in_active_list = false
			stdatomic.add_u64(&b.ref_count, 1)
			st.mtx.unlock()
			b.cancel_h.cancel()
			release_batch_state(mut b)
			st.mtx.lock()
		}
		st.mtx.unlock()
	}
	if !is_worker_thread_state(st) {
		for i := 0; i < n_threads; i++ {
			if !st.joined[i] {
				st.threads[i].wait()
				st.joined[i] = true
			}
		}
	}
}

// stop shuts down p according to mode (.drain or .cancel_now) and joins all worker threads.
pub fn (mut p Pool) stop(mode ShutdownMode) ! {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pool')
	}
	if mode == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'unset shutdown mode')
	}
	if p.is_worker_thread() {
		return errors.new_literal(err_nested_deadlock, .conflict, 'nested stop from pool worker')
	}
	mut st := p.state
	st.mtx.lock()
	if !st.started {
		st.mtx.unlock()
		return errors.new_literal(err_not_started, .conflict, 'pool not started')
	}
	st.mtx.unlock()
	stop_pool_state(mut st, mode)
}

// stats returns a consistent snapshot of p's counters and state.
pub fn (p &Pool) stats() WorkerStats {
	if p.state == unsafe { nil } {
		return WorkerStats{}
	}
	mut st := unsafe { &PoolState(p.state) }
	st.mtx.lock()
	running := st.running
	closed := st.closed
	wcount := st.cfg.worker_count
	qcap := st.cfg.queue_capacity
	st.mtx.unlock()
	return WorkerStats{
		worker_count:   wcount
		queue_len:      st.q.len()
		queue_cap:      qcap
		active_workers: int(stdatomic.load_u64(&st.active_count))
		submitted:      stdatomic.load_u64(&st.submitted)
		completed:      stdatomic.load_u64(&st.completed)
		failed:         stdatomic.load_u64(&st.failed)
		discarded:      stdatomic.load_u64(&st.discarded)
		rejected_full:  stdatomic.load_u64(&st.rejected_full)
		running:        running
		closed:         closed
	}
}

// destroy releases p's handle reference, stopping and joining workers when the owning handle or last handle drops.
pub fn (mut p Pool) destroy() {
	if p.state == unsafe { nil } {
		return
	}
	is_owner := p.is_owner
	p.is_owner = false
	mut st := p.state
	p.state = unsafe { nil }
	if is_owner {
		st.mtx.lock()
		started := st.started
		st.mtx.unlock()
		if started && !is_worker_thread_state(st) {
			stop_pool_state(mut st, .cancel_now)
		}
	}
	st.mtx.lock()
	st.ref_count--
	rem := st.ref_count
	st.mtx.unlock()
	if rem > 0 {
		return
	}
	if st.started && !is_worker_thread_state(st) {
		stop_pool_state(mut st, .cancel_now)
	}
	st.q.destroy()
	st.cancel_h.close()
	st.ctx.destroy()
	st.start_sem.destroy()
	st.tid_mtx.destroy()
	st.mtx.destroy()
	unsafe {
		st.worker_tids.free()
		st.threads.free()
		st.joined.free()
		free(st.start_sem)
		free(st.tid_mtx)
		free(st.mtx)
		free(st)
	}
}
