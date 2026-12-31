// Module stealing provides a work-stealing execution backend for CPU-bound
// fork/join task graphs: lock-free Chase-Lev WorkDeque[T] / WorkStealer[T],
// Scheduler, WorkerLocal, and structured JoinGroup with helping wait.
module stealing

import tasks
import tasks.workers
import base.errors
import base.context as bctx
import collections.queue
import memory
import sync
import sync.stdatomic
import time

pub const err_invalid_config = 30201
pub const err_uninitialized = 30202
pub const err_full = 30203
pub const err_not_started = 30204
pub const err_already_started = 30205
pub const err_closed = 30206
pub const err_canceled = 30207
pub const err_deadline_exceeded = 30208
pub const err_limit_exceeded = 30209
pub const err_invalid_input = 30210
pub const err_group_failed = 30211
pub const err_invalid_context = 30212
pub const err_nested_deadlock = 30213
pub const err_context_callbacks_full = 30214

const free_empty_sentinel = u64(0xffff_ffff)

pub struct WorkDequeConfig {
pub:
	capacity     int
	max_stealers int
}

struct WorkDequeState[T] {
mut:
	cap           int
	mask          u64
	max_stealers  int
	total_slots   int
	ring          &u64 = unsafe { nil }
	slot_next     &u64 = unsafe { nil }
	slots         &T   = unsafe { nil }
	top           u64
	top_pad       [7]u64
	bottom        u64
	bottom_pad    [7]u64
	free_head     u64
	live_stealers u64
	ref_count     u64
}

// WorkDeque is a bounded, lock-free Chase-Lev deque (single-owner bottom, multi-stealer top).
pub struct WorkDeque[T] {
mut:
	state &WorkDequeState[T] = unsafe { nil }
}

// WorkStealer is a thread-safe FIFO stealer handle cloned from WorkDeque[T].
pub struct WorkStealer[T] {
mut:
	state &WorkDequeState[T] = unsafe { nil }
}

fn pop_free_slot[T](mut st WorkDequeState[T]) int {
	for {
		head := stdatomic.load_u64(&st.free_head)
		idx := head & free_empty_sentinel
		if idx == free_empty_sentinel {
			return -1
		}
		tag := head >> 32
		next_idx := stdatomic.load_u64(unsafe { &st.slot_next[idx] }) & free_empty_sentinel
		new_head := ((tag + 1) << 32) | next_idx
		if stdatomic.compare_and_swap_u64(&st.free_head, head, new_head) {
			return int(idx)
		}
	}
	return -1
}

fn push_free_slot[T](mut st WorkDequeState[T], idx int) {
	for {
		head := stdatomic.load_u64(&st.free_head)
		old_idx := head & free_empty_sentinel
		tag := head >> 32
		stdatomic.store_u64(unsafe { &st.slot_next[idx] }, old_idx)
		new_head := ((tag + 1) << 32) | u64(idx)
		if stdatomic.compare_and_swap_u64(&st.free_head, head, new_head) {
			return
		}
	}
}

fn destroy_work_deque_state[T](mut st WorkDequeState[T]) {
	unsafe {
		if st.ring != nil {
			free(st.ring)
			st.ring = nil
		}
		if st.slot_next != nil {
			free(st.slot_next)
			st.slot_next = nil
		}
		if st.slots != nil {
			free(st.slots)
			st.slots = nil
		}
		free(st)
	}
}

// new_work_deque constructs a bounded lock-free Chase-Lev WorkDeque[T].
pub fn new_work_deque[T](cfg WorkDequeConfig) !WorkDeque[T] {
	if cfg.capacity < 2 || !memory.is_power_of_two(u64(cfg.capacity)) || cfg.max_stealers < 1 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid work deque config')
	}
	total_u64 := memory.checked_add_u64(u64(cfg.capacity), u64(cfg.max_stealers)) or {
		unsafe { err.free() }
		return errors.new_literal(err_invalid_config, .invalid_input, 'work deque slot overflow')
	}
	if total_u64 >= free_empty_sentinel || total_u64 > u64(max_int) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'work deque slot count too large')
	}
	ring_bytes := memory.checked_mul_u64(u64(cfg.capacity), u64(sizeof(u64))) or {
		unsafe { err.free() }
		return errors.new_literal(err_invalid_config, .invalid_input, 'ring allocation overflow')
	}
	next_bytes := memory.checked_mul_u64(total_u64, u64(sizeof(u64))) or {
		unsafe { err.free() }
		return errors.new_literal(err_invalid_config, .invalid_input, 'slot_next allocation overflow')
	}
	slots_bytes := memory.checked_mul_u64(total_u64, u64(sizeof(T))) or {
		unsafe { err.free() }
		return errors.new_literal(err_invalid_config, .invalid_input, 'slots allocation overflow')
	}
	if ring_bytes > u64(max_int) || next_bytes > u64(max_int) || slots_bytes > u64(max_int) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'work deque allocation overflow')
	}
	ring_raw := unsafe { vcalloc(int(ring_bytes)) }
	next_raw := unsafe { vcalloc(int(next_bytes)) }
	slots_alloc := if slots_bytes == 0 { 1 } else { int(slots_bytes) }
	slots_raw := unsafe { vcalloc(slots_alloc) }
	if ring_raw == unsafe { nil } || next_raw == unsafe { nil } || slots_raw == unsafe { nil } {
		unsafe {
			if ring_raw != nil {
				free(ring_raw)
			}
			if next_raw != nil {
				free(next_raw)
			}
			if slots_raw != nil {
				free(slots_raw)
			}
		}
		return errors.new_literal(err_invalid_config, .invalid_input, 'work deque allocation failed')
	}
	total := int(total_u64)
	mut next_ptr := unsafe { &u64(next_raw) }
	for i := 0; i < total - 1; i++ {
		unsafe {
			next_ptr[i] = u64(i + 1)
		}
	}
	unsafe {
		next_ptr[total - 1] = free_empty_sentinel
	}
	st := &WorkDequeState[T]{
		cap:           cfg.capacity
		mask:          u64(cfg.capacity - 1)
		max_stealers:  cfg.max_stealers
		total_slots:   total
		ring:          unsafe { &u64(ring_raw) }
		slot_next:     next_ptr
		slots:         unsafe { &T(slots_raw) }
		top:           1
		bottom:        1
		free_head:     0
		live_stealers: 0
		ref_count:     1
	}
	return WorkDeque[T]{
		state: st
	}
}

// clone_stealer returns a thread-safe WorkStealer[T] handle up to max_stealers.
pub fn (d &WorkDeque[T]) clone_stealer() !WorkStealer[T] {
	if d.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized work deque')
	}
	mut st := unsafe { &WorkDequeState[T](d.state) }
	for {
		cur := stdatomic.load_u64(&st.live_stealers)
		if cur >= u64(st.max_stealers) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_stealers limit exceeded')
		}
		if stdatomic.compare_and_swap_u64(&st.live_stealers, cur, cur + 1) {
			break
		}
	}
	stdatomic.add_u64(&st.ref_count, 1)
	return WorkStealer[T]{
		state: st
	}
}

// try_push_bottom pushes value onto the bottom of d (owner-only, non-blocking).
// Returns false when full without mutating deque indices.
pub fn (mut d WorkDeque[T]) try_push_bottom(value T) !bool {
	if d.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized work deque')
	}
	mut st := d.state
	b := stdatomic.load_u64(&st.bottom)
	if b == max_u64 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'work deque index exhausted')
	}
	t := stdatomic.load_u64(&st.top)
	if b >= t && b - t >= u64(st.cap) {
		return false
	}
	s := pop_free_slot(mut st)
	if s < 0 {
		return false
	}
	unsafe {
		st.slots[s] = value
	}
	stdatomic.store_u64(unsafe { &st.ring[b & st.mask] }, u64(s))
	stdatomic.store_u64(&st.bottom, b + 1)
	return true
}

// pop_bottom pops the newest element from the bottom of d (owner-only LIFO).
pub fn (mut d WorkDeque[T]) pop_bottom() ?T {
	if d.state == unsafe { nil } {
		return none
	}
	mut st := d.state
	b := stdatomic.load_u64(&st.bottom) - 1
	stdatomic.store_u64(&st.bottom, b)
	t := stdatomic.load_u64(&st.top)
	if t > b {
		stdatomic.store_u64(&st.bottom, t)
		return none
	}
	s := stdatomic.load_u64(unsafe { &st.ring[b & st.mask] })
	if t == b {
		won := stdatomic.compare_and_swap_u64(&st.top, t, t + 1)
		stdatomic.store_u64(&st.bottom, b + 1)
		if !won {
			return none
		}
	}
	val := unsafe { st.slots[s] }
	push_free_slot(mut st, int(s))
	return val
}

fn steal_from_state[T](mut st WorkDequeState[T]) ?T {
	for {
		t := stdatomic.load_u64(&st.top)
		b := stdatomic.load_u64(&st.bottom)
		if t >= b {
			return none
		}
		s := stdatomic.load_u64(unsafe { &st.ring[t & st.mask] })
		if stdatomic.compare_and_swap_u64(&st.top, t, t + 1) {
			val := unsafe { st.slots[s] }
			push_free_slot(mut st, int(s))
			return val
		}
	}
	return none
}

fn steal_batch_from_state[T](mut st WorkDequeState[T], mut out []T, max_batch int) int {
	if out.len <= 0 || max_batch <= 0 {
		return 0
	}
	t0 := stdatomic.load_u64(&st.top)
	b0 := stdatomic.load_u64(&st.bottom)
	if t0 >= b0 {
		return 0
	}
	avail := b0 - t0
	mut target := avail / 2
	if target == 0 {
		target = 1
	}
	limit := if max_batch < out.len { u64(max_batch) } else { u64(out.len) }
	if target > limit {
		target = limit
	}
	mut count := 0
	for count < int(target) {
		if v := steal_from_state(mut st) {
			out[count] = v
			count++
		} else {
			break
		}
	}
	return count
}

// steal steals the oldest element from the top of d (thread-safe FIFO).
// Claims a temporary stealer slot up to max_stealers; use clone_stealer() for dedicated multi-thief stealing.
pub fn (mut d WorkDeque[T]) steal() ?T {
	if d.state == unsafe { nil } {
		return none
	}
	mut st := d.state
	if stdatomic.load_u64(&st.top) >= stdatomic.load_u64(&st.bottom) {
		return none
	}
	for {
		cur := stdatomic.load_u64(&st.live_stealers)
		if cur >= u64(st.max_stealers) {
			return none
		}
		if stdatomic.compare_and_swap_u64(&st.live_stealers, cur, cur + 1) {
			break
		}
	}
	defer {
		stdatomic.sub_u64(&st.live_stealers, 1)
	}
	return steal_from_state(mut st)
}

// steal_batch_into performs up to min(out.len, max_batch, max(1, avail / 2)) individually
// linearizable FIFO steals from the top of d into out[0..n], returning n.
// Concurrent thieves may interleave between individual steals without drops or duplicates.
// Fails closed on uninitialized deque, non-positive max_batch, or empty out buffer.
pub fn (mut d WorkDeque[T]) steal_batch_into(mut out []T, max_batch int) !int {
	if d.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized work deque')
	}
	if max_batch <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_batch must be positive')
	}
	if out.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'output buffer must be non-empty')
	}
	mut st := d.state
	if stdatomic.load_u64(&st.top) >= stdatomic.load_u64(&st.bottom) {
		return 0
	}
	for {
		cur := stdatomic.load_u64(&st.live_stealers)
		if cur >= u64(st.max_stealers) {
			return 0
		}
		if stdatomic.compare_and_swap_u64(&st.live_stealers, cur, cur + 1) {
			break
		}
	}
	defer {
		stdatomic.sub_u64(&st.live_stealers, 1)
	}
	return steal_batch_from_state(mut st, mut out, max_batch)
}

// len returns the approximate current number of elements in d.
pub fn (d &WorkDeque[T]) len() int {
	if d.state == unsafe { nil } {
		return 0
	}
	st := d.state
	b := stdatomic.load_u64(&st.bottom)
	t := stdatomic.load_u64(&st.top)
	return if b > t { int(b - t) } else { 0 }
}

// cap returns the fixed capacity of d.
pub fn (d &WorkDeque[T]) cap() int {
	if d.state == unsafe { nil } {
		return 0
	}
	return d.state.cap
}

// destroy releases d's reference to the shared WorkDequeState idempotently.
pub fn (mut d WorkDeque[T]) destroy() {
	if d.state == unsafe { nil } {
		return
	}
	mut st := d.state
	d.state = unsafe { nil }
	if stdatomic.sub_u64(&st.ref_count, 1) == 0 {
		destroy_work_deque_state(mut st)
	}
}

// steal steals the oldest element from the top of the associated WorkDeque (thread-safe FIFO).
pub fn (mut s WorkStealer[T]) steal() ?T {
	if s.state == unsafe { nil } {
		return none
	}
	return steal_from_state(mut s.state)
}

// steal_batch_into performs up to min(out.len, max_batch, max(1, avail / 2)) individually
// linearizable FIFO steals from the associated WorkDeque into out[0..n], returning n.
// Concurrent thieves may interleave between individual steals without drops or duplicates.
// Fails closed on uninitialized stealer, non-positive max_batch, or empty out buffer.
pub fn (mut s WorkStealer[T]) steal_batch_into(mut out []T, max_batch int) !int {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized work stealer')
	}
	if max_batch <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_batch must be positive')
	}
	if out.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'output buffer must be non-empty')
	}
	return steal_batch_from_state(mut s.state, mut out, max_batch)
}

// len returns the approximate current number of elements in the associated WorkDeque.
pub fn (s &WorkStealer[T]) len() int {
	if s.state == unsafe { nil } {
		return 0
	}
	st := s.state
	b := stdatomic.load_u64(&st.bottom)
	t := stdatomic.load_u64(&st.top)
	return if b > t { int(b - t) } else { 0 }
}

// cap returns the fixed capacity of the associated WorkDeque.
pub fn (s &WorkStealer[T]) cap() int {
	if s.state == unsafe { nil } {
		return 0
	}
	return s.state.cap
}

// destroy releases s's stealer slot and reference idempotently.
pub fn (mut s WorkStealer[T]) destroy() {
	if s.state == unsafe { nil } {
		return
	}
	mut st := s.state
	s.state = unsafe { nil }
	stdatomic.sub_u64(&st.live_stealers, 1)
	if stdatomic.sub_u64(&st.ref_count, 1) == 0 {
		destroy_work_deque_state(mut st)
	}
}

pub type StealWorkFn = fn (mut WorkerLocal, mut bctx.Context, voidptr) !

pub struct SchedulerConfig {
pub:
	worker_count          int
	deque_capacity        int
	global_queue_capacity int
	max_callbacks         int
	max_children          int
}

pub struct SchedulerStats {
pub:
	worker_count int
	submitted    u64
	executed     u64
	failed       u64
	discarded    u64
	local_pops   u64
	global_pops  u64
	steals       u64
	running      bool
	closed       bool
}

pub struct JoinGroupConfig {
pub:
	max_tasks     int
	error_policy  tasks.ErrorPolicy
	max_callbacks int
	max_children  int
}

struct StealTask {
	work      StealWorkFn = unsafe { nil }
	user_data voidptr
	group     &JoinGroupState = unsafe { nil }
	group_id  u64
}

const max_worker_group_depth = 64
const scheduler_steal_max_batch = 4

struct JoinGroupState {
mut:
	mtx             &sync.Mutex     = unsafe { nil }
	done_sem        &sync.Semaphore = unsafe { nil }
	sched           &SchedulerState = unsafe { nil }
	cfg             JoinGroupConfig
	ctx             bctx.Context
	cancel_h        bctx.Cancel
	group_id        u64
	ancestor_ids    [max_worker_group_depth]u64
	ancestor_len    int
	admitted        u64
	pending         u64
	has_first_error bool
	first_err_code  int
	first_err_cat   errors.Code
	any_discarded   bool
	ref_count       u64
	in_active_list  bool
	next_active     &JoinGroupState = unsafe { nil }
	prev_active     &JoinGroupState = unsafe { nil }
}

const stats_cache_line = 64

struct PaddedWorkerStats {
mut:
	submitted   u64
	executed    u64
	failed      u64
	discarded   u64
	local_pops  u64
	global_pops u64
	steals      u64
	pad         u64
}

struct SchedulerState {
mut:
	sched_id            u64
	mtx                 &sync.Mutex     = unsafe { nil }
	tid_mtx             &sync.Mutex     = unsafe { nil }
	start_sem           &sync.Semaphore = unsafe { nil }
	wake_sem            &sync.Semaphore = unsafe { nil }
	cfg                 SchedulerConfig
	ctx                 bctx.Context
	cancel_h            bctx.Cancel
	global_q            queue.Queue[StealTask]
	deques              []WorkDeque[StealTask]
	worker_tids         []u64
	worker_group_stacks [][]u64
	worker_group_depths []int
	worker_steal_cursor []int
	worker_locals       []WorkerLocal
	threads             []thread
	joined              []bool
	started             bool
	running             bool
	closed              bool
	started_flag        u64
	closed_flag         u64
	cancel_now          u64
	global_pending      u64
	sleeping_workers    u64
	wake_notified       u64
	ref_count           u64
	next_group_id       u64
	worker_stats_store  memory.AlignedBuffer[PaddedWorkerStats]
	worker_stats        &PaddedWorkerStats = unsafe { nil }
	// Flank the external counter because SchedulerState itself is not cache-line aligned.
	ext_submitted_before [7]u64
	ext_submitted        u64
	ext_submitted_after  [7]u64
	active_groups_head   &JoinGroupState = unsafe { nil }
}

// Scheduler is a ref-counted handle to a fixed-worker work-stealing runtime.
pub struct Scheduler {
mut:
	state    &SchedulerState = unsafe { nil }
	is_owner bool
}

// WorkerLocal is a callback-scoped, scheduler-bound owner-local LIFO push handle.
pub struct WorkerLocal {
mut:
	state           &SchedulerState = unsafe { nil }
	sched_id        u64
	worker_idx      int
	active_group_id u64
}

// JoinGroup is a structured fork/join group bound to a Scheduler.
pub struct JoinGroup {
mut:
	state &JoinGroupState = unsafe { nil }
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
		return errors.new_literal(err_closed, .closed, 'scheduler is closed')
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

fn validate_sched_cfg(cfg SchedulerConfig) ! {
	if cfg.worker_count <= 0 || cfg.deque_capacity < 2
		|| !memory.is_power_of_two(u64(cfg.deque_capacity)) || cfg.global_queue_capacity <= 0
		|| cfg.max_callbacks <= 0 || cfg.max_children <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid scheduler config')
	}
}

fn find_worker_index(st_in &SchedulerState) int {
	if st_in == unsafe { nil } {
		return -1
	}
	tid := sync.thread_id()
	if tid == 0 {
		return -1
	}
	mut st := unsafe { &SchedulerState(st_in) }
	st.tid_mtx.lock()
	mut found := -1
	for i, wt in st.worker_tids {
		if wt == tid {
			found = i
			break
		}
	}
	st.tid_mtx.unlock()
	return found
}

fn cancel_active_groups(mut st SchedulerState) {
	st.mtx.lock()
	for st.active_groups_head != unsafe { nil } {
		mut g := st.active_groups_head
		st.active_groups_head = g.next_active
		if st.active_groups_head != unsafe { nil } {
			st.active_groups_head.prev_active = unsafe { nil }
		}
		g.next_active = unsafe { nil }
		g.prev_active = unsafe { nil }
		g.in_active_list = false
		stdatomic.add_u64(&g.ref_count, 1)
		st.mtx.unlock()
		g.cancel_h.cancel()
		release_join_group_state(mut g)
		st.mtx.lock()
	}
	st.mtx.unlock()
}

fn stop_scheduler_state(mut st SchedulerState, mode workers.ShutdownMode) {
	st.mtx.lock()
	already_closed := st.closed
	st.closed = true
	st.running = false
	if mode == .cancel_now {
		stdatomic.store_u64(&st.cancel_now, 1)
	}
	if !already_closed {
		st.global_q.close()
	}
	// Publish closed_flag strictly AFTER global_q.close() so no concurrent submit/fork
	// can enqueue into global_q after workers observe closed_flag == 1 and exit.
	stdatomic.store_u64(&st.closed_flag, 1)
	n_threads := st.threads.len
	st.mtx.unlock()

	if mode == .cancel_now {
		st.cancel_h.cancel()
		cancel_active_groups(mut st)
	}
	for _ in 0 .. n_threads {
		st.wake_sem.post()
	}
	if find_worker_index(st) < 0 {
		for i := 0; i < n_threads; i++ {
			if !st.joined[i] {
				st.threads[i].wait()
				st.joined[i] = true
			}
		}
	}
}

fn release_scheduler_state(mut st SchedulerState) {
	if stdatomic.sub_u64(&st.ref_count, 1) > 0 {
		return
	}
	if st.started {
		stop_scheduler_state(mut st, .cancel_now)
	}
	for i := 0; i < st.deques.len; i++ {
		st.deques[i].destroy()
	}
	st.global_q.destroy()
	st.cancel_h.close()
	st.ctx.destroy()
	st.start_sem.destroy()
	st.wake_sem.destroy()
	st.tid_mtx.destroy()
	st.mtx.destroy()
	st.worker_stats_store.destroy()
	unsafe {
		for i := 0; i < st.worker_group_stacks.len; i++ {
			st.worker_group_stacks[i].free()
		}
		st.worker_group_stacks.free()
		st.worker_group_depths.free()
		st.worker_steal_cursor.free()
		st.worker_locals.free()
		st.deques.free()
		st.worker_tids.free()
		st.threads.free()
		st.joined.free()
		free(st.start_sem)
		free(st.wake_sem)
		free(st.tid_mtx)
		free(st.mtx)
		free(st)
	}
}

fn release_join_group_state(mut jg JoinGroupState) {
	if stdatomic.sub_u64(&jg.ref_count, 1) > 0 {
		return
	}
	mut sched := jg.sched
	jg.cancel_h.close()
	jg.ctx.destroy()
	jg.done_sem.destroy()
	jg.mtx.destroy()
	unsafe {
		free(jg.done_sem)
		free(jg.mtx)
		free(jg)
	}
	if sched != unsafe { nil } {
		release_scheduler_state(mut sched)
	}
}

fn finish_group_task(jg_in &JoinGroupState, discarded bool, failed bool, err_code int, err_cat errors.Code) {
	if jg_in == unsafe { nil } {
		return
	}
	mut jg := unsafe { &JoinGroupState(jg_in) }
	if discarded || failed {
		mut trigger_fail_fast := false
		jg.mtx.lock()
		if discarded {
			jg.any_discarded = true
		} else if failed {
			if !jg.has_first_error {
				jg.has_first_error = true
				jg.first_err_code = if err_code == 0 { err_group_failed } else { err_code }
				jg.first_err_cat = if err_code == 0 { errors.Code.internal } else { err_cat }
			}
			if jg.cfg.error_policy == .fail_fast {
				trigger_fail_fast = true
			}
		}
		jg.mtx.unlock()
		if trigger_fail_fast {
			jg.cancel_h.cancel()
		}
	}
	if stdatomic.sub_u64(&jg.pending, 1) == 0 {
		jg.done_sem.post()
	}
	release_join_group_state(mut jg)
}

fn wake_idle_worker(mut st SchedulerState) {
	if stdatomic.load_u64(&st.sleeping_workers) > 0
		&& stdatomic.compare_and_swap_u64(&st.wake_notified, 0, 1) {
		st.wake_sem.post()
	}
}

fn pop_or_steal_task(mut st SchedulerState, w_idx int) ?StealTask {
	ws := unsafe { &st.worker_stats[w_idx] }
	if task := st.deques[w_idx].pop_bottom() {
		stdatomic.add_u64(&ws.local_pops, 1)
		if st.cfg.worker_count > 1 && st.deques[w_idx].len() > 0 {
			wake_idle_worker(mut st)
		}
		return task
	}
	if stdatomic.load_u64(&st.global_pending) > 0 {
		val, ok := st.global_q.try_pop() or {
			unsafe { err.free() }
			StealTask{}, false
		}
		if ok {
			rem := stdatomic.sub_u64(&st.global_pending, 1)
			stdatomic.add_u64(&ws.global_pops, 1)
			if st.cfg.worker_count > 1 && rem > 0 {
				wake_idle_worker(mut st)
			}
			return val
		}
	}
	n := st.cfg.worker_count
	if n <= 1 {
		return none
	}
	start_off := st.worker_steal_cursor[w_idx] % (n - 1) + 1
	local_cap := st.deques[w_idx].cap()
	for i := 0; i < n - 1; i++ {
		off := (start_off - 1 + i) % (n - 1) + 1
		peer := (w_idx + off) % n
		mut peer_st := st.deques[peer].state
		if peer_st == unsafe { nil } {
			continue
		}
		t0 := stdatomic.load_u64(&peer_st.top)
		b0 := stdatomic.load_u64(&peer_st.bottom)
		if t0 >= b0 {
			continue
		}
		// Scheduler owns all per-worker deques with max_stealers == worker_count;
		// at most worker_count - 1 peers steal concurrently, so steal_from_state
		// directly preserves total_slots = cap + max_stealers with zero live_stealers CAS.
		if first := steal_from_state(mut peer_st) {
			st.worker_steal_cursor[w_idx] = (start_off + i) % (n - 1)
			mut stolen := u64(1)
			if stdatomic.load_u64(&st.cancel_now) == 0 {
				avail := b0 - t0
				mut want := avail / 2
				if want > u64(scheduler_steal_max_batch) {
					want = u64(scheduler_steal_max_batch)
				}
				// local deque was just observed empty; leave room strictly < local_cap.
				max_extra := if local_cap > 1 { u64(local_cap - 1) } else { u64(0) }
				mut extra_budget := if want > 1 { want - 1 } else { u64(0) }
				if extra_budget > max_extra {
					extra_budget = max_extra
				}
				for k := u64(0); k < extra_budget; k++ {
					if stdatomic.load_u64(&st.cancel_now) == 1 {
						break
					}
					if st.deques[w_idx].len() >= local_cap {
						break
					}
					if extra := steal_from_state(mut peer_st) {
						pushed := st.deques[w_idx].try_push_bottom(extra) or {
							unsafe { err.free() }
							false
						}
						if pushed {
							stolen++
						} else {
							// Defensive fallback: never drop an already-stolen task.
							stdatomic.add_u64(&st.global_pending, 1)
							g_ok := st.global_q.try_push(extra) or {
								unsafe { err.free() }
								false
							}
							if g_ok {
								stolen++
								wake_idle_worker(mut st)
							} else {
								stdatomic.sub_u64(&st.global_pending, 1)
								stdatomic.add_u64(&ws.steals, 2)
								run_steal_task(mut st, w_idx, extra)
								return first
							}
						}
					} else {
						break
					}
				}
			}
			stdatomic.add_u64(&ws.steals, 1)
			if stolen > 1 && n > 2 {
				wake_idle_worker(mut st)
			}
			return first
		}
	}
	return none
}

fn worker_in_group_stack(st &SchedulerState, w_idx int, group_id u64) bool {
	if st == unsafe { nil } || w_idx < 0 || group_id == 0 {
		return false
	}
	depth := st.worker_group_depths[w_idx]
	for i := 0; i < depth; i++ {
		if st.worker_group_stacks[w_idx][i] == group_id {
			return true
		}
	}
	return false
}

fn ensure_worker_group_stack_cap(mut st SchedulerState, w_idx int, needed_len int) {
	cur_len := st.worker_group_stacks[w_idx].len
	if needed_len <= cur_len {
		return
	}
	mut new_len := if cur_len > 0 { cur_len * 2 } else { max_worker_group_depth }
	if new_len < needed_len {
		new_len = needed_len
	}
	mut next := []u64{len: new_len, cap: new_len}
	depth := st.worker_group_depths[w_idx]
	for i := 0; i < depth; i++ {
		next[i] = st.worker_group_stacks[w_idx][i]
	}
	old := st.worker_group_stacks[w_idx]
	st.worker_group_stacks[w_idx] = next
	unsafe { old.free() }
}

fn run_steal_task(mut st SchedulerState, w_idx int, t StealTask) {
	ws := unsafe { &st.worker_stats[w_idx] }
	if stdatomic.load_u64(&st.cancel_now) == 1 {
		stdatomic.add_u64(&ws.discarded, 1)
		finish_group_task(t.group, true, false, 0, .internal)
		return
	}
	prev_depth := st.worker_group_depths[w_idx]
	mut needed_extra := 0
	if t.group != unsafe { nil } {
		jg_anc := unsafe { &JoinGroupState(t.group) }
		needed_extra += jg_anc.ancestor_len
	}
	if t.group_id != 0 {
		needed_extra++
	}
	if needed_extra > 0 {
		ensure_worker_group_stack_cap(mut st, w_idx, prev_depth + needed_extra)
	}
	if t.group != unsafe { nil } {
		jg_anc := unsafe { &JoinGroupState(t.group) }
		for ai := 0; ai < jg_anc.ancestor_len; ai++ {
			aid := jg_anc.ancestor_ids[ai]
			if !worker_in_group_stack(st, w_idx, aid) {
				d := st.worker_group_depths[w_idx]
				st.worker_group_stacks[w_idx][d] = aid
				st.worker_group_depths[w_idx] = d + 1
			}
		}
	}
	if t.group_id != 0 && !worker_in_group_stack(st, w_idx, t.group_id) {
		d := st.worker_group_depths[w_idx]
		st.worker_group_stacks[w_idx][d] = t.group_id
		st.worker_group_depths[w_idx] = d + 1
	}
	prev_gid := st.worker_locals[w_idx].active_group_id
	st.worker_locals[w_idx].active_group_id = t.group_id
	mut task_ok := false
	mut raw_code := 0
	mut raw_cat := errors.Code.internal
	if t.group != unsafe { nil } {
		mut jg := unsafe { &JoinGroupState(t.group) }
		if _ := t.work(mut st.worker_locals[w_idx], mut jg.ctx, t.user_data) {
			task_ok = true
		} else {
			raw_code = errors.code_of(err)
			raw_cat = errors.category_of(err)
			errors.destroy_error(err)
		}
	} else {
		if _ := t.work(mut st.worker_locals[w_idx], mut st.ctx, t.user_data) {
			task_ok = true
		} else {
			raw_code = errors.code_of(err)
			raw_cat = errors.category_of(err)
			errors.destroy_error(err)
		}
	}
	st.worker_locals[w_idx].active_group_id = prev_gid
	if task_ok {
		stdatomic.add_u64(&ws.executed, 1)
		st.worker_group_depths[w_idx] = prev_depth
		finish_group_task(t.group, false, false, 0, .internal)
	} else {
		code := if raw_code == 0 { err_group_failed } else { raw_code }
		cat := if raw_code == 0 { errors.Code.internal } else { raw_cat }
		stdatomic.add_u64(&ws.failed, 1)
		st.worker_group_depths[w_idx] = prev_depth
		finish_group_task(t.group, false, true, code, cat)
	}
}

fn scheduler_worker_entry(st_in &SchedulerState, w_idx int) {
	mut st := unsafe { &SchedulerState(st_in) }
	tid := sync.thread_id()
	st.tid_mtx.lock()
	st.worker_tids[w_idx] = tid
	st.tid_mtx.unlock()
	st.start_sem.post()

	defer {
		st.tid_mtx.lock()
		st.worker_tids[w_idx] = 0
		st.tid_mtx.unlock()
	}

	for {
		if task := pop_or_steal_task(mut st, w_idx) {
			run_steal_task(mut st, w_idx, task)
			continue
		}
		if stdatomic.load_u64(&st.closed_flag) == 1 {
			if task := pop_or_steal_task(mut st, w_idx) {
				run_steal_task(mut st, w_idx, task)
				continue
			}
			break
		}
		stdatomic.add_u64(&st.sleeping_workers, 1)
		if task := pop_or_steal_task(mut st, w_idx) {
			stdatomic.sub_u64(&st.sleeping_workers, 1)
			stdatomic.store_u64(&st.wake_notified, 0)
			run_steal_task(mut st, w_idx, task)
			continue
		}
		if stdatomic.load_u64(&st.closed_flag) == 1 {
			stdatomic.sub_u64(&st.sleeping_workers, 1)
			stdatomic.store_u64(&st.wake_notified, 0)
			continue
		}
		st.wake_sem.timed_wait(5 * time.millisecond)
		stdatomic.sub_u64(&st.sleeping_workers, 1)
		stdatomic.store_u64(&st.wake_notified, 0)
	}
}

// new_scheduler constructs a Scheduler without spawning any OS threads until start().
pub fn new_scheduler(cfg SchedulerConfig) !Scheduler {
	validate_sched_cfg(cfg)!
	if !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(u64)))
		|| !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(voidptr)))
		|| !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(bool)))
		|| !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(WorkDeque[StealTask])))
		|| !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(WorkerLocal)))
		|| !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof([]u64))) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'worker_count exceeds array metadata capacity')
	}
	_ = memory.checked_mul_u64(u64(cfg.worker_count), u64(sizeof(voidptr))) or {
		unsafe { err.free() }
		return errors.new_literal(err_invalid_config, .invalid_input, 'worker_count overflow')
	}
	// Both the stride and the base address must be aligned to isolate adjacent workers.
	mut stats_store := memory.aligned[PaddedWorkerStats](cfg.worker_count, stats_cache_line) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'worker stats allocation failed')
	}
	mut owns_stats := true
	defer {
		if owns_stats {
			stats_store.destroy()
		}
	}
	stats_addr := stats_store.address()!
	mut bg := bctx.background()
	ctx, cancel_h := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: cfg.max_callbacks
		max_children:  cfg.max_children
	}) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		return map_ctx_err(code)
	}
	mut global_q := queue.new_queue[StealTask](queue.QueueConfig{
		capacity: cfg.global_queue_capacity
	}) or {
		unsafe { err.free() }
		mut c_h := cancel_h
		c_h.close()
		mut c_ctx := ctx
		c_ctx.destroy()
		return errors.new_literal(err_invalid_config, .invalid_input, 'global queue creation failed')
	}
	max_stealers := if cfg.worker_count > 1 { cfg.worker_count } else { 1 }
	mut deques := []WorkDeque[StealTask]{cap: cfg.worker_count}
	for _ in 0 .. cfg.worker_count {
		dq := new_work_deque[StealTask](WorkDequeConfig{
			capacity:     cfg.deque_capacity
			max_stealers: max_stealers
		}) or {
			code := errors.code_of(err)
			unsafe { err.free() }
			for j := 0; j < deques.len; j++ {
				deques[j].destroy()
			}
			unsafe { deques.free() }
			global_q.destroy()
			mut c_h := cancel_h
			c_h.close()
			mut c_ctx := ctx
			c_ctx.destroy()
			return errors.new_literal(code, .invalid_input, 'worker deque creation failed')
		}
		deques << dq
	}
	mut group_stacks := [][]u64{cap: cfg.worker_count}
	for _ in 0 .. cfg.worker_count {
		group_stacks << []u64{len: max_worker_group_depth, cap: max_worker_group_depth}
	}
	mut st := &SchedulerState{
		sched_id:            0
		mtx:                 sync.new_mutex()
		tid_mtx:             sync.new_mutex()
		start_sem:           sync.new_semaphore()
		wake_sem:            sync.new_semaphore()
		cfg:                 cfg
		ctx:                 ctx
		cancel_h:            cancel_h
		global_q:            global_q
		deques:              deques
		worker_tids:         []u64{len: cfg.worker_count, cap: cfg.worker_count}
		worker_group_stacks: group_stacks
		worker_group_depths: []int{len: cfg.worker_count, cap: cfg.worker_count}
		worker_steal_cursor: []int{len: cfg.worker_count, cap: cfg.worker_count}
		worker_locals:       []WorkerLocal{len: cfg.worker_count, cap: cfg.worker_count}
		threads:             []thread{cap: cfg.worker_count}
		joined:              []bool{cap: cfg.worker_count}
		worker_stats_store:  stats_store
		worker_stats:        unsafe { &PaddedWorkerStats(voidptr(stats_addr)) }
		ref_count:           1
	}
	owns_stats = false
	st.sched_id = u64(voidptr(st))
	for i := 0; i < cfg.worker_count; i++ {
		st.worker_locals[i] = WorkerLocal{
			state:      st
			sched_id:   st.sched_id
			worker_idx: i
		}
	}
	return Scheduler{
		state:    st
		is_owner: true
	}
}

// clone_handle increments the shared reference count and returns an independent Scheduler handle.
pub fn (s &Scheduler) clone_handle() !Scheduler {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scheduler')
	}
	mut st := unsafe { &SchedulerState(s.state) }
	stdatomic.add_u64(&st.ref_count, 1)
	return Scheduler{
		state:    st
		is_owner: false
	}
}

// start spawns worker_count OS threads and waits for all workers to publish their TIDs.
pub fn (mut s Scheduler) start() ! {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scheduler')
	}
	mut st := s.state
	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'scheduler is closed')
	}
	if st.started {
		st.mtx.unlock()
		return errors.new_literal(err_already_started, .conflict, 'scheduler already started')
	}
	st.started = true
	st.running = true
	stdatomic.store_u64(&st.started_flag, 1)
	for i := 0; i < st.cfg.worker_count; i++ {
		st.threads << spawn scheduler_worker_entry(st, i)
		st.joined << false
	}
	st.mtx.unlock()

	for _ in 0 .. st.cfg.worker_count {
		st.start_sem.wait()
	}
}

// try_submit enqueues work to the global queue without blocking; returns false if full.
pub fn (mut s Scheduler) try_submit(work StealWorkFn, user_data voidptr) !bool {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scheduler')
	}
	if work == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil work callback')
	}
	mut st := s.state
	st.mtx.lock()
	if !st.started {
		st.mtx.unlock()
		return errors.new_literal(err_not_started, .conflict, 'scheduler not started')
	}
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'scheduler is closed')
	}
	stdatomic.add_u64(&st.global_pending, 1)
	ok := st.global_q.try_push(StealTask{
		work:      work
		user_data: user_data
	}) or {
		stdatomic.sub_u64(&st.global_pending, 1)
		code := errors.code_of(err)
		unsafe { err.free() }
		st.mtx.unlock()
		return map_queue_err(code)
	}
	if ok {
		stdatomic.add_u64(&st.ext_submitted, 1)
		wake_idle_worker(mut st)
	} else {
		stdatomic.sub_u64(&st.global_pending, 1)
	}
	st.mtx.unlock()
	return ok
}

// submit enqueues work to the global queue, waiting cooperatively until space is available
// or ctx cancels. Fails closed with err_nested_deadlock from a scheduler worker.
pub fn (mut s Scheduler) submit(mut ctx bctx.Context, work StealWorkFn, user_data voidptr) ! {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scheduler')
	}
	if find_worker_index(s.state) >= 0 {
		return errors.new_literal(err_nested_deadlock, .conflict, 'nested blocking submit from scheduler worker')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	if work == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil work callback')
	}
	mut st := s.state
	st.mtx.lock()
	if !st.started {
		st.mtx.unlock()
		return errors.new_literal(err_not_started, .conflict, 'scheduler not started')
	}
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'scheduler is closed')
	}
	st.mtx.unlock()

	stdatomic.add_u64(&st.global_pending, 1)
	st.global_q.push(mut ctx, StealTask{
		work:      work
		user_data: user_data
	}) or {
		stdatomic.sub_u64(&st.global_pending, 1)
		code := errors.code_of(err)
		unsafe { err.free() }
		return map_queue_err(code)
	}
	stdatomic.add_u64(&st.ext_submitted, 1)
	wake_idle_worker(mut st)
}

// new_join_group creates a structured JoinGroup bound to s and derived from parent.
pub fn (mut s Scheduler) new_join_group(mut parent bctx.Context, cfg JoinGroupConfig) !JoinGroup {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scheduler')
	}
	if !parent.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized parent context')
	}
	if cfg.max_tasks <= 0 || cfg.error_policy == .unset || cfg.max_callbacks <= 0
		|| cfg.max_children <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid join group config')
	}
	mut st := s.state
	creator_w := find_worker_index(st)
	if creator_w >= 0 && st.worker_group_depths[creator_w] >= max_worker_group_depth {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'join group nesting depth exceeded')
	}
	ctx, cancel_h := bctx.with_cancel(mut parent, bctx.ContextOptions{
		max_callbacks: cfg.max_callbacks
		max_children:  cfg.max_children
	}) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		return map_ctx_err(code)
	}
	mut jg := &JoinGroupState{
		mtx:       sync.new_mutex()
		done_sem:  sync.new_semaphore()
		sched:     st
		cfg:       cfg
		ctx:       ctx
		cancel_h:  cancel_h
		group_id:  stdatomic.add_u64(&st.next_group_id, 1)
		ref_count: 1
	}
	stdatomic.add_u64(&st.ref_count, 1)
	if creator_w >= 0 {
		cdepth := st.worker_group_depths[creator_w]
		for i := 0; i < cdepth; i++ {
			jg.ancestor_ids[i] = st.worker_group_stacks[creator_w][i]
		}
		jg.ancestor_len = cdepth
	}
	st.mtx.lock()
	already_cancel := stdatomic.load_u64(&st.cancel_now) == 1
	if !already_cancel {
		jg.next_active = st.active_groups_head
		jg.prev_active = unsafe { nil }
		if st.active_groups_head != unsafe { nil } {
			st.active_groups_head.prev_active = jg
		}
		st.active_groups_head = jg
		jg.in_active_list = true
	}
	st.mtx.unlock()
	if already_cancel {
		jg.cancel_h.cancel()
	}
	return JoinGroup{
		state: jg
	}
}

// stop shuts down s according to mode (.drain or .cancel_now) and joins all worker threads.
pub fn (mut s Scheduler) stop(mode workers.ShutdownMode) ! {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scheduler')
	}
	if mode == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'unset shutdown mode')
	}
	if find_worker_index(s.state) >= 0 {
		return errors.new_literal(err_nested_deadlock, .conflict, 'nested stop from scheduler worker')
	}
	mut st := s.state
	st.mtx.lock()
	if !st.started {
		st.mtx.unlock()
		return errors.new_literal(err_not_started, .conflict, 'scheduler not started')
	}
	st.mtx.unlock()
	stop_scheduler_state(mut st, mode)
}

// stats samples cumulative counters and state; totals are exact at quiescence.
pub fn (s &Scheduler) stats() SchedulerStats {
	if s.state == unsafe { nil } {
		return SchedulerStats{}
	}
	mut st := unsafe { &SchedulerState(s.state) }
	st.mtx.lock()
	running := st.running
	closed := st.closed
	wcount := st.cfg.worker_count
	st.mtx.unlock()
	mut submitted := stdatomic.load_u64(&st.ext_submitted)
	mut executed := u64(0)
	mut failed := u64(0)
	mut discarded := u64(0)
	mut local_pops := u64(0)
	mut global_pops := u64(0)
	mut steals := u64(0)
	for i in 0 .. wcount {
		ws := unsafe { &st.worker_stats[i] }
		submitted += stdatomic.load_u64(&ws.submitted)
		executed += stdatomic.load_u64(&ws.executed)
		failed += stdatomic.load_u64(&ws.failed)
		discarded += stdatomic.load_u64(&ws.discarded)
		local_pops += stdatomic.load_u64(&ws.local_pops)
		global_pops += stdatomic.load_u64(&ws.global_pops)
		steals += stdatomic.load_u64(&ws.steals)
	}
	return SchedulerStats{
		worker_count: wcount
		submitted:    submitted
		executed:     executed
		failed:       failed
		discarded:    discarded
		local_pops:   local_pops
		global_pops:  global_pops
		steals:       steals
		running:      running
		closed:       closed
	}
}

// destroy releases s's handle reference, stopping and joining workers when the owning handle or last handle drops.
pub fn (mut s Scheduler) destroy() {
	if s.state == unsafe { nil } {
		return
	}
	is_owner := s.is_owner
	s.is_owner = false
	mut st := s.state
	s.state = unsafe { nil }
	if is_owner {
		st.mtx.lock()
		started := st.started
		st.mtx.unlock()
		if started && find_worker_index(st) < 0 {
			stop_scheduler_state(mut st, .cancel_now)
		}
	}
	release_scheduler_state(mut st)
}

// push pushes work onto the worker's local WorkDeque in LIFO order, failing with err_full if full.
pub fn (mut l WorkerLocal) push(work StealWorkFn, user_data voidptr) ! {
	if l.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized worker local')
	}
	if work == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil work callback')
	}
	mut st := l.state
	if stdatomic.load_u64(&st.cancel_now) == 1 {
		return errors.new_literal(err_closed, .closed, 'scheduler is closed')
	}
	pushed := st.deques[l.worker_idx].try_push_bottom(StealTask{
		work:      work
		user_data: user_data
	})!
	if !pushed {
		return errors.new_literal(err_full, .limit_exceeded, 'worker local deque is full')
	}
	stdatomic.add_u64(unsafe { &st.worker_stats[l.worker_idx].submitted }, 1)
	wake_idle_worker(mut st)
}

// worker_index returns the zero-based worker index of l (or -1 if uninitialized).
pub fn (l &WorkerLocal) worker_index() int {
	if l.state == unsafe { nil } {
		return -1
	}
	return l.worker_idx
}

// local_len returns the approximate number of queued items in l's local deque.
pub fn (l &WorkerLocal) local_len() int {
	if l.state == unsafe { nil } {
		return 0
	}
	return l.state.deques[l.worker_idx].len()
}

fn (mut jg JoinGroup) fork_impl(use_local bool, mut local WorkerLocal, work StealWorkFn, user_data voidptr) ! {
	if jg.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized join group')
	}
	if work == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil work callback')
	}
	mut jg_st := jg.state
	mut st := jg_st.sched
	if use_local {
		if local.state == unsafe { nil } || local.sched_id != st.sched_id {
			return errors.new_literal(err_invalid_input, .invalid_input, 'worker local belongs to another scheduler')
		}
	}
	if stdatomic.load_u64(&st.started_flag) == 0 {
		return errors.new_literal(err_not_started, .conflict, 'scheduler not started')
	}
	if stdatomic.load_u64(&st.closed_flag) == 1 {
		return errors.new_literal(err_closed, .closed, 'scheduler is closed')
	}

	max_t := u64(jg_st.cfg.max_tasks)
	for {
		cur := stdatomic.load_u64(&jg_st.admitted)
		if cur >= max_t {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'join group max_tasks exceeded')
		}
		if stdatomic.compare_and_swap_u64(&jg_st.admitted, cur, cur + 1) {
			break
		}
	}
	stdatomic.add_u64(&jg_st.pending, 1)
	stdatomic.add_u64(&jg_st.ref_count, 1)

	task := StealTask{
		work:      work
		user_data: user_data
		group:     jg_st
		group_id:  jg_st.group_id
	}

	mut enqueued := false
	mut enqueue_err_code := 0
	if use_local {
		pushed := st.deques[local.worker_idx].try_push_bottom(task) or {
			unsafe { err.free() }
			false
		}
		if pushed {
			enqueued = true
		}
	}
	if !enqueued {
		mut reserved_global := true
		stdatomic.add_u64(&st.global_pending, 1)
		ok := st.global_q.try_push(task) or {
			stdatomic.sub_u64(&st.global_pending, 1)
			reserved_global = false
			code := errors.code_of(err)
			unsafe { err.free() }
			enqueue_err_code = if code == queue.err_closed { err_closed } else { err_full }
			false
		}
		if ok {
			enqueued = true
		} else {
			if reserved_global {
				stdatomic.sub_u64(&st.global_pending, 1)
			}
			if enqueue_err_code == 0 {
				enqueue_err_code = err_full
			}
		}
	}

	if !enqueued {
		stdatomic.sub_u64(&jg_st.admitted, 1)
		if stdatomic.sub_u64(&jg_st.pending, 1) == 0 {
			jg_st.done_sem.post()
		}
		stdatomic.sub_u64(&jg_st.ref_count, 1)
		if enqueue_err_code == err_closed {
			return errors.new_literal(err_closed, .closed, 'scheduler is closed')
		}
		return errors.new_literal(err_full, .limit_exceeded, 'scheduler queues are full')
	}

	if use_local {
		stdatomic.add_u64(unsafe { &st.worker_stats[local.worker_idx].submitted }, 1)
	} else {
		stdatomic.add_u64(&st.ext_submitted, 1)
	}
	wake_idle_worker(mut st)
}

// fork admits work into jg via the scheduler's global queue.
pub fn (mut jg JoinGroup) fork(work StealWorkFn, user_data voidptr) ! {
	mut dummy := WorkerLocal{}
	jg.fork_impl(false, mut dummy, work, user_data)!
}

// fork_local admits work into jg via local's owner deque (falling back to global queue if full).
pub fn (mut jg JoinGroup) fork_local(mut local WorkerLocal, work StealWorkFn, user_data voidptr) ! {
	jg.fork_impl(true, mut local, work, user_data)!
}

fn jg_cancel_cb(_ int, user_data voidptr) {
	if user_data == unsafe { nil } {
		return
	}
	mut jg := unsafe { &JoinGroupState(user_data) }
	if jg.ctx.cause_code() == 0 {
		jg.cancel_h.cancel()
	}
}

fn wait_for_group_quiescence(mut jg_st JoinGroupState, w_idx int, mut wait_ctx bctx.Context) {
	mut st := jg_st.sched
	mut canceled_by_ctx := false
	if w_idx >= 0 {
		for {
			if stdatomic.load_u64(&jg_st.pending) == 0 {
				return
			}
			if !canceled_by_ctx && wait_ctx.is_initialized() && wait_ctx.cause_code() != 0 {
				canceled_by_ctx = true
				jg_st.cancel_h.cancel()
			}
			if task := pop_or_steal_task(mut st, w_idx) {
				run_steal_task(mut st, w_idx, task)
			} else {
				time.sleep(200 * time.microsecond)
			}
		}
	} else {
		for {
			if stdatomic.load_u64(&jg_st.pending) == 0 {
				return
			}
			if !canceled_by_ctx && wait_ctx.is_initialized() {
				if wait_ctx.cause_code() != 0 {
					canceled_by_ctx = true
					jg_st.cancel_h.cancel()
					continue
				}
				if dur := wait_ctx.remaining() {
					if dur <= 0 {
						canceled_by_ctx = true
						jg_st.cancel_h.cancel()
						continue
					}
					slice := if dur < 20 * time.millisecond { dur } else { 20 * time.millisecond }
					jg_st.done_sem.timed_wait(slice)
					continue
				}
			}
			jg_st.done_sem.wait()
		}
	}
}

// wait blocks until all tasks forked in jg reach terminal accounting (helping on worker threads).
// Rejects waiting on any ancestor group in the worker's active stack with err_nested_deadlock.
pub fn (mut jg JoinGroup) wait(mut ctx bctx.Context) ! {
	if jg.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized join group')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	mut jg_st := jg.state
	mut st := jg_st.sched
	w_idx := find_worker_index(st)
	if w_idx >= 0 && worker_in_group_stack(st, w_idx, jg_st.group_id) {
		return errors.new_literal(err_nested_deadlock, .conflict, 'task cannot wait on ancestor join group')
	}

	ctx.check() or {
		code := errors.code_of(err)
		unsafe { err.free() }
		jg_st.cancel_h.cancel()
		wait_for_group_quiescence(mut jg_st, w_idx, mut ctx)
		return map_ctx_err(code)
	}

	mut reg := ctx.on_cancel(jg_cancel_cb, voidptr(jg_st)) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		jg_st.cancel_h.cancel()
		wait_for_group_quiescence(mut jg_st, w_idx, mut ctx)
		if code == bctx.err_limit_exceeded {
			return errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context callback capacity exceeded')
		}
		return map_ctx_err(code)
	}

	wait_for_group_quiescence(mut jg_st, w_idx, mut ctx)
	reg.close()

	ctx_code := ctx.cause_code()
	if ctx_code != 0 {
		return map_ctx_err(ctx_code)
	}
	jg_st.mtx.lock()
	has_err := jg_st.has_first_error
	err_code := jg_st.first_err_code
	err_cat := jg_st.first_err_cat
	discarded := jg_st.any_discarded
	jg_st.mtx.unlock()
	if has_err {
		if jg_st.cfg.error_policy == .fail_fast {
			return errors.new_literal(err_code, err_cat, 'join group task failed')
		}
		return errors.new_literal(err_group_failed, .internal, 'one or more join group tasks failed')
	}
	if discarded {
		return errors.new_literal(err_closed, .closed, 'scheduler stopped before join group completed')
	}
}

// cancel cooperatively cancels jg's child context (thread-safe while jg is live).
pub fn (mut jg JoinGroup) cancel() {
	if jg.state == unsafe { nil } {
		return
	}
	jg.state.cancel_h.cancel()
}

// destroy cancels jg, waits for all admitted tasks to reach terminal accounting,
// and releases jg's resources idempotently.
pub fn (mut jg JoinGroup) destroy() {
	if jg.state == unsafe { nil } {
		return
	}
	w_idx := find_worker_index(jg.state.sched)
	if w_idx >= 0 && worker_in_group_stack(jg.state.sched, w_idx, jg.state.group_id) {
		return
	}
	mut jg_st := jg.state
	jg.state = unsafe { nil }
	jg_st.cancel_h.cancel()
	mut bg := bctx.background()
	wait_for_group_quiescence(mut jg_st, w_idx, mut bg)
	mut st := jg_st.sched
	st.mtx.lock()
	if jg_st.in_active_list {
		if jg_st.prev_active != unsafe { nil } {
			jg_st.prev_active.next_active = jg_st.next_active
		} else {
			st.active_groups_head = jg_st.next_active
		}
		if jg_st.next_active != unsafe { nil } {
			jg_st.next_active.prev_active = jg_st.prev_active
		}
		jg_st.next_active = unsafe { nil }
		jg_st.prev_active = unsafe { nil }
		jg_st.in_active_list = false
	}
	st.mtx.unlock()
	release_join_group_state(mut jg_st)
}
