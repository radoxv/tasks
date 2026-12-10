// Module schedule provides a monotonic hashed timing-wheel scheduler
// (WheelScheduler) with generational JobId cancellation and explicit periodic
// overrun/failure policies, plus a strict 5-field civil cron Schedule with
// explicit TimezoneSpec and DstPolicy.
// Runtime dependencies: collections.slots, memory, base.errors, base.context,
// base.clock, sync, sync.stdatomic, time.
module schedule

import collections.slots as _
import memory
import base.errors
import base.context as bctx
import base.clock
import sync
import sync.stdatomic
import time

// Local stable error codes for module schedule (30600..30699).
pub const err_invalid_config = 30601
pub const err_uninitialized = 30602
pub const err_closed = 30603
pub const err_canceled = 30604
pub const err_deadline_exceeded = 30605
pub const err_limit_exceeded = 30606
pub const err_invalid_job_id = 30607
pub const err_scheduler_mismatch = 30608
pub const err_overflow = 30609
pub const err_invalid_schedule = 30610
pub const err_invalid_input = 30611
pub const err_no_next_run = 30612
pub const err_invalid_context = 30613

pub enum OverrunPolicy {
	unset
	fixed_delay
	fixed_rate_coalesce
	fixed_rate_catchup
}

pub enum JobFailurePolicy {
	unset
	continue_periodic
	cancel_periodic
}

pub enum CancelOutcome {
	unset
	canceled
	already_fired
	already_canceled
	in_progress
	stale
}

pub enum DstPolicy {
	unset
	fixed_offset
	skip_nonexistent_and_first_ambiguous
	shift_forward_and_first_ambiguous
}

pub type JobFn = fn (mut bctx.Context, voidptr) !

pub struct WheelSchedulerConfig {
pub:
	max_jobs    int
	wheel_slots int
	tick_ns     u64
	max_catchup int
	clock       bctx.MonotonicClockRef
}

pub struct TickReport {
pub:
	fired        int
	failed       int
	missed_runs  u64
	has_next_due bool
	next_due_ns  u64
}

pub struct SchedulerStats {
pub:
	active_jobs        int
	max_jobs           int
	total_scheduled    u64
	total_fired        u64
	total_failed       u64
	total_canceled     u64
	total_missed_runs  u64
	current_wheel_tick u64
}

pub struct DstTransition {
pub:
	utc_epoch_sec      i64
	old_offset_minutes int
	new_offset_minutes int
}

pub struct TimezoneSpec {
pub:
	offset_minutes int
	dst_policy     DstPolicy
	transitions    []DstTransition
}

// JobId is an opaque generational handle to a job scheduled in a WheelScheduler.
pub struct JobId {
	scheduler_id u64
	slot         u32
	generation   u32
}

// is_valid reports whether id has a non-zero scheduler_id and generation.
pub fn (id JobId) is_valid() bool {
	return id.scheduler_id != 0 && id.generation != 0
}

// equals reports whether id and other have identical scheduler_id, slot, and generation.
pub fn (id JobId) equals(other JobId) bool {
	return id.scheduler_id == other.scheduler_id && id.slot == other.slot
		&& id.generation == other.generation
}

struct SchedulerIdCounter {
mut:
	next u64 = 1
}

const scheduler_id_counter = SchedulerIdCounter{}

fn next_scheduler_id() !u64 {
	ptr := unsafe { &u64(&scheduler_id_counter.next) }
	for {
		cur := stdatomic.load_u64(ptr)
		if cur == max_u64 {
			return errors.new_literal(err_overflow, .invalid_input, 'scheduler id overflow')
		}
		if stdatomic.compare_and_swap_u64(ptr, cur, cur + 1) {
			return cur
		}
	}
	return 0
}

enum JobSlotState {
	free
	pending
	executing
	retired
}

struct WheelJobSlot {
mut:
	state            JobSlotState
	generation       u32
	tomb_gen         u32
	tomb_outcome     CancelOutcome
	is_periodic      bool
	period_ns        u64
	overrun_policy   OverrunPolicy
	failure_policy   JobFailurePolicy
	due_ns           u64
	due_tick         u64
	seq              u64
	cb               JobFn = unsafe { nil }
	user_data        voidptr
	cancel_requested bool
	in_bucket        bool
	bucket_idx       int
	prev_slot        int
	next_slot        int
}

struct DueItem {
	slot_idx int
	gen      u32
	due_ns   u64
	seq      u64
}

struct RunWaiter {
mut:
	sem &sync.Semaphore = unsafe { nil }
}

fn run_until_cancel_cb(_ int, user_data voidptr) {
	if user_data == unsafe { nil } {
		return
	}
	mut w := unsafe { &RunWaiter(user_data) }
	if w.sem != unsafe { nil } {
		w.sem.post()
	}
}

struct WheelSchedulerState {
mut:
	mtx                &sync.Mutex = unsafe { nil }
	scheduler_id       u64
	cfg                WheelSchedulerConfig
	start_ns           u64
	current_wheel_tick u64
	next_seq           u64
	closed             bool
	destroy_pending    bool
	active_jobs        int
	free_len           int
	total_scheduled    u64
	total_fired        u64
	total_failed       u64
	total_canceled     u64
	total_missed_runs  u64
	active_ticks       int
	active_runners     int
	driver_tid         u64
	quiesce_waiters    int
	quiesce_sem        &sync.Semaphore = unsafe { nil }
	slots              memory.Buffer[WheelJobSlot]
	free_stack         memory.Buffer[u32]
	buckets            memory.Buffer[int]
	due_scratch        memory.Buffer[DueItem]
	active_waiter      &RunWaiter = unsafe { nil }
}

// WheelScheduler is a thread-safe, monotonic hashed timing-wheel job scheduler.
// new_wheel_scheduler spawns 0 hidden threads. Single-owner destroy() is idempotent.
pub struct WheelScheduler {
mut:
	state &WheelSchedulerState = unsafe { nil }
}

fn checked_add_u64(a u64, b u64) !u64 {
	if a > max_u64 - b {
		return errors.new_literal(err_overflow, .invalid_input, 'u64 timestamp overflow')
	}
	return a + b
}

fn checked_mul_u64(a u64, b u64) !u64 {
	if a == 0 || b == 0 {
		return 0
	}
	if a > max_u64 / b {
		return errors.new_literal(err_overflow, .invalid_input, 'u64 multiplication overflow')
	}
	return a * b
}

fn compute_tick(start_ns u64, tick_ns u64, ts_ns u64) u64 {
	if ts_ns <= start_ns {
		return 0
	}
	return (ts_ns - start_ns) / tick_ns
}

fn link_into_bucket(mut st WheelSchedulerState, slot_idx int, due_ns u64) {
	tick := compute_tick(st.start_ns, st.cfg.tick_ns, due_ns)
	b_idx := int(tick % u64(st.cfg.wheel_slots))
	head := st.buckets.at(b_idx) or {
		errors.destroy_error(err)
		return
	}
	mut s := st.slots.at(slot_idx) or {
		errors.destroy_error(err)
		return
	}
	s.due_ns = due_ns
	s.due_tick = tick
	s.in_bucket = true
	s.bucket_idx = b_idx
	s.prev_slot = -1
	s.next_slot = head
	st.slots.set(slot_idx, s) or { errors.destroy_error(err) }
	if head != -1 {
		mut h_slot := st.slots.at(head) or {
			errors.destroy_error(err)
			return
		}
		h_slot.prev_slot = slot_idx
		st.slots.set(head, h_slot) or { errors.destroy_error(err) }
	}
	st.buckets.set(b_idx, slot_idx) or { errors.destroy_error(err) }
}

fn unlink_from_bucket(mut st WheelSchedulerState, slot_idx int) {
	mut s := st.slots.at(slot_idx) or {
		errors.destroy_error(err)
		return
	}
	if !s.in_bucket {
		return
	}
	prev := s.prev_slot
	next := s.next_slot
	b_idx := s.bucket_idx
	if prev != -1 {
		mut p_slot := st.slots.at(prev) or {
			errors.destroy_error(err)
			return
		}
		p_slot.next_slot = next
		st.slots.set(prev, p_slot) or { errors.destroy_error(err) }
	} else {
		st.buckets.set(b_idx, next) or { errors.destroy_error(err) }
	}
	if next != -1 {
		mut n_slot := st.slots.at(next) or {
			errors.destroy_error(err)
			return
		}
		n_slot.prev_slot = prev
		st.slots.set(next, n_slot) or { errors.destroy_error(err) }
	}
	s.in_bucket = false
	s.bucket_idx = -1
	s.prev_slot = -1
	s.next_slot = -1
	st.slots.set(slot_idx, s) or { errors.destroy_error(err) }
}

fn free_job_slot(mut st WheelSchedulerState, slot_idx int, gen u32, outcome CancelOutcome) {
	mut s := st.slots.at(slot_idx) or {
		errors.destroy_error(err)
		return
	}
	s.tomb_gen = gen
	s.tomb_outcome = outcome
	s.is_periodic = false
	s.cb = unsafe { nil }
	s.user_data = unsafe { nil }
	s.cancel_requested = false
	if gen == max_u32 {
		s.state = .retired
	} else {
		s.state = .free
		s.generation = gen + 1
		st.free_stack.set(st.free_len, u32(slot_idx)) or { errors.destroy_error(err) }
		st.free_len++
	}
	st.slots.set(slot_idx, s) or { errors.destroy_error(err) }
	st.active_jobs--
}

// new_wheel_scheduler constructs a WheelScheduler without spawning background threads.
pub fn new_wheel_scheduler(cfg WheelSchedulerConfig) !WheelScheduler {
	if cfg.max_jobs < 1 || i64(cfg.max_jobs) > i64(max_i32) || cfg.wheel_slots < 2
		|| i64(cfg.wheel_slots) > i64(max_i32) || cfg.tick_ns == 0 || cfg.max_catchup < 1
		|| !cfg.clock.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid wheel scheduler config')
	}
	sid := next_scheduler_id()!
	mut slots_buf := memory.buffer[WheelJobSlot](cfg.max_jobs) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'scheduler slots allocation failed')
	}
	mut free_buf := memory.buffer[u32](cfg.max_jobs) or {
		errors.destroy_error(err)
		slots_buf.destroy()
		return errors.new_literal(err_invalid_config, .invalid_input, 'scheduler free stack allocation failed')
	}
	mut buckets_buf := memory.buffer[int](cfg.wheel_slots) or {
		errors.destroy_error(err)
		free_buf.destroy()
		slots_buf.destroy()
		return errors.new_literal(err_invalid_config, .invalid_input, 'scheduler buckets allocation failed')
	}
	mut due_buf := memory.buffer[DueItem](cfg.max_jobs) or {
		errors.destroy_error(err)
		buckets_buf.destroy()
		free_buf.destroy()
		slots_buf.destroy()
		return errors.new_literal(err_invalid_config, .invalid_input, 'scheduler due buffer allocation failed')
	}
	for i in 0 .. cfg.max_jobs {
		slots_buf.set(i, WheelJobSlot{
			state:      .free
			generation: 1
			bucket_idx: -1
			prev_slot:  -1
			next_slot:  -1
		}) or {
			errors.destroy_error(err)
			due_buf.destroy()
			buckets_buf.destroy()
			free_buf.destroy()
			slots_buf.destroy()
			return errors.new_literal(err_invalid_config, .invalid_input, 'slot init failed')
		}
		free_buf.set(i, u32(cfg.max_jobs - 1 - i)) or {
			errors.destroy_error(err)
			due_buf.destroy()
			buckets_buf.destroy()
			free_buf.destroy()
			slots_buf.destroy()
			return errors.new_literal(err_invalid_config, .invalid_input, 'free stack init failed')
		}
	}
	for b in 0 .. cfg.wheel_slots {
		buckets_buf.set(b, -1) or {
			errors.destroy_error(err)
			due_buf.destroy()
			buckets_buf.destroy()
			free_buf.destroy()
			slots_buf.destroy()
			return errors.new_literal(err_invalid_config, .invalid_input, 'bucket init failed')
		}
	}
	start_ns := cfg.clock.now_ns()
	mtx := sync.new_mutex()
	quiesce_sem := sync.new_semaphore()
	st := &WheelSchedulerState{
		mtx:          mtx
		quiesce_sem:  quiesce_sem
		scheduler_id: sid
		cfg:          cfg
		start_ns:     start_ns
		next_seq:     1
		free_len:     cfg.max_jobs
		slots:        slots_buf
		free_stack:   free_buf
		buckets:      buckets_buf
		due_scratch:  due_buf
	}
	return WheelScheduler{
		state: st
	}
}

// after schedules a one-shot job to fire after delay_ns monotonic nanoseconds.
pub fn (mut s WheelScheduler) after(delay_ns u64, cb JobFn, user_data voidptr) !JobId {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized wheel scheduler')
	}
	if cb == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil job callback')
	}
	mut st := s.state
	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'scheduler is closed')
	}
	now_ns := st.cfg.clock.now_ns()
	due_ns := checked_add_u64(now_ns, delay_ns) or {
		st.mtx.unlock()
		return err
	}
	if st.free_len == 0 {
		st.mtx.unlock()
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_jobs limit reached')
	}
	slot_idx := int(st.free_stack.at(st.free_len - 1) or {
		st.mtx.unlock()
		return err
	})
	mut slot := st.slots.at(slot_idx) or {
		st.mtx.unlock()
		return err
	}
	st.free_len--
	seq := st.next_seq
	st.next_seq++
	slot.tomb_gen = 0
	slot.tomb_outcome = .unset
	slot.state = .pending
	slot.is_periodic = false
	slot.period_ns = 0
	slot.overrun_policy = .unset
	slot.failure_policy = .unset
	slot.seq = seq
	slot.cb = cb
	slot.user_data = user_data
	slot.cancel_requested = false
	st.slots.set(slot_idx, slot) or {
		st.mtx.unlock()
		return err
	}
	link_into_bucket(mut st, slot_idx, due_ns)
	st.active_jobs++
	st.total_scheduled++
	id := JobId{
		scheduler_id: st.scheduler_id
		slot:         u32(slot_idx)
		generation:   slot.generation
	}
	st.mtx.unlock()
	return id
}

// every schedules a periodic job with explicit OverrunPolicy and JobFailurePolicy.
pub fn (mut s WheelScheduler) every(period_ns u64, policy OverrunPolicy, on_fail JobFailurePolicy, cb JobFn, user_data voidptr) !JobId {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized wheel scheduler')
	}
	if period_ns == 0 || policy == .unset || on_fail == .unset || cb == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid periodic job arguments')
	}
	mut st := s.state
	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'scheduler is closed')
	}
	now_ns := st.cfg.clock.now_ns()
	due_ns := checked_add_u64(now_ns, period_ns) or {
		st.mtx.unlock()
		return err
	}
	if st.free_len == 0 {
		st.mtx.unlock()
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_jobs limit reached')
	}
	slot_idx := int(st.free_stack.at(st.free_len - 1) or {
		st.mtx.unlock()
		return err
	})
	mut slot := st.slots.at(slot_idx) or {
		st.mtx.unlock()
		return err
	}
	st.free_len--
	seq := st.next_seq
	st.next_seq++
	slot.tomb_gen = 0
	slot.tomb_outcome = .unset
	slot.state = .pending
	slot.is_periodic = true
	slot.period_ns = period_ns
	slot.overrun_policy = policy
	slot.failure_policy = on_fail
	slot.seq = seq
	slot.cb = cb
	slot.user_data = user_data
	slot.cancel_requested = false
	st.slots.set(slot_idx, slot) or {
		st.mtx.unlock()
		return err
	}
	link_into_bucket(mut st, slot_idx, due_ns)
	st.active_jobs++
	st.total_scheduled++
	id := JobId{
		scheduler_id: st.scheduler_id
		slot:         u32(slot_idx)
		generation:   slot.generation
	}
	st.mtx.unlock()
	return id
}

// cancel cancels a scheduled job by generational JobId, returning explicit CancelOutcome.
pub fn (mut s WheelScheduler) cancel(id JobId) !CancelOutcome {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized wheel scheduler')
	}
	if !id.is_valid() {
		return errors.new_literal(err_invalid_job_id, .invalid_input, 'invalid job id')
	}
	mut st := s.state
	st.mtx.lock()
	if id.scheduler_id != st.scheduler_id {
		st.mtx.unlock()
		return errors.new_literal(err_scheduler_mismatch, .conflict, 'job id belongs to a different scheduler')
	}
	if u64(id.slot) >= u64(st.cfg.max_jobs) {
		st.mtx.unlock()
		return errors.new_literal(err_invalid_job_id, .invalid_input, 'job slot out of range')
	}
	idx := int(id.slot)
	mut slot := st.slots.at(idx) or {
		st.mtx.unlock()
		return err
	}
	if slot.state == .pending && slot.generation == id.generation {
		unlink_from_bucket(mut st, idx)
		free_job_slot(mut st, idx, id.generation, .already_canceled)
		st.total_canceled++
		st.mtx.unlock()
		return .canceled
	}
	if slot.state == .executing && slot.generation == id.generation {
		slot.cancel_requested = true
		st.slots.set(idx, slot) or {
			st.mtx.unlock()
			return err
		}
		st.mtx.unlock()
		return .in_progress
	}
	if slot.tomb_gen == id.generation && slot.tomb_outcome != .unset {
		out := slot.tomb_outcome
		st.mtx.unlock()
		return out
	}
	st.mtx.unlock()
	return .stale
}

fn map_ctx_err_for_sched(code int) IError {
	if code == bctx.err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'scheduler operation canceled')
	}
	if code == bctx.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'scheduler deadline exceeded')
	}
	return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
}

fn sort_due_items(mut buf memory.Buffer[DueItem], count int) {
	// Insertion sort on pre-allocated due_scratch (0 heap allocs).
	for i := 1; i < count; i++ {
		key := buf.at(i) or {
			errors.destroy_error(err)
			return
		}
		mut j := i - 1
		for j >= 0 {
			cur := buf.at(j) or {
				errors.destroy_error(err)
				break
			}
			if cur.due_ns > key.due_ns || (cur.due_ns == key.due_ns && cur.seq > key.seq) {
				buf.set(j + 1, cur) or { errors.destroy_error(err) }
				j--
			} else {
				break
			}
		}
		buf.set(j + 1, key) or { errors.destroy_error(err) }
	}
}

fn compute_next_due_locked(st &WheelSchedulerState) (bool, u64) {
	mut has_next := false
	mut min_due := u64(0)
	for i in 0 .. st.cfg.max_jobs {
		s := st.slots.at(i) or {
			errors.destroy_error(err)
			continue
		}
		if s.state == .pending {
			if !has_next || s.due_ns < min_due {
				has_next = true
				min_due = s.due_ns
			}
		}
	}
	return has_next, min_due
}

fn free_scheduler_state(mut st WheelSchedulerState) {
	st.slots.destroy()
	st.free_stack.destroy()
	st.buckets.destroy()
	st.due_scratch.destroy()
	if st.quiesce_sem != unsafe { nil } {
		st.quiesce_sem.destroy()
	}
	st.mtx.destroy()
	unsafe {
		if st.quiesce_sem != nil {
			free(st.quiesce_sem)
		}
		free(st.mtx)
		free(st)
	}
}

// tick advances the timing wheel up to clock.now_ns() and fires all due jobs in deterministic (due_ns, seq) order.
pub fn (mut s WheelScheduler) tick(mut ctx bctx.Context) !TickReport {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized wheel scheduler')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		return map_ctx_err_for_sched(code)
	}
	tid := sync.thread_id()
	mut st := s.state
	st.mtx.lock()
	if st.active_ticks > 0 || (st.active_runners > 0 && st.driver_tid != tid) {
		st.mtx.unlock()
		return errors.new_literal(err_invalid_input, .invalid_input, 'concurrent scheduler driver not allowed')
	}
	st.active_ticks++
	prev_driver_tid := st.driver_tid
	st.driver_tid = tid
	defer {
		st.mtx.lock()
		st.active_ticks--
		st.driver_tid = prev_driver_tid
		if st.active_ticks == 0 && st.active_runners == 0 {
			if st.quiesce_waiters > 0 {
				st.quiesce_sem.post()
				st.mtx.unlock()
			} else if st.destroy_pending {
				st.mtx.unlock()
				free_scheduler_state(mut st)
			} else {
				st.mtx.unlock()
			}
		} else {
			st.mtx.unlock()
		}
	}

	now_ns := st.cfg.clock.now_ns()
	target_tick := compute_tick(st.start_ns, st.cfg.tick_ns, now_ns)
	start_tick := st.current_wheel_tick
	diff := if target_tick >= start_tick { target_tick - start_tick } else { u64(0) }
	buckets_to_scan := if diff >= u64(st.cfg.wheel_slots) {
		st.cfg.wheel_slots
	} else {
		int(diff) + 1
	}
	mut due_count := 0
	for k in 0 .. buckets_to_scan {
		b_idx := int((start_tick + u64(k)) % u64(st.cfg.wheel_slots))
		mut cur := st.buckets.at(b_idx) or {
			errors.destroy_error(err)
			-1
		}
		for cur != -1 {
			slot := st.slots.at(cur) or {
				errors.destroy_error(err)
				break
			}
			next_s := slot.next_slot
			if slot.state == .pending && slot.due_ns <= now_ns {
				st.due_scratch.set(due_count, DueItem{
					slot_idx: cur
					gen:      slot.generation
					due_ns:   slot.due_ns
					seq:      slot.seq
				}) or { errors.destroy_error(err) }
				due_count++
			}
			cur = next_s
		}
	}
	if due_count > 1 {
		sort_due_items(mut st.due_scratch, due_count)
	}
	st.mtx.unlock()

	mut fired := 0
	mut failed := 0
	mut missed_runs := u64(0)

	for i in 0 .. due_count {
		ctx_code := ctx.cause_code()
		if ctx_code != 0 {
			return map_ctx_err_for_sched(ctx_code)
		}
		item := st.due_scratch.at(i) or {
			errors.destroy_error(err)
			continue
		}
		st.mtx.lock()
		if st.destroy_pending {
			st.mtx.unlock()
			break
		}
		mut slot := st.slots.at(item.slot_idx) or {
			errors.destroy_error(err)
			st.mtx.unlock()
			continue
		}
		if slot.state != .pending || slot.generation != item.gen {
			st.mtx.unlock()
			continue
		}
		unlink_from_bucket(mut st, item.slot_idx)
		slot = st.slots.at(item.slot_idx) or {
			errors.destroy_error(err)
			st.mtx.unlock()
			continue
		}
		slot.state = .executing
		slot.cancel_requested = false
		st.slots.set(item.slot_idx, slot) or { errors.destroy_error(err) }
		cb := slot.cb
		user_data := slot.user_data
		is_periodic := slot.is_periodic
		period_ns := slot.period_ns
		overrun_policy := slot.overrun_policy
		failure_policy := slot.failure_policy
		mut cur_due := slot.due_ns
		st.mtx.unlock()

		if !is_periodic {
			mut job_failed := false
			cb(mut ctx, user_data) or {
				errors.destroy_error(err)
				job_failed = true
			}
			st.mtx.lock()
			fired++
			st.total_fired++
			if job_failed {
				failed++
				st.total_failed++
			}
			latest := st.slots.at(item.slot_idx) or {
				errors.destroy_error(err)
				st.mtx.unlock()
				continue
			}
			outcome := if latest.cancel_requested {
				CancelOutcome.already_canceled
			} else {
				CancelOutcome.already_fired
			}
			free_job_slot(mut st, item.slot_idx, item.gen, outcome)
			st.mtx.unlock()
			continue
		}

		// Periodic job execution according to OverrunPolicy.
		if overrun_policy == .fixed_delay {
			mut job_failed := false
			cb(mut ctx, user_data) or {
				errors.destroy_error(err)
				job_failed = true
			}
			st.mtx.lock()
			fired++
			st.total_fired++
			if job_failed {
				failed++
				st.total_failed++
			}
			latest := st.slots.at(item.slot_idx) or {
				errors.destroy_error(err)
				st.mtx.unlock()
				continue
			}
			should_stop := latest.cancel_requested || (job_failed && failure_policy == .cancel_periodic)
				|| st.closed
			if should_stop {
				outcome := if latest.cancel_requested {
					CancelOutcome.already_canceled
				} else {
					CancelOutcome.already_fired
				}
				free_job_slot(mut st, item.slot_idx, item.gen, outcome)
			} else {
				finish_ns := st.cfg.clock.now_ns()
				next_due := checked_add_u64(finish_ns, period_ns) or {
					free_job_slot(mut st, item.slot_idx, item.gen, .already_fired)
					st.mtx.unlock()
					return err
				}
				mut s_up := latest
				s_up.state = .pending
				s_up.cancel_requested = false
				st.slots.set(item.slot_idx, s_up) or { errors.destroy_error(err) }
				link_into_bucket(mut st, item.slot_idx, next_due)
			}
			st.mtx.unlock()
		} else if overrun_policy == .fixed_rate_coalesce {
			mut job_failed := false
			cb(mut ctx, user_data) or {
				errors.destroy_error(err)
				job_failed = true
			}
			st.mtx.lock()
			fired++
			st.total_fired++
			if job_failed {
				failed++
				st.total_failed++
			}
			now2 := st.cfg.clock.now_ns()
			skipped := if now2 >= cur_due { (now2 - cur_due) / period_ns } else { u64(0) }
			missed_runs += skipped
			st.total_missed_runs += skipped
			latest := st.slots.at(item.slot_idx) or {
				errors.destroy_error(err)
				st.mtx.unlock()
				continue
			}
			should_stop := latest.cancel_requested || (job_failed && failure_policy == .cancel_periodic)
				|| st.closed
			if should_stop {
				outcome := if latest.cancel_requested {
					CancelOutcome.already_canceled
				} else {
					CancelOutcome.already_fired
				}
				free_job_slot(mut st, item.slot_idx, item.gen, outcome)
			} else {
				if skipped == max_u64 {
					free_job_slot(mut st, item.slot_idx, item.gen, .already_fired)
					st.mtx.unlock()
					return errors.new_literal(err_overflow, .invalid_input, 'u64 timestamp overflow')
				}
				adv := checked_mul_u64(skipped + 1, period_ns) or {
					free_job_slot(mut st, item.slot_idx, item.gen, .already_fired)
					st.mtx.unlock()
					return err
				}
				next_due := checked_add_u64(cur_due, adv) or {
					free_job_slot(mut st, item.slot_idx, item.gen, .already_fired)
					st.mtx.unlock()
					return err
				}
				mut s_up := latest
				s_up.state = .pending
				s_up.cancel_requested = false
				st.slots.set(item.slot_idx, s_up) or { errors.destroy_error(err) }
				link_into_bucket(mut st, item.slot_idx, next_due)
			}
			st.mtx.unlock()
		} else {
			// .fixed_rate_catchup
			mut catchup_fires := 0
			mut stopped := false
			for catchup_fires < st.cfg.max_catchup && cur_due <= now_ns {
				if ctx.cause_code() != 0 {
					break
				}
				mut job_failed := false
				cb(mut ctx, user_data) or {
					errors.destroy_error(err)
					job_failed = true
				}
				catchup_fires++
				st.mtx.lock()
				fired++
				st.total_fired++
				if job_failed {
					failed++
					st.total_failed++
				}
				latest := st.slots.at(item.slot_idx) or {
					errors.destroy_error(err)
					stopped = true
					st.mtx.unlock()
					break
				}
				should_stop := latest.cancel_requested
					|| (job_failed && failure_policy == .cancel_periodic) || st.closed
				if should_stop {
					outcome := if latest.cancel_requested {
						CancelOutcome.already_canceled
					} else {
						CancelOutcome.already_fired
					}
					free_job_slot(mut st, item.slot_idx, item.gen, outcome)
					stopped = true
					st.mtx.unlock()
					break
				}
				cur_due = checked_add_u64(cur_due, period_ns) or {
					free_job_slot(mut st, item.slot_idx, item.gen, .already_fired)
					st.mtx.unlock()
					return err
				}
				st.mtx.unlock()
			}
			if !stopped {
				st.mtx.lock()
				latest := st.slots.at(item.slot_idx) or {
					errors.destroy_error(err)
					st.mtx.unlock()
					continue
				}
				if latest.state != .executing || latest.generation != item.gen {
					st.mtx.unlock()
					continue
				}
				if latest.cancel_requested || st.closed {
					outcome := if latest.cancel_requested {
						CancelOutcome.already_canceled
					} else {
						CancelOutcome.already_fired
					}
					free_job_slot(mut st, item.slot_idx, item.gen, outcome)
					st.mtx.unlock()
					continue
				}
				now2 := st.cfg.clock.now_ns()
				if cur_due <= now2 {
					q := (now2 - cur_due) / period_ns
					if q == max_u64 {
						free_job_slot(mut st, item.slot_idx, item.gen, .already_fired)
						st.mtx.unlock()
						return errors.new_literal(err_overflow, .invalid_input, 'u64 timestamp overflow')
					}
					surplus := q + 1
					missed_runs += surplus
					st.total_missed_runs += surplus
					adv := checked_mul_u64(surplus, period_ns) or {
						free_job_slot(mut st, item.slot_idx, item.gen, .already_fired)
						st.mtx.unlock()
						return err
					}
					cur_due = checked_add_u64(cur_due, adv) or {
						free_job_slot(mut st, item.slot_idx, item.gen, .already_fired)
						st.mtx.unlock()
						return err
					}
				}
				mut s_up := latest
				s_up.state = .pending
				s_up.cancel_requested = false
				st.slots.set(item.slot_idx, s_up) or { errors.destroy_error(err) }
				link_into_bucket(mut st, item.slot_idx, cur_due)
				st.mtx.unlock()
			}
		}
	}

	st.mtx.lock()
	if target_tick > st.current_wheel_tick {
		st.current_wheel_tick = target_tick
	}
	has_next, next_due := compute_next_due_locked(st)
	st.mtx.unlock()
	return TickReport{
		fired:        fired
		failed:       failed
		missed_runs:  missed_runs
		has_next_due: has_next
		next_due_ns:  next_due
	}
}

// next_due_ns returns the earliest pending job due timestamp, or none if no jobs are pending.
pub fn (s &WheelScheduler) next_due_ns() ?u64 {
	if s.state == unsafe { nil } {
		return none
	}
	mut st := unsafe { &WheelSchedulerState(s.state) }
	st.mtx.lock()
	has_next, next_due := compute_next_due_locked(st)
	st.mtx.unlock()
	if !has_next {
		return none
	}
	return next_due
}

// run_until polls tick() at poll_step until close() is called (returns none) or ctx ends (returns err_canceled/err_deadline_exceeded).
pub fn (mut s WheelScheduler) run_until(mut ctx bctx.Context, poll_step time.Duration) ! {
	if s.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized wheel scheduler')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	if poll_step <= 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'poll_step must be positive')
	}
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		return map_ctx_err_for_sched(code)
	}

	tid := sync.thread_id()
	mut st := s.state
	mut sem := sync.new_semaphore()
	mut w := &RunWaiter{
		sem: sem
	}
	mut reg := ctx.on_cancel(run_until_cancel_cb, voidptr(w)) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		sem.destroy()
		unsafe {
			free(sem)
			free(w)
		}
		return map_ctx_err_for_sched(code)
	}

	st.mtx.lock()
	if st.active_runners > 0 || st.active_ticks > 0 {
		st.mtx.unlock()
		reg.close()
		sem.destroy()
		unsafe {
			free(sem)
			free(w)
		}
		return errors.new_literal(err_invalid_input, .invalid_input, 'concurrent scheduler driver not allowed')
	}
	if st.closed {
		st.mtx.unlock()
		reg.close()
		sem.destroy()
		unsafe {
			free(sem)
			free(w)
		}
		return
	}
	st.active_runners++
	st.driver_tid = tid
	st.active_waiter = w
	st.mtx.unlock()

	mut out_code := 0
	for {
		ctx_code := ctx.cause_code()
		if ctx_code != 0 {
			out_code = ctx_code
			break
		}
		st.mtx.lock()
		is_closed := st.closed
		st.mtx.unlock()
		if is_closed {
			break
		}
		s.tick(mut ctx) or {
			err_c := errors.code_of(err)
			errors.destroy_error(err)
			out_code = err_c
			break
		}
		st.mtx.lock()
		is_closed2 := st.closed
		st.mtx.unlock()
		if is_closed2 {
			break
		}
		if rem := ctx.remaining() {
			if rem <= 0 {
				continue
			}
			slice := if rem < poll_step { rem } else { poll_step }
			w.sem.timed_wait(i64(slice))
		} else {
			w.sem.timed_wait(i64(poll_step))
		}
	}

	reg.close()
	sem.destroy()
	unsafe {
		free(sem)
		free(w)
	}

	st.mtx.lock()
	if st.active_waiter == w {
		st.active_waiter = unsafe { nil }
	}
	st.active_runners--
	st.driver_tid = 0
	if st.active_ticks == 0 && st.active_runners == 0 {
		if st.quiesce_waiters > 0 {
			st.quiesce_sem.post()
		} else if st.destroy_pending {
			st.mtx.unlock()
			free_scheduler_state(mut st)
			if out_code != 0 {
				if out_code == err_canceled || out_code == bctx.err_canceled {
					return errors.new_literal(err_canceled, .canceled, 'scheduler run_until canceled')
				}
				if out_code == err_deadline_exceeded || out_code == bctx.err_deadline_exceeded {
					return errors.new_literal(err_deadline_exceeded, .timeout, 'scheduler run_until deadline exceeded')
				}
				return errors.new_literal(out_code, .invalid_input, 'scheduler run_until failed')
			}
			return
		}
	}
	st.mtx.unlock()

	if out_code != 0 {
		if out_code == err_canceled || out_code == bctx.err_canceled {
			return errors.new_literal(err_canceled, .canceled, 'scheduler run_until canceled')
		}
		if out_code == err_deadline_exceeded || out_code == bctx.err_deadline_exceeded {
			return errors.new_literal(err_deadline_exceeded, .timeout, 'scheduler run_until deadline exceeded')
		}
		return errors.new_literal(out_code, .invalid_input, 'scheduler run_until failed')
	}
}

// close marks the scheduler closed, wakes any active run_until(), and rejects new scheduling calls.
pub fn (mut s WheelScheduler) close() {
	if s.state == unsafe { nil } {
		return
	}
	mut st := s.state
	st.mtx.lock()
	st.closed = true
	w := st.active_waiter
	if w != unsafe { nil } && w.sem != unsafe { nil } {
		w.sem.post()
	}
	st.mtx.unlock()
}

// stats returns a point-in-time snapshot of scheduler counters.
pub fn (s &WheelScheduler) stats() SchedulerStats {
	if s.state == unsafe { nil } {
		return SchedulerStats{}
	}
	mut st := unsafe { &WheelSchedulerState(s.state) }
	st.mtx.lock()
	out := SchedulerStats{
		active_jobs:        st.active_jobs
		max_jobs:           st.cfg.max_jobs
		total_scheduled:    st.total_scheduled
		total_fired:        st.total_fired
		total_failed:       st.total_failed
		total_canceled:     st.total_canceled
		total_missed_runs:  st.total_missed_runs
		current_wheel_tick: st.current_wheel_tick
	}
	st.mtx.unlock()
	return out
}

// destroy releases all WheelScheduler resources idempotently.
pub fn (mut s WheelScheduler) destroy() {
	if s.state == unsafe { nil } {
		return
	}
	tid := sync.thread_id()
	mut st := s.state
	st.mtx.lock()
	st.closed = true
	w := st.active_waiter
	if w != unsafe { nil } && w.sem != unsafe { nil } {
		w.sem.post()
	}
	if st.driver_tid == tid && (st.active_ticks > 0 || st.active_runners > 0) {
		st.destroy_pending = true
		s.state = unsafe { nil }
		st.mtx.unlock()
		return
	}
	for st.active_ticks > 0 || st.active_runners > 0 {
		st.quiesce_waiters++
		st.mtx.unlock()
		st.quiesce_sem.wait()
		st.mtx.lock()
		st.quiesce_waiters--
	}
	st.mtx.unlock()

	free_scheduler_state(mut st)
	s.state = unsafe { nil }
}

// Schedule is an immutable, explicit-timezone 5-field civil cron schedule.
// Safe for concurrent next_after() reads until destroy().
pub struct Schedule {
mut:
	initialized       bool
	mins              u64
	hours             u32
	doms              u32
	months            u16
	dows              u8
	dom_restricted    bool
	dow_restricted    bool
	tz_offset_minutes int
	dst_policy        DstPolicy
	transitions       memory.Buffer[DstTransition]
	num_transitions   int
}

fn parse_uint_slice(s string, start int, end int) !int {
	if start >= end {
		return errors.new_literal(err_invalid_schedule, .invalid_input, 'empty integer in cron field')
	}
	mut val := 0
	for i := start; i < end; i++ {
		b := s[i]
		if b < `0` || b > `9` {
			return errors.new_literal(err_invalid_schedule, .invalid_input, 'non-digit in cron field')
		}
		if val > 1000 {
			return errors.new_literal(err_invalid_schedule, .invalid_input, 'integer too large in cron field')
		}
		val = val * 10 + int(b - `0`)
	}
	return val
}

fn parse_step_u32(s string, start int, end int) !u32 {
	if start >= end {
		return errors.new_literal(err_invalid_schedule, .invalid_input, 'empty step in cron field')
	}
	mut val := u32(0)
	for i := start; i < end; i++ {
		b := s[i]
		if b < `0` || b > `9` {
			return errors.new_literal(err_invalid_schedule, .invalid_input, 'non-digit in cron step')
		}
		d := u32(b - `0`)
		if val > (max_u32 - d) / u32(10) {
			val = max_u32
		} else {
			val = val * u32(10) + d
		}
	}
	if val == 0 {
		return errors.new_literal(err_invalid_schedule, .invalid_input, 'cron step must be >= 1')
	}
	return val
}

fn parse_cron_field(s string, start int, end int, min_val int, max_val int, map_seven_to_zero bool) !(u64, bool) {
	if start >= end {
		return errors.new_literal(err_invalid_schedule, .invalid_input, 'empty cron field')
	}
	if end - start == 1 && s[start] == `*` {
		mut all := u64(0)
		for v := min_val; v <= max_val; v++ {
			bit := if map_seven_to_zero && v == 7 { 0 } else { v }
			all |= u64(1) << u64(bit)
		}
		return all, false
	}
	mut mask := u64(0)
	mut seg_start := start
	for pos := start; pos <= end; pos++ {
		if pos == end || s[pos] == `,` {
			if seg_start >= pos {
				return errors.new_literal(err_invalid_schedule, .invalid_input, 'empty segment in cron list')
			}
			// Check for optional /step.
			mut slash_idx := -1
			for k := seg_start; k < pos; k++ {
				if s[k] == `/` {
					if slash_idx != -1 {
						return errors.new_literal(err_invalid_schedule, .invalid_input, 'multiple slashes in cron segment')
					}
					slash_idx = k
				}
			}
			mut step := u32(1)
			range_end := if slash_idx != -1 { slash_idx } else { pos }
			if slash_idx != -1 {
				step = parse_step_u32(s, slash_idx + 1, pos)!
			}
			if range_end - seg_start == 1 && s[seg_start] == `*` {
				mut v := u32(min_val)
				hi_u := u32(max_val)
				for v <= hi_u {
					bit := if map_seven_to_zero && v == 7 { u32(0) } else { v }
					mask |= u64(1) << u64(bit)
					if step > hi_u - v {
						break
					}
					v += step
				}
			} else {
				mut dash_idx := -1
				for k := seg_start; k < range_end; k++ {
					if s[k] == `-` {
						if dash_idx != -1 {
							return errors.new_literal(err_invalid_schedule, .invalid_input, 'multiple dashes in cron range')
						}
						dash_idx = k
					}
				}
				if dash_idx != -1 {
					lo := parse_uint_slice(s, seg_start, dash_idx)!
					hi := parse_uint_slice(s, dash_idx + 1, range_end)!
					if lo < min_val || hi > max_val || lo > hi {
						return errors.new_literal(err_invalid_schedule, .invalid_input, 'cron range out of bounds')
					}
					mut v := u32(lo)
					hi_u := u32(hi)
					for v <= hi_u {
						bit := if map_seven_to_zero && v == 7 { u32(0) } else { v }
						mask |= u64(1) << u64(bit)
						if step > hi_u - v {
							break
						}
						v += step
					}
				} else {
					if slash_idx != -1 {
						return errors.new_literal(err_invalid_schedule, .invalid_input, 'step requires * or range')
					}
					val := parse_uint_slice(s, seg_start, range_end)!
					if val < min_val || val > max_val {
						return errors.new_literal(err_invalid_schedule, .invalid_input, 'cron value out of bounds')
					}
					bit := if map_seven_to_zero && val == 7 { 0 } else { val }
					mask |= u64(1) << u64(bit)
				}
			}
			seg_start = pos + 1
		}
	}
	return mask, true
}

fn is_ascii_ws(b u8) bool {
	return b == ` ` || b == `\t` || b == `\n` || b == `\r` || b == 0x0b || b == 0x0c
}

// parse_cron parses a strict 5-field civil cron expression with an explicit TimezoneSpec.
// Clones tz.transitions into owned storage; caller retains ownership of the input slice.
pub fn parse_cron(expr string, tz TimezoneSpec) !Schedule {
	if tz.offset_minutes < -1439 || tz.offset_minutes > 1439 || tz.dst_policy == .unset {
		return errors.new_literal(err_invalid_schedule, .invalid_input, 'invalid timezone spec')
	}
	for i, tr in tz.transitions {
		if tr.old_offset_minutes < -1439 || tr.old_offset_minutes > 1439
			|| tr.new_offset_minutes < -1439 || tr.new_offset_minutes > 1439 {
			return errors.new_literal(err_invalid_schedule, .invalid_input, 'transition offset out of range')
		}
		if tr.utc_epoch_sec < min_i64 + 86400 || tr.utc_epoch_sec > max_i64 - 86400 {
			return errors.new_literal(err_invalid_schedule, .invalid_input, 'transition timestamp out of range')
		}
		if i > 0 {
			if tr.utc_epoch_sec <= tz.transitions[i - 1].utc_epoch_sec {
				return errors.new_literal(err_invalid_schedule, .invalid_input, 'transitions must be strictly ascending')
			}
			if tr.old_offset_minutes != tz.transitions[i - 1].new_offset_minutes {
				return errors.new_literal(err_invalid_schedule, .invalid_input, 'discontinuous dst transitions')
			}
		}
	}

	mut f_starts := [5]int{}
	mut f_ends := [5]int{}
	mut f_count := 0
	mut idx := 0
	for idx < expr.len {
		for idx < expr.len && is_ascii_ws(expr[idx]) {
			idx++
		}
		if idx >= expr.len {
			break
		}
		if f_count >= 5 {
			return errors.new_literal(err_invalid_schedule, .invalid_input, 'too many cron fields')
		}
		f_starts[f_count] = idx
		for idx < expr.len && !is_ascii_ws(expr[idx]) {
			idx++
		}
		f_ends[f_count] = idx
		f_count++
	}
	if f_count != 5 {
		return errors.new_literal(err_invalid_schedule, .invalid_input, 'cron expression must have exactly 5 fields')
	}

	mins_mask, _ := parse_cron_field(expr, f_starts[0], f_ends[0], 0, 59, false)!
	hours_mask, _ := parse_cron_field(expr, f_starts[1], f_ends[1], 0, 23, false)!
	doms_mask, dom_res := parse_cron_field(expr, f_starts[2], f_ends[2], 1, 31, false)!
	months_mask, _ := parse_cron_field(expr, f_starts[3], f_ends[3], 1, 12, false)!
	dows_mask, dow_res := parse_cron_field(expr, f_starts[4], f_ends[4], 0, 7, true)!

	mut trans_buf := memory.Buffer[DstTransition]{}
	mut num_tr := 0
	if tz.dst_policy != .fixed_offset && tz.transitions.len > 0 {
		trans_buf = memory.buffer[DstTransition](tz.transitions.len) or {
			errors.destroy_error(err)
			return errors.new_literal(err_invalid_schedule, .invalid_input, 'transition buffer allocation failed')
		}
		for i, tr in tz.transitions {
			trans_buf.set(i, tr) or {
				errors.destroy_error(err)
				trans_buf.destroy()
				return errors.new_literal(err_invalid_schedule, .invalid_input, 'transition copy failed')
			}
		}
		num_tr = tz.transitions.len
	}

	return Schedule{
		initialized:       true
		mins:              mins_mask
		hours:             u32(hours_mask)
		doms:              u32(doms_mask)
		months:            u16(months_mask)
		dows:              u8(dows_mask)
		dom_restricted:    dom_res
		dow_restricted:    dow_res
		tz_offset_minutes: tz.offset_minutes
		dst_policy:        tz.dst_policy
		transitions:       trans_buf
		num_transitions:   num_tr
	}
}

fn sched_civil_from_days(z i64) (i64, int, int) {
	zz := z + 719468
	era := if zz >= 0 { zz / 146097 } else { (zz - 146096) / 146097 }
	doe := zz - era * 146097
	yoe := (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365
	mut y := yoe + era * 400
	doy := doe - (365 * yoe + yoe / 4 - yoe / 100)
	mp := (5 * doy + 2) / 153
	d := doy - (153 * mp + 2) / 5 + 1
	m := if mp < 10 { mp + 3 } else { mp - 9 }
	if m <= 2 {
		y += 1
	}
	return y, int(m), int(d)
}

fn (s &Schedule) offset_at_utc(utc_sec i64) int {
	if s.dst_policy == .fixed_offset || s.num_transitions == 0 {
		return s.tz_offset_minutes
	}
	first := s.transitions.at(0) or {
		errors.destroy_error(err)
		return s.tz_offset_minutes
	}
	if utc_sec < first.utc_epoch_sec {
		return first.old_offset_minutes
	}
	mut lo := 0
	mut hi := s.num_transitions - 1
	for lo < hi {
		mid := lo + (hi - lo + 1) / 2
		tr := s.transitions.at(mid) or {
			errors.destroy_error(err)
			break
		}
		if tr.utc_epoch_sec <= utc_sec {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	tr := s.transitions.at(lo) or {
		errors.destroy_error(err)
		return s.tz_offset_minutes
	}
	return tr.new_offset_minutes
}

fn (s &Schedule) resolve_local_minute(local_naive_sec i64) (bool, i64, int) {
	if s.dst_policy == .fixed_offset || s.num_transitions == 0 {
		off_m := s.tz_offset_minutes
		return true, local_naive_sec - i64(off_m) * 60, off_m
	}
	mut active_off := s.tz_offset_minutes
	first := s.transitions.at(0) or {
		errors.destroy_error(err)
		return true, local_naive_sec - i64(active_off) * 60, active_off
	}
	active_off = first.old_offset_minutes

	for i in 0 .. s.num_transitions {
		tr := s.transitions.at(i) or {
			errors.destroy_error(err)
			break
		}
		old_local := tr.utc_epoch_sec + i64(tr.old_offset_minutes) * 60
		new_local := tr.utc_epoch_sec + i64(tr.new_offset_minutes) * 60
		if tr.new_offset_minutes > tr.old_offset_minutes {
			// Spring-forward gap: [old_local, new_local)
			if local_naive_sec >= old_local && local_naive_sec < new_local {
				if s.dst_policy == .skip_nonexistent_and_first_ambiguous {
					return false, 0, 0
				}
				// .shift_forward_and_first_ambiguous: shifts by (new_off - old_off),
				// so UTC instant is local_naive_sec - old_off * 60 at new_offset_minutes.
				return true, local_naive_sec - i64(tr.old_offset_minutes) * 60, tr.new_offset_minutes
			}
			if local_naive_sec >= new_local {
				active_off = tr.new_offset_minutes
			}
		} else if tr.new_offset_minutes < tr.old_offset_minutes {
			// Fall-back overlap: [new_local, old_local) -> fires strictly on first occurrence (old_offset_minutes).
			if local_naive_sec >= new_local && local_naive_sec < old_local {
				return true, local_naive_sec - i64(tr.old_offset_minutes) * 60, tr.old_offset_minutes
			}
			if local_naive_sec >= old_local {
				active_off = tr.new_offset_minutes
			}
		} else {
			if local_naive_sec >= new_local {
				active_off = tr.new_offset_minutes
			}
		}
	}
	return true, local_naive_sec - i64(active_off) * 60, active_off
}

// next_after returns the earliest civil Timestamp strictly after `after` matching the schedule.
pub fn (s &Schedule) next_after(after clock.Timestamp) !clock.Timestamp {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized schedule')
	}
	if !after.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid after timestamp')
	}
	after_utc := after.unix_seconds()
	start_off := s.offset_at_utc(after_utc)
	// Start 1 day prior in local time to safely cover any negative offset / DST edge,
	// clamping against i64 overflow/underflow.
	off_sec := i64(start_off) * 60
	mut start_local := after_utc
	if off_sec >= 0 {
		if start_local > max_i64 - off_sec {
			start_local = max_i64
		} else {
			start_local += off_sec
		}
	} else {
		if start_local < min_i64 - off_sec {
			start_local = min_i64
		} else {
			start_local += off_sec
		}
	}
	if start_local < min_i64 + 86400 {
		start_local = min_i64
	} else {
		start_local -= 86400
	}
	mut start_day := start_local / 86400
	if start_local % 86400 < 0 {
		start_day--
	}
	// Clamp day bounds to avoid sched_civil_from_days overflow on extreme inputs.
	if start_day < -719530 {
		start_day = -719530
	}
	// 400 Gregorian years = 146097 days.
	end_day := if start_day > max_i64 - 146098 { max_i64 } else { start_day + 146098 }

	mut has_best := false
	mut best_utc := i64(0)
	mut best_off := 0
	mut stop_after_day := i64(0)

	for d := start_day; d <= end_day; d++ {
		if has_best && d > stop_after_day {
			break
		}
		year, month, day := sched_civil_from_days(d)
		if year < 0 || year > 9999 {
			continue
		}
		if (s.months & (u16(1) << u16(month))) == 0 {
			continue
		}
		dom_match := (s.doms & (u32(1) << u32(day))) != 0
		dow := int(((d + 4) % 7 + 7) % 7)
		dow_match := (s.dows & (u8(1) << u8(dow))) != 0
		day_ok := if s.dom_restricted && s.dow_restricted {
			dom_match || dow_match
		} else {
			dom_match && dow_match
		}
		if !day_ok {
			continue
		}
		day_sec := d * 86400
		for hh in 0 .. 24 {
			if (s.hours & (u32(1) << u32(hh))) == 0 {
				continue
			}
			for mm in 0 .. 60 {
				if (s.mins & (u64(1) << u64(mm))) == 0 {
					continue
				}
				local_naive := day_sec + i64(hh) * 3600 + i64(mm) * 60
				valid, cand_utc, cand_off := s.resolve_local_minute(local_naive)
				if valid && cand_utc > after_utc {
					if s.dst_policy != .shift_forward_and_first_ambiguous {
						off_k := if cand_off == 0 && s.dst_policy == .fixed_offset {
							clock.OffsetKind.utc_z
						} else {
							clock.OffsetKind.fixed_offset
						}
						ts := clock.new_timestamp(cand_utc, 0, cand_off, off_k, 0, after.source()) or {
							errors.destroy_error(err)
							return errors.new_literal(err_no_next_run, .not_found, 'resulting timestamp out of range')
						}
						return ts
					}
					if !has_best {
						has_best = true
						best_utc = cand_utc
						best_off = cand_off
						stop_after_day = d + 1
					} else if cand_utc < best_utc {
						best_utc = cand_utc
						best_off = cand_off
					}
				}
			}
		}
	}
	if has_best {
		ts := clock.new_timestamp(best_utc, 0, best_off, .fixed_offset, 0, after.source()) or {
			errors.destroy_error(err)
			return errors.new_literal(err_no_next_run, .not_found, 'resulting timestamp out of range')
		}
		return ts
	}
	return errors.new_literal(err_no_next_run, .not_found, 'no matching civil time within 400-year window')
}

// destroy releases owned transition storage idempotently.
pub fn (mut s Schedule) destroy() {
	if !s.initialized {
		return
	}
	if s.num_transitions > 0 {
		s.transitions.destroy()
	}
	s.num_transitions = 0
	s.initialized = false
}
