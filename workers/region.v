// Persistent zero-alloc parallel region with generation-based barrier synchronization.
module workers

import base.context as bctx
import base.errors
import memory
import sync
import sync.stdatomic

// WaitMode controls how persistent region lanes wait between phases.
// Zero value .unset fails closed.
pub enum WaitMode {
	unset
	park_only
	spin_then_park
}

// RegionConfig configures a persistent ParallelRegion.
// worker_count is the total number of lanes including lane 0 on the coordinator thread (>= 1).
// For .park_only, spin_iterations must be 0; for .spin_then_park, spin_iterations must be > 0.
pub struct RegionConfig {
pub:
	worker_count    int
	wait_mode       WaitMode
	spin_iterations u32
}

// PhaseRange describes a contiguous half-open iteration range [start, end).
pub struct PhaseRange {
pub:
	start int
	end   int
}

// PhaseFn processes one lane's contiguous subrange during ParallelRegion.run_phase.
// Any returned error is consumed by the region via errors.destroy_error and its
// error code and category are surfaced deterministically from the lowest failing lane.
pub type PhaseFn = fn (worker_index int, range PhaseRange, user_data voidptr) !

struct RegionLane {
mut:
	parked_gen u64 // atomic: target generation this lane may sleep for, or 0
	pad        [7]u64
	state      &RegionState    = unsafe { nil }
	wake       &sync.Semaphore = unsafe { nil } // posted only on a winning parked_gen CAS
	index      int
}

struct RegionState {
mut:
	pool           Pool // worker_count - 1 persistent threads, one region_lane_loop job each
	gen            u64  // atomic phase generation published by the coordinator
	pad_gen        [7]u64
	remaining      u64 // atomic count of background lanes still executing the current phase
	pad_rem        [7]u64
	coord_wait_gen u64 // atomic: generation the coordinator may sleep for, or 0
	pad_coord      [7]u64
	stop_flag      u64 // atomic: 1 once shutdown begins
	busy           u64 // atomic: 1 while a phase is in flight
	spin           u32
	count          int
	range          PhaseRange
	task           PhaseFn         = unsafe { nil }
	user_data      voidptr         = unsafe { nil }
	ready          &sync.Semaphore = unsafe { nil }
	done           &sync.Semaphore = unsafe { nil } // posted only on a winning coord_wait_gen CAS
	lanes          []&RegionLane
	lane_err_codes []int
	lane_err_cats  []errors.Code
}

// ParallelRegion owns a persistent set of worker lanes synchronized by a zero-alloc
// generation-based barrier. Follows the explicit tasks lifecycle:
// new_parallel_region (0 threads) -> start() -> run_phase()* -> stop() -> destroy().
// run_phase, start, stop, and destroy must be driven by a single coordinator thread.
pub struct ParallelRegion {
mut:
	state       &RegionState = unsafe { nil } // nil when worker_count == 1
	solo_busy   u64 // atomic in-flight guard when worker_count == 1
	solo_gen    u64
	count       int
	started     bool
	running     bool
	closed      bool
	initialized bool
}

fn validate_region_cfg(cfg RegionConfig) ! {
	if cfg.worker_count <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'region worker_count must be positive')
	}
	if cfg.wait_mode == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'region wait_mode must not be unset')
	}
	if cfg.wait_mode == .park_only && cfg.spin_iterations != 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'park_only wait_mode requires spin_iterations == 0')
	}
	if cfg.wait_mode == .spin_then_park && cfg.spin_iterations == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'spin_then_park wait_mode requires positive spin_iterations')
	}
	if !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(voidptr)))
		|| !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(int)))
		|| !memory.check_array_metadata_cap(cfg.worker_count, u64(sizeof(errors.Code))) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'region worker_count exceeds array metadata capacity')
	}
}

// new_parallel_region constructs a ParallelRegion without spawning any OS threads until start().
pub fn new_parallel_region(cfg RegionConfig) !ParallelRegion {
	validate_region_cfg(cfg)!
	if cfg.worker_count == 1 {
		return ParallelRegion{
			count:       1
			initialized: true
		}
	}
	background := cfg.worker_count - 1
	pool := new_pool(PoolConfig{
		worker_count:   background
		queue_capacity: background
		max_callbacks:  8
		max_children:   8
		zero_on_pop:    true
	})!
	mut st := &RegionState{
		pool:           pool
		spin:           cfg.spin_iterations
		count:          cfg.worker_count
		ready:          sync.new_semaphore()
		done:           sync.new_semaphore()
		lanes:          []&RegionLane{cap: background}
		lane_err_codes: []int{len: cfg.worker_count}
		lane_err_cats:  []errors.Code{len: cfg.worker_count}
	}
	for i := 0; i < background; i++ {
		st.lanes << &RegionLane{
			state: st
			wake:  sync.new_semaphore()
			index: i + 1
		}
	}
	return ParallelRegion{
		state:       st
		count:       cfg.worker_count
		initialized: true
	}
}

// start spawns worker_count - 1 persistent background workers and waits until all lanes are ready.
// When worker_count == 1, marks the region running without spawning threads.
pub fn (mut r ParallelRegion) start() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized parallel region')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'parallel region is closed')
	}
	if r.started {
		return errors.new_literal(err_already_started, .conflict, 'parallel region already started')
	}
	if r.state == unsafe { nil } {
		r.started = true
		r.running = true
		return
	}
	mut st := r.state
	st.pool.start() or {
		r.closed = true
		return err
	}
	mut admitted_count := 0
	for i := 0; i < st.lanes.len; i++ {
		admitted := st.pool.try_submit(region_lane_loop, voidptr(st.lanes[i])) or {
			errors.destroy_error(err)
			stop_region_workers_partial(mut st, admitted_count)
			r.closed = true
			return errors.new_literal(err_worker_startup_failed, .internal, 'failed to submit persistent region lane')
		}
		if !admitted {
			stop_region_workers_partial(mut st, admitted_count)
			r.closed = true
			return errors.new_literal(err_worker_startup_failed, .internal, 'persistent region queue rejected lane')
		}
		admitted_count++
	}
	for _ in 0 .. admitted_count {
		st.ready.wait()
	}
	r.started = true
	r.running = true
}

// run_phase splits range into contiguous static slices across all lanes, runs lane 0 on the
// calling thread, and returns once every lane has completed the phase.
// Lanes whose slice is empty do not invoke task. Empty ranges (start == end) succeed with zero
// wakeups. Success performs zero heap allocations. On failure, returns the error code and category
// of the lowest failing lane while keeping the region usable for subsequent phases.
pub fn (mut r ParallelRegion) run_phase(range PhaseRange, task PhaseFn, user_data voidptr) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized parallel region')
	}
	if r.closed {
		return errors.new_literal(err_closed, .closed, 'parallel region is closed')
	}
	if !r.started || !r.running {
		return errors.new_literal(err_not_started, .conflict, 'parallel region not started')
	}
	if r.state != unsafe { nil } && r.state.pool.is_worker_thread() {
		return errors.new_literal(err_nested_deadlock, .conflict, 'nested run_phase from parallel region worker')
	}
	if range.start < 0 || range.end < range.start {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid phase range')
	}
	if task == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil phase task callback')
	}
	if r.state == unsafe { nil } {
		if !stdatomic.compare_and_swap_u64(&r.solo_busy, 0, 1) {
			return errors.new_literal(err_region_busy, .conflict, 'parallel region phase already in flight')
		}
		defer {
			stdatomic.store_u64(&r.solo_busy, 0)
		}
		if range.start == range.end {
			return
		}
		if r.solo_gen >= max_u64 - 1 {
			return errors.new_literal(err_generation_overflow, .limit_exceeded, 'parallel region generation overflow')
		}
		r.solo_gen++
		mut err_code := 0
		mut err_cat := errors.Code.internal
		task(0, range, user_data) or {
			raw_code := errors.code_of(err)
			raw_cat := errors.category_of(err)
			errors.destroy_error(err)
			err_code = if raw_code == 0 { err_batch_failed } else { raw_code }
			err_cat = if raw_code == 0 { errors.Code.internal } else { raw_cat }
		}
		if err_code != 0 {
			return errors.new_literal(err_code, err_cat, 'parallel phase task failed')
		}
		return
	}
	mut st := r.state
	if !stdatomic.compare_and_swap_u64(&st.busy, 0, 1) {
		return errors.new_literal(err_region_busy, .conflict, 'parallel region phase already in flight')
	}
	if range.start == range.end {
		stdatomic.store_u64(&st.busy, 0)
		return
	}
	gen := stdatomic.load_u64(&st.gen)
	// Cap published generations at max_u64 - 1 so workers' next target generation
	// (seen + 1) never wraps around to the unparked sentinel 0.
	if gen >= max_u64 - 1 {
		stdatomic.store_u64(&st.busy, 0)
		return errors.new_literal(err_generation_overflow, .limit_exceeded, 'parallel region generation overflow')
	}
	next_gen := gen + 1
	st.range = range
	st.task = task
	st.user_data = user_data
	stdatomic.store_u64(&st.remaining, u64(st.lanes.len))
	stdatomic.store_u64(&st.gen, next_gen)
	for i := 0; i < st.lanes.len; i++ {
		mut lane := st.lanes[i]
		if stdatomic.load_u64(&lane.parked_gen) == next_gen
			&& stdatomic.compare_and_swap_u64(&lane.parked_gen, next_gen, 0) {
			lane.wake.post()
		}
	}
	run_region_lane(mut st, 0)
	if stdatomic.load_u64(&st.remaining) != 0 {
		for spin_i := u32(0); spin_i < st.spin; spin_i++ {
			C.cpu_relax()
			if stdatomic.load_u64(&st.remaining) == 0 {
				break
			}
		}
		if stdatomic.load_u64(&st.remaining) != 0 {
			stdatomic.store_u64(&st.coord_wait_gen, next_gen)
			if stdatomic.load_u64(&st.remaining) != 0 {
				st.done.wait()
			} else if !stdatomic.compare_and_swap_u64(&st.coord_wait_gen, next_gen, 0) {
				st.done.wait()
			}
		}
	}
	mut first_code := 0
	mut first_cat := errors.Code.internal
	for i := 0; i < st.count; i++ {
		if first_code == 0 && st.lane_err_codes[i] != 0 {
			first_code = st.lane_err_codes[i]
			first_cat = st.lane_err_cats[i]
		}
		st.lane_err_codes[i] = 0
		st.lane_err_cats[i] = .internal
	}
	stdatomic.store_u64(&st.busy, 0)
	if first_code != 0 {
		return errors.new_literal(first_code, first_cat, 'parallel phase task failed')
	}
}

// worker_count returns the configured number of lanes (including lane 0), or 0 if uninitialized/stopped.
pub fn (r &ParallelRegion) worker_count() int {
	if !r.initialized || !r.running {
		return 0
	}
	return r.count
}

// is_running reports whether r has been started and not yet stopped.
pub fn (r &ParallelRegion) is_running() bool {
	return r.initialized && r.running
}

// generation returns the number of non-empty phases executed by r.
pub fn (r &ParallelRegion) generation() u64 {
	if !r.initialized {
		return 0
	}
	if r.state == unsafe { nil } {
		return r.solo_gen
	}
	return stdatomic.load_u64(&r.state.gen)
}

// stop shuts down and joins all persistent worker threads idempotently.
// Fails closed with err_region_busy if a phase is currently in flight.
pub fn (mut r ParallelRegion) stop() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized parallel region')
	}
	if r.state != unsafe { nil } && r.state.pool.is_worker_thread() {
		return errors.new_literal(err_nested_deadlock, .conflict, 'nested stop from parallel region worker')
	}
	if !r.running {
		r.closed = true
		return
	}
	if r.state == unsafe { nil } {
		if stdatomic.load_u64(&r.solo_busy) != 0 {
			return errors.new_literal(err_region_busy, .conflict, 'cannot stop parallel region while phase is in flight')
		}
	} else {
		mut st := r.state
		if stdatomic.load_u64(&st.busy) != 0 {
			return errors.new_literal(err_region_busy, .conflict, 'cannot stop parallel region while phase is in flight')
		}
		stop_region_workers(mut st)!
	}
	r.running = false
	r.closed = true
}

// destroy stops and joins all workers and releases heap resources idempotently.
// Does nothing if called while a phase is in flight to avoid use-after-free.
pub fn (mut r ParallelRegion) destroy() {
	if !r.initialized {
		return
	}
	r.stop() or {
		errors.destroy_error(err)
		return
	}
	if r.state != unsafe { nil } {
		mut st := r.state
		free_region_state(mut st)
		r.state = unsafe { nil }
	}
	r.count = 0
	r.started = false
	r.running = false
	r.closed = true
	r.initialized = false
}

fn free_region_state(mut st RegionState) {
	st.pool.destroy()
	for i := 0; i < st.lanes.len; i++ {
		mut lane := st.lanes[i]
		lane.wake.destroy()
		unsafe {
			free(lane.wake)
			free(lane)
		}
	}
	st.ready.destroy()
	st.done.destroy()
	unsafe {
		st.lanes.free()
		st.lane_err_codes.free()
		st.lane_err_cats.free()
		free(st.ready)
		free(st.done)
		free(st)
	}
}

fn wake_parked_lanes_for_stop(mut st RegionState, limit int) {
	stdatomic.store_u64(&st.stop_flag, 1)
	for i := 0; i < limit && i < st.lanes.len; i++ {
		mut lane := st.lanes[i]
		p := stdatomic.load_u64(&lane.parked_gen)
		if p != 0 && stdatomic.compare_and_swap_u64(&lane.parked_gen, p, 0) {
			lane.wake.post()
		}
	}
}

fn stop_region_workers_partial(mut st RegionState, admitted_count int) {
	wake_parked_lanes_for_stop(mut st, admitted_count)
	st.pool.stop(.drain) or { errors.destroy_error(err) }
}

fn stop_region_workers(mut st RegionState) ! {
	wake_parked_lanes_for_stop(mut st, st.lanes.len)
	st.pool.stop(.drain) or {
		errors.destroy_error(err)
		return errors.new_literal(err_batch_failed, .internal, 'failed to stop parallel region pool')
	}
}

fn region_lane_loop(mut _ bctx.Context, user_data voidptr) ! {
	mut lane := unsafe { &RegionLane(user_data) }
	mut st := lane.state
	mut seen := stdatomic.load_u64(&st.gen)
	st.ready.post()
	for {
		// Coordinator caps gen <= max_u64 - 1, so want = seen + 1 is strictly in [1, max_u64]
		// and never collides with the unparked sentinel 0.
		want := if seen == max_u64 { max_u64 } else { seen + 1 }
		mut g := stdatomic.load_u64(&st.gen)
		if g == seen && stdatomic.load_u64(&st.stop_flag) == 0 {
			for spin_i := u32(0); spin_i < st.spin; spin_i++ {
				C.cpu_relax()
				g = stdatomic.load_u64(&st.gen)
				if g != seen || stdatomic.load_u64(&st.stop_flag) != 0 {
					break
				}
			}
			if g == seen && stdatomic.load_u64(&st.stop_flag) == 0 {
				stdatomic.store_u64(&lane.parked_gen, want)
				g = stdatomic.load_u64(&st.gen)
				if g == seen && stdatomic.load_u64(&st.stop_flag) == 0 {
					lane.wake.wait()
				} else if !stdatomic.compare_and_swap_u64(&lane.parked_gen, want, 0) {
					lane.wake.wait()
				}
			}
		}
		if stdatomic.load_u64(&st.stop_flag) != 0 {
			return
		}
		seen = want
		run_region_lane(mut st, lane.index)
		if stdatomic.sub_u64(&st.remaining, 1) == 0 {
			if stdatomic.load_u64(&st.coord_wait_gen) == want
				&& stdatomic.compare_and_swap_u64(&st.coord_wait_gen, want, 0) {
				st.done.post()
			}
		}
	}
}

fn run_region_lane(mut st RegionState, w int) {
	total := st.range.end - st.range.start
	base := total / st.count
	rem := total % st.count
	lane_len := base + if w < rem { 1 } else { 0 }
	if lane_len == 0 {
		return
	}
	start := st.range.start + w * base + if w < rem { w } else { rem }
	slice := PhaseRange{
		start: start
		end:   start + lane_len
	}
	task := st.task
	task(w, slice, st.user_data) or {
		raw_code := errors.code_of(err)
		raw_cat := errors.category_of(err)
		errors.destroy_error(err)
		st.lane_err_codes[w] = if raw_code == 0 { err_batch_failed } else { raw_code }
		st.lane_err_cats[w] = if raw_code == 0 { errors.Code.internal } else { raw_cat }
	}
}
