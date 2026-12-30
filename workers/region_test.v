module workers

import base.errors
import collections.queue
import sync.stdatomic

struct RegionPhaseAcc {
mut:
	out     []int
	touched []u64
}

fn phase_fill_task(worker_idx int, r PhaseRange, user_data voidptr) ! {
	mut acc := unsafe { &RegionPhaseAcc(user_data) }
	for i := r.start; i < r.end; i++ {
		acc.out[i] = i * 3 + 1
		stdatomic.add_u64(unsafe { &acc.touched[i] }, 1)
	}
	_ = worker_idx
}

fn phase_fail_by_lane_task(worker_idx int, _ PhaseRange, _ voidptr) ! {
	if worker_idx == 2 {
		return errors.new_literal(30902, .conflict, 'lane 2 failed')
	}
	if worker_idx == 1 {
		return errors.new_literal(30901, .invalid_input, 'lane 1 failed')
	}
}

struct RegionNestedData {
mut:
	region &ParallelRegion = unsafe { nil }
	saw_rc u64
}

fn phase_nested_call_task(worker_idx int, _ PhaseRange, user_data voidptr) ! {
	if worker_idx == 0 {
		return
	}
	mut d := unsafe { &RegionNestedData(user_data) }
	if _ := d.region.run_phase(PhaseRange{ start: 0, end: 1 }, phase_fail_by_lane_task,
		unsafe { nil })
	{
		stdatomic.store_u64(&d.saw_rc, 1)
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		stdatomic.store_u64(&d.saw_rc, u64(code))
	}
}

fn test_pool_start_propagates_worker_queue_clone_failure() ! {
	mut p := new_pool(PoolConfig{
		worker_count:   3
		queue_capacity: 8
		max_callbacks:  8
		max_children:   8
	})!
	defer {
		p.destroy()
	}
	// Replace internal queue with an uninitialized zero-value Queue so every worker's
	// st.q.clone_handle() fails deterministically during start(). Keep and destroy the
	// original queue handle so LSan observes zero leaks.
	mut orig_q := p.state.q
	defer {
		orig_q.destroy()
	}
	p.state.q = queue.Queue[PoolJob]{}

	if _ := p.start() {
		assert false
	} else {
		assert errors.code_of(err) == err_worker_startup_failed
		assert errors.category_of(err) == .internal
		errors.destroy_error(err)
	}

	// Pool must be cleanly closed with zero running workers and all threads already joined.
	st := p.stats()
	assert !st.running
	assert st.closed
	assert st.active_workers == 0
	for i := 0; i < p.state.joined.len; i++ {
		assert p.state.joined[i]
	}
}

fn test_parallel_region_config_and_lifecycle_fail_closed() ! {
	// Zero-value ParallelRegion fails closed.
	mut zero_r := ParallelRegion{}
	assert !zero_r.is_running()
	assert zero_r.worker_count() == 0
	assert zero_r.generation() == 0
	if _ := zero_r.start() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	if _ := zero_r.run_phase(PhaseRange{ start: 0, end: 4 }, phase_fill_task, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	zero_r.destroy()

	// Invalid configs rejected fail-closed.
	bad_cfgs := [
		RegionConfig{
			worker_count:    0
			wait_mode:       .park_only
			spin_iterations: 0
		},
		RegionConfig{
			worker_count:    2
			wait_mode:       .unset
			spin_iterations: 0
		},
		RegionConfig{
			worker_count:    2
			wait_mode:       .park_only
			spin_iterations: 16
		},
		RegionConfig{
			worker_count:    2
			wait_mode:       .spin_then_park
			spin_iterations: 0
		},
	]
	defer {
		unsafe {
			bad_cfgs.free()
		}
	}
	for cfg in bad_cfgs {
		if mut r := new_parallel_region(cfg) {
			r.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_config
			errors.destroy_error(err)
		}
	}

	// Running before start() fails closed; new_parallel_region spawns 0 threads.
	mut r := new_parallel_region(RegionConfig{
		worker_count:    2
		wait_mode:       .park_only
		spin_iterations: 0
	})!
	defer {
		r.destroy()
	}
	assert !r.is_running()
	assert r.worker_count() == 0
	if _ := r.run_phase(PhaseRange{ start: 0, end: 4 }, phase_fill_task, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_not_started
		errors.destroy_error(err)
	}

	r.start()!
	assert r.is_running()
	assert r.worker_count() == 2

	// Duplicate start() fails closed.
	if _ := r.start() {
		assert false
	} else {
		assert errors.code_of(err) == err_already_started
		errors.destroy_error(err)
	}

	// Invalid range and nil callback fail closed.
	if _ := r.run_phase(PhaseRange{ start: -1, end: 4 }, phase_fill_task, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	if _ := r.run_phase(PhaseRange{ start: 5, end: 3 }, phase_fill_task, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	if _ := r.run_phase(PhaseRange{ start: 0, end: 4 }, unsafe { nil }, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}

	r.stop()!
	r.stop()! // idempotent
	assert !r.is_running()
	assert r.worker_count() == 0
	if _ := r.run_phase(PhaseRange{ start: 0, end: 4 }, phase_fill_task, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
}

fn test_parallel_region_solo_and_multi_lane_phases_and_error_order() ! {
	// Solo (worker_count == 1) executes inline with 0 background threads.
	mut solo := new_parallel_region(RegionConfig{
		worker_count:    1
		wait_mode:       .park_only
		spin_iterations: 0
	})!
	defer {
		solo.destroy()
	}
	solo.start()!
	assert solo.worker_count() == 1
	mut solo_acc := RegionPhaseAcc{
		out:     []int{len: 17}
		touched: []u64{len: 17}
	}
	defer {
		unsafe {
			solo_acc.out.free()
			solo_acc.touched.free()
		}
	}
	solo.run_phase(PhaseRange{ start: 0, end: 0 }, phase_fill_task, voidptr(&solo_acc))!
	assert solo.generation() == 0
	solo.run_phase(PhaseRange{ start: 0, end: 17 }, phase_fill_task, voidptr(&solo_acc))!
	assert solo.generation() == 1
	for i := 0; i < 17; i++ {
		assert solo_acc.out[i] == i * 3 + 1
		assert solo_acc.touched[i] == 1
	}

	// Multi-lane park_only and spin_then_park across many generations.
	modes := [WaitMode.park_only, WaitMode.spin_then_park]
	spins := [u32(0), u32(64)]
	defer {
		unsafe {
			modes.free()
			spins.free()
		}
	}
	for m_idx := 0; m_idx < 2; m_idx++ {
		mut reg := new_parallel_region(RegionConfig{
			worker_count:    4
			wait_mode:       modes[m_idx]
			spin_iterations: spins[m_idx]
		})!
		reg.start()!
		mut acc := RegionPhaseAcc{
			out:     []int{len: 63}
			touched: []u64{len: 63}
		}
		for round := 0; round < 50; round++ {
			reg.run_phase(PhaseRange{ start: 0, end: 63 }, phase_fill_task, voidptr(&acc))!
		}
		assert reg.generation() == 50
		for i := 0; i < 63; i++ {
			assert acc.out[i] == i * 3 + 1
			assert acc.touched[i] == 50
		}

		// Range smaller than worker_count: trailing lanes receive empty slice and skip task.
		reg.run_phase(PhaseRange{ start: 5, end: 7 }, phase_fill_task, voidptr(&acc))!
		assert reg.generation() == 51
		assert acc.touched[5] == 51
		assert acc.touched[6] == 51
		assert acc.touched[4] == 50
		assert acc.touched[7] == 50

		// Deterministic lowest-lane error propagation (lane 1 wins over lane 2) + region stays usable.
		if _ := reg.run_phase(PhaseRange{ start: 0, end: 16 }, phase_fail_by_lane_task,
			unsafe { nil })
		{
			assert false
		} else {
			assert errors.code_of(err) == 30901
			assert errors.category_of(err) == .invalid_input
			errors.destroy_error(err)
		}
		reg.run_phase(PhaseRange{ start: 0, end: 63 }, phase_fill_task, voidptr(&acc))!
		assert reg.generation() == 53
		assert acc.touched[0] == 51
		assert acc.touched[5] == 52

		// Nested run_phase from a background worker lane fails closed with err_nested_deadlock.
		mut nd := RegionNestedData{
			region: &reg
		}
		reg.run_phase(PhaseRange{ start: 0, end: 4 }, phase_nested_call_task, voidptr(&nd))!
		assert stdatomic.load_u64(&nd.saw_rc) == u64(err_nested_deadlock)

		reg.stop()!
		reg.destroy()
		unsafe {
			acc.out.free()
			acc.touched.free()
		}
	}
}

fn test_parallel_region_generation_cap_fails_closed_without_shutdown_hang() ! {
	mut reg := new_parallel_region(RegionConfig{
		worker_count:    2
		wait_mode:       .park_only
		spin_iterations: 0
	})!
	defer {
		reg.destroy()
	}
	// Pre-seed generation just below the cap so run_phase rejects overflow without ever
	// allowing workers' next target generation to wrap to the unparked sentinel 0.
	stdatomic.store_u64(&reg.state.gen, max_u64 - 1)
	reg.start()!
	if _ := reg.run_phase(PhaseRange{ start: 0, end: 4 }, phase_fail_by_lane_task,
		unsafe { nil })
	{
		assert false
	} else {
		assert errors.code_of(err) == err_generation_overflow
		assert errors.category_of(err) == .limit_exceeded
		errors.destroy_error(err)
	}
	reg.stop()!
}
