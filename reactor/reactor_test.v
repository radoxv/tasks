module reactor

import base.clock as bclock
import base.context as bctx
import base.errors
import sync
import sync.stdatomic
import time

$if linux {
	#include <sys/socket.h>
	fn C.pipe(fds &i32) i32
	fn C.socketpair(domain i32, kind i32, protocol i32, fds &i32) i32
	fn C.shutdown(fd i32, how i32) i32
}

struct CompReadCapture {
mut:
	got_ptr    voidptr
	got_len    int
	first_byte u8
}

fn dummy_comp_ok(user_data voidptr, buf &u8, len int) !int {
	if user_data != unsafe { nil } {
		mut cap := unsafe { &CompReadCapture(user_data) }
		cap.got_ptr = voidptr(buf)
		cap.got_len = len
		if buf != unsafe { nil } && len > 0 {
			cap.first_byte = unsafe { buf[0] }
		}
	}
	return len
}

fn dummy_comp_fail(user_data voidptr, buf &u8, len int) !int {
	_ = user_data
	_ = buf
	_ = len
	return errors.new_literal(99001, .unavailable, 'simulated io failure')
}

fn test_reactor_config_validation() {
	sys_clk := bctx.system_monotonic_source()
	if _ := new_reactor(ReactorConfig{
		max_registrations: 0
		max_timers:        1
		max_completions:   1
		poll_step:         time.millisecond
		clock:             sys_clk
	}) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if _ := new_reactor(ReactorConfig{
		max_registrations: 1
		max_timers:        0
		max_completions:   1
		poll_step:         time.millisecond
		clock:             sys_clk
	}) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if _ := new_reactor(ReactorConfig{
		max_registrations: 1
		max_timers:        1
		max_completions:   0
		poll_step:         time.millisecond
		clock:             sys_clk
	}) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if _ := new_reactor(ReactorConfig{
		max_registrations: 1
		max_timers:        1
		max_completions:   1
		poll_step:         0
		clock:             sys_clk
	}) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if _ := new_reactor(ReactorConfig{
		max_registrations: 1
		max_timers:        1
		max_completions:   1
		poll_step:         time.millisecond
		clock:             bctx.MonotonicClockRef{}
	}) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
}

fn test_reactor_zero_value_uninitialized_rejected() {
	mut r := Reactor{}
	assert r.is_closed()
	if _ := r.after(10, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}
	if _ := r.wake() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	mut ctx := bctx.background()
	mut out := []Event{len: 1}
	defer {
		unsafe { out.free() }
	}
	if _ := r.wait_into(mut ctx, mut out) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	r.destroy()
}

fn test_reactor_capabilities() {
	mut r := new_reactor(ReactorConfig{
		max_registrations: 4
		max_timers:        4
		max_completions:   4
		poll_step:         time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or { panic(err) }
	defer {
		r.destroy()
	}
	caps := r.capabilities()
	$if linux {
		assert caps.backend == .epoll
		assert caps.native_fd_readiness
		assert caps.native_wakeup_fd
		assert !caps.native_io_uring
	} $else {
		assert caps.backend == .portable
		assert !caps.native_fd_readiness
		assert !caps.native_wakeup_fd
		assert !caps.native_io_uring
	}
}

fn make_manual_clock(mono_ns u64) bclock.ManualClock {
	wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual) or { panic(err) }
	return bclock.new_manual_clock(wall, mono_ns) or { panic(err) }
}

fn test_reactor_monotonic_timers_fire_in_due_order() {
	mut mc := make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or { panic(err) }
	mut r := new_reactor(ReactorConfig{
		max_registrations: 4
		max_timers:        8
		max_completions:   4
		poll_step:         time.millisecond
		clock:             src
	}) or { panic(err) }
	defer {
		r.destroy()
	}
	h1 := r.after(30, 1) or { panic(err) }
	h2 := r.after(10, 2) or { panic(err) }
	h3 := r.after(20, 3) or { panic(err) }
	assert h1.is_valid() && h2.is_valid() && h3.is_valid()
	assert h1.token() == 1 && h2.token() == 2 && h3.token() == 3

	mc.advance(35) or { panic(err) }
	mut ctx := bctx.background_with_clock(src) or { panic(err) }
	mut out := []Event{len: 4}
	defer {
		unsafe { out.free() }
	}
	n := r.wait_into(mut ctx, mut out) or { panic(err) }
	assert n == 3
	assert out[0].kind == .timer && out[0].token == 2
	assert out[1].kind == .timer && out[1].token == 3
	assert out[2].kind == .timer && out[2].token == 1
}

fn test_reactor_timer_unaffected_by_wall_clock_jump() {
	mut mc := make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or { panic(err) }
	mut r := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        4
		max_completions:   2
		poll_step:         time.millisecond
		clock:             src
	}) or { panic(err) }
	defer {
		r.destroy()
	}
	_ := r.after(50, 42) or { panic(err) }
	jump_ts := bclock.new_timestamp(9_999_999, 0, 0, .utc_z, 0, .manual) or { panic(err) }
	mc.set_wall(jump_ts) or { panic(err) }
	mc.advance(20) or { panic(err) }

	mut root := bctx.background_with_clock(src) or { panic(err) }
	mut sub, mut cancel := bctx.with_timeout_bounded(mut root, 1 * time.nanosecond, 2, 2) or {
		panic(err)
	}
	defer {
		cancel.close()
		sub.destroy()
	}
	mc.advance(2) or { panic(err) }
	mut out := []Event{len: 2}
	defer {
		unsafe { out.free() }
	}
	if _ := r.wait_into(mut sub, mut out) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		errors.destroy_error(err)
	}

	mc.advance(30) or { panic(err) }
	n := r.wait_into(mut root, mut out) or { panic(err) }
	assert n == 1
	assert out[0].kind == .timer && out[0].token == 42
}

fn test_reactor_cancel_timer_and_stale_handle() {
	mut mc_box := &bclock.ManualClock{}
	mc_tmp := make_manual_clock(0)
	unsafe {
		*mc_box = mc_tmp
	}
	src := mc_box.monotonic_source() or { panic(err) }
	mut r_box := &Reactor{}
	r_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        1
		max_completions:   2
		poll_step:         time.millisecond
		clock:             src
	}) or {
		unsafe { free(r_box) }
		panic(err)
	}
	unsafe {
		*r_box = r_tmp
	}
	mut r2_box := &Reactor{}
	r2_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        1
		max_completions:   2
		poll_step:         time.millisecond
		clock:             src
	}) or {
		unsafe { free(r2_box) }
		panic(err)
	}
	unsafe {
		*r2_box = r2_tmp
	}

	h1 := r_box.after(25, 1) or { panic(err) }
	if _ := r2_box.cancel_timer(h1) {
		assert false
	} else {
		assert errors.code_of(err) == err_store_mismatch
		assert errors.category_of(err) == .conflict
		errors.destroy_error(err)
	}
	c1 := r_box.cancel_timer(h1) or { panic(err) }
	assert c1 == true
	c2 := r_box.cancel_timer(h1) or { panic(err) }
	assert c2 == false

	h2 := r_box.after(50, 2) or { panic(err) }
	assert h2.is_valid()
	if _ := r_box.cancel_timer(h1) {
		assert false
	} else {
		assert errors.code_of(err) == err_stale_handle
		assert errors.category_of(err) == .conflict
		errors.destroy_error(err)
	}
	r2_box.destroy()
	r_box.destroy()
	unsafe {
		free(r2_box)
		free(r_box)
	}
	mc_box.destroy()
	unsafe { free(mc_box) }
}

fn wake_worker(r &Reactor) {
	time.sleep(2 * time.millisecond)
	r.wake() or { unsafe { err.free() } }
}

fn test_reactor_cross_thread_wake() {
	mut r_box := &Reactor{}
	r_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        2
		max_completions:   2
		poll_step:         5 * time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or {
		unsafe { free(r_box) }
		panic(err)
	}
	unsafe {
		*r_box = r_tmp
	}
	mut root := bctx.background()
	mut sub, mut cancel := bctx.with_timeout_bounded(mut root, 2 * time.second, 2, 2) or {
		panic(err)
	}
	t := spawn wake_worker(r_box)
	mut out := []Event{len: 2}
	n := r_box.wait_into(mut sub, mut out) or { panic(err) }
	t.wait()
	assert n == 1
	assert out[0].kind == .wake
	unsafe { out.free() }
	cancel.close()
	sub.destroy()
	r_box.destroy()
	unsafe { free(r_box) }
}

fn test_reactor_clock_domain_mismatch_and_validation() {
	mut mc := make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or { panic(err) }
	mut r := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        2
		max_completions:   2
		poll_step:         time.millisecond
		clock:             src
	}) or { panic(err) }
	defer {
		r.destroy()
	}
	mut sys_ctx := bctx.background()
	mut out := []Event{len: 2}
	defer {
		unsafe { out.free() }
	}
	if _ := r.wait_into(mut sys_ctx, mut out) {
		assert false
	} else {
		assert errors.code_of(err) == err_clock_domain_mismatch
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}

	mut empty := []Event{}
	mut man_ctx := bctx.background_with_clock(src) or { panic(err) }
	if _ := r.wait_into(mut man_ctx, mut empty) {
		assert false
	} else {
		assert errors.code_of(err) == err_buffer_too_small
		errors.destroy_error(err)
	}
	mut uninit_ctx := bctx.Context{}
	if _ := r.wait_into(mut uninit_ctx, mut out) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_context
		errors.destroy_error(err)
	}
}

fn test_reactor_completion_submit_cancel_and_deliver() {
	mut r_box := &Reactor{}
	r_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        2
		max_completions:   2
		poll_step:         time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or {
		unsafe { free(r_box) }
		panic(err)
	}
	unsafe {
		*r_box = r_tmp
	}
	mut buf := []u8{len: 16}
	buf[0] = 42
	buf_ptr := unsafe { &buf[0] }
	mut cap := &CompReadCapture{}
	h1 := r_box.try_submit(CompletionOp{
		token:     77
		buf_ptr:   buf_ptr
		buf_len:   16
		work:      dummy_comp_ok
		user_data: voidptr(cap)
	}) or { panic(err) }
	assert h1.is_valid()
	assert h1.id() == 1
	assert h1.token() == 77

	h2 := r_box.try_submit(CompletionOp{
		token: 88
		work:  dummy_comp_fail
	}) or { panic(err) }
	assert h2.id() == 2
	cc1 := r_box.cancel_completion(h2) or { panic(err) }
	assert cc1 == true
	cc2 := r_box.cancel_completion(h2) or { panic(err) }
	assert cc2 == false

	h3 := r_box.try_submit(CompletionOp{
		token: 99
		work:  dummy_comp_fail
	}) or { panic(err) }
	assert h3.id() == 3

	mut ctx_box := &bctx.Context{}
	unsafe {
		*ctx_box = bctx.background()
	}
	mut out := []Event{len: 4}
	n := r_box.wait_into(mut ctx_box, mut out) or { panic(err) }
	assert n == 2
	assert out[0].kind == .completion
	assert out[0].completion_id == h1.id()
	assert out[0].token == 77
	assert out[0].completion_bytes == 16
	assert out[0].completion_error_code == 0
	assert cap.got_ptr == voidptr(buf_ptr)
	assert cap.got_len == 16
	assert cap.first_byte == 42

	assert out[1].kind == .completion
	assert out[1].completion_id == h3.id()
	assert out[1].token == 99
	assert out[1].completion_error_code == 99001
	unsafe {
		buf.free()
		out.free()
		free(cap)
		free(ctx_box)
	}
	r_box.destroy()
	unsafe { free(r_box) }
}

fn test_reactor_close_and_overflow() {
	mut mc := make_manual_clock(max_u64 - 5)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or { panic(err) }
	mut r := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        2
		max_completions:   2
		poll_step:         time.millisecond
		clock:             src
	}) or { panic(err) }
	defer {
		r.destroy()
	}
	if _ := r.after(10, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}

	r.close()
	assert r.is_closed()
	if _ := r.after(1, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		assert errors.category_of(err) == .closed
		errors.destroy_error(err)
	}
	if _ := r.wake() {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
}

fn busy_wait_worker(r_ptr &Reactor, sem_ptr &sync.Semaphore, err_code &u64) {
	mut r := unsafe { &Reactor(r_ptr) }
	mut sem := unsafe { &sync.Semaphore(sem_ptr) }
	mut bg := bctx.background()
	mut ctx, mut cancel := bctx.with_timeout_bounded(mut bg, 2 * time.second, 2, 2) or {
		stdatomic.store_u64(err_code, u64(errors.code_of(err)))
		errors.destroy_error(err)
		sem.post()
		return
	}
	mut out := []Event{len: 2}
	sem.post()
	_ := r.wait_into(mut ctx, mut out) or {
		stdatomic.store_u64(err_code, u64(errors.code_of(err)))
		unsafe { err.free() }
		cancel.close()
		ctx.destroy()
		unsafe { out.free() }
		return
	}
	cancel.close()
	ctx.destroy()
	unsafe { out.free() }
}

fn test_reactor_wait_into_rejects_concurrent_waiter() {
	mut r_box := &Reactor{}
	r_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        2
		max_completions:   2
		poll_step:         5 * time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or {
		unsafe { free(r_box) }
		panic(err)
	}
	unsafe {
		*r_box = r_tmp
	}
	mut sem := sync.new_semaphore()
	mut err_arr := []u64{len: 1}
	t := spawn busy_wait_worker(r_box, sem, unsafe { &err_arr[0] })
	sem.wait()
	mut worker_waiting := false
	for _ in 0 .. 1000 {
		r_box.state.mtx.lock()
		w := r_box.state.waiting
		r_box.state.mtx.unlock()
		if w {
			worker_waiting = true
			break
		}
		time.sleep(1 * time.millisecond)
	}
	assert worker_waiting
	mut bg := bctx.background()
	mut ctx, mut cancel := bctx.with_timeout_bounded(mut bg, 2 * time.second, 2, 2) or {
		panic(err)
	}
	mut out := []Event{len: 2}
	if _ := r_box.wait_into(mut ctx, mut out) {
		assert false
	} else {
		assert errors.code_of(err) == err_busy
		errors.destroy_error(err)
	}
	cancel.close()
	ctx.destroy()
	r_box.wake() or { panic(err) }
	t.wait()
	assert stdatomic.load_u64(unsafe { &err_arr[0] }) == 0
	unsafe {
		err_arr.free()
		out.free()
	}
	sem.destroy()
	unsafe { free(sem) }
	r_box.destroy()
	unsafe { free(r_box) }
}

fn test_reactor_linux_pipe_readiness_and_stale_filter() {
	$if linux {
		mut fds := [2]i32{}
		assert C.pipe(&fds[0]) == 0
		rfd := int(fds[0])
		wfd := int(fds[1])
		defer {
			C.close(i32(rfd))
			C.close(i32(wfd))
		}
		mut r := new_reactor(ReactorConfig{
			max_registrations: 2
			max_timers:        2
			max_completions:   2
			poll_step:         5 * time.millisecond
			clock:             bctx.system_monotonic_source()
		}) or { panic(err) }
		defer {
			r.destroy()
		}
		mut reg := r.register_fd(rfd, Interest{ readable: true }, 123) or { panic(err) }
		assert reg.is_valid()
		assert reg.fd() == rfd
		assert reg.token() == 123

		byte_val := u8(7)
		assert C.write(i32(wfd), &byte_val, uint(1)) == 1
		mut ctx := bctx.background()
		mut out := []Event{len: 4}
		defer {
			unsafe { out.free() }
		}
		n := r.wait_into(mut ctx, mut out) or { panic(err) }
		assert n == 1
		assert out[0].kind == .readiness
		assert out[0].token == 123
		assert out[0].readable

		r.modify_fd(reg, Interest{ readable: true, writable: false }) or { panic(err) }
		r.deregister(mut reg) or { panic(err) }
		assert !reg.is_valid()

		// Write byte after deregister; short-deadline wait must time out with no stale readiness.
		assert C.write(i32(wfd), &byte_val, uint(1)) == 1
		mut root := bctx.background()
		mut sub, mut cancel := bctx.with_timeout_bounded(mut root, 10 * time.millisecond, 2, 2) or {
			panic(err)
		}
		if _ := r.wait_into(mut sub, mut out) {
			assert false
		} else {
			assert errors.code_of(err) == err_deadline_exceeded
			errors.destroy_error(err)
		}
		cancel.close()
		sub.destroy()

		// Re-register and close_registration idempotently
		mut reg2 := r.register_fd(rfd, Interest{ readable: true }, 456) or { panic(err) }
		r.close_registration(mut reg2) or { panic(err) }
		r.close_registration(mut reg2) or { panic(err) }
		assert !reg2.is_valid()
	}
}

fn test_reactor_linux_kernel_error_timeout_and_fd_ownership() ! {
	$if linux {
		mut r := new_reactor(ReactorConfig{
			max_registrations: 1
			max_timers:        1
			max_completions:   1
			poll_step:         time.millisecond
			clock:             bctx.system_monotonic_source()
		})!
		defer {
			r.destroy()
		}
		epfd := r.state.backend.epfd
		evfd := r.state.backend.evfd
		if _ := r.register_fd(epfd, Interest{ readable: true }, 80) {
			assert false, 'epoll cannot monitor itself'
		} else {
			assert errors.code_of(err) == err_os_failure
			errors.destroy_error(err)
		}

		mut fds := [2]i32{}
		assert C.pipe(&fds[0]) == 0
		defer {
			C.close(fds[1])
		}
		assert C.close(fds[0]) == 0
		mut reg := r.register_fd(int(fds[1]), Interest{ writable: true }, 81)!
		mut bg := bctx.background()
		mut ctx, mut cancel := bctx.with_timeout_bounded(mut bg, time.second, 2, 2)!
		mut out := []Event{len: 1}
		defer {
			cancel.close()
			ctx.destroy()
			unsafe { out.free() }
		}
		assert r.wait_into(mut ctx, mut out)! == 1
		assert out[0].kind == .readiness && out[0].token == 81 && out[0].error_flag
		r.deregister(mut reg)!
		assert !reg.is_valid()

		mut short, mut short_cancel := bctx.with_timeout_bounded(mut bg, 10 * time.millisecond,
			2, 2)!
		defer {
			short_cancel.close()
			short.destroy()
		}
		if _ := r.wait_into(mut short, mut out) {
			assert false, 'deregistered error readiness must not wake the reactor'
		} else {
			assert errors.code_of(err) == err_deadline_exceeded
			errors.destroy_error(err)
		}
		assert out[0].token == 81 && out[0].error_flag

		_ = r.register_fd(int(fds[1]), Interest{ writable: true }, 82)!
		r.destroy()
		assert C.fcntl(i32(epfd), i32(C.F_GETFD)) == -1
		assert C.fcntl(i32(evfd), i32(C.F_GETFD)) == -1
		assert C.fcntl(fds[1], i32(C.F_GETFD)) >= 0
	}
}

fn test_reactor_linux_saturated_eventfd_drains_and_rearms() ! {
	$if linux {
		mut r := new_reactor(ReactorConfig{
			max_registrations: 1
			max_timers:        1
			max_completions:   1
			poll_step:         time.millisecond
			clock:             bctx.system_monotonic_source()
		})!
		defer {
			r.destroy()
		}
		mut bg := bctx.background()
		mut ctx, mut cancel := bctx.with_timeout_bounded(mut bg, time.second, 2, 2)!
		mut out := []Event{len: 2}
		defer {
			cancel.close()
			ctx.destroy()
			unsafe { out.free() }
		}
		full := max_u64 - 1
		assert C.write(i32(r.state.backend.evfd), &full, uint(sizeof(u64))) == int(sizeof(u64))
		// The kernel rejects another write with EAGAIN, but the existing token suffices.
		r.wake()!
		assert stdatomic.load_u64(&r.state.backend.wake_syscalls) == 0
		assert r.wait_into(mut ctx, mut out)! == 1 && out[0].kind == .wake
		r.wake()!
		assert stdatomic.load_u64(&r.state.backend.wake_syscalls) == 1
		assert r.wait_into(mut ctx, mut out)! == 1 && out[0].kind == .wake
	}
}

fn test_reactor_linux_poll_failure_delivers_completions_before_reporting_error() ! {
	$if linux {
		mut r := new_reactor(ReactorConfig{
			max_registrations: 1
			max_timers:        1
			max_completions:   2
			poll_step:         time.millisecond
			clock:             bctx.system_monotonic_source()
		})!
		mut ctx := bctx.background()
		mut out := []Event{len: 3}
		defer {
			r.destroy()
			unsafe { out.free() }
		}
		epfd := r.state.backend.epfd
		r.state.backend.epfd = -1
		first := r.try_submit(CompletionOp{ token: 15, buf_len: 9, work: dummy_comp_ok })!
		second := r.try_submit(CompletionOp{ token: 15, work: dummy_comp_fail })!
		n := r.wait_into(mut ctx, mut out) or {
			r.state.backend.epfd = epfd
			return err
		}
		r.state.backend.epfd = epfd
		assert n == 2
		assert out[0].kind == .completion && out[0].completion_id == first.id()
		assert out[0].completion_bytes == 9 && !out[0].error_flag
		assert out[1].kind == .completion && out[1].completion_id == second.id()
		assert out[1].error_flag && out[1].completion_error_code == 99001

		later := r.try_submit(CompletionOp{ token: 17, work: dummy_comp_ok })!
		if _ := r.wait_into(mut ctx, mut out) {
			assert false, 'expected deferred error even after repairing epoll'
		} else {
			assert errors.code_of(err) == err_os_failure
			errors.destroy_error(err)
		}
		assert out[0].completion_id == first.id() && out[1].completion_id == second.id()
		n2 := r.wait_into(mut ctx, mut out)!
		assert n2 == 1 && out[0].kind == .completion && out[0].completion_id == later.id()
	}
}

fn test_reactor_linux_large_batch_and_atomic_registration_close() ! {
	$if linux {
		count := 80
		mut r := new_reactor(ReactorConfig{
			max_registrations: count
			max_timers:        1
			max_completions:   1
			poll_step:         time.millisecond
			clock:             bctx.system_monotonic_source()
		})!
		mut fds := []i32{cap: count}
		mut seen := []bool{len: count}
		mut out := []Event{len: count + 1}
		defer {
			r.destroy()
			for fd in fds {
				C.close(fd)
			}
			unsafe {
				fds.free()
				seen.free()
				out.free()
			}
		}
		mut first := Registration{}
		for i in 0 .. count {
			fd := C.eventfd(1, i32(C.EFD_CLOEXEC | C.EFD_NONBLOCK))
			assert fd >= 0
			fds << fd
			h := r.register_fd(int(fd), Interest{ readable: true }, u64(i))!
			if i == 0 {
				first = h
			}
		}
		epfd := r.state.backend.epfd
		r.state.backend.epfd = -1
		if _ := r.close_registration(mut first) {
			assert false, 'expected epoll deletion error'
		} else {
			assert errors.code_of(err) == err_os_failure
			errors.destroy_error(err)
		}
		r.state.backend.epfd = epfd
		assert first.is_valid() && first.fd() == int(fds[0])
		mut root := bctx.background()
		mut ctx, mut cancel := bctx.with_timeout_bounded(mut root, time.second, 2, 2)!
		defer {
			cancel.close()
			ctx.destroy()
		}
		n := r.wait_into(mut ctx, mut out)!
		assert n == count
		for i in 0 .. n {
			ev := out[i]
			assert ev.kind == .readiness && ev.readable && ev.token < u64(count)
			assert !seen[int(ev.token)]
			seen[int(ev.token)] = true
		}
		r.close_registration(mut first)!
		assert !first.is_valid()
		n2 := r.wait_into(mut ctx, mut out)!
		assert n2 == count - 1
		for i in 0 .. n2 {
			assert out[i].token != 0
		}
	}
}

fn test_reactor_linux_half_close_and_fairness_with_single_slot() ! {
	$if linux {
		mut pair := [2]i32{}
		assert C.socketpair(i32(C.AF_UNIX), i32(C.SOCK_STREAM | C.SOCK_CLOEXEC), 0, &pair[0]) == 0
		mut peer := pair[1]
		defer {
			if peer >= 0 {
				C.close(peer)
			}
			C.close(pair[0])
		}
		mut r := new_reactor(ReactorConfig{
			max_registrations: 1
			max_timers:        4
			max_completions:   2
			poll_step:         time.millisecond
			clock:             bctx.system_monotonic_source()
		})!
		mut out := []Event{len: 1}
		defer {
			r.destroy()
			unsafe { out.free() }
		}
		_ = r.register_fd(int(pair[0]), Interest{ readable: true }, 99)!
		byte_val := u8(42)
		assert C.write(peer, &byte_val, 1) == 1
		assert C.shutdown(peer, i32(C.SHUT_WR)) == 0
		mut root := bctx.background()
		mut ctx, mut cancel := bctx.with_timeout_bounded(mut root, time.second, 2, 2)!
		defer {
			cancel.close()
			ctx.destroy()
		}
		for i in 0 .. 4 {
			_ = r.after(0, u64(i + 1))!
		}
		for i in 0 .. 4 {
			n := r.wait_into(mut ctx, mut out)!
			assert n == 1
			if i % 2 == 0 {
				assert out[0].kind == .timer && out[0].token == u64(i / 2 + 1)
			} else {
				assert out[0].kind == .readiness && out[0].token == 99
				assert out[0].readable && out[0].read_hangup && !out[0].hangup
			}
		}
		mut received := u8(0)
		assert C.read(pair[0], &received, 1) == 1 && received == byte_val
		assert C.read(pair[0], &received, 1) == 0
		assert C.write(pair[0], &byte_val, 1) == 1
		assert C.read(peer, &received, 1) == 1 && received == byte_val
		assert C.close(peer) == 0
		peer = -1
		for _ in 0 .. 2 {
			n := r.wait_into(mut ctx, mut out)!
			assert n == 1 && out[0].kind == .timer
			n2 := r.wait_into(mut ctx, mut out)!
			assert n2 == 1 && out[0].kind == .readiness && out[0].hangup
		}
	}
}

struct CloseOnCompletion {
mut:
	r   Reactor
	reg Registration
}

fn close_fd_in_completion(data voidptr, _ &u8, _ int) !int {
	mut state := unsafe { &CloseOnCompletion(data) }
	state.r.close_registration(mut state.reg)!
	return 0
}

fn test_reactor_linux_reserved_slot_filters_callback_deregistration_and_preserves_timers() ! {
	$if linux {
		fd := C.eventfd(1, i32(C.EFD_CLOEXEC | C.EFD_NONBLOCK))
		assert fd >= 0
		defer {
			C.close(fd)
		}
		mut r := new_reactor(ReactorConfig{
			max_registrations: 1
			max_timers:        1
			max_completions:   2
			poll_step:         time.millisecond
			clock:             bctx.system_monotonic_source()
		})!
		mut out := []Event{len: 2}
		defer {
			r.destroy()
			unsafe { out.free() }
		}
		reg := r.register_fd(int(fd), Interest{ readable: true }, 99)!
		mut root := bctx.background()
		mut ctx, mut cancel := bctx.with_timeout_bounded(mut root, time.second, 2, 2)!
		defer {
			cancel.close()
			ctx.destroy()
		}
		for _ in 0 .. 2 {
			_ = r.try_submit(CompletionOp{ work: dummy_comp_ok })!
		}
		n := r.wait_into(mut ctx, mut out)!
		assert n == 2 && out[0].kind == .completion && out[1].kind == .completion

		owner := r.clone_handle()!
		mut removal := &CloseOnCompletion{ r: owner, reg: reg }
		defer {
			removal.r.destroy()
			unsafe { free(removal) }
		}
		closes := r.try_submit(CompletionOp{
			work:      close_fd_in_completion
			user_data: voidptr(removal)
		})!
		n2 := r.wait_into(mut ctx, mut out)!
		assert n2 == 1 && out[0].completion_id == closes.id() && !out[0].error_flag
		assert !removal.reg.is_valid()

		r.wake()!
		rearm := r.wait_into(mut ctx, mut out)!
		assert rearm == 1 && out[0].kind == .wake
		_ = r.register_fd(int(fd), Interest{ readable: true }, 100)!
		_ = r.after(0, 66)!
		for _ in 0 .. 2 {
			_ = r.try_submit(CompletionOp{ work: dummy_comp_ok })!
		}
		n3 := r.wait_into(mut ctx, mut out)!
		assert n3 == 2 && out[0].kind == .completion && out[1].kind == .completion
		later := r.try_submit(CompletionOp{ work: dummy_comp_ok })!
		n4 := r.wait_into(mut ctx, mut out)!
		assert n4 == 2 && out[0].kind == .timer && out[0].token == 66
		assert out[1].kind == .readiness && out[1].token == 100
		n5 := r.wait_into(mut ctx, mut out)!
		assert n5 == 2 && out[0].kind == .completion && out[0].completion_id == later.id()
		assert out[1].kind == .readiness && out[1].token == 100
	}
}

fn test_reactor_linux_single_slot_probe_error_does_not_pin_priority() ! {
	$if linux {
		fd := C.eventfd(0, i32(C.EFD_CLOEXEC | C.EFD_NONBLOCK))
		assert fd >= 0
		defer {
			C.close(fd)
		}
		mut r := new_reactor(ReactorConfig{
			max_registrations: 1
			max_timers:        1
			max_completions:   2
			poll_step:         time.millisecond
			clock:             bctx.system_monotonic_source()
		})!
		mut out := []Event{len: 1}
		defer {
			r.destroy()
			unsafe { out.free() }
		}
		_ = r.register_fd(int(fd), Interest{ readable: true }, 99)!
		_ = r.try_submit(CompletionOp{ work: dummy_comp_ok })!
		later := r.try_submit(CompletionOp{ work: dummy_comp_ok })!
		mut ctx := bctx.background()
		_ = r.wait_into(mut ctx, mut out)!
		epfd := r.state.backend.epfd
		r.state.backend.epfd = -1
		if _ := r.wait_into(mut ctx, mut out) {
			assert false, 'expected an error before writing events'
		} else {
			assert errors.code_of(err) == err_os_failure
			errors.destroy_error(err)
		}
		n := r.wait_into(mut ctx, mut out) or {
			r.state.backend.epfd = epfd
			return err
		}
		r.state.backend.epfd = epfd
		assert n == 1 && out[0].kind == .completion && out[0].completion_id == later.id()

		_ = r.try_submit(CompletionOp{ work: dummy_comp_ok })!
		_ = r.try_submit(CompletionOp{ work: dummy_comp_ok })!
		r.wake()!
		counter := u64(1)
		assert C.write(fd, &counter, uint(sizeof(u64))) == int(sizeof(u64))
		mut bounded, mut cancel := bctx.with_timeout_bounded(mut ctx, time.second, 2, 2)!
		defer {
			cancel.close()
			bounded.destroy()
		}
		mut readiness := -1
		mut wakes := 0
		mut completions := 0
		for i in 0 .. 4 {
			_ = r.wait_into(mut bounded, mut out)!
			match out[0].kind {
				.readiness {
					readiness = i
					mut consumed := u64(0)
					assert C.read(fd, &consumed, uint(sizeof(u64))) == int(sizeof(u64))
				}
				.wake { wakes++ }
				.completion { completions++ }
				else {
					assert false
				}
			}
		}
		assert readiness >= 0 && readiness <= 1 && wakes == 1 && completions == 2
	}
}

fn test_reactor_linux_close_registration_allows_reuse_after_fd_was_closed() ! {
	$if linux {
		mut fd := C.eventfd(0, i32(C.EFD_CLOEXEC | C.EFD_NONBLOCK))
		assert fd >= 0
		defer {
			if fd >= 0 {
				C.close(fd)
			}
		}
		mut r := new_reactor(ReactorConfig{
			max_registrations: 1
			max_timers:        1
			max_completions:   1
			poll_step:         time.millisecond
			clock:             bctx.system_monotonic_source()
		})!
		defer {
			r.destroy()
		}
		mut reg := r.register_fd(int(fd), Interest{ readable: true }, 1)!
		mut stale := reg
		mut empty := Reactor{}
		if _ := empty.close_registration(mut reg) {
			assert false, 'an uninitialized receiver must not consume a live handle'
		} else {
			assert errors.code_of(err) == err_uninitialized
			errors.destroy_error(err)
		}
		assert C.close(fd) == 0
		r.close_registration(mut reg)!
		assert !reg.is_valid()
		fd = C.eventfd(1, i32(C.EFD_CLOEXEC | C.EFD_NONBLOCK))
		assert fd >= 0
		_ = r.register_fd(int(fd), Interest{ readable: true }, 2)!
		r.close_registration(mut stale)!
		assert !stale.is_valid()
		mut root := bctx.background()
		mut ctx, mut cancel := bctx.with_timeout_bounded(mut root, time.second, 2, 2)!
		mut out := []Event{len: 2}
		defer {
			cancel.close()
			ctx.destroy()
			unsafe { out.free() }
		}
		n := r.wait_into(mut ctx, mut out)!
		assert n == 1 && out[0].kind == .readiness && out[0].token == 2
	}
}

fn assert_completion_canceled(mut r Reactor, h CompletionHandle) {
	canceled := r.cancel_completion(h) or { panic(err) }
	assert canceled
}

fn assert_completion_stale(mut r Reactor, h CompletionHandle) {
	if _ := r.cancel_completion(h) {
		assert false, 'reused generation must not cancel a new entry'
	} else {
		assert errors.code_of(err) == err_stale_handle
		errors.destroy_error(err)
	}
}

fn test_reactor_completion_queue_cancels_head_tail_and_only_entry() ! {
	mut r := new_reactor(ReactorConfig{
		max_registrations: 1
		max_timers:        1
		max_completions:   3
		poll_step:         time.millisecond
		clock:             bctx.system_monotonic_source()
	})!
	mut out := []Event{len: 3}
	defer {
		r.destroy()
		unsafe { out.free() }
	}
	op := CompletionOp{ work: dummy_comp_ok }
	a := r.try_submit(op)!
	b := r.try_submit(op)!
	c := r.try_submit(op)!
	cancel_order := [a, c, b]!
	for h in cancel_order {
		assert_completion_canceled(mut r, h)
	}
	d := r.try_submit(op)!
	e := r.try_submit(op)!
	f := r.try_submit(op)!
	assert_completion_stale(mut r, b)
	assert_completion_canceled(mut r, e)
	mut ctx := bctx.background()
	n := r.wait_into(mut ctx, mut out)!
	assert n == 2
	assert out[0].kind == .completion && out[0].completion_id == d.id()
	assert out[1].kind == .completion && out[1].completion_id == f.id()
}

fn plain_err_comp(_ voidptr, _ &u8, _ int) !int {
	return error('plain')
}

fn cancel_after_delay_worker(cancel_ptr &bctx.Cancel) {
	time.sleep(5 * time.millisecond)
	mut c := unsafe { &bctx.Cancel(cancel_ptr) }
	c.cancel()
}

fn close_after_delay_worker(r_ptr &Reactor) {
	time.sleep(5 * time.millisecond)
	mut r := unsafe { &Reactor(r_ptr) }
	r.close()
}

fn test_reactor_mid_wait_cancel_and_close_no_spurious_wake() {
	mut r := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        2
		max_completions:   2
		poll_step:         50 * time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or { panic(err) }
	mut root := bctx.background()
	mut sub, mut cancel := bctx.with_cancel_bounded(mut root, 2, 2) or { panic(err) }
	mut cancel_box := &bctx.Cancel{}
	unsafe {
		*cancel_box = cancel
	}
	mut out := []Event{len: 2}
	t1 := spawn cancel_after_delay_worker(cancel_box)
	if _ := r.wait_into(mut sub, mut out) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	t1.wait()

	// Pre-canceled context returns err_canceled immediately.
	if _ := r.wait_into(mut sub, mut out) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}

	// Mid-wait close returns err_closed (not spurious .wake).
	mut bg := bctx.background()
	mut r2_box := &Reactor{}
	r2_tmp := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        2
		max_completions:   2
		poll_step:         50 * time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or {
		unsafe { free(r2_box) }
		panic(err)
	}
	unsafe {
		*r2_box = r2_tmp
	}
	t2 := spawn close_after_delay_worker(r2_box)
	if _ := r2_box.wait_into(mut bg, mut out) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
	t2.wait()
	unsafe { out.free() }
	cancel_box.close()
	unsafe { free(cancel_box) }
	sub.destroy()
	r.destroy()
	r2_box.destroy()
	unsafe { free(r2_box) }
}

fn test_reactor_timer_bounds_and_plain_completion_error() {
	mut mc := make_manual_clock(0)
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source() or { panic(err) }
	mut r := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        3
		max_completions:   2
		poll_step:         time.millisecond
		clock:             src
	}) or { panic(err) }
	defer {
		r.destroy()
	}
	_ = r.after(10, 1) or { panic(err) }
	_ = r.after(10, 2) or { panic(err) }
	_ = r.after(10, 3) or { panic(err) }
	if _ := r.after(10, 4) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}

	// Exact due boundary: 9 -> none, 10 -> [1, 2, 3] tie-break order.
	mut root := bctx.background_with_clock(src) or { panic(err) }
	mut tctx, mut tcancel := bctx.with_timeout_bounded(mut root, 9 * time.nanosecond, 2, 2) or {
		panic(err)
	}
	mc.advance(9) or { panic(err) }
	mut out := []Event{len: 4}
	defer {
		unsafe { out.free() }
	}
	if _ := r.wait_into(mut tctx, mut out) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		errors.destroy_error(err)
	}
	tcancel.close()
	tctx.destroy()

	mc.advance(1) or { panic(err) } // clock is now 10
	n := r.wait_into(mut root, mut out) or { panic(err) }
	assert n == 3
	assert out[0].token == 1 && out[1].token == 2 && out[2].token == 3

	// Plain error('plain') completion must set error_flag == true and non-zero completion_error_code.
	_ = r.try_submit(CompletionOp{
		token: 55
		work:  plain_err_comp
	}) or { panic(err) }
	n2 := r.wait_into(mut root, mut out) or { panic(err) }
	assert n2 == 1
	assert out[0].kind == .completion
	assert out[0].error_flag == true
	assert out[0].completion_error_code != 0

	// clone_handle preserves shared reactor state and wakes cleanly.
	mut r_clone := r.clone_handle() or { panic(err) }
	r_clone.wake() or { panic(err) }
	r_clone.destroy()
	nw := r.wait_into(mut root, mut out) or { panic(err) }
	assert nw == 1 && out[0].kind == .wake
}

fn coalesced_comp_ok(_ voidptr, _ &u8, len int) !int {
	return len
}

fn delayed_submit_worker(r_ptr &Reactor) {
	time.sleep(5 * time.millisecond)
	mut r := unsafe { &Reactor(r_ptr) }
	_ = r.try_submit(CompletionOp{
		token:   371
		buf_len: 8
		work:    coalesced_comp_ok
	}) or {
		errors.destroy_error(err)
		return
	}
}

fn delayed_timer_worker(r_ptr &Reactor) {
	time.sleep(5 * time.millisecond)
	mut r := unsafe { &Reactor(r_ptr) }
	_ = r.after(u64(1 * time.millisecond), 372) or {
		errors.destroy_error(err)
		return
	}
}

fn delayed_wake_worker(r_ptr &Reactor) {
	time.sleep(5 * time.millisecond)
	r_ptr.wake() or { errors.destroy_error(err) }
}

fn test_reactor_wakeup_coalescing_reduces_syscalls() {
	mut r := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        4
		max_completions:   4
		poll_step:         20 * time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or { panic(err) }
	defer {
		r.destroy()
	}

	// 1,000 consecutive wake() calls before wait_into must coalesce to exactly 1 backend wake.
	for _ in 0 .. 1000 {
		r.wake() or { panic(err) }
	}
	assert stdatomic.load_u64(&r.state.backend.wake_syscalls) == 1

	mut bg := bctx.background()
	mut out := []Event{len: 4}
	defer {
		unsafe { out.free() }
	}
	n := r.wait_into(mut bg, mut out) or { panic(err) }
	assert n == 1 && out[0].kind == .wake

	// Re-arm on next blocking wait_into + cross-thread wake must deliver without lost wakeup.
	mut r_box := &Reactor{}
	r2 := new_reactor(ReactorConfig{
		max_registrations: 2
		max_timers:        4
		max_completions:   4
		poll_step:         500 * time.millisecond
		clock:             bctx.system_monotonic_source()
	}) or {
		unsafe { free(r_box) }
		panic(err)
	}
	unsafe {
		*r_box = r2
	}
	defer {
		r_box.destroy()
		unsafe { free(r_box) }
	}

	// Pre-populate and drain once, then test all 3 wake paths (completion, earlier timer, user wake)
	// well under the 500ms poll_step (proving zero lost wakeups after re-arm).
	r_box.wake() or { panic(err) }
	assert (r_box.wait_into(mut bg, mut out) or { 0 }) == 1

	// Path 1: completion wakeup
	t1 := spawn delayed_submit_worker(r_box)
	t_start1 := time.sys_mono_now()
	n1 := r_box.wait_into(mut bg, mut out) or { panic(err) }
	dt1 := time.sys_mono_now() - t_start1
	t1.wait()
	assert n1 == 1 && out[0].kind == .completion && out[0].token == 371
	assert dt1 < i64(300 * time.millisecond)

	// Path 2: earlier timer wakeup while a distant timer (5s) is already scheduled
	_ = r_box.after(u64(5 * time.second), 999) or { panic(err) }
	t2 := spawn delayed_timer_worker(r_box)
	t_start2 := time.sys_mono_now()
	n2 := r_box.wait_into(mut bg, mut out) or { panic(err) }
	dt2 := time.sys_mono_now() - t_start2
	t2.wait()
	assert n2 == 1 && out[0].kind == .timer && out[0].token == 372
	assert dt2 < i64(300 * time.millisecond)

	// Path 3: user wake after re-arm
	t3 := spawn delayed_wake_worker(r_box)
	t_start3 := time.sys_mono_now()
	n3 := r_box.wait_into(mut bg, mut out) or { panic(err) }
	dt3 := time.sys_mono_now() - t_start3
	t3.wait()
	assert n3 == 1 && out[0].kind == .wake
	assert dt3 < i64(300 * time.millisecond)
}
