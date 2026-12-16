module actors

import base.clock
import base.context as bctx
import base.errors
import sync
import sync.stdatomic
import time

fn test_mailbox_bounded_fifo_and_full_non_error() {
	mut mb := unsafe { &Mailbox[int](voidptr(vcalloc(int(sizeof(Mailbox[int]))))) }
	assert !isnil(mb)
	unsafe {
		*mb = new_mailbox[int](MailboxConfig{
			capacity: 2
		}) or {
			err.free()
			free(mb)
			assert false
			return
		}
	}
	assert mb.cap() == 2
	assert mb.len() == 0
	assert !mb.is_closed()

	ok1 := mb.try_send(10) or {
		unsafe { err.free() }
		assert false
		return
	}
	ok2 := mb.try_send(20) or {
		unsafe { err.free() }
		assert false
		return
	}
	ok3 := mb.try_send(30) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert ok1
	assert ok2
	assert !ok3
	assert mb.len() == 2

	v1, got1 := mb.try_receive() or {
		unsafe { err.free() }
		assert false
		return
	}
	v2, got2 := mb.try_receive() or {
		unsafe { err.free() }
		assert false
		return
	}
	_, got3 := mb.try_receive() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert got1 && v1 == 10
	assert got2 && v2 == 20
	assert !got3
	mb.destroy()
	unsafe {
		free(mb)
	}
}

fn test_mailbox_close_rejects_send_and_drains() {
	mut mb := unsafe { &Mailbox[int](voidptr(vcalloc(int(sizeof(Mailbox[int]))))) }
	assert !isnil(mb)
	unsafe {
		*mb = new_mailbox[int](MailboxConfig{
			capacity:    4
			zero_on_pop: true
		}) or {
			err.free()
			free(mb)
			assert false
			return
		}
	}
	assert mb.try_send(1) or { false }
	assert mb.try_send(2) or { false }
	assert mb.try_send(3) or { false }
	mb.close()
	assert mb.is_closed()

	if _ := mb.try_send(4) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		assert errors.category_of(err) == .closed
		errors.destroy_error(err)
	}

	v1, g1 := mb.try_receive() or {
		unsafe { err.free() }
		assert false
		return
	}
	v2, g2 := mb.try_receive() or {
		unsafe { err.free() }
		assert false
		return
	}
	v3, g3 := mb.try_receive() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert g1 && v1 == 1
	assert g2 && v2 == 2
	assert g3 && v3 == 3

	if _, _ := mb.try_receive() {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
	mb.destroy()
	unsafe {
		free(mb)
	}
}

fn test_mailbox_blocking_send_cancel_and_timeout() {
	mut mb := unsafe { &Mailbox[int](voidptr(vcalloc(int(sizeof(Mailbox[int]))))) }
	assert !isnil(mb)
	unsafe {
		*mb = new_mailbox[int](MailboxConfig{
			capacity: 1
		}) or {
			err.free()
			free(mb)
			assert false
			return
		}
	}
	assert mb.try_send(1) or { false }

	mut bg := unsafe { &bctx.Context(voidptr(vcalloc(int(sizeof(bctx.Context))))) }
	assert !isnil(bg)
	unsafe {
		*bg = bctx.background()
	}
	mut ctx := unsafe { &bctx.Context(voidptr(vcalloc(int(sizeof(bctx.Context))))) }
	assert !isnil(ctx)
	mut cancel := unsafe { &bctx.Cancel(voidptr(vcalloc(int(sizeof(bctx.Cancel))))) }
	assert !isnil(cancel)
	unsafe {
		*ctx, *cancel = bctx.with_cancel(mut bg, bctx.ContextOptions{
			max_callbacks: 4
			max_children:  4
		}) or {
			err.free()
			free(cancel)
			free(ctx)
			free(bg)
			mb.destroy()
			free(mb)
			assert false
			return
		}
	}
	cancel.cancel()
	if _ := mb.send(mut ctx, 2) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	cancel.close()
	ctx.destroy()
	unsafe {
		free(cancel)
		free(ctx)
		free(bg)
	}

	mut mc := unsafe { &clock.ManualClock(voidptr(vcalloc(int(sizeof(clock.ManualClock))))) }
	assert !isnil(mc)
	unsafe {
		*mc = clock.new_manual_clock(clock.now_utc(), 0) or {
			err.free()
			free(mc)
			mb.destroy()
			free(mb)
			assert false
			return
		}
	}
	mc_src := mc.monotonic_source() or {
		unsafe { err.free() }
		mc.destroy()
		unsafe {
			free(mc)
		}
		mb.destroy()
		unsafe {
			free(mb)
		}
		assert false
		return
	}
	mut mbg := unsafe { &bctx.Context(voidptr(vcalloc(int(sizeof(bctx.Context))))) }
	assert !isnil(mbg)
	unsafe {
		*mbg = bctx.background_with_clock(mc_src) or {
			err.free()
			free(mbg)
			mc.destroy()
			free(mc)
			mb.destroy()
			free(mb)
			assert false
			return
		}
	}
	mut tctx := unsafe { &bctx.Context(voidptr(vcalloc(int(sizeof(bctx.Context))))) }
	assert !isnil(tctx)
	mut tcancel := unsafe { &bctx.Cancel(voidptr(vcalloc(int(sizeof(bctx.Cancel))))) }
	assert !isnil(tcancel)
	unsafe {
		*tctx, *tcancel = bctx.with_timeout(mut mbg, 10 * time.millisecond, bctx.ContextOptions{
			max_callbacks: 4
			max_children:  4
		}) or {
			err.free()
			free(tcancel)
			free(tctx)
			free(mbg)
			mc.destroy()
			free(mc)
			mb.destroy()
			free(mb)
			assert false
			return
		}
	}
	mc.advance(15 * time.millisecond) or {
		unsafe { err.free() }
		assert false
		return
	}
	if _ := mb.send(mut tctx, 2) {
		assert false
	} else {
		assert errors.code_of(err) == err_deadline_exceeded
		errors.destroy_error(err)
	}
	tcancel.close()
	tctx.destroy()
	unsafe {
		free(tcancel)
		free(tctx)
		free(mbg)
	}
	mc.destroy()
	unsafe {
		free(mc)
	}
	mb.destroy()
	unsafe {
		free(mb)
	}
}

fn test_actor_zero_value_uninitialized_rejected() {
	mut a := Actor[int, int]{}
	if _ := a.start() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}
	if _ := a.actor_ref() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	if _ := a.state_copy() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	mut r := ActorRef[int]{}
	assert !r.is_valid()
	assert r.actor_id() == 0
	assert r.generation() == 0
	if _ := r.try_send(1) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
}

struct IntState {
mut:
	val int
}

fn actor_fifo_handler(_ &bctx.Context, mut state IntState, msg int) ! {
	state.val = state.val * 10 + msg
}

fn test_actor_single_writer_fifo_order_sensitive() {
	mut a := unsafe { &Actor[IntState, int](voidptr(vcalloc(int(sizeof(Actor[IntState, int]))))) }
	assert !isnil(a)
	unsafe {
		*a = new_actor[IntState, int](ActorConfig{
			mailbox_capacity: 8
			max_callbacks:    4
			max_children:     4
			on_handler_error: .continue_running
		}, IntState{ val: 0 }, actor_fifo_handler) or {
			err.free()
			free(a)
			assert false
			return
		}
	}
	assert a.stats().status == .idle
	if _ := a.actor_ref() {
		assert false
	} else {
		assert errors.code_of(err) == err_not_started
		errors.destroy_error(err)
	}

	a.start() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert a.stats().status == .running
	mut r := unsafe { &ActorRef[int](voidptr(vcalloc(int(sizeof(ActorRef[int]))))) }
	assert !isnil(r)
	unsafe {
		*r = a.actor_ref() or {
			err.free()
			free(r)
			a.destroy()
			free(voidptr(a))
			assert false
			return
		}
	}
	assert r.is_valid()
	assert r.generation() == 1

	mut msgs := [1, 2, 3, 4]
	for m in msgs {
		assert r.try_send(m) or { false }
	}
	unsafe {
		msgs.free()
	}
	a.stop(.drain) or {
		unsafe { err.free() }
		assert false
		return
	}
	st := a.stats()
	assert st.status == .stopped
	assert st.processed == 4
	val := a.state_copy() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert val.val == 1234
	r.destroy()
	a.destroy()
	unsafe {
		free(voidptr(r))
		free(voidptr(a))
	}
}

fn test_actor_ref_stale_after_stop_and_restart() {
	mut a := unsafe { &Actor[IntState, int](voidptr(vcalloc(int(sizeof(Actor[IntState, int]))))) }
	assert !isnil(a)
	unsafe {
		*a = new_actor[IntState, int](ActorConfig{
			mailbox_capacity: 4
			max_callbacks:    4
			max_children:     4
			on_handler_error: .continue_running
		}, IntState{ val: 0 }, actor_fifo_handler) or {
			err.free()
			free(a)
			assert false
			return
		}
	}
	a.start() or {
		unsafe { err.free() }
		assert false
		return
	}
	mut ref1 := unsafe { &ActorRef[int](voidptr(vcalloc(int(sizeof(ActorRef[int]))))) }
	assert !isnil(ref1)
	unsafe {
		*ref1 = a.actor_ref() or {
			err.free()
			free(ref1)
			a.destroy()
			free(voidptr(a))
			assert false
			return
		}
	}
	if _ := a.stop(.unset) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}

	a.stop(.drain) or {
		unsafe { err.free() }
		assert false
		return
	}
	if _ := ref1.try_send(1) {
		assert false
	} else {
		assert errors.code_of(err) == err_stale_ref
		assert errors.category_of(err) == .conflict
		errors.destroy_error(err)
	}

	a.restart(IntState{ val: 7 }) or {
		unsafe { err.free() }
		assert false
		return
	}
	// Old ref1 must remain stale even after restart!
	if _ := ref1.try_send(2) {
		assert false
	} else {
		assert errors.code_of(err) == err_stale_ref
		errors.destroy_error(err)
	}
	mut ref2 := unsafe { &ActorRef[int](voidptr(vcalloc(int(sizeof(ActorRef[int]))))) }
	assert !isnil(ref2)
	unsafe {
		*ref2 = a.actor_ref() or {
			err.free()
			free(ref2)
			ref1.destroy()
			free(ref1)
			a.destroy()
			free(voidptr(a))
			assert false
			return
		}
	}
	assert ref2.generation() == 2
	assert ref2.try_send(9) or { false }
	a.stop(.drain) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert (a.state_copy() or {
		IntState{
			val: -1
		}
	}).val == 79
	assert a.stats().restarts == 1
	assert a.stats().generation == 2
	ref2.destroy()
	ref1.destroy()
	a.destroy()
	unsafe {
		free(voidptr(ref2))
		free(voidptr(ref1))
		free(voidptr(a))
	}
}

fn actor_err_handler(_ &bctx.Context, mut state IntState, msg int) ! {
	if msg < 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'negative message')
	}
	state.val += msg
}

fn test_actor_handler_error_policies_and_immediate_stop() {
	// .stop_actor transitions to .failed and closes incarnation
	mut a := unsafe { &Actor[IntState, int](voidptr(vcalloc(int(sizeof(Actor[IntState, int]))))) }
	assert !isnil(a)
	unsafe {
		*a = new_actor[IntState, int](ActorConfig{
			mailbox_capacity: 4
			max_callbacks:    4
			max_children:     4
			on_handler_error: .stop_actor
		}, IntState{ val: 0 }, actor_err_handler) or {
			err.free()
			free(voidptr(a))
			assert false
			return
		}
	}
	a.start() or {
		unsafe { err.free() }
		a.destroy()
		unsafe { free(voidptr(a)) }
		assert false
		return
	}
	mut r := unsafe { &ActorRef[int](voidptr(vcalloc(int(sizeof(ActorRef[int]))))) }
	assert !isnil(r)
	unsafe {
		*r = a.actor_ref() or {
			err.free()
			free(voidptr(r))
			a.destroy()
			free(voidptr(a))
			assert false
			return
		}
	}
	assert r.try_send(5) or { false }
	assert r.try_send(-1) or { false }
	for _ in 0 .. 200 {
		if a.stats().status == .failed {
			break
		}
		time.sleep(2 * time.millisecond)
	}
	assert a.stats().status == .failed
	assert a.stats().failed == 1
	assert a.stats().processed == 1
	assert (a.state_copy() or {
		IntState{
			val: -1
		}
	}).val == 5

	// Restart from .failed and test .immediate stop discarding queued messages
	a.restart(IntState{ val: 0 }) or {
		unsafe { err.free() }
		r.destroy()
		a.destroy()
		unsafe {
			free(voidptr(r))
			free(voidptr(a))
		}
		assert false
		return
	}
	a.stop(.immediate) or {
		unsafe { err.free() }
		r.destroy()
		a.destroy()
		unsafe {
			free(voidptr(r))
			free(voidptr(a))
		}
		assert false
		return
	}
	assert a.stats().status == .stopped
	r.destroy()
	a.destroy()
	unsafe {
		free(voidptr(r))
		free(voidptr(a))
	}
}

fn reentrant_state_copy_handler(_ &bctx.Context, mut state IntState, msg int) ! {
	state.val += msg
}

fn test_actor_concurrent_state_copy_no_deadlock() {
	mut a := new_actor[IntState, int](ActorConfig{
		mailbox_capacity: 64
		max_callbacks:    4
		max_children:     4
		on_handler_error: .continue_running
	}, IntState{ val: 0 }, reentrant_state_copy_handler) or {
		unsafe { err.free() }
		assert false
		return
	}
	a.start() or {
		unsafe { err.free() }
		assert false
		return
	}
	mut r := a.actor_ref() or {
		unsafe { err.free() }
		assert false
		return
	}
	mut bg := bctx.background()
	for i in 1 .. 51 {
		r.send(mut bg, i) or {
			unsafe { err.free() }
			assert false
			return
		}
		_ := a.state_copy() or {
			unsafe { err.free() }
			assert false
			return
		}
	}
	a.stop(.drain) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert (a.state_copy() or {
		IntState{
			val: -1
		}
	}).val == 1275
	r.destroy()
	a.destroy()
}

struct ResetCounter {
mut:
	count int
}

fn reset_counter_cb(user_data voidptr) {
	if user_data == unsafe { nil } {
		return
	}
	mut p := unsafe { &ResetCounter(user_data) }
	p.count++
}

fn test_supervisor_one_for_one_and_window_expiry() {
	mut mc := clock.new_manual_clock(clock.now_utc(), 0) or {
		unsafe { err.free() }
		assert false
		return
	}
	mc_src := mc.monotonic_source() or {
		unsafe { err.free() }
		assert false
		return
	}
	mut sup := new_supervisor(SupervisorConfig{
		max_children: 4
		max_restarts: 2
		window_ns:    100
		strategy:     .one_for_one
		clock:        mc_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut resets := ResetCounter{}
	h := sup.add_child(ChildSpec{
		id:        1
		restart:   .on_failure
		reset_fn:  reset_counter_cb
		user_data: voidptr(&resets)
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	d1 := sup.evaluate_failure(h) or {
		unsafe { err.free() }
		assert false
		return
	}
	d2 := sup.evaluate_failure(h) or {
		unsafe { err.free() }
		assert false
		return
	}
	d3 := sup.evaluate_failure(h) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert d1 == .restarted_one
	assert d2 == .restarted_one
	assert d3 == .escalated
	assert resets.count == 2
	assert sup.stats().escalated

	if _ := sup.evaluate_failure(h) {
		assert false
	} else {
		assert errors.code_of(err) == err_escalated
		assert errors.category_of(err) == .unavailable
		errors.destroy_error(err)
	}

	sup.reset_budget()
	assert !sup.stats().escalated

	// Window expiry replenishes budget
	mut mc2_mut := clock.new_manual_clock(clock.now_utc(), 0) or {
		unsafe { err.free() }
		assert false
		return
	}
	mc2_src := mc2_mut.monotonic_source() or {
		unsafe { err.free() }
		assert false
		return
	}
	mut sup2 := new_supervisor(SupervisorConfig{
		max_children: 2
		max_restarts: 1
		window_ns:    100
		strategy:     .one_for_one
		clock:        mc2_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	h2 := sup2.add_child(ChildSpec{
		id:      1
		restart: .on_failure
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert sup2.evaluate_failure(h2) or {
		unsafe { err.free() }
		SupervisionDecision.unset
	} == .restarted_one
	mc2_mut.advance(150) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert sup2.evaluate_failure(h2) or {
		unsafe { err.free() }
		SupervisionDecision.unset
	} == .restarted_one
	assert !sup2.stats().escalated
	assert sup2.stats().total_restarts == 2
	sup2.destroy()
	mc2_mut.destroy()
	sup.destroy()
	mc.destroy()
}

fn test_supervisor_one_for_all_resets_all_children() {
	mut mc := clock.new_manual_clock(clock.now_utc(), 0) or {
		unsafe { err.free() }
		assert false
		return
	}
	mc_src := mc.monotonic_source() or {
		unsafe { err.free() }
		assert false
		return
	}
	mut sup := new_supervisor(SupervisorConfig{
		max_children: 3
		max_restarts: 2
		window_ns:    1000
		strategy:     .one_for_all
		clock:        mc_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut c1 := ResetCounter{}
	mut c2 := ResetCounter{}
	mut c3 := ResetCounter{}
	h1 := sup.add_child(ChildSpec{
		id:        1
		restart:   .on_failure
		reset_fn:  reset_counter_cb
		user_data: voidptr(&c1)
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	_ := sup.add_child(ChildSpec{
		id:        2
		restart:   .on_failure
		reset_fn:  reset_counter_cb
		user_data: voidptr(&c2)
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	_ := sup.add_child(ChildSpec{
		id:        3
		restart:   .on_failure
		reset_fn:  reset_counter_cb
		user_data: voidptr(&c3)
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	d := sup.evaluate_failure(h1) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert d == .restarted_all
	assert c1.count == 1 && c2.count == 1 && c3.count == 1
	sup.destroy()
	mc.destroy()
}

struct GateWaitCtx {
mut:
	entered &sync.Semaphore = unsafe { nil }
	release &sync.Semaphore = unsafe { nil }
}

fn blocking_actor_handler(_ &bctx.Context, mut state IntState, msg int) ! {
	// First message carries pointer to GateWaitCtx via state.val? No, use a global or Waiter?
	// Even simpler: if msg == 0, sleep briefly? No, deterministic semaphores via a channel/pointer!
	state.val += msg
}

struct ImmediateStopCtx {
mut:
	started &sync.Semaphore = unsafe { nil }
	release &sync.Semaphore = unsafe { nil }
}

struct ImmediateMsg {
	val int
	ctx &ImmediateStopCtx = unsafe { nil }
}

fn immediate_cancel_release_cb(_ int, user_data voidptr) {
	if user_data != unsafe { nil } {
		mut sem := unsafe { &sync.Semaphore(user_data) }
		sem.post()
	}
}

fn immediate_gate_handler(mut ctx bctx.Context, mut state IntState, msg ImmediateMsg) ! {
	if msg.ctx != unsafe { nil } {
		mut reg := ctx.on_cancel(immediate_cancel_release_cb, voidptr(msg.ctx.release)) or {
			errors.destroy_error(err)
			msg.ctx.started.post()
			msg.ctx.release.wait()
			state.val += msg.val
			return
		}
		msg.ctx.started.post()
		msg.ctx.release.wait()
		reg.close()
	}
	state.val += msg.val
}

fn test_actor_immediate_stop_with_blocked_handler_counts_discarded() {
	mut started := sync.new_semaphore()
	mut release := sync.new_semaphore()
	mut gate := &ImmediateStopCtx{
		started: started
		release: release
	}
	mut a := unsafe { &Actor[IntState, ImmediateMsg](voidptr(vcalloc(int(sizeof(Actor[IntState, ImmediateMsg]))))) }
	assert !isnil(a)
	unsafe {
		*a = new_actor[IntState, ImmediateMsg](ActorConfig{
			mailbox_capacity: 4
			max_callbacks:    4
			max_children:     4
			on_handler_error: .continue_running
		}, IntState{ val: 0 }, immediate_gate_handler) or {
			err.free()
			free(voidptr(a))
			started.destroy()
			release.destroy()
			free(started)
			free(release)
			free(gate)
			assert false
			return
		}
	}
	a.start() or {
		unsafe { err.free() }
		a.destroy()
		started.destroy()
		release.destroy()
		unsafe {
			free(voidptr(a))
			free(started)
			free(release)
			free(gate)
		}
		assert false
		return
	}
	mut r := unsafe { &ActorRef[ImmediateMsg](voidptr(vcalloc(int(sizeof(ActorRef[ImmediateMsg]))))) }
	assert !isnil(r)
	unsafe {
		*r = a.actor_ref() or {
			err.free()
			free(voidptr(r))
			a.destroy()
			started.destroy()
			release.destroy()
			free(voidptr(a))
			free(started)
			free(release)
			free(gate)
			assert false
			return
		}
	}
	assert r.try_send(ImmediateMsg{
		val: 1
		ctx: gate
	}) or { false }
	started.wait()
	// Handler is now blocked on `release`; enqueue 3 more messages.
	assert r.try_send(ImmediateMsg{ val: 2 }) or { false }
	assert r.try_send(ImmediateMsg{ val: 3 }) or { false }
	assert r.try_send(ImmediateMsg{ val: 4 }) or { false }
	sent := u64(4)
	a.stop(.immediate) or {
		unsafe { err.free() }
		assert false
	}
	st := a.stats()
	assert st.status == .stopped
	assert st.discarded == 3
	assert st.discarded + st.processed + st.failed == sent
	r.destroy()
	a.destroy()
	started.destroy()
	release.destroy()
	unsafe {
		free(voidptr(r))
		free(voidptr(a))
		free(started)
		free(release)
		free(gate)
	}
}

fn test_actor_continue_running_and_stop_actor_discarded() {
	// .continue_running with [5, -1, 7] -> failed == 1, processed == 2, status == .running before stop
	mut a := unsafe { &Actor[IntState, int](voidptr(vcalloc(int(sizeof(Actor[IntState, int]))))) }
	assert !isnil(a)
	unsafe {
		*a = new_actor[IntState, int](ActorConfig{
			mailbox_capacity: 4
			max_callbacks:    4
			max_children:     4
			on_handler_error: .continue_running
		}, IntState{ val: 0 }, actor_err_handler) or {
			err.free()
			free(voidptr(a))
			assert false
			return
		}
	}
	a.start() or {
		unsafe { err.free() }
		a.destroy()
		unsafe {
			free(voidptr(a))
		}
		assert false
		return
	}
	mut r := unsafe { &ActorRef[int](voidptr(vcalloc(int(sizeof(ActorRef[int]))))) }
	assert !isnil(r)
	unsafe {
		*r = a.actor_ref() or {
			err.free()
			free(voidptr(r))
			a.destroy()
			free(voidptr(a))
			assert false
			return
		}
	}
	assert r.try_send(5) or { false }
	assert r.try_send(-1) or { false }
	assert r.try_send(7) or { false }
	for _ in 0 .. 200 {
		st := a.stats()
		if st.processed + st.failed == 3 {
			break
		}
		time.sleep(2 * time.millisecond)
	}
	st_run := a.stats()
	assert st_run.failed == 1
	assert st_run.processed == 2
	assert st_run.status == .running
	a.stop(.drain) or {
		unsafe { err.free() }
		assert false
	}
	assert (a.state_copy() or { IntState{ val: -1 } }).val == 12
	r.destroy()
	a.destroy()
	unsafe {
		free(voidptr(r))
		free(voidptr(a))
	}

	// .stop_actor with queued messages -> remaining messages counted in discarded
	mut started := sync.new_semaphore()
	mut release := sync.new_semaphore()
	mut gate := &ImmediateStopCtx{
		started: started
		release: release
	}
	mut a2 := unsafe { &Actor[IntState, ImmediateMsg](voidptr(vcalloc(int(sizeof(Actor[IntState, ImmediateMsg]))))) }
	assert !isnil(a2)
	unsafe {
		*a2 = new_actor[IntState, ImmediateMsg](ActorConfig{
			mailbox_capacity: 8
			max_callbacks:    4
			max_children:     4
			on_handler_error: .stop_actor
		}, IntState{ val: 0 }, fn (_ &bctx.Context, mut state IntState, msg ImmediateMsg) ! {
			if msg.ctx != unsafe { nil } {
				msg.ctx.started.post()
				msg.ctx.release.wait()
			}
			if msg.val < 0 {
				return errors.new_literal(err_invalid_input, .invalid_input, 'boom')
			}
			state.val += msg.val
		}) or {
			err.free()
			free(voidptr(a2))
			started.destroy()
			release.destroy()
			free(started)
			free(release)
			free(gate)
			assert false
			return
		}
	}
	a2.start() or {
		unsafe { err.free() }
		a2.destroy()
		started.destroy()
		release.destroy()
		unsafe {
			free(voidptr(a2))
			free(started)
			free(release)
			free(gate)
		}
		assert false
		return
	}
	mut r2 := unsafe { &ActorRef[ImmediateMsg](voidptr(vcalloc(int(sizeof(ActorRef[ImmediateMsg]))))) }
	assert !isnil(r2)
	unsafe {
		*r2 = a2.actor_ref() or {
			err.free()
			free(voidptr(r2))
			a2.destroy()
			started.destroy()
			release.destroy()
			free(voidptr(a2))
			free(started)
			free(release)
			free(gate)
			assert false
			return
		}
	}
	assert r2.try_send(ImmediateMsg{
		val: -1
		ctx: gate
	}) or { false }
	started.wait()
	assert r2.try_send(ImmediateMsg{ val: 10 }) or { false }
	assert r2.try_send(ImmediateMsg{ val: 20 }) or { false }
	release.post()
	for _ in 0 .. 200 {
		if a2.stats().status == .failed {
			break
		}
		time.sleep(2 * time.millisecond)
	}
	st2 := a2.stats()
	assert st2.status == .failed
	assert st2.failed == 1
	assert st2.discarded == 2
	r2.destroy()
	a2.destroy()
	started.destroy()
	release.destroy()
	unsafe {
		free(voidptr(r2))
		free(voidptr(a2))
		free(started)
		free(release)
		free(gate)
	}
}

struct SendRes {
mut:
	code int
}

fn blocked_sender_worker(ref_in ActorRef[ImmediateMsg], started_in &sync.Semaphore, res &SendRes) {
	mut r := ref_in
	mut started := unsafe { &sync.Semaphore(started_in) }
	mut bg := bctx.background()
	mut out := unsafe { &SendRes(res) }
	started.post()
	r.send(mut bg, ImmediateMsg{ val: 99 }) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		out.code = code
		return
	}
	out.code = 0
}

fn test_actor_immediate_stop_unblocks_blocked_send_with_stale_ref() {
	mut started := sync.new_semaphore()
	mut release := sync.new_semaphore()
	mut gate := &ImmediateStopCtx{
		started: started
		release: release
	}
	mut a := unsafe { &Actor[IntState, ImmediateMsg](voidptr(vcalloc(int(sizeof(Actor[IntState, ImmediateMsg]))))) }
	assert !isnil(a)
	unsafe {
		*a = new_actor[IntState, ImmediateMsg](ActorConfig{
			mailbox_capacity: 1
			max_callbacks:    4
			max_children:     4
			on_handler_error: .continue_running
		}, IntState{ val: 0 }, immediate_gate_handler) or {
			err.free()
			free(voidptr(a))
			started.destroy()
			release.destroy()
			free(started)
			free(release)
			free(gate)
			assert false
			return
		}
	}
	a.start() or {
		unsafe { err.free() }
		a.destroy()
		started.destroy()
		release.destroy()
		unsafe {
			free(voidptr(a))
			free(started)
			free(release)
			free(gate)
		}
		assert false
		return
	}
	mut r := unsafe { &ActorRef[ImmediateMsg](voidptr(vcalloc(int(sizeof(ActorRef[ImmediateMsg]))))) }
	assert !isnil(r)
	unsafe {
		*r = a.actor_ref() or {
			err.free()
			free(voidptr(r))
			a.destroy()
			started.destroy()
			release.destroy()
			free(voidptr(a))
			free(started)
			free(release)
			free(gate)
			assert false
			return
		}
	}
	mut r_sender := unsafe { &ActorRef[ImmediateMsg](voidptr(vcalloc(int(sizeof(ActorRef[ImmediateMsg]))))) }
	assert !isnil(r_sender)
	unsafe {
		*r_sender = r.clone_handle() or {
			err.free()
			free(voidptr(r_sender))
			r.destroy()
			a.destroy()
			started.destroy()
			release.destroy()
			free(voidptr(r))
			free(voidptr(a))
			free(started)
			free(release)
			free(gate)
			assert false
			return
		}
	}
	assert r.try_send(ImmediateMsg{
		val: 1
		ctx: gate
	}) or { false }
	started.wait()
	// Fill capacity-1 mailbox while handler is blocked.
	assert r.try_send(ImmediateMsg{ val: 2 }) or { false }
	mut res := &SendRes{
		code: -1
	}
	mut sender_started := sync.new_semaphore()
	t := spawn blocked_sender_worker(*r_sender, sender_started, res)
	sender_started.wait()
	time.sleep(2 * time.millisecond)
	a.stop(.immediate) or {
		unsafe { err.free() }
		assert false
	}
	t.wait()
	assert res.code == err_stale_ref
	r_sender.destroy()
	r.destroy()
	a.destroy()
	sender_started.destroy()
	started.destroy()
	release.destroy()
	unsafe {
		free(voidptr(r_sender))
		free(voidptr(r))
		free(voidptr(a))
		free(sender_started)
		free(started)
		free(release)
		free(gate)
		free(res)
	}
}

fn child_step_ok(mut _ bctx.Context, _ voidptr) ! {}

fn child_step_fail(mut _ bctx.Context, _ voidptr) ! {
	return errors.new_literal(err_invalid_input, .invalid_input, 'child failed')
}

fn test_supervisor_run_supervised_and_bounds_and_window() {
	mut mc := clock.new_manual_clock(clock.now_utc(), 0) or {
		unsafe { err.free() }
		assert false
		return
	}
	mc_src := mc.monotonic_source() or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	mut sup := new_supervisor(SupervisorConfig{
		max_children: 2
		max_restarts: 1
		window_ns:    100
		strategy:     .one_for_one
		clock:        mc_src
	}) or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	mut c1 := ResetCounter{}
	mut c2 := ResetCounter{}
	h_never := sup.add_child(ChildSpec{
		id:        1
		restart:   .never
		run_fn:    child_step_fail
		reset_fn:  reset_counter_cb
		user_data: voidptr(&c1)
	}) or {
		unsafe { err.free() }
		sup.destroy()
		mc.destroy()
		assert false
		return
	}
	h_on_fail := sup.add_child(ChildSpec{
		id:        2
		restart:   .on_failure
		run_fn:    child_step_ok
		reset_fn:  reset_counter_cb
		user_data: voidptr(&c2)
	}) or {
		unsafe { err.free() }
		sup.destroy()
		mc.destroy()
		assert false
		return
	}
	// Child beyond max_children -> err_limit_exceeded
	if _ := sup.add_child(ChildSpec{
		id:      3
		restart: .never
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}

	mut bg := bctx.background()
	// .never + fail -> .no_restart (total_restarts == 0)
	d1 := sup.run_supervised(mut bg, h_never) or {
		unsafe { err.free() }
		assert false
		SupervisionDecision.unset
	}
	assert d1 == .no_restart
	assert sup.stats().total_restarts == 0

	// .on_failure + ok -> .no_restart
	d2 := sup.run_supervised(mut bg, h_on_fail) or {
		unsafe { err.free() }
		assert false
		SupervisionDecision.unset
	}
	assert d2 == .no_restart
	assert sup.stats().total_restarts == 0

	// Cross-supervisor ChildHandle -> err_system_mismatch
	mut sup_other := new_supervisor(SupervisorConfig{
		max_children: 2
		max_restarts: 2
		window_ns:    100
		strategy:     .one_for_one
		clock:        mc_src
	}) or {
		unsafe { err.free() }
		sup.destroy()
		mc.destroy()
		assert false
		return
	}
	h_always := sup_other.add_child(ChildSpec{
		id:        10
		restart:   .always
		run_fn:    child_step_ok
		reset_fn:  reset_counter_cb
		user_data: voidptr(&c1)
	}) or {
		unsafe { err.free() }
		sup_other.destroy()
		sup.destroy()
		mc.destroy()
		assert false
		return
	}
	if _ := sup.evaluate_failure(h_always) {
		assert false
	} else {
		assert errors.code_of(err) == err_system_mismatch
		errors.destroy_error(err)
	}
	// .always + ok -> .restarted_one
	d3 := sup_other.run_supervised(mut bg, h_always) or {
		unsafe { err.free() }
		assert false
		SupervisionDecision.unset
	}
	assert d3 == .restarted_one
	assert c1.count == 1
	assert c2.count == 0
	sup_other.destroy()
	sup.destroy()

	// Two children under .one_for_one: evaluate_failure(h1) resets ONLY child 1
	mut c1_b := ResetCounter{}
	mut c2_b := ResetCounter{}
	mut sup_ofo := new_supervisor(SupervisorConfig{
		max_children: 2
		max_restarts: 2
		window_ns:    100
		strategy:     .one_for_one
		clock:        mc_src
	}) or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	h1_b := sup_ofo.add_child(ChildSpec{
		id:        1
		restart:   .on_failure
		reset_fn:  reset_counter_cb
		user_data: voidptr(&c1_b)
	}) or {
		unsafe { err.free() }
		sup_ofo.destroy()
		mc.destroy()
		assert false
		return
	}
	_ := sup_ofo.add_child(ChildSpec{
		id:        2
		restart:   .on_failure
		reset_fn:  reset_counter_cb
		user_data: voidptr(&c2_b)
	}) or {
		unsafe { err.free() }
		sup_ofo.destroy()
		mc.destroy()
		assert false
		return
	}
	d_ofo := sup_ofo.evaluate_failure(h1_b) or {
		unsafe { err.free() }
		assert false
		SupervisionDecision.unset
	}
	assert d_ofo == .restarted_one
	assert c1_b.count == 1 && c2_b.count == 0
	sup_ofo.destroy()

	// Window exact boundary: max_restarts: 1, window_ns: 100
	mut sup_win1 := new_supervisor(SupervisorConfig{
		max_children: 1
		max_restarts: 1
		window_ns:    100
		strategy:     .one_for_one
		clock:        mc_src
	}) or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	hw1 := sup_win1.add_child(ChildSpec{
		id:      1
		restart: .on_failure
	}) or {
		unsafe { err.free() }
		sup_win1.destroy()
		mc.destroy()
		assert false
		return
	}
	assert sup_win1.evaluate_failure(hw1) or { SupervisionDecision.unset } == .restarted_one
	mc.advance(100) or {
		unsafe { err.free() }
		assert false
	}
	assert sup_win1.evaluate_failure(hw1) or { SupervisionDecision.unset } == .escalated
	sup_win1.destroy()

	// Fresh supervisor advancing 101 -> .restarted_one
	mut sup_win2 := new_supervisor(SupervisorConfig{
		max_children: 1
		max_restarts: 1
		window_ns:    100
		strategy:     .one_for_one
		clock:        mc_src
	}) or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	hw2 := sup_win2.add_child(ChildSpec{
		id:      1
		restart: .on_failure
	}) or {
		unsafe { err.free() }
		sup_win2.destroy()
		mc.destroy()
		assert false
		return
	}
	assert sup_win2.evaluate_failure(hw2) or { SupervisionDecision.unset } == .restarted_one
	mc.advance(101) or {
		unsafe { err.free() }
		assert false
	}
	assert sup_win2.evaluate_failure(hw2) or { SupervisionDecision.unset } == .restarted_one
	assert hw2.equals(hw2)
	assert !hw2.equals(ChildHandle{})
	sup_win2.destroy()
	mc.destroy()
}

fn test_mailbox_receive_blocking_and_canceled() {
	mut mb := new_mailbox[int](MailboxConfig{ capacity: 2 }) or {
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		mb.destroy()
	}
	mut bg := bctx.background()
	mb.send(mut bg, 42) or {
		unsafe { err.free() }
		assert false
	}
	got := mb.receive(mut bg) or {
		unsafe { err.free() }
		assert false
		0
	}
	assert got == 42

	mut cctx, mut ccan := bctx.with_cancel_bounded(mut bg, 4, 4) or {
		unsafe { err.free() }
		assert false
		return
	}
	defer {
		ccan.close()
		cctx.destroy()
	}
	ccan.cancel()
	if _ := mb.receive(mut cctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
}

fn test_drr_dispatcher_validation_lifecycle_and_handles() {
	// Zero-value uninitialized dispatcher fails closed
	mut zero := unsafe { &DrrDispatcher[int](voidptr(vcalloc(int(sizeof(DrrDispatcher[int]))))) }
	assert !isnil(zero)
	assert zero.is_closed()
	if _ := zero.add_queue(DrrQueueConfig{
		class_id:    1
		capacity:    2
		quantum:     10
		max_cost:    10
		max_deficit: 100
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	if _, _ := zero.try_dispatch() {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	zero.close()
	zero.destroy()
	unsafe { free(voidptr(zero)) }

	// Invalid DrrConfig rejected
	if mut d_bad := new_drr_dispatcher[int](DrrConfig{ max_queues: 0 }) {
		d_bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	mut d := unsafe { &DrrDispatcher[int](voidptr(vcalloc(int(sizeof(DrrDispatcher[int]))))) }
	assert !isnil(d)
	unsafe {
		*d = new_drr_dispatcher[int](DrrConfig{ max_queues: 2 }) or {
			err.free()
			free(voidptr(d))
			assert false
			return
		}
	}

	// Invalid DrrQueueConfig cases rejected atomically
	if _ := d.add_queue(DrrQueueConfig{
		class_id:    1
		capacity:    0
		quantum:     10
		max_cost:    10
		max_deficit: 100
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if _ := d.add_queue(DrrQueueConfig{
		class_id:    1
		capacity:    2
		quantum:     0
		max_cost:    10
		max_deficit: 100
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if _ := d.add_queue(DrrQueueConfig{
		class_id:    1
		capacity:    2
		quantum:     10
		max_cost:    50
		max_deficit: 40
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	mut h1 := &DrrQueueHandle{}
	unsafe {
		*h1 = d.add_queue(DrrQueueConfig{
			class_id:    101
			capacity:    2
			quantum:     10
			max_cost:    20
			max_deficit: 100
		}) or {
			err.free()
			free(h1)
			d.destroy()
			free(voidptr(d))
			assert false
			return
		}
	}
	assert h1.is_valid() && h1.class_id() == 101 && h1.equals(*h1)

	h2 := d.add_queue(DrrQueueConfig{
		class_id:    202
		capacity:    2
		quantum:     10
		max_cost:    20
		max_deficit: 100
	}) or {
		unsafe {
			err.free()
			free(h1)
		}
		assert false
		return
	}
	// Exceed max_queues -> err_limit_exceeded
	if _ := d.add_queue(DrrQueueConfig{
		class_id:    303
		capacity:    2
		quantum:     10
		max_cost:    20
		max_deficit: 100
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}

	// cost == 0 -> err_invalid_input; cost > max_cost -> err_limit_exceeded
	if _ := d.try_enqueue(*h1, 1, 0) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	if _ := d.try_enqueue(*h1, 1, 21) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}

	// Full queue returns false without mutating queued messages
	assert d.try_enqueue(*h1, 11, 5) or { false }
	assert d.try_enqueue(*h1, 12, 5) or { false }
	assert !(d.try_enqueue(*h1, 13, 5) or { true })
	assert d.stats().rejected_full == 1

	// Cross-dispatcher handle rejected with err_system_mismatch
	mut d_other := unsafe { &DrrDispatcher[int](voidptr(vcalloc(int(sizeof(DrrDispatcher[int]))))) }
	assert !isnil(d_other)
	unsafe {
		*d_other = new_drr_dispatcher[int](DrrConfig{ max_queues: 1 }) or {
			err.free()
			free(voidptr(d_other))
			free(h1)
			d.destroy()
			free(voidptr(d))
			assert false
			return
		}
	}
	if _ := d_other.try_enqueue(*h1, 1, 5) {
		assert false
	} else {
		assert errors.code_of(err) == err_system_mismatch
		errors.destroy_error(err)
	}
	d_other.destroy()
	unsafe { free(voidptr(d_other)) }

	// Empty dispatch_into buffer rejected with err_invalid_input
	mut empty_out := []DrrDelivery[int]{}
	if _ := d.dispatch_into(mut empty_out) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}

	// remove_queue retires generation, counts dropped items, and rejects stale handle with err_stale_ref
	old_h1 := *h1
	d.remove_queue(mut *h1) or {
		unsafe { err.free() }
		assert false
	}
	assert !h1.is_valid()
	assert d.stats().dropped == 2
	unsafe { free(h1) }
	if _ := d.try_enqueue(old_h1, 99, 5) {
		assert false
	} else {
		assert errors.code_of(err) == err_stale_ref
		errors.destroy_error(err)
	}

	// close() rejects new enqueues while still draining already-queued items
	assert d.try_enqueue(h2, 77, 10) or { false }
	d.close()
	assert d.is_closed()
	if _ := d.try_enqueue(h2, 88, 10) {
		assert false
	} else {
		assert errors.code_of(err) == err_closed
		errors.destroy_error(err)
	}
	deliv, got := d.try_dispatch() or {
		unsafe { err.free() }
		assert false
		DrrDelivery[int]{}, false
	}
	assert got && deliv.class_id == 202 && deliv.msg == 77 && deliv.cost == 10
	_, got2 := d.try_dispatch() or {
		unsafe { err.free() }
		assert false
		DrrDelivery[int]{}, false
	}
	assert !got2
	d.destroy()
	unsafe { free(voidptr(d)) }
}

fn test_drr_dispatcher_large_cost_fast_forward_and_idle_reset() {
	mut d := unsafe { &DrrDispatcher[int](voidptr(vcalloc(int(sizeof(DrrDispatcher[int]))))) }
	assert !isnil(d)
	unsafe {
		*d = new_drr_dispatcher[int](DrrConfig{ max_queues: 2 }) or {
			err.free()
			free(voidptr(d))
			assert false
			return
		}
	}
	// quantum=1 with cost=1_000_000 exercises O(active) multi-round fast-forward without looping 1M times.
	hq := d.add_queue(DrrQueueConfig{
		class_id:    1
		capacity:    4
		quantum:     1
		max_cost:    1_000_000
		max_deficit: 2_000_000
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	// Near-max_u64 deficit ceiling exercises overflow-free saturating arithmetic.
	hu := d.add_queue(DrrQueueConfig{
		class_id:    2
		capacity:    4
		quantum:     max_u64 / 2
		max_cost:    max_u64 - 1
		max_deficit: max_u64
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert d.try_enqueue(hq, 42, 1_000_000) or { false }
	deliv, ok := d.try_dispatch() or {
		unsafe { err.free() }
		assert false
		DrrDelivery[int]{}, false
	}
	assert ok && deliv.class_id == 1 && deliv.msg == 42 && deliv.cost == 1_000_000
	qs_empty := d.queue_stats(hq) or {
		unsafe { err.free() }
		assert false
		return
	}
	// Idle-queue deficit reset invariant
	assert qs_empty.queued == 0 && qs_empty.deficit == 0 && !qs_empty.active

	assert d.try_enqueue(hu, 99, max_u64 - 1) or { false }
	deliv2, ok2 := d.try_dispatch() or {
		unsafe { err.free() }
		assert false
		DrrDelivery[int]{}, false
	}
	assert ok2 && deliv2.class_id == 2 && deliv2.msg == 99 && deliv2.cost == max_u64 - 1

	// Exact max_u64 cost with quantum=1 exercises the sentinel min_extra == max_u64 branch in O(1).
	h_max := d.add_queue(DrrQueueConfig{
		class_id:    3
		capacity:    2
		quantum:     1
		max_cost:    max_u64
		max_deficit: max_u64
	}) or {
		// max_queues is 2 so test in a dedicated dispatcher below
		errors.destroy_error(err)
		DrrQueueHandle{}
	}
	_ = h_max
	d.destroy()
	unsafe { free(voidptr(d)) }

	mut d_max := unsafe { &DrrDispatcher[int](voidptr(vcalloc(int(sizeof(DrrDispatcher[int]))))) }
	assert !isnil(d_max)
	unsafe {
		*d_max = new_drr_dispatcher[int](DrrConfig{ max_queues: 2 }) or {
			err.free()
			free(voidptr(d_max))
			assert false
			return
		}
	}
	hm := d_max.add_queue(DrrQueueConfig{
		class_id:    1
		capacity:    2
		quantum:     1
		max_cost:    max_u64
		max_deficit: max_u64
	}) or {
		unsafe {
			err.free()
			d_max.destroy()
			free(voidptr(d_max))
		}
		assert false
		return
	}
	assert d_max.try_enqueue(hm, 7, max_u64) or { false }
	dm, okm := d_max.try_dispatch() or {
		unsafe { err.free() }
		assert false
		DrrDelivery[int]{}, false
	}
	assert okm && dm.msg == 7 && dm.cost == max_u64
	d_max.destroy()
	unsafe { free(voidptr(d_max)) }
}

struct CloseOrderProbe {
mut:
	started          &sync.Semaphore        = unsafe { nil }
	inc              &Incarnation[ProbeMsg] = unsafe { nil }
	saw_closed       u64
	saw_alive_closed u64
}

struct ProbeMsg {
	val   int
	probe &CloseOrderProbe = unsafe { nil }
}

fn close_order_probe_handler(mut ctx bctx.Context, mut state IntState, msg ProbeMsg) ! {
	if msg.probe != unsafe { nil } {
		msg.probe.started.post()
		for !msg.probe.inc.mailbox.is_closed() && !ctx.is_done() {
		}
		if msg.probe.inc.mailbox.is_closed() {
			stdatomic.store_u64(&msg.probe.saw_closed, 1)
			if stdatomic.load_u64(&msg.probe.inc.alive) != 0 {
				stdatomic.store_u64(&msg.probe.saw_alive_closed, 1)
			}
		}
	}
	state.val += msg.val
}

fn test_actor_immediate_stop_marks_dead_before_closing_mailbox() {
	for _ in 0 .. 32 {
		mut started := sync.new_semaphore()
		mut a := unsafe { &Actor[IntState, ProbeMsg](voidptr(vcalloc(int(sizeof(Actor[IntState, ProbeMsg]))))) }
		assert !isnil(a)
		unsafe {
			*a = new_actor[IntState, ProbeMsg](ActorConfig{
				mailbox_capacity: 8
				max_callbacks:    4
				max_children:     4
				on_handler_error: .continue_running
			}, IntState{ val: 0 }, close_order_probe_handler) or {
				errors.destroy_error(err)
				started.destroy()
				free(started)
				free(voidptr(a))
				assert false
				return
			}
		}
		a.start() or {
			errors.destroy_error(err)
			a.destroy()
			started.destroy()
			unsafe {
				free(started)
				free(voidptr(a))
			}
			assert false
			return
		}
		mut r := unsafe { &ActorRef[ProbeMsg](voidptr(vcalloc(int(sizeof(ActorRef[ProbeMsg]))))) }
		assert !isnil(r)
		unsafe {
			*r = a.actor_ref() or {
				errors.destroy_error(err)
				free(voidptr(r))
				a.destroy()
				started.destroy()
				free(started)
				free(voidptr(a))
				assert false
				return
			}
		}
		mut probe := &CloseOrderProbe{
			started: started
			inc:     a.state.inc
		}
		assert r.try_send(ProbeMsg{ val: 1, probe: probe }) or { false }
		started.wait()
		assert r.try_send(ProbeMsg{ val: 2 }) or { false }
		assert r.try_send(ProbeMsg{ val: 3 }) or { false }
		assert r.try_send(ProbeMsg{ val: 4 }) or { false }
		a.stop(.immediate) or {
			errors.destroy_error(err)
			assert false
		}
		st := a.stats()
		assert stdatomic.load_u64(&probe.saw_closed) == 1
		assert stdatomic.load_u64(&probe.saw_alive_closed) == 0
		assert st.processed == 1
		assert st.discarded == 3
		r.destroy()
		a.destroy()
		started.destroy()
		unsafe {
			free(started)
			free(probe)
			free(voidptr(r))
			free(voidptr(a))
		}
	}
}

struct DeadlockLockCtx {
mut:
	ext_mtx        &sync.Mutex     = unsafe { nil }
	handler_in     &sync.Semaphore = unsafe { nil }
	handler_go     &sync.Semaphore = unsafe { nil }
	sender_holding &sync.Semaphore = unsafe { nil }
	sender_code    u64
}

struct DeadlockMsg {
	val int
	ctx &DeadlockLockCtx = unsafe { nil }
}

fn deadlock_cancel_cb(_ int, ud voidptr) {
	mut d := unsafe { &DeadlockLockCtx(ud) }
	d.ext_mtx.lock()
	d.ext_mtx.unlock()
	d.handler_go.post()
}

fn deadlock_handler(mut ctx bctx.Context, mut state IntState, msg DeadlockMsg) ! {
	if msg.ctx != unsafe { nil } {
		mut reg := ctx.on_cancel(deadlock_cancel_cb, voidptr(msg.ctx)) or {
			errors.destroy_error(err)
			msg.ctx.handler_in.post()
			msg.ctx.handler_go.wait()
			return
		}
		msg.ctx.handler_in.post()
		msg.ctx.handler_go.wait()
		reg.close()
	}
	state.val += msg.val
}

struct MutexSenderArg {
mut:
	ref_h ActorRef[DeadlockMsg]
	ctx   &DeadlockLockCtx = unsafe { nil }
}

fn mutex_holding_sender(arg_in &MutexSenderArg) {
	mut arg := unsafe { &MutexSenderArg(arg_in) }
	mut d := arg.ctx
	mut bg := bctx.background()
	d.ext_mtx.lock()
	d.sender_holding.post()
	arg.ref_h.send(mut bg, DeadlockMsg{ val: 99 }) or {
		stdatomic.store_u64(&d.sender_code, u64(errors.code_of(err)))
		errors.destroy_error(err)
		d.ext_mtx.unlock()
		return
	}
	d.ext_mtx.unlock()
}

fn test_actor_immediate_stop_no_deadlock_with_mutex_holding_sender() {
	mut ext_mtx := sync.new_mutex()
	mut handler_in := sync.new_semaphore()
	mut handler_go := sync.new_semaphore()
	mut sender_holding := sync.new_semaphore()
	mut d := &DeadlockLockCtx{
		ext_mtx:        ext_mtx
		handler_in:     handler_in
		handler_go:     handler_go
		sender_holding: sender_holding
	}
	mut a := unsafe { &Actor[IntState, DeadlockMsg](voidptr(vcalloc(int(sizeof(Actor[IntState, DeadlockMsg]))))) }
	assert !isnil(a)
	unsafe {
		*a = new_actor[IntState, DeadlockMsg](ActorConfig{
			mailbox_capacity: 1
			max_callbacks:    4
			max_children:     4
			on_handler_error: .continue_running
		}, IntState{ val: 0 }, deadlock_handler) or {
			errors.destroy_error(err)
			free(voidptr(a))
			ext_mtx.destroy()
			handler_in.destroy()
			handler_go.destroy()
			sender_holding.destroy()
			free(ext_mtx)
			free(handler_in)
			free(handler_go)
			free(sender_holding)
			free(d)
			assert false
			return
		}
	}
	a.start() or {
		errors.destroy_error(err)
		a.destroy()
		assert false
		return
	}
	mut r := unsafe { &ActorRef[DeadlockMsg](voidptr(vcalloc(int(sizeof(ActorRef[DeadlockMsg]))))) }
	assert !isnil(r)
	unsafe {
		*r = a.actor_ref() or {
			errors.destroy_error(err)
			free(voidptr(r))
			a.destroy()
			assert false
			return
		}
	}
	mut s_arg := &MutexSenderArg{
		ref_h: r.clone_handle() or {
			errors.destroy_error(err)
			assert false
			return
		}
		ctx:   d
	}
	assert r.try_send(DeadlockMsg{ val: 1, ctx: d }) or { false }
	handler_in.wait()
	// Fill cap-1 mailbox so mutex_holding_sender blocks in send() while holding ext_mtx.
	assert r.try_send(DeadlockMsg{ val: 2 }) or { false }
	t := spawn mutex_holding_sender(s_arg)
	sender_holding.wait()
	// Wait briefly so sender enters send() while holding ext_mtx.
	time.sleep(5 * time.millisecond)
	a.stop(.immediate) or {
		errors.destroy_error(err)
		assert false
	}
	t.wait()
	assert stdatomic.load_u64(&d.sender_code) == u64(err_stale_ref)
	st := a.stats()
	assert st.status == .stopped
	assert st.discarded == 1
	s_arg.ref_h.destroy()
	r.destroy()
	a.destroy()
	ext_mtx.destroy()
	handler_in.destroy()
	handler_go.destroy()
	sender_holding.destroy()
	unsafe {
		free(s_arg)
		free(voidptr(r))
		free(voidptr(a))
		free(ext_mtx)
		free(handler_in)
		free(handler_go)
		free(sender_holding)
		free(d)
	}
}
