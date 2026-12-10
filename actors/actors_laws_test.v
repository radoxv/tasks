module actors

import base.clock
import base.context as bctx
import base.errors

struct LawRng {
mut:
	state u64
}

fn (mut r LawRng) next() u64 {
	r.state = r.state * 6364136223846793005 + 1442695040888963407
	return r.state
}

fn (mut r LawRng) next_in(n u64) u64 {
	return r.next() % n
}

struct LawState {
mut:
	val u64
}

fn law_fifo_handler(_ &bctx.Context, mut state LawState, msg u64) ! {
	state.val = state.val * 131 + msg
}

fn test_law_single_writer_fifo_refinement() {
	seed := u64(0x4A17_9021_ABCD_0001)
	mut rng := LawRng{
		state: seed
	}
	mut a := new_actor[LawState, u64](ActorConfig{
		mailbox_capacity: 16
		max_callbacks:    4
		max_children:     4
		on_handler_error: .continue_running
	}, LawState{ val: 1 }, law_fifo_handler) or {
		errors.destroy_error(err)
		assert false
		return
	}
	a.start() or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut r := a.actor_ref() or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut bg := bctx.background()
	mut expected := u64(1)
	for _ in 0 .. 120 {
		m := rng.next_in(97) + 1
		expected = expected * 131 + m
		r.send(mut bg, m) or {
			errors.destroy_error(err)
			assert false
			return
		}
	}
	a.stop(.drain) or {
		errors.destroy_error(err)
		assert false
		return
	}
	actual := a.state_copy() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert actual.val == expected
	assert a.stats().processed == 120
	r.destroy()
	a.destroy()
}

fn law_sum_handler(_ &bctx.Context, mut state LawState, msg u64) ! {
	state.val += msg
}

fn producer_worker(ref_in ActorRef[u64], start u64, count u64) {
	mut r := ref_in
	mut bg := bctx.background()
	for i := u64(0); i < count; i++ {
		r.send(mut bg, start + i) or {
			errors.destroy_error(err)
			return
		}
	}
	r.destroy()
}

fn test_law_multi_producer_conservation_tsan() {
	mut a := unsafe { &Actor[LawState, u64](voidptr(vcalloc(int(sizeof(Actor[LawState, u64]))))) }
	unsafe {
		*a = new_actor[LawState, u64](ActorConfig{
			mailbox_capacity: 32
			max_callbacks:    4
			max_children:     4
			on_handler_error: .continue_running
		}, LawState{ val: 0 }, law_sum_handler) or {
			errors.destroy_error(err)
			free(a)
			assert false
			return
		}
	}
	a.start() or {
		errors.destroy_error(err)
		a.destroy()
		unsafe {
			free(a)
		}
		assert false
		return
	}
	mut r := unsafe { &ActorRef[u64](voidptr(vcalloc(int(sizeof(ActorRef[u64]))))) }
	unsafe {
		*r = a.actor_ref() or {
			errors.destroy_error(err)
			free(r)
			a.destroy()
			free(a)
			assert false
			return
		}
	}
	mut threads := []thread{cap: 4}
	for p in 0 .. 4 {
		cloned := r.clone_handle() or {
			errors.destroy_error(err)
			assert false
			return
		}
		threads << spawn producer_worker(cloned, u64(p * 100 + 1), u64(100))
	}
	for t in threads {
		t.wait()
	}
	unsafe {
		threads.free()
	}
	a.stop(.drain) or {
		errors.destroy_error(err)
		assert false
		return
	}
	// Sum of 1..400 = 400 * 401 / 2 = 80200
	st := a.state_copy() or { LawState{} }
	assert st.val == 80200
	assert a.stats().processed == 400
	r.destroy()
	unsafe {
		free(r)
	}
	a.destroy()
	unsafe {
		free(a)
	}
}

fn test_law_generational_actor_ref_invalidation() {
	mut a := unsafe { &Actor[LawState, u64](voidptr(vcalloc(int(sizeof(Actor[LawState, u64]))))) }
	unsafe {
		*a = new_actor[LawState, u64](ActorConfig{
			mailbox_capacity: 4
			max_callbacks:    4
			max_children:     4
			on_handler_error: .continue_running
		}, LawState{ val: 0 }, law_sum_handler) or {
			errors.destroy_error(err)
			free(a)
			assert false
			return
		}
	}
	a.start() or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut old_refs := []ActorRef[u64]{cap: 5}
	for gen in 1 .. 6 {
		mut rf := a.actor_ref() or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert rf.generation() == u32(gen)
		old_refs << rf
		a.stop(.drain) or {
			errors.destroy_error(err)
			assert false
			return
		}
		for mut old in old_refs {
			if _ := old.try_send(1) {
				assert false
			} else {
				assert errors.code_of(err) == err_stale_ref
				errors.destroy_error(err)
			}
		}
		if gen < 5 {
			a.restart(LawState{ val: 0 }) or {
				errors.destroy_error(err)
				assert false
				return
			}
		}
	}
	for mut rf in old_refs {
		rf.destroy()
	}
	unsafe {
		old_refs.free()
	}
	a.destroy()
	unsafe {
		free(a)
	}
}

fn test_law_supervisor_restart_budget_automaton() {
	seed := u64(0x9E37_79B9_7F4A_7C15)
	mut rng := LawRng{
		state: seed
	}
	mut mc := clock.new_manual_clock(clock.now_utc(), 0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mc_src := mc.monotonic_source() or {
		errors.destroy_error(err)
		assert false
		return
	}
	max_restarts := 3
	window_ns := u64(100)
	mut sup := new_supervisor(SupervisorConfig{
		max_children: 2
		max_restarts: max_restarts
		window_ns:    window_ns
		strategy:     .one_for_one
		clock:        mc_src
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	h := sup.add_child(ChildSpec{
		id:      1
		restart: .on_failure
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}

	// Independent sliding-window timestamp reference model
	mut model_ts := []u64{cap: 128}
	mut model_escalated := false
	mut now_ns := mc_src.now_ns()

	for _ in 0 .. 80 {
		step_ns := rng.next_in(60)
		mc.advance(i64(step_ns)) or {
			errors.destroy_error(err)
			assert false
			return
		}
		now_ns += step_ns

		if model_escalated {
			if _ := sup.evaluate_failure(h) {
				assert false
			} else {
				assert errors.code_of(err) == err_escalated
				errors.destroy_error(err)
			}
			// Occasionally reset budget
			if rng.next_in(3) == 0 {
				sup.reset_budget()
				model_escalated = false
				model_ts.clear()
			}
			continue
		}

		// Prune model window
		mut kept := []u64{cap: max_restarts}
		for ts in model_ts {
			if !(now_ns >= ts && now_ns - ts > window_ns) {
				kept << ts
			}
		}
		model_ts.clear()
		for ts in kept {
			model_ts << ts
		}
		unsafe {
			kept.free()
		}

		dec := sup.evaluate_failure(h) or {
			errors.destroy_error(err)
			assert false
			return
		}
		if model_ts.len >= max_restarts {
			model_escalated = true
			assert dec == .escalated
		} else {
			model_ts << now_ns
			assert dec == .restarted_one
		}
		assert sup.stats().escalated == model_escalated
	}
	unsafe {
		model_ts.free()
	}
	sup.destroy()
	mc.destroy()
}
