module actors

import base.clock
import base.context as bctx
import base.errors
import sync.stdatomic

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
	mut expected := u64(1)
	for _ in 0 .. 120 {
		m := rng.next_in(97) + 1
		expected = expected * 131 + m
		r.send(mut bg, m) or {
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
	actual := a.state_copy() or {
		unsafe { err.free() }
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
			unsafe { err.free() }
			return
		}
	}
	r.destroy()
}

fn test_law_multi_producer_conservation_tsan() {
	mut a := unsafe { &Actor[LawState, u64](voidptr(vcalloc(int(sizeof(Actor[LawState, u64]))))) }
	assert !isnil(a)
	unsafe {
		*a = new_actor[LawState, u64](ActorConfig{
			mailbox_capacity: 32
			max_callbacks:    4
			max_children:     4
			on_handler_error: .continue_running
		}, LawState{ val: 0 }, law_sum_handler) or {
			err.free()
			free(a)
			assert false
			return
		}
	}
	a.start() or {
		unsafe { err.free() }
		a.destroy()
		unsafe {
			free(a)
		}
		assert false
		return
	}
	mut r := unsafe { &ActorRef[u64](voidptr(vcalloc(int(sizeof(ActorRef[u64]))))) }
	assert !isnil(r)
	unsafe {
		*r = a.actor_ref() or {
			err.free()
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
			unsafe { err.free() }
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
		unsafe { err.free() }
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
	assert !isnil(a)
	unsafe {
		*a = new_actor[LawState, u64](ActorConfig{
			mailbox_capacity: 4
			max_callbacks:    4
			max_children:     4
			on_handler_error: .continue_running
		}, LawState{ val: 0 }, law_sum_handler) or {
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
	mut old_refs := []ActorRef[u64]{cap: 5}
	for gen in 1 .. 6 {
		mut rf := a.actor_ref() or {
			unsafe { err.free() }
			assert false
			return
		}
		assert rf.generation() == u32(gen)
		old_refs << rf
		a.stop(.drain) or {
			unsafe { err.free() }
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
				unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	mc_src := mc.monotonic_source() or {
		unsafe { err.free() }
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
		unsafe { err.free() }
		assert false
		return
	}
	h := sup.add_child(ChildSpec{
		id:      1
		restart: .on_failure
	}) or {
		unsafe { err.free() }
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
			unsafe { err.free() }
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
			unsafe { err.free() }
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

// Independent formal Shreedhar-Varghese DRR reference simulator (naive round-by-round).
struct DrrOracleMsg {
	msg  u64
	cost u64
}

struct DrrOracleQueue {
mut:
	class_id    u64
	quantum     u64
	max_deficit u64
	deficit     u64
	rounds      u64
	served_cost u64
	msgs        []DrrOracleMsg
	head        int
	in_active   bool
}

struct DrrOracle {
mut:
	queues        []DrrOracleQueue
	active        []int
	active_head   int
	turn_credited bool
}

fn (mut o DrrOracle) destroy() {
	unsafe {
		for i := 0; i < o.queues.len; i++ {
			o.queues[i].msgs.free()
		}
		o.queues.free()
		o.active.free()
	}
}

fn (mut o DrrOracle) enqueue(q_idx int, msg u64, cost u64) {
	was_empty := o.queues[q_idx].head == o.queues[q_idx].msgs.len
	o.queues[q_idx].msgs << DrrOracleMsg{
		msg:  msg
		cost: cost
	}
	if was_empty && !o.queues[q_idx].in_active {
		o.queues[q_idx].deficit = 0
		o.queues[q_idx].in_active = true
		o.active << q_idx
	}
}

fn (mut o DrrOracle) dispatch_one() (u64, u64, u64, bool) {
	for o.active_head < o.active.len {
		qi := o.active[o.active_head]
		if !o.turn_credited {
			room := if o.queues[qi].max_deficit > o.queues[qi].deficit {
				o.queues[qi].max_deficit - o.queues[qi].deficit
			} else {
				u64(0)
			}
			add := if o.queues[qi].quantum < room { o.queues[qi].quantum } else { room }
			o.queues[qi].deficit += add
			o.queues[qi].rounds++
			o.turn_credited = true
		}
		it := o.queues[qi].msgs[o.queues[qi].head]
		if it.cost <= o.queues[qi].deficit {
			o.queues[qi].head++
			o.queues[qi].deficit -= it.cost
			o.queues[qi].served_cost += it.cost
			cid := o.queues[qi].class_id
			if o.queues[qi].head == o.queues[qi].msgs.len {
				o.queues[qi].deficit = 0
				o.queues[qi].in_active = false
				o.active_head++
				o.turn_credited = false
			}
			return cid, it.msg, it.cost, true
		}
		// Rotate head to tail via head index + append (zero O(N) shift)
		o.turn_credited = false
		o.active_head++
		o.active << qi
	}
	return 0, 0, 0, false
}

fn test_law_drr_differential_formal_oracle_and_conservation() {
	seed := u64(0x7331_CAFE_BEEF_4242)
	mut rng := LawRng{
		state: seed
	}
	mut drr := unsafe { &DrrDispatcher[u64](voidptr(vcalloc(int(sizeof(DrrDispatcher[u64]))))) }
	assert !isnil(drr)
	unsafe {
		*drr = new_drr_dispatcher[u64](DrrConfig{
			max_queues: 4
		}) or {
			err.free()
			free(voidptr(drr))
			assert false
			return
		}
	}

	// Heterogeneous quanta (including cost > quantum!) to stress multi-round carry & fast-forward.
	quanta := [u64(10), 25, 60, 100]
	max_costs := [u64(50), 80, 100, 100]
	mut handles := []DrrQueueHandle{cap: 4}
	mut oracle := &DrrOracle{
		queues: []DrrOracleQueue{cap: 4}
		active: []int{cap: 2048}
	}
	for i := 0; i < 4; i++ {
		h := drr.add_queue(DrrQueueConfig{
			class_id:    u64(i + 1)
			capacity:    256
			quantum:     quanta[i]
			max_cost:    max_costs[i]
			max_deficit: 1000
		}) or {
			unsafe { err.free() }
			assert false
			return
		}
		handles << h
		oracle.queues << DrrOracleQueue{
			class_id:    u64(i + 1)
			quantum:     quanta[i]
			max_deficit: 1000
			msgs:        []DrrOracleMsg{cap: 256}
		}
	}

	// Interleave 250 random enqueues & dispatches; verify bit-for-bit oracle match at EVERY step.
	mut next_seq := u64(1)
	for step := 0; step < 250; step++ {
		if step < 180 && (rng.next_in(10) < 6) {
			qi := int(rng.next_in(4))
			cost := (rng.next_in(max_costs[qi])) + 1
			ok := drr.try_enqueue(handles[qi], next_seq, cost) or {
				unsafe { err.free() }
				assert false
				false
			}
			assert ok
			oracle.enqueue(qi, next_seq, cost)
			next_seq++
		} else {
			deliv, got := drr.try_dispatch() or {
				unsafe { err.free() }
				assert false
				DrrDelivery[u64]{}, false
			}
			ocid, omsg, ocost, ogot := oracle.dispatch_one()
			assert got == ogot
			if got {
				assert deliv.class_id == ocid
				assert deliv.msg == omsg
				assert deliv.cost == ocost
			}
		}
		// Verify exact deficit parity on all 4 queues after every step
		for i := 0; i < 4; i++ {
			qs := drr.queue_stats(handles[i]) or {
				unsafe { err.free() }
				assert false
				return
			}
			assert qs.deficit == oracle.queues[i].deficit
			assert qs.rounds == oracle.queues[i].rounds
			assert qs.served_cost == oracle.queues[i].served_cost
			assert qs.active == oracle.queues[i].in_active
		}
	}
	// Drain all remaining messages and assert exact parity
	for {
		deliv, got := drr.try_dispatch() or {
			unsafe { err.free() }
			assert false
			DrrDelivery[u64]{}, false
		}
		ocid, omsg, ocost, ogot := oracle.dispatch_one()
		assert got == ogot
		if !got {
			break
		}
		assert deliv.class_id == ocid && deliv.msg == omsg && deliv.cost == ocost
	}
	oracle.destroy()
	drr.destroy()
	unsafe {
		free(voidptr(oracle))
		free(voidptr(drr))
		handles.free()
		quanta.free()
		max_costs.free()
	}

	// Verify exact deficit conservation identity & Jain fairness >= 0.99 on continuously backlogged 1:100 workload.
	mut drr2 := unsafe { &DrrDispatcher[u64](voidptr(vcalloc(int(sizeof(DrrDispatcher[u64]))))) }
	assert !isnil(drr2)
	unsafe {
		*drr2 = new_drr_dispatcher[u64](DrrConfig{ max_queues: 2 }) or {
			err.free()
			free(voidptr(drr2))
			assert false
			return
		}
	}
	qh := drr2.add_queue(DrrQueueConfig{
		class_id:    1
		capacity:    200
		quantum:     100
		max_cost:    100
		max_deficit: 1000
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	qi := drr2.add_queue(DrrQueueConfig{
		class_id:    2
		capacity:    6000
		quantum:     100
		max_cost:    100
		max_deficit: 1000
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	for i := 0; i < 100; i++ {
		assert drr2.try_enqueue(qh, u64(i + 1), 100) or { false }
	}
	for i := 0; i < 6000; i++ {
		assert drr2.try_enqueue(qi, u64(i + 1), 1) or { false }
	}
	// Dispatch 4,000 cost units while both stay strictly backlogged (no idle resets).
	mut served_h := u64(0)
	mut served_i := u64(0)
	for served_h + served_i < 4000 {
		d, ok := drr2.try_dispatch() or {
			unsafe { err.free() }
			assert false
			DrrDelivery[u64]{}, false
		}
		assert ok
		if d.class_id == 1 {
			served_h += d.cost
		} else {
			served_i += d.cost
		}
	}
	qsh := drr2.queue_stats(qh) or {
		unsafe { err.free() }
		assert false
		return
	}
	qsi := drr2.queue_stats(qi) or {
		unsafe { err.free() }
		assert false
		return
	}
	// Exact deficit conservation identity while continuously backlogged without saturation:
	assert qsh.served_cost + qsh.deficit == qsh.rounds * qsh.quantum
	assert qsi.served_cost + qsi.deficit == qsi.rounds * qsi.quantum
	// Fairness bound: |served_h - served_i| <= quantum + max_cost
	diff := if served_h >= served_i { served_h - served_i } else { served_i - served_h }
	assert diff <= 200
	fh := f64(served_h)
	fi := f64(served_i)
	jain := ((fh + fi) * (fh + fi)) / (2.0 * (fh * fh + fi * fi))
	assert jain >= 0.99
	drr2.destroy()
	unsafe {
		free(voidptr(drr2))
	}
}

struct DrrProdArg {
	h      DrrQueueHandle
	cls_id u64
	cost   u64
	count  int
mut:
	drr DrrDispatcher[u64]
}

fn drr_producer_worker(arg_in &DrrProdArg) {
	mut arg := unsafe { &DrrProdArg(arg_in) }
	for i := 0; i < arg.count; i++ {
		for {
			ok := arg.drr.try_enqueue(arg.h, u64(i), arg.cost) or {
				errors.destroy_error(err)
				arg.drr.destroy()
				return
			}
			if ok {
				break
			}
		}
	}
	arg.drr.destroy()
}

fn test_law_drr_concurrent_producers_conservation_tsan() {
	mut drr := unsafe { &DrrDispatcher[u64](voidptr(vcalloc(int(sizeof(DrrDispatcher[u64]))))) }
	assert !isnil(drr)
	unsafe {
		*drr = new_drr_dispatcher[u64](DrrConfig{ max_queues: 4 }) or {
			err.free()
			free(voidptr(drr))
			assert false
			return
		}
	}
	costs := [u64(1), 5, 25, 100]
	per_cls := 150
	mut handles := []DrrQueueHandle{cap: 4}
	mut args := []DrrProdArg{cap: 4}
	for i := 0; i < 4; i++ {
		h := drr.add_queue(DrrQueueConfig{
			class_id:    u64(i + 1)
			capacity:    32
			quantum:     100
			max_cost:    100
			max_deficit: 1000
		}) or {
			unsafe { err.free() }
			assert false
			return
		}
		handles << h
		args << DrrProdArg{
			h:      h
			cls_id: u64(i + 1)
			cost:   costs[i]
			count:  per_cls
			drr:    drr.clone_handle() or {
				unsafe { err.free() }
				assert false
				return
			}
		}
	}
	mut threads := []thread{cap: 4}
	for i := 0; i < 4; i++ {
		threads << spawn drr_producer_worker(unsafe { &args[i] })
	}

	mut expected_seq := [u64(0), 0, 0, 0]
	mut total_rx := 0
	mut out := []DrrDelivery[u64]{len: 16, cap: 16}
	for total_rx < 4 * per_cls {
		n := drr.dispatch_into(mut out) or {
			unsafe { err.free() }
			assert false
			break
		}
		for i := 0; i < n; i++ {
			ci := int(out[i].class_id) - 1
			assert ci >= 0 && ci < 4
			// Strict per-mailbox FIFO invariant
			assert out[i].msg == expected_seq[ci]
			assert out[i].cost == costs[ci]
			expected_seq[ci]++
			total_rx++
		}
	}
	for i := 0; i < 4; i++ {
		threads[i].wait()
		assert expected_seq[i] == u64(per_cls)
	}
	st := drr.stats()
	assert st.enqueued == u64(4 * per_cls)
	assert st.dispatched == u64(4 * per_cls)
	assert st.active_queues == 0
	_ = stdatomic.load_u64(&st.dispatched)
	unsafe {
		out.free()
		expected_seq.free()
		threads.free()
		args.free()
		handles.free()
		costs.free()
	}
	drr.destroy()
	unsafe {
		free(voidptr(drr))
	}
}
