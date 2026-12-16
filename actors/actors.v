// Module actors provides self-contained bounded FIFO mailboxes (Mailbox[M]),
// single-writer typed actors with explicit error/restart policies and
// incarnation-bound ActorRef[M], and a synchronous deterministic monotonic-clock
// Supervisor with generational ChildHandle tracking.
// Runtime dependencies: collections.queue, collections.slots, memory,
// base.errors, base.context, sync, sync.stdatomic, time.
module actors

import collections.queue
import collections.slots
import memory
import base.errors
import base.context as bctx
import sync
import sync.stdatomic
import time as _

// Local stable error codes for module actors (30500..30599).
pub const err_invalid_config = 30501
pub const err_uninitialized = 30502
pub const err_not_started = 30503
pub const err_already_started = 30504
pub const err_closed = 30505
pub const err_canceled = 30506
pub const err_deadline_exceeded = 30507
pub const err_stale_ref = 30508
pub const err_system_mismatch = 30509
pub const err_limit_exceeded = 30510
pub const err_invalid_input = 30511
pub const err_escalated = 30512
pub const err_invalid_context = 30513
pub const err_context_callbacks_full = 30514

pub enum ActorStatus {
	unset
	idle
	running
	stopped
	failed
}

pub enum HandlerErrorPolicy {
	unset
	continue_running
	stop_actor
}

pub enum RestartPolicy {
	unset
	never
	on_failure
	always
}

pub enum SupervisionStrategy {
	unset
	one_for_one
	one_for_all
}

pub enum StopMode {
	unset
	drain
	immediate
}

pub enum SupervisionDecision {
	unset
	no_restart
	restarted_one
	restarted_all
	escalated
}

pub struct MailboxConfig {
pub:
	capacity    int
	zero_on_pop bool
}

pub type HandleFn[S, M] = fn (mut bctx.Context, mut S, M) !

pub struct ActorConfig {
pub:
	mailbox_capacity int
	max_callbacks    int
	max_children     int
	on_handler_error HandlerErrorPolicy
	zero_on_pop      bool
}

pub struct ActorStats {
pub:
	processed     u64
	failed        u64
	discarded     u64
	rejected_full u64
	restarts      u32
	generation    u32
	status        ActorStatus
}

pub struct SupervisorConfig {
pub:
	max_children int
	max_restarts int
	window_ns    u64
	strategy     SupervisionStrategy
	clock        bctx.MonotonicClockRef
}

pub type ChildStepFn = fn (mut bctx.Context, voidptr) !
pub type ChildResetFn = fn (voidptr)

pub struct ChildSpec {
pub:
	id        u64
	restart   RestartPolicy
	run_fn    ChildStepFn  = unsafe { nil }
	reset_fn  ChildResetFn = unsafe { nil }
	user_data voidptr
}

pub struct SupervisorStats {
pub:
	child_count     int
	total_restarts  u64
	window_restarts int
	escalated       bool
}

struct ActorIdCounter {
mut:
	next u64 = 1
}

const actor_id_counter = ActorIdCounter{}

fn next_actor_id() !u64 {
	ptr := unsafe { &u64(&actor_id_counter.next) }
	for {
		cur := stdatomic.load_u64(ptr)
		if cur == max_u64 {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'actor id exhausted')
		}
		if stdatomic.compare_and_swap_u64(ptr, cur, cur + 1) {
			return cur
		}
	}
	return 0
}

fn map_queue_error(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	return match code {
		queue.err_invalid_config, queue.err_overflow {
			errors.new_literal(err_invalid_config, .invalid_input, 'invalid mailbox config')
		}
		queue.err_uninitialized {
			errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mailbox')
		}
		queue.err_closed {
			errors.new_literal(err_closed, .closed, 'mailbox is closed')
		}
		queue.err_canceled {
			errors.new_literal(err_canceled, .canceled, 'mailbox operation canceled')
		}
		queue.err_deadline_exceeded {
			errors.new_literal(err_deadline_exceeded, .timeout, 'mailbox operation deadline exceeded')
		}
		queue.err_invalid_context {
			errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
		}
		queue.err_context_callbacks_full {
			errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context callback capacity exceeded')
		}
		else {
			errors.new_literal(err_invalid_input, .invalid_input, 'mailbox operation failed')
		}
	}
}

// Mailbox[M] is a bounded, ref-counted, thread-safe FIFO mailbox wrapping collections.queue.Queue[M].
pub struct Mailbox[M] {
mut:
	q queue.Queue[M]
}

// new_mailbox constructs a bounded Mailbox[M] with positive capacity.
pub fn new_mailbox[M](cfg MailboxConfig) !Mailbox[M] {
	if cfg.capacity < 1 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'mailbox capacity must be >= 1')
	}
	q := queue.new_queue[M](queue.QueueConfig{
		capacity:    cfg.capacity
		zero_on_pop: cfg.zero_on_pop
	}) or { return map_queue_error(err) }
	return Mailbox[M]{
		q: q
	}
}

// clone_handle returns an independent ref-counted handle to the same Mailbox[M].
pub fn (m &Mailbox[M]) clone_handle() !Mailbox[M] {
	q := m.q.clone_handle() or { return map_queue_error(err) }
	return Mailbox[M]{
		q: q
	}
}

// try_send attempts to enqueue msg without blocking; returns false if full.
pub fn (mut m Mailbox[M]) try_send(msg M) !bool {
	return m.q.try_push(msg) or { return map_queue_error(err) }
}

// send enqueues msg, waiting cooperatively until space is available, closed, or ctx ends.
pub fn (mut m Mailbox[M]) send(mut ctx bctx.Context, msg M) ! {
	m.q.push(mut ctx, msg) or { return map_queue_error(err) }
}

// try_receive attempts to dequeue the oldest message without blocking.
pub fn (mut m Mailbox[M]) try_receive() !(M, bool) {
	return m.q.try_pop() or { return map_queue_error(err) }
}

// receive dequeues the oldest message, waiting cooperatively until available, closed & drained, or ctx ends.
pub fn (mut m Mailbox[M]) receive(mut ctx bctx.Context) !M {
	return m.q.pop(mut ctx) or { return map_queue_error(err) }
}

// close marks the mailbox closed and wakes all blocked senders/receivers.
pub fn (mut m Mailbox[M]) close() {
	m.q.close()
}

// len returns the current number of queued messages.
pub fn (m &Mailbox[M]) len() int {
	return m.q.len()
}

// cap returns the fixed capacity of the mailbox.
pub fn (m &Mailbox[M]) cap() int {
	return m.q.cap()
}

// is_closed reports whether the mailbox has been closed.
pub fn (m &Mailbox[M]) is_closed() bool {
	return m.q.is_closed()
}

// destroy releases this Mailbox[M] handle idempotently.
pub fn (mut m Mailbox[M]) destroy() {
	m.q.destroy()
}

struct Incarnation[M] {
mut:
	mtx           &sync.Mutex = unsafe { nil }
	ref_count     u64
	alive         u64
	rejected_full u64
	actor_id      u64
	generation    u32
	mailbox       Mailbox[M]
}

fn new_incarnation[M](actor_id u64, generation u32, mb_cap int, zero_on_pop bool) !&Incarnation[M] {
	mut mb := new_mailbox[M](MailboxConfig{
		capacity:    mb_cap
		zero_on_pop: zero_on_pop
	})!
	mut mtx := sync.new_mutex()
	inc := &Incarnation[M]{
		mtx:        mtx
		ref_count:  1
		alive:      1
		actor_id:   actor_id
		generation: generation
		mailbox:    mb
	}
	return inc
}

fn retain_incarnation[M](inc &Incarnation[M]) {
	if inc == unsafe { nil } {
		return
	}
	mut i := unsafe { &Incarnation[M](inc) }
	i.mtx.lock()
	i.ref_count++
	i.mtx.unlock()
}

fn release_incarnation[M](inc &Incarnation[M]) {
	if inc == unsafe { nil } {
		return
	}
	mut i := unsafe { &Incarnation[M](inc) }
	i.mtx.lock()
	i.ref_count--
	should_free := i.ref_count == 0
	i.mtx.unlock()
	if should_free {
		i.mailbox.destroy()
		i.mtx.destroy()
		unsafe {
			free(i.mtx)
			free(i)
		}
	}
}

// ActorRef[M] is a ref-counted, incarnation-bound handle for sending messages to an Actor.
// Once the bound incarnation stops or restarts, all operations fail closed with err_stale_ref.
pub struct ActorRef[M] {
mut:
	inc &Incarnation[M] = unsafe { nil }
}

// is_valid reports whether r points to an initialized incarnation.
pub fn (r ActorRef[M]) is_valid() bool {
	return r.inc != unsafe { nil } && r.inc.actor_id != 0 && r.inc.generation != 0
}

// actor_id returns the owning actor's ID, or 0 if uninitialized.
pub fn (r ActorRef[M]) actor_id() u64 {
	if r.inc == unsafe { nil } {
		return 0
	}
	return r.inc.actor_id
}

// generation returns the incarnation generation, or 0 if uninitialized.
pub fn (r ActorRef[M]) generation() u32 {
	if r.inc == unsafe { nil } {
		return 0
	}
	return r.inc.generation
}

// clone_handle increments the incarnation reference count and returns an independent ActorRef[M].
pub fn (r &ActorRef[M]) clone_handle() !ActorRef[M] {
	if r.inc == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized actor ref')
	}
	retain_incarnation(r.inc)
	return ActorRef[M]{
		inc: r.inc
	}
}

// try_send attempts to enqueue msg to the bound incarnation without blocking.
pub fn (mut r ActorRef[M]) try_send(msg M) !bool {
	if r.inc == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized actor ref')
	}
	if stdatomic.load_u64(&r.inc.alive) == 0 {
		return errors.new_literal(err_stale_ref, .conflict, 'actor ref is stale')
	}
	sent := r.inc.mailbox.try_send(msg) or {
		code := errors.code_of(err)
		if code == err_closed {
			errors.destroy_error(err)
			return errors.new_literal(err_stale_ref, .conflict, 'actor ref is stale')
		}
		return err
	}
	if !sent {
		stdatomic.add_u64(&r.inc.rejected_full, 1)
	}
	return sent
}

// send enqueues msg to the bound incarnation, waiting cooperatively until space is available,
// incarnation stops (err_stale_ref), or ctx ends.
pub fn (mut r ActorRef[M]) send(mut ctx bctx.Context, msg M) ! {
	if r.inc == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized actor ref')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	if stdatomic.load_u64(&r.inc.alive) == 0 {
		return errors.new_literal(err_stale_ref, .conflict, 'actor ref is stale')
	}
	r.inc.mailbox.send(mut ctx, msg) or {
		code := errors.code_of(err)
		if code == err_closed {
			errors.destroy_error(err)
			return errors.new_literal(err_stale_ref, .conflict, 'actor ref is stale')
		}
		return err
	}
}

// destroy releases this ActorRef[M] handle idempotently.
pub fn (mut r ActorRef[M]) destroy() {
	if r.inc != unsafe { nil } {
		release_incarnation(r.inc)
		r.inc = unsafe { nil }
	}
}

struct ActorState[S, M] {
mut:
	mtx           &sync.Mutex = unsafe { nil }
	snap_mtx      &sync.Mutex = unsafe { nil }
	actor_id      u64
	cfg           ActorConfig
	handler       HandleFn[S, M] = unsafe { nil }
	state         S
	snapshot      S
	status        ActorStatus
	generation    u32
	restarts      u32
	processed     u64
	failed        u64
	discarded     u64
	rejected_full u64
	stop_mode     StopMode
	inc           &Incarnation[M] = unsafe { nil }
	root_ctx      bctx.Context
	root_cancel   bctx.Cancel
	has_thread    bool
	worker_thread thread
}

// Actor[S, M] isolates mutable state S behind a single OS actor thread and bounded FIFO mailbox.
// new_actor spawns 0 threads; call start() to activate and stop()/destroy() to join.
pub struct Actor[S, M] {
mut:
	state &ActorState[S, M] = unsafe { nil }
}

fn drain_discarded[M](mut mb Mailbox[M]) u64 {
	mut count := u64(0)
	for {
		_, ok := mb.try_receive() or {
			unsafe { err.free() }
			break
		}
		if !ok {
			break
		}
		count++
	}
	return count
}

fn actor_thread_entry[S, M](st_in &ActorState[S, M], inc_in &Incarnation[M]) {
	mut st := unsafe { &ActorState[S, M](st_in) }
	mut inc := unsafe { &Incarnation[M](inc_in) }
	mut exit_failed := false
	for {
		if stdatomic.load_u64(&inc.alive) == 0 {
			st.mtx.lock()
			mode := st.stop_mode
			st.mtx.unlock()
			if mode == .immediate {
				break
			}
		}

		msg := inc.mailbox.receive(mut st.root_ctx) or {
			code := errors.code_of(err)
			unsafe { err.free() }
			if code != err_closed {
				st.mtx.lock()
				mode := st.stop_mode
				st.mtx.unlock()
				if mode != .immediate {
					exit_failed = true
				}
			}
			break
		}

		if stdatomic.load_u64(&inc.alive) == 0 {
			st.mtx.lock()
			is_imm := st.stop_mode == .immediate
			if is_imm {
				st.discarded++
			}
			st.mtx.unlock()
			if is_imm {
				break
			}
		}

		mut had_err := false
		if _ := st.handler(mut st.root_ctx, mut st.state, msg) {
		} else {
			errors.destroy_error(err)
			had_err = true
		}

		// Publish snapshot after each message without holding snap_mtx during handler.
		st.snap_mtx.lock()
		st.snapshot = st.state
		st.snap_mtx.unlock()

		if had_err {
			st.mtx.lock()
			st.failed++
			policy := st.cfg.on_handler_error
			st.mtx.unlock()
			if policy == .stop_actor {
				exit_failed = true
				break
			}
		} else {
			st.mtx.lock()
			st.processed++
			st.mtx.unlock()
		}
	}
	inc.mailbox.close()
	stdatomic.store_u64(&inc.alive, 0)
	d := drain_discarded(mut inc.mailbox)
	st.mtx.lock()
	if d > 0 {
		st.discarded += d
	}
	if exit_failed && st.status == .running {
		st.status = .failed
	}
	st.mtx.unlock()
	release_incarnation(inc)
}

fn map_ctx_err_for_actor(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	if code == bctx.err_limit_exceeded {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'context limit exceeded')
	}
	return errors.new_literal(err_invalid_config, .invalid_input, 'invalid context config')
}

// new_actor constructs an idle Actor[S, M] without spawning any threads.
pub fn new_actor[S, M](cfg ActorConfig, initial_state S, handler HandleFn[S, M]) !Actor[S, M] {
	if cfg.mailbox_capacity < 1 || cfg.max_callbacks < 1 || cfg.max_children < 1
		|| cfg.on_handler_error == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid actor config')
	}
	if handler == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil actor handler')
	}
	aid := next_actor_id()!
	mtx := sync.new_mutex()
	snap_mtx := sync.new_mutex()
	st := &ActorState[S, M]{
		mtx:      mtx
		snap_mtx: snap_mtx
		actor_id: aid
		cfg:      cfg
		handler:  handler
		state:    initial_state
		snapshot: initial_state
		status:   .idle
	}
	return Actor[S, M]{
		state: st
	}
}

fn prepare_actor_incarnation[S, M](st &ActorState[S, M], gen u32) !(bctx.Context, bctx.Cancel, &Incarnation[M]) {
	mut bg := bctx.background()
	opts := bctx.ContextOptions{
		max_callbacks: st.cfg.max_callbacks
		max_children:  st.cfg.max_children
	}
	mut child_ctx, mut child_cancel := bctx.with_cancel(mut bg, opts) or {
		return map_ctx_err_for_actor(err)
	}
	inc := new_incarnation[M](st.actor_id, gen, st.cfg.mailbox_capacity, st.cfg.zero_on_pop) or {
		child_cancel.close()
		child_ctx.destroy()
		return err
	}
	return child_ctx, child_cancel, inc
}

fn commit_actor_incarnation[S, M](mut st ActorState[S, M], gen u32, child_ctx bctx.Context, child_cancel bctx.Cancel, inc &Incarnation[M]) {
	// Thread retains its own reference to inc.
	retain_incarnation(inc)
	st.inc = unsafe { &Incarnation[M](inc) }
	st.root_ctx = child_ctx
	st.root_cancel = child_cancel
	st.generation = gen
	st.stop_mode = .unset
	st.status = .running
	st.has_thread = true
	st.worker_thread = spawn actor_thread_entry[S, M](st, inc)
}

// start activates an idle Actor[S, M], creating generation 1 and spawning its single OS thread.
pub fn (mut a Actor[S, M]) start() ! {
	if a.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized actor')
	}
	mut st := a.state
	st.mtx.lock()
	if st.status != .idle {
		st.mtx.unlock()
		return errors.new_literal(err_already_started, .conflict, 'actor already started')
	}
	child_ctx, child_cancel, inc := prepare_actor_incarnation[S, M](st, 1) or {
		st.mtx.unlock()
		return err
	}
	commit_actor_incarnation[S, M](mut st, 1, child_ctx, child_cancel, inc)
	st.mtx.unlock()
}

// restart re-activates a stopped or failed Actor[S, M] with a fresh state, new generation, and new mailbox.
pub fn (mut a Actor[S, M]) restart(initial_state S) ! {
	if a.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized actor')
	}
	mut st := a.state
	st.mtx.lock()
	if st.status == .idle {
		st.mtx.unlock()
		return errors.new_literal(err_not_started, .conflict, 'actor not started')
	}
	if st.status == .running {
		st.mtx.unlock()
		return errors.new_literal(err_already_started, .conflict, 'actor is still running')
	}
	if st.generation == max_u32 {
		st.mtx.unlock()
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'actor generation exhausted')
	}
	has_thr := st.has_thread
	thr := st.worker_thread
	st.has_thread = false
	old_inc := st.inc
	st.inc = unsafe { nil }
	old_ctx := st.root_ctx
	old_cancel := st.root_cancel
	st.root_ctx = bctx.Context{}
	st.root_cancel = bctx.Cancel{}
	st.mtx.unlock()

	if has_thr {
		thr.wait()
	}
	if old_inc != unsafe { nil } {
		st.mtx.lock()
		st.rejected_full += stdatomic.load_u64(&old_inc.rejected_full)
		st.mtx.unlock()
		release_incarnation(old_inc)
	}
	mut c_cancel := old_cancel
	mut c_ctx := old_ctx
	c_cancel.close()
	c_ctx.destroy()

	st.mtx.lock()
	if st.status == .running {
		st.mtx.unlock()
		return errors.new_literal(err_already_started, .conflict, 'actor is already running')
	}
	next_gen := st.generation + 1
	child_ctx, child_cancel, inc := prepare_actor_incarnation[S, M](st, next_gen) or {
		st.mtx.unlock()
		return err
	}
	st.state = initial_state
	st.snap_mtx.lock()
	st.snapshot = initial_state
	st.snap_mtx.unlock()
	st.restarts++
	commit_actor_incarnation[S, M](mut st, next_gen, child_ctx, child_cancel, inc)
	st.mtx.unlock()
}

// actor_ref returns an incarnation-bound ActorRef[M] for the currently running actor.
pub fn (a &Actor[S, M]) actor_ref() !ActorRef[M] {
	if a.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized actor')
	}
	mut st := unsafe { &ActorState[S, M](a.state) }
	st.mtx.lock()
	if st.status != .running || st.inc == unsafe { nil } {
		st.mtx.unlock()
		return errors.new_literal(err_not_started, .conflict, 'actor is not running')
	}
	retain_incarnation(st.inc)
	inc := st.inc
	st.mtx.unlock()
	return ActorRef[M]{
		inc: inc
	}
}

// stop transitions the running actor to stopped using StopMode (.drain or .immediate) and joins its thread.
pub fn (mut a Actor[S, M]) stop(mode StopMode) ! {
	if a.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized actor')
	}
	if mode == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'stop mode cannot be unset')
	}
	mut st := a.state
	st.mtx.lock()
	if st.status == .idle {
		st.mtx.unlock()
		return errors.new_literal(err_not_started, .conflict, 'actor not started')
	}
	if st.status == .stopped || st.status == .failed {
		has_thr := st.has_thread
		thr := st.worker_thread
		st.has_thread = false
		st.mtx.unlock()
		if has_thr {
			thr.wait()
		}
		return
	}
	st.stop_mode = mode
	mut inc := st.inc
	has_thr := st.has_thread
	thr := st.worker_thread
	st.has_thread = false
	st.mtx.unlock()

	if inc != unsafe { nil } {
		stdatomic.store_u64(&inc.alive, 0)
		inc.mailbox.close()
	}
	if mode == .immediate {
		st.root_cancel.cancel()
	}
	if has_thr {
		thr.wait()
	}

	st.mtx.lock()
	if st.status == .running {
		st.status = .stopped
	}
	st.mtx.unlock()
}

// state_copy returns a tear-free copy of the latest committed actor state snapshot.
pub fn (a &Actor[S, M]) state_copy() !S {
	if a.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized actor')
	}
	mut st := unsafe { &ActorState[S, M](a.state) }
	st.snap_mtx.lock()
	copy := st.snapshot
	st.snap_mtx.unlock()
	return copy
}

// stats returns a point-in-time snapshot of actor counters and status.
pub fn (a &Actor[S, M]) stats() ActorStats {
	if a.state == unsafe { nil } {
		return ActorStats{}
	}
	mut st := unsafe { &ActorState[S, M](a.state) }
	st.mtx.lock()
	mut rej := st.rejected_full
	if st.inc != unsafe { nil } {
		rej += stdatomic.load_u64(&st.inc.rejected_full)
	}
	out := ActorStats{
		processed:     st.processed
		failed:        st.failed
		discarded:     st.discarded
		rejected_full: rej
		restarts:      st.restarts
		generation:    st.generation
		status:        st.status
	}
	st.mtx.unlock()
	return out
}

// destroy stops the actor immediately if running, joins its thread, and frees all resources idempotently.
pub fn (mut a Actor[S, M]) destroy() {
	if a.state == unsafe { nil } {
		return
	}
	mut st := a.state
	st.mtx.lock()
	is_running := st.status == .running
	mut inc := st.inc
	has_thr := st.has_thread
	thr := st.worker_thread
	st.has_thread = false
	if is_running {
		st.stop_mode = .immediate
	}
	st.mtx.unlock()

	if is_running {
		if inc != unsafe { nil } {
			stdatomic.store_u64(&inc.alive, 0)
			inc.mailbox.close()
		}
		st.root_cancel.cancel()
	}
	if has_thr {
		thr.wait()
	}

	if inc != unsafe { nil } {
		release_incarnation(inc)
		st.inc = unsafe { nil }
	}
	st.root_cancel.close()
	st.root_ctx.destroy()
	st.snap_mtx.destroy()
	st.mtx.destroy()
	unsafe {
		free(st.snap_mtx)
		free(st.mtx)
		free(st)
	}
	a.state = unsafe { nil }
}

// ChildHandle is an opaque generational handle to a child registered in a Supervisor.
pub struct ChildHandle {
	h slots.Handle
}

// is_valid reports whether c is a non-zero generational child handle.
pub fn (c ChildHandle) is_valid() bool {
	return c.h.is_valid()
}

// equals reports whether c and other refer to the same supervisor child slot and generation.
pub fn (c ChildHandle) equals(other ChildHandle) bool {
	return c.h.equals(other.h)
}

// Supervisor is a synchronous, deterministic monotonic-clock restart-budget controller.
// Spawns 0 hidden threads. Single-owner; call destroy() idempotently under -gc none.
pub struct Supervisor {
mut:
	initialized    bool
	cfg            SupervisorConfig
	children       slots.SlotMap[ChildSpec]
	order          []ChildHandle
	ring           memory.Buffer[u64]
	ring_head      int
	ring_count     int
	total_restarts u64
	escalated      bool
}

// new_supervisor constructs a synchronous Supervisor without spawning threads.
pub fn new_supervisor(cfg SupervisorConfig) !Supervisor {
	if cfg.max_children < 1 || cfg.max_restarts < 1 || cfg.window_ns == 0
		|| cfg.strategy == .unset || !cfg.clock.is_valid() {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid supervisor config')
	}
	mut children := slots.new_slot_map[ChildSpec](slots.SlotMapConfig{
		capacity:       cfg.max_children
		max_generation: max_u32
		wrap_policy:    .retire_slot
		zero_on_remove: false
	}) or {
		unsafe { err.free() }
		return errors.new_literal(err_invalid_config, .invalid_input, 'supervisor slot map allocation failed')
	}
	ring := memory.buffer[u64](cfg.max_restarts) or {
		unsafe { err.free() }
		children.destroy()
		return errors.new_literal(err_invalid_config, .invalid_input, 'supervisor ring allocation failed')
	}
	return Supervisor{
		initialized: true
		cfg:         cfg
		children:    children
		order:       []ChildHandle{cap: cfg.max_children}
		ring:        ring
	}
}

// add_child registers a ChildSpec and returns its generational ChildHandle.
pub fn (mut s Supervisor) add_child(spec ChildSpec) !ChildHandle {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized supervisor')
	}
	if s.escalated {
		return errors.new_literal(err_escalated, .unavailable, 'supervisor has escalated')
	}
	if spec.restart == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'child restart policy cannot be unset')
	}
	h := s.children.insert(spec) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		if code == slots.err_exhausted {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'supervisor child capacity exceeded')
		}
		return errors.new_literal(err_invalid_input, .invalid_input, 'failed to add child')
	}
	ch := ChildHandle{
		h: h
	}
	s.order << ch
	return ch
}

fn (mut s Supervisor) prune_window(now_ns u64) {
	for s.ring_count > 0 {
		ts := s.ring.at(s.ring_head) or {
			unsafe { err.free() }
			break
		}
		if now_ns >= ts && now_ns - ts > s.cfg.window_ns {
			s.ring_head = if s.ring_head + 1 >= s.cfg.max_restarts { 0 } else { s.ring_head + 1 }
			s.ring_count--
		} else {
			break
		}
	}
}

fn (mut s Supervisor) push_restart_ts(now_ns u64) {
	if s.ring_count >= s.cfg.max_restarts {
		return
	}
	idx := (s.ring_head + s.ring_count) % s.cfg.max_restarts
	s.ring.set(idx, now_ns) or { unsafe { err.free() } }
	s.ring_count++
}

// evaluate_failure evaluates a failure of child h against its RestartPolicy and the sliding-window budget.
pub fn (mut s Supervisor) evaluate_failure(h ChildHandle) !SupervisionDecision {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized supervisor')
	}
	if s.escalated {
		return errors.new_literal(err_escalated, .unavailable, 'supervisor has escalated')
	}
	spec := s.children.get(h.h) or {
		return errors.new_literal(err_system_mismatch, .conflict, 'invalid or mismatched child handle')
	}
	if spec.restart == .never {
		return .no_restart
	}
	now_ns := s.cfg.clock.now_ns()
	s.prune_window(now_ns)
	if s.ring_count >= s.cfg.max_restarts {
		s.escalated = true
		return .escalated
	}
	s.push_restart_ts(now_ns)
	s.total_restarts++
	if s.cfg.strategy == .one_for_one {
		if spec.reset_fn != unsafe { nil } {
			spec.reset_fn(spec.user_data)
		}
		return .restarted_one
	}
	for ch in s.order {
		cs := s.children.get(ch.h) or { continue }
		if cs.reset_fn != unsafe { nil } {
			cs.reset_fn(cs.user_data)
		}
	}
	return .restarted_all
}

// run_supervised executes child h's run_fn once and applies supervision policy on failure (or .always).
pub fn (mut s Supervisor) run_supervised(mut ctx bctx.Context, h ChildHandle) !SupervisionDecision {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized supervisor')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	if s.escalated {
		return errors.new_literal(err_escalated, .unavailable, 'supervisor has escalated')
	}
	spec := s.children.get(h.h) or {
		return errors.new_literal(err_system_mismatch, .conflict, 'invalid or mismatched child handle')
	}
	if spec.run_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'child run_fn is nil')
	}
	mut failed := false
	if _ := spec.run_fn(mut ctx, spec.user_data) {
	} else {
		errors.destroy_error(err)
		failed = true
	}
	if failed || spec.restart == .always {
		return s.evaluate_failure(h)
	}
	return .no_restart
}

// stats returns current Supervisor counters and escalation state.
pub fn (s &Supervisor) stats() SupervisorStats {
	if !s.initialized {
		return SupervisorStats{}
	}
	return SupervisorStats{
		child_count:     s.order.len
		total_restarts:  s.total_restarts
		window_restarts: s.ring_count
		escalated:       s.escalated
	}
}

// reset_budget clears escalation and sliding-window restart history.
pub fn (mut s Supervisor) reset_budget() {
	if !s.initialized {
		return
	}
	s.escalated = false
	s.ring_head = 0
	s.ring_count = 0
}

// destroy releases all Supervisor resources idempotently.
pub fn (mut s Supervisor) destroy() {
	if !s.initialized {
		return
	}
	s.children.destroy()
	if s.order.cap > 0 {
		unsafe { s.order.free() }
	}
	s.ring.destroy()
	s.ring_head = 0
	s.ring_count = 0
	s.total_restarts = 0
	s.escalated = false
	s.initialized = false
}
