// Module reactor provides a single-waiter I/O readiness, monotonic timer,
// cross-thread wakeup, and bounded completion event loop.
module reactor

import collections.slots
import memory
import base.errors
import base.context as bctx
import sync
import sync.stdatomic
import time

pub const err_invalid_config = 30401
pub const err_uninitialized = 30402
pub const err_closed = 30403
pub const err_canceled = 30404
pub const err_deadline_exceeded = 30405
pub const err_limit_exceeded = 30406
pub const err_invalid_handle = 30407
pub const err_stale_handle = 30408
pub const err_store_mismatch = 30409
pub const err_unsupported = 30410
pub const err_os_failure = 30411
pub const err_invalid_input = 30412
pub const err_buffer_too_small = 30413
pub const err_invalid_context = 30414
pub const err_overflow = 30415
pub const err_clock_domain_mismatch = 30416
pub const err_busy = 30417
pub const err_context_callbacks_full = 30418

struct ReactorIdCounter {
mut:
	next u64 = 1
}

const reactor_id_counter = ReactorIdCounter{}

fn next_reactor_id() !u64 {
	ptr := unsafe { &u64(&reactor_id_counter.next) }
	for {
		cur := stdatomic.load_u64(ptr)
		if cur == max_u64 {
			return errors.new_literal(err_overflow, .invalid_input, 'reactor id overflow')
		}
		if stdatomic.compare_and_swap_u64(ptr, cur, cur + 1) {
			return cur
		}
	}
	return 0
}

// BackendKind identifies the underlying event multiplexing backend.
pub enum BackendKind {
	unset
	epoll
	portable
}

// BackendCapabilities describes the native features supported by the current platform backend.
pub struct BackendCapabilities {
pub:
	backend             BackendKind
	native_fd_readiness bool
	native_wakeup_fd    bool
	native_io_uring     bool
}

// Interest specifies the I/O readiness events to monitor on a registered file descriptor.
pub struct Interest {
pub:
	readable bool
	writable bool
}

// EventKind distinguishes reactor event types delivered by wait_into.
pub enum EventKind {
	unset
	readiness
	timer
	wake
	completion
}

// Event represents a single reactor event delivered into caller-owned output slices.
pub struct Event {
pub:
	kind                  EventKind
	token                 u64
	completion_id         u64
	readable              bool
	writable              bool
	read_hangup           bool
	hangup                bool
	error_flag            bool
	completion_bytes      int
	completion_error_code int
}

// CompletionFn executes bounded completion work on the wait_into thread.
pub type CompletionFn = fn (voidptr, &u8, int) !int

// CompletionOp describes a bounded completion operation submitted to Reactor.try_submit.
pub struct CompletionOp {
pub:
	token     u64
	buf_ptr   &u8 = unsafe { nil }
	buf_len   int
	work      CompletionFn = unsafe { nil }
	user_data voidptr
}

// ReactorConfig configures explicit positive bounds and clock domain for a Reactor.
pub struct ReactorConfig {
pub:
	max_registrations int
	max_timers        int
	max_completions   int
	poll_step         time.Duration
	clock             bctx.MonotonicClockRef
}

// Registration is an opaque generational handle to a registered file descriptor.
pub struct Registration {
	reactor_id  u64
	slot_handle slots.Handle
	fd_val      int
	tok         u64
}

// is_valid reports whether reg holds a non-zero reactor_id and slot handle.
pub fn (h Registration) is_valid() bool {
	return h.reactor_id != 0 && h.slot_handle.is_valid()
}

// fd returns the file descriptor associated with h.
pub fn (h Registration) fd() int {
	return h.fd_val
}

// token returns the caller token associated with h.
pub fn (h Registration) token() u64 {
	return h.tok
}

// TimerHandle is an opaque generational handle to a scheduled monotonic timer.
pub struct TimerHandle {
	reactor_id  u64
	slot_handle slots.Handle
	tok         u64
}

// is_valid reports whether h holds a non-zero reactor_id and slot handle.
pub fn (h TimerHandle) is_valid() bool {
	return h.reactor_id != 0 && h.slot_handle.is_valid()
}

// token returns the caller token associated with h.
pub fn (h TimerHandle) token() u64 {
	return h.tok
}

// CompletionHandle is an opaque generational handle to a submitted CompletionOp.
pub struct CompletionHandle {
	reactor_id  u64
	slot_handle slots.Handle
	cid         u64
	tok         u64
}

// is_valid reports whether h holds a non-zero reactor_id, slot handle, and completion id.
pub fn (h CompletionHandle) is_valid() bool {
	return h.reactor_id != 0 && h.slot_handle.is_valid() && h.cid != 0
}

// id returns the unique monotonic completion_id assigned to this operation.
pub fn (h CompletionHandle) id() u64 {
	return h.cid
}

// token returns the caller token associated with h.
pub fn (h CompletionHandle) token() u64 {
	return h.tok
}

struct RegEntry {
	fd       int
	token    u64
	interest Interest
}

struct CompletionEntry {
	id u64
	op CompletionOp
}

struct CompletionLink {
	prev slots.Handle
	next slots.Handle
}

struct RawPollEvent {
	cookie      u64
	is_wake     bool
	readable    bool
	writable    bool
	read_hangup bool
	hangup      bool
	error_flag  bool
}

struct ReactorState {
mut:
	mtx                &sync.Mutex = unsafe { nil }
	wake_mtx           &sync.Mutex = unsafe { nil }
	ref_count          u64
	in_flight_wakes    u64
	user_wake_pending  u64
	wake_seq           u64
	wake_closed_flag   u64
	id                 u64
	clock              bctx.MonotonicClockRef
	poll_step          time.Duration
	max_regs           int
	max_timers         int
	max_comps          int
	regs               slots.SlotMap[RegEntry]
	reg_handles        memory.Buffer[slots.Handle]
	timers             slots.SlotMap[u64]
	timer_heap         TimerHeap
	comps              slots.SlotMap[CompletionEntry]
	comp_slot_gen      memory.Buffer[u32]
	comp_links         memory.Buffer[CompletionLink]
	comp_head          slots.Handle
	comp_tail          slots.Handle
	comp_scratch       memory.Buffer[CompletionEntry]
	next_timer_seq     u64
	next_comp_id       u64
	waiting            bool
	prefer_readiness   bool
	poll_error_pending bool
	closed             bool
	wake_closed        bool
	backend            PlatformBackend
}

// Reactor is a single-waiter event loop for I/O readiness, monotonic timers,
// cross-thread wakeups, and bounded completion dispatch.
// Single owner (wake() is thread-safe while Reactor is alive); call destroy() idempotently.
pub struct Reactor {
mut:
	state &ReactorState = unsafe { nil }
}

fn map_slot_error(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	return match code {
		slots.err_exhausted {
			errors.new_literal(err_limit_exceeded, .limit_exceeded, 'reactor capacity exceeded')
		}
		slots.err_invalid_handle {
			errors.new_literal(err_invalid_handle, .invalid_input, 'invalid handle')
		}
		slots.err_store_mismatch {
			errors.new_literal(err_store_mismatch, .conflict, 'handle belongs to a different reactor')
		}
		slots.err_stale_handle { errors.new_literal(err_stale_handle, .conflict, 'stale handle') }
		else { errors.new_literal(err_invalid_input, .invalid_input, 'slot operation failed') }
	}
}

fn free_reactor_state(st &ReactorState) {
	if st == unsafe { nil } {
		return
	}
	mut s := unsafe { &ReactorState(st) }
	platform_destroy(mut s.backend)
	s.regs.destroy()
	s.reg_handles.destroy()
	s.timers.destroy()
	s.timer_heap.destroy()
	s.comps.destroy()
	s.comp_slot_gen.destroy()
	s.comp_links.destroy()
	s.comp_scratch.destroy()
	if s.wake_mtx != unsafe { nil } {
		s.wake_mtx.destroy()
		unsafe { free(s.wake_mtx) }
		s.wake_mtx = unsafe { nil }
	}
	if s.mtx != unsafe { nil } {
		s.mtx.destroy()
		unsafe { free(s.mtx) }
		s.mtx = unsafe { nil }
	}
	unsafe { free(s) }
}

fn map_init_error(err IError) IError {
	errors.destroy_error(err)
	return errors.new_literal(err_invalid_config, .invalid_input, 'failed to allocate reactor capacity')
}

// new_reactor constructs a Reactor with explicit capacities, poll_step, and clock domain.
pub fn new_reactor(cfg ReactorConfig) !Reactor {
	if cfg.max_registrations < 1 || cfg.max_timers < 1 || cfg.max_completions < 1
		|| i64(cfg.max_registrations) > i64(max_i32) || i64(cfg.max_timers) > i64(max_i32)
		|| i64(cfg.max_completions) > i64(max_i32) || cfg.poll_step <= 0 || !cfg.clock.is_valid()
		|| !platform_poll_capacity_valid(cfg.max_registrations) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid reactor config')
	}
	rid := next_reactor_id()!
	mut st := &ReactorState{
		ref_count:      1
		id:             rid
		clock:          cfg.clock
		poll_step:      cfg.poll_step
		max_regs:       cfg.max_registrations
		max_timers:     cfg.max_timers
		max_comps:      cfg.max_completions
		next_timer_seq: 1
		next_comp_id:   1
	}
	mut ok := false
	defer {
		if !ok {
			free_reactor_state(st)
		}
	}
	st.mtx = sync.new_mutex()
	st.wake_mtx = sync.new_mutex()
	st.regs = slots.new_slot_map[RegEntry](slots.SlotMapConfig{
		capacity:       cfg.max_registrations
		max_generation: max_u32
		wrap_policy:    .retire_slot
	}) or { return map_init_error(err) }
	st.reg_handles = memory.buffer[slots.Handle](cfg.max_registrations) or {
		return map_init_error(err)
	}
	st.timers = slots.new_slot_map[u64](slots.SlotMapConfig{
		capacity:       cfg.max_timers
		max_generation: max_u32
		wrap_policy:    .retire_slot
	}) or { return map_init_error(err) }
	st.timer_heap.init(cfg.max_timers) or { return map_init_error(err) }
	st.comps = slots.new_slot_map[CompletionEntry](slots.SlotMapConfig{
		capacity:       cfg.max_completions
		max_generation: max_u32
		wrap_policy:    .retire_slot
	}) or { return map_init_error(err) }
	st.comp_slot_gen = memory.buffer[u32](cfg.max_completions) or { return map_init_error(err) }
	st.comp_links = memory.buffer[CompletionLink](cfg.max_completions) or {
		return map_init_error(err)
	}
	st.comp_scratch = memory.buffer[CompletionEntry](cfg.max_completions) or {
		return map_init_error(err)
	}
	if platform_init(mut st.backend, cfg.max_registrations) < 0 {
		return errors.new_literal(err_os_failure, .internal, 'failed to initialize reactor backend')
	}
	ok = true
	return Reactor{
		state: st
	}
}

// clone_handle returns a new owned Reactor handle sharing the same ref-counted state.
pub fn (r &Reactor) clone_handle() !Reactor {
	st := r.check_state()!
	mut s := unsafe { &ReactorState(st) }
	s.mtx.lock()
	s.ref_count++
	s.mtx.unlock()
	return Reactor{
		state: s
	}
}

fn (r &Reactor) check_state() !&ReactorState {
	if r.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized reactor')
	}
	return r.state
}

// capabilities reports the native capabilities of the active platform backend.
pub fn (r &Reactor) capabilities() BackendCapabilities {
	_ = r
	return platform_capabilities()
}

// is_closed reports whether r has been closed or is uninitialized.
pub fn (r &Reactor) is_closed() bool {
	if r.state == unsafe { nil } {
		return true
	}
	r.state.mtx.lock()
	c := r.state.closed
	r.state.mtx.unlock()
	return c
}

// register_fd registers fd with interest and token on the native readiness backend.
pub fn (mut r Reactor) register_fd(fd int, interest Interest, token u64) !Registration {
	mut st := r.check_state()!
	if fd < 0 || i64(fd) > i64(max_i32) || (!interest.readable && !interest.writable) {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid fd or empty interest')
	}
	caps := platform_capabilities()
	if !caps.native_fd_readiness {
		return errors.new_literal(err_unsupported, .unsupported, 'native fd readiness unsupported on portable backend')
	}
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if st.closed {
		return errors.new_literal(err_closed, .closed, 'reactor is closed')
	}
	h := st.regs.insert(RegEntry{
		fd:       fd
		token:    token
		interest: interest
	}) or { return map_slot_error(err) }
	cookie := (u64(h.index()) << 32) | u64(h.generation())
	if platform_register_fd(mut st.backend, fd, interest, cookie) < 0 {
		if _ := st.regs.remove(h) {
		} else {
			errors.destroy_error(err)
		}
		return errors.new_literal(err_os_failure, .internal, 'epoll_ctl add failed')
	}
	st.reg_handles.set(int(h.index()), h)!
	return Registration{
		reactor_id:  st.id
		slot_handle: h
		fd_val:      fd
		tok:         token
	}
}

// modify_fd updates the monitored Interest for an active Registration.
pub fn (mut r Reactor) modify_fd(reg Registration, interest Interest) ! {
	mut st := r.check_state()!
	if !interest.readable && !interest.writable {
		return errors.new_literal(err_invalid_input, .invalid_input, 'empty interest')
	}
	if !reg.is_valid() {
		return errors.new_literal(err_invalid_handle, .invalid_input, 'invalid registration handle')
	}
	if reg.reactor_id != st.id {
		return errors.new_literal(err_store_mismatch, .conflict, 'registration belongs to a different reactor')
	}
	caps := platform_capabilities()
	if !caps.native_fd_readiness {
		return errors.new_literal(err_unsupported, .unsupported, 'native fd readiness unsupported on portable backend')
	}
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if st.closed {
		return errors.new_literal(err_closed, .closed, 'reactor is closed')
	}
	entry := st.regs.get_checked(reg.slot_handle) or { return map_slot_error(err) }
	cookie := (u64(reg.slot_handle.index()) << 32) | u64(reg.slot_handle.generation())
	if platform_modify_fd(mut st.backend, entry.fd, interest, cookie) < 0 {
		return errors.new_literal(err_os_failure, .internal, 'epoll_ctl mod failed')
	}
	st.regs.replace(reg.slot_handle, RegEntry{
		fd:       entry.fd
		token:    entry.token
		interest: interest
	}) or { return map_slot_error(err) }
}

// deregister removes reg from the reactor and retires its handle generation.
pub fn (mut r Reactor) deregister(mut reg Registration) ! {
	mut st := r.check_state()!
	if !reg.is_valid() {
		return errors.new_literal(err_invalid_handle, .invalid_input, 'invalid registration handle')
	}
	if reg.reactor_id != st.id {
		return errors.new_literal(err_store_mismatch, .conflict, 'registration belongs to a different reactor')
	}
	caps := platform_capabilities()
	if !caps.native_fd_readiness {
		return errors.new_literal(err_unsupported, .unsupported, 'native fd readiness unsupported on portable backend')
	}
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if st.closed {
		return errors.new_literal(err_closed, .closed, 'reactor is closed')
	}
	entry := st.regs.get_checked(reg.slot_handle) or { return map_slot_error(err) }
	if platform_deregister_fd(mut st.backend, entry.fd) < 0 {
		return errors.new_literal(err_os_failure, .internal, 'epoll_ctl del failed')
	}
	_ = st.regs.remove(reg.slot_handle) or { return map_slot_error(err) }
	reg = Registration{}
}

// close_registration idempotently deregisters a live reg. On failure reg remains valid for retry.
pub fn (mut r Reactor) close_registration(mut reg Registration) ! {
	if !reg.is_valid() {
		reg = Registration{}
		return
	}
	mut st := r.check_state()!
	if reg.reactor_id != st.id {
		return errors.new_literal(err_store_mismatch, .conflict, 'registration belongs to a different reactor')
	}
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if !st.closed {
		if entry := st.regs.get(reg.slot_handle) {
			if platform_deregister_fd(mut st.backend, entry.fd) < 0 {
				return errors.new_literal(err_os_failure, .internal, 'epoll_ctl del failed')
			}
			_ = st.regs.remove(reg.slot_handle) or { return map_slot_error(err) }
		}
	}
	reg = Registration{}
}

// after schedules a monotonic timer to fire after delay_ns with token.
pub fn (mut r Reactor) after(delay_ns u64, token u64) !TimerHandle {
	mut st := r.check_state()!
	now_ns := st.clock.now_ns()
	if delay_ns > max_u64 - now_ns {
		return errors.new_literal(err_overflow, .invalid_input, 'timer deadline overflow')
	}
	due_ns := now_ns + delay_ns
	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'reactor is closed')
	}
	if st.next_timer_seq == max_u64 {
		st.mtx.unlock()
		return errors.new_literal(err_overflow, .invalid_input, 'timer sequence overflow')
	}
	mut should_wake := false
	if st.waiting {
		should_wake = if first := st.timer_heap.first() { due_ns < first.due_ns } else { true }
	}
	seq := st.next_timer_seq
	h := st.timers.insert(token) or {
		st.mtx.unlock()
		return map_slot_error(err)
	}
	st.next_timer_seq++
	st.timer_heap.push(TimerNode{
		due_ns: due_ns
		seq:    seq
		handle: h
	})
	st.mtx.unlock()
	if should_wake {
		wake_state(st, false) or { unsafe { err.free() } }
	}
	return TimerHandle{
		reactor_id:  st.id
		slot_handle: h
		tok:         token
	}
}

// cancel_timer cancels a pending timer. Returns true if canceled, false if already fired/canceled
// at the same generation, or err_stale_handle if the slot was since reused.
pub fn (mut r Reactor) cancel_timer(h TimerHandle) !bool {
	mut st := r.check_state()!
	if !h.is_valid() {
		return errors.new_literal(err_invalid_handle, .invalid_input, 'invalid timer handle')
	}
	if h.reactor_id != st.id {
		return errors.new_literal(err_store_mismatch, .conflict, 'timer handle belongs to a different reactor')
	}
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if st.closed {
		return errors.new_literal(err_closed, .closed, 'reactor is closed')
	}
	if u64(h.slot_handle.index()) >= u64(st.max_timers) {
		return errors.new_literal(err_invalid_handle, .invalid_input, 'timer handle out of range')
	}
	_ := st.timers.remove(h.slot_handle) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == slots.err_stale_handle {
			last_gen := st.timer_heap.slot_index(int(h.slot_handle.index())).generation
			if last_gen == h.slot_handle.generation() {
				return false
			}
			return errors.new_literal(err_stale_handle, .conflict, 'stale timer handle')
		}
		if code == slots.err_store_mismatch {
			return errors.new_literal(err_store_mismatch, .conflict, 'timer handle store mismatch')
		}
		return errors.new_literal(err_invalid_handle, .invalid_input, 'invalid timer handle')
	}
	st.timer_heap.remove(h.slot_handle)
	return true
}

fn (st &ReactorState) comp_link(h slots.Handle) CompletionLink {
	return st.comp_links.at(int(h.index())) or { panic(err) }
}

fn (mut st ReactorState) set_comp_link(h slots.Handle, link CompletionLink) {
	st.comp_links.set(int(h.index()), link) or { panic(err) }
}

fn (mut st ReactorState) enqueue_completion(h slots.Handle) {
	st.set_comp_link(h, CompletionLink{ prev: st.comp_tail })
	if st.comp_tail.is_valid() {
		tail := st.comp_link(st.comp_tail)
		st.set_comp_link(st.comp_tail, CompletionLink{ prev: tail.prev, next: h })
	} else {
		st.comp_head = h
	}
	st.comp_tail = h
}

fn (mut st ReactorState) unlink_completion(h slots.Handle) {
	link := st.comp_link(h)
	if link.prev.is_valid() {
		prev := st.comp_link(link.prev)
		st.set_comp_link(link.prev, CompletionLink{ prev: prev.prev, next: link.next })
	} else {
		st.comp_head = link.next
	}
	if link.next.is_valid() {
		next := st.comp_link(link.next)
		st.set_comp_link(link.next, CompletionLink{ prev: link.prev, next: next.next })
	} else {
		st.comp_tail = link.prev
	}
	st.set_comp_link(h, CompletionLink{})
}

// try_submit enqueues a bounded CompletionOp for execution on the wait_into thread.
pub fn (mut r Reactor) try_submit(op CompletionOp) !CompletionHandle {
	mut st := r.check_state()!
	if op.work == unsafe { nil } || op.buf_len < 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid completion op')
	}
	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'reactor is closed')
	}
	if st.next_comp_id == max_u64 {
		st.mtx.unlock()
		return errors.new_literal(err_overflow, .invalid_input, 'completion id overflow')
	}
	cid := st.next_comp_id
	h := st.comps.insert(CompletionEntry{
		id: cid
		op: op
	}) or {
		st.mtx.unlock()
		return map_slot_error(err)
	}
	st.next_comp_id++
	st.comp_slot_gen.set(int(h.index()), h.generation()) or { panic(err) }
	st.enqueue_completion(h)
	should_wake := st.waiting
	st.mtx.unlock()
	if should_wake {
		wake_state(st, false) or { unsafe { err.free() } }
	}
	return CompletionHandle{
		reactor_id:  st.id
		slot_handle: h
		cid:         cid
		tok:         op.token
	}
}

// cancel_completion cancels a pending CompletionOp before wait_into dequeues it.
pub fn (mut r Reactor) cancel_completion(h CompletionHandle) !bool {
	mut st := r.check_state()!
	if !h.is_valid() {
		return errors.new_literal(err_invalid_handle, .invalid_input, 'invalid completion handle')
	}
	if h.reactor_id != st.id {
		return errors.new_literal(err_store_mismatch, .conflict, 'completion handle belongs to a different reactor')
	}
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if st.closed {
		return errors.new_literal(err_closed, .closed, 'reactor is closed')
	}
	if u64(h.slot_handle.index()) >= u64(st.max_comps) {
		return errors.new_literal(err_invalid_handle, .invalid_input, 'completion handle out of range')
	}
	_ := st.comps.remove(h.slot_handle) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == slots.err_stale_handle {
			last_gen := st.comp_slot_gen.at(int(h.slot_handle.index())) or { panic(err) }
			if last_gen == h.slot_handle.generation() {
				return false
			}
			return errors.new_literal(err_stale_handle, .conflict, 'stale completion handle')
		}
		if code == slots.err_store_mismatch {
			return errors.new_literal(err_store_mismatch, .conflict, 'completion handle store mismatch')
		}
		return errors.new_literal(err_invalid_handle, .invalid_input, 'invalid completion handle')
	}
	st.unlink_completion(h.slot_handle)
	return true
}

fn wake_state(st_ptr &ReactorState, is_user bool) ! {
	if st_ptr == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized reactor')
	}
	mut st := unsafe { &ReactorState(st_ptr) }
	stdatomic.add_u64(&st.in_flight_wakes, 1)
	defer {
		stdatomic.sub_u64(&st.in_flight_wakes, 1)
	}
	if stdatomic.load_u64(&st.wake_closed_flag) == 1 {
		return errors.new_literal(err_closed, .closed, 'reactor is closed')
	}
	// Lock-free coalesced fast path when a backend wake token is already committed.
	if platform_is_wake_notified(&st.backend) {
		if stdatomic.load_u64(&st.wake_closed_flag) == 1 {
			return errors.new_literal(err_closed, .closed, 'reactor is closed')
		}
		if is_user {
			stdatomic.store_u64(&st.user_wake_pending, 1)
		}
		// seq_cst RMW orders logical work publication before re-checking wake_notified (Dekker).
		stdatomic.add_u64(&st.wake_seq, 1)
		if platform_is_wake_notified(&st.backend) {
			return
		}
		// Rare re-arm transition between check and wake_seq++: complete backend wake under wake_mtx.
		// Logical work was already linearized as accepted before close(), so if close() raced in,
		// close() already forced an OS wake and we return ok without reporting a false rejection.
		st.wake_mtx.lock()
		defer {
			st.wake_mtx.unlock()
		}
		if st.wake_closed {
			return
		}
		if platform_wake(mut st.backend) < 0 {
			return errors.new_literal(err_os_failure, .internal, 'reactor wake failed')
		}
		return
	}
	// Slow path: serialize acceptance with close() under wake_mtx before publishing user_wake_pending.
	st.wake_mtx.lock()
	defer {
		st.wake_mtx.unlock()
	}
	if st.wake_closed {
		return errors.new_literal(err_closed, .closed, 'reactor is closed')
	}
	if is_user {
		stdatomic.store_u64(&st.user_wake_pending, 1)
	}
	stdatomic.add_u64(&st.wake_seq, 1)
	if platform_wake(mut st.backend) < 0 {
		// Preserve shared user_wake_pending: another concurrent fast-path producer may
		// have already linearized an accepted wake into this bit, and wake_notified stays 0.
		return errors.new_literal(err_os_failure, .internal, 'reactor wake failed')
	}
}

// wake sends a coalesced cross-thread wakeup to the active or next wait_into call.
// Concurrent callers that may race with Reactor.destroy() must hold an independent clone_handle().
pub fn (r &Reactor) wake() ! {
	st := r.check_state()!
	wake_state(st, true)!
}

fn reactor_cancel_cb(_ int, user_data voidptr) {
	if user_data != unsafe { nil } {
		st := unsafe { &ReactorState(user_data) }
		wake_state(st, false) or { unsafe { err.free() } }
	}
}

fn map_ctx_cause(cause int) IError {
	if cause == bctx.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'wait_into deadline exceeded')
	}
	return errors.new_literal(err_canceled, .canceled, 'wait_into canceled')
}

fn (mut st ReactorState) poll_readiness(timeout_ms int, mut out []Event, start int, limit int) int {
	n := platform_epoll_wait(mut st.backend, timeout_ms, limit)
	if n <= 0 {
		return n
	}
	for i in 0 .. n {
		if platform_event_at(&st.backend, i).is_wake {
			st.wake_mtx.lock()
			platform_drain_wake(mut st.backend)
			st.wake_mtx.unlock()
			break
		}
	}
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	mut written := start
	for i in 0 .. n {
		raw := platform_event_at(&st.backend, i)
		if raw.is_wake {
			continue
		}
		idx := u32(raw.cookie >> 32)
		gen := u32(raw.cookie & u64(0xffff_ffff))
		if u64(idx) >= u64(st.max_regs) || gen == 0 {
			continue
		}
		h := st.reg_handles.at(int(idx)) or { panic(err) }
		if h.generation() != gen {
			continue
		}
		if entry := st.regs.get(h) {
			out[written] = Event{
				kind:        .readiness
				token:       entry.token
				readable:    raw.readable
				writable:    raw.writable
				read_hangup: raw.read_hangup
				hangup:      raw.hangup
				error_flag:  raw.error_flag
			}
			written++
		}
	}
	return written - start
}

fn (mut st ReactorState) emit_user_wake(mut out []Event, start int, limit int) int {
	if start < limit && stdatomic.compare_and_swap_u64(&st.user_wake_pending, 1, 0) {
		out[start] = Event{ kind: .wake }
		return start + 1
	}
	return start
}

// wait_into blocks until at least one readiness, timer, wake, or completion event is ready
// or ctx is canceled/expired, writing up to out.len events into out and returning the count.
// If polling fails after events have been written, it returns the events and reports the
// poll error on the next otherwise valid wait, before dequeuing any new work.
pub fn (mut r Reactor) wait_into(mut ctx bctx.Context, mut out []Event) !int {
	mut st := r.check_state()!
	if out.len == 0 {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'output event buffer must be non-empty')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	if ctx.clock_source().domain_id() != st.clock.domain_id() {
		return errors.new_literal(err_clock_domain_mismatch, .invalid_input, 'context clock domain does not match reactor clock')
	}

	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'reactor is closed')
	}
	if st.waiting {
		st.mtx.unlock()
		return errors.new_literal(err_busy, .conflict, 'concurrent wait_into is not allowed')
	}
	st.waiting = true
	st.mtx.unlock()

	defer {
		st.mtx.lock()
		st.waiting = false
		st.mtx.unlock()
	}

	cause0 := ctx.cause_code()
	if cause0 != 0 {
		return map_ctx_cause(cause0)
	}
	if st.poll_error_pending {
		st.poll_error_pending = false
		return errors.new_literal(err_os_failure, .internal, 'reactor poll failed on previous wait')
	}
	mut reg := ctx.on_cancel(reactor_cancel_cb, voidptr(st)) or {
		unsafe { err.free() }
		return errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context callback table full')
	}
	defer {
		reg.close()
	}

	for {
		// Snapshot wake_seq before inspecting pending logical work (Dekker C0).
		seq0 := stdatomic.load_u64(&st.wake_seq)

		mut written := 0
		turn_now := if st.prefer_readiness && out.len > 1 { st.clock.now_ns() } else { u64(0) }
		st.mtx.lock()
		if st.closed {
			st.mtx.unlock()
			return errors.new_literal(err_closed, .closed, 'reactor is closed')
		}
		priority := st.prefer_readiness && st.regs.len() > 0
		if priority && out.len == 1 {
			// With one slot, take a readiness-only turn if it can make progress.
			st.mtx.unlock()
			n := st.poll_readiness(0, mut out, 0, 1)
			if n < 0 {
				st.prefer_readiness = false
				return errors.new_literal(err_os_failure, .internal, 'reactor poll failed')
			}
			if n > 0 {
				st.prefer_readiness = false
				return n
			}
			st.mtx.lock()
			if st.closed {
				st.mtx.unlock()
				return errors.new_literal(err_closed, .closed, 'reactor is closed')
			}
		}
		reserve := priority && out.len > 1
		local_limit := if reserve { out.len - 1 } else { out.len }
		mut completion_limit := local_limit
		if reserve {
			// Don't take the newly reserved slot out of an already due timer's turn.
			if first := st.timer_heap.first() {
				if first.due_ns <= turn_now {
					completion_limit--
				}
			}
		}
		// Dequeue under lock, execute outside it.
		mut popped_comps := 0
		for st.comp_head.is_valid() && popped_comps < completion_limit {
			h := st.comp_head
			entry := st.comps.remove(h) or { panic(err) }
			st.unlink_completion(h)
			st.comp_scratch.set(popped_comps, entry) or { panic(err) }
			popped_comps++
		}
		st.mtx.unlock()

		for i := 0; i < popped_comps; i++ {
			entry := st.comp_scratch.at(i) or { panic(err) }
			mut bytes := 0
			mut err_code := 0
			mut err_flag := false
			if res := entry.op.work(entry.op.user_data, entry.op.buf_ptr, entry.op.buf_len) {
				bytes = res
			} else {
				err_flag = true
				err_code = errors.code_of(err)
				if err_code == 0 {
					err_code = err_os_failure
				}
				errors.destroy_error(err)
			}
			out[written] = Event{
				kind:                  .completion
				token:                 entry.op.token
				completion_id:         entry.id
				error_flag:            err_flag
				completion_bytes:      bytes
				completion_error_code: err_code
			}
			written++
		}

		// Fire due monotonic timers in non-decreasing (due_ns, seq) order.
		now_ns := st.clock.now_ns()
		mut has_next_due := false
		mut next_due_ns := u64(0)
		st.mtx.lock()
		for written < local_limit {
			first := st.timer_heap.first() or { break }
			if first.due_ns > now_ns {
				has_next_due = true
				next_due_ns = first.due_ns
				break
			}
			token := st.timers.remove(first.handle) or { panic(err) }
			st.timer_heap.remove(first.handle)
			out[written] = Event{
				kind:  .timer
				token: token
			}
			written++
		}
		st.mtx.unlock()

		written = st.emit_user_wake(mut out, written, local_limit)
		st.prefer_readiness = written == out.len
		if written == out.len {
			return written
		}

		// Re-arm backend wake token and re-check logical work before blocking poll (Dekker C2+C3).
		mut timeout_ms := 0
		if written == 0 {
			if platform_is_wake_notified(&st.backend) {
				st.wake_mtx.lock()
				platform_drain_wake(mut st.backend)
				st.wake_mtx.unlock()
			}
			cause := ctx.cause_code()
			if cause != 0 {
				return map_ctx_cause(cause)
			}
			if stdatomic.load_u64(&st.wake_seq) != seq0
				|| stdatomic.load_u64(&st.user_wake_pending) == 1 {
				continue
			}
			st.mtx.lock()
			has_pending_now := st.closed || st.comp_head.is_valid()
			st.mtx.unlock()
			if has_pending_now {
				continue
			}
			mut wait_ns := i64(st.poll_step)
			if rem := ctx.remaining() {
				if i64(rem) < wait_ns {
					wait_ns = i64(rem)
				}
			}
			if has_next_due {
				diff := if next_due_ns > now_ns { next_due_ns - now_ns } else { u64(0) }
				if diff < u64(wait_ns) {
					wait_ns = i64(diff)
				}
			}
			if wait_ns > 0 {
				rem_ns := wait_ns % 1_000_000
				ms := wait_ns / 1_000_000 + if rem_ns > 0 { i64(1) } else { i64(0) }
				timeout_ms = if ms > i64(max_i32) { max_i32 } else { int(ms) }
			}
		}

		n_ev := st.poll_readiness(timeout_ms, mut out, written, out.len - written)
		if n_ev < 0 {
			if written > 0 {
				st.poll_error_pending = true
				return written
			}
			return errors.new_literal(err_os_failure, .internal, 'reactor poll failed')
		}
		// A wake cookie or stale kernel entry alone doesn't spend the reserved turn.
		st.prefer_readiness = reserve && written == local_limit && n_ev == 0
		written = st.emit_user_wake(mut out, written + n_ev, out.len)
		if written > 0 {
			return written
		}
		st.mtx.lock()
		is_cl := st.closed
		st.mtx.unlock()
		if is_cl {
			return errors.new_literal(err_closed, .closed, 'reactor is closed')
		}
		cause_after := ctx.cause_code()
		if cause_after != 0 {
			return map_ctx_cause(cause_after)
		}
	}
	return 0
}

// close marks r closed and sends a final wakeup to any active waiter. Idempotent.
pub fn (mut r Reactor) close() {
	if r.state == unsafe { nil } {
		return
	}
	mut st := r.state
	st.mtx.lock()
	already := st.closed
	st.closed = true
	st.mtx.unlock()
	if already {
		return
	}
	stdatomic.add_u64(&st.wake_seq, 1)
	st.wake_mtx.lock()
	if !st.wake_closed {
		stdatomic.store_u64(&st.wake_closed_flag, 1)
		_ = platform_wake_force(mut st.backend)
		st.wake_closed = true
	}
	st.wake_mtx.unlock()
}

// destroy drops this handle's reference; when ref_count reaches 0 it closes r,
// waits for any in-flight wait_into and wake() calls to exit, and frees all resources. Idempotent.
pub fn (mut r Reactor) destroy() {
	if r.state == unsafe { nil } {
		return
	}
	mut st := r.state
	r.state = unsafe { nil }
	st.mtx.lock()
	if st.ref_count > 0 {
		st.ref_count--
	}
	should_free := st.ref_count == 0
	if should_free {
		st.closed = true
	}
	st.mtx.unlock()
	if !should_free {
		return
	}
	stdatomic.add_u64(&st.wake_seq, 1)
	st.wake_mtx.lock()
	if !st.wake_closed {
		stdatomic.store_u64(&st.wake_closed_flag, 1)
		_ = platform_wake_force(mut st.backend)
		st.wake_closed = true
	}
	st.wake_mtx.unlock()
	for {
		st.mtx.lock()
		w := st.waiting
		st.mtx.unlock()
		if !w {
			break
		}
		time.sleep(100 * time.microsecond)
	}
	for stdatomic.load_u64(&st.in_flight_wakes) > 0 {
		time.sleep(100 * time.microsecond)
	}
	free_reactor_state(st)
}
