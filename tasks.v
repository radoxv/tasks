// Module tasks provides structured concurrency primitives built on base.context.Context:
// Scope, Task[T], and TaskGroup with bounded concurrency, cooperative cancellation,
// deterministic ErrorPolicy handling, and unconditional OS thread joins on teardown.
module tasks

import base.errors
import base.context as bctx
import memory
import sync
import time

pub const version = '0.1.0'

pub const err_invalid_config = 30001
pub const err_uninitialized = 30002
pub const err_closed = 30003
pub const err_canceled = 30004
pub const err_deadline_exceeded = 30005
pub const err_limit_exceeded = 30006
pub const err_invalid_context = 30007
pub const err_already_consumed = 30008
pub const err_group_failed = 30009
pub const err_invalid_input = 30010
pub const err_context_callbacks_full = 30011

pub enum ErrorPolicy {
	unset
	fail_fast
	collect_all
}

pub enum TaskStatus {
	unset
	running
	succeeded
	failed
	canceled
}

pub struct ScopeConfig {
pub:
	max_callbacks int
	max_children  int
}

pub type TaskFn[T] = fn (mut bctx.Context, voidptr) !T

pub struct TaskConfig {
pub:
	max_callbacks int
	max_children  int
}

pub type GroupWorkFn = fn (mut bctx.Context, voidptr) !

pub struct GroupConfig {
pub:
	max_tasks       int
	max_concurrency int
	max_errors      int
	error_policy    ErrorPolicy
	max_callbacks   int
	max_children    int
}

pub struct GroupErrorEntry {
pub:
	task_index int
	code       int
	category   errors.Code
}

pub struct GroupReport {
pub:
	total                int
	succeeded            int
	failed               int
	canceled             int
	recorded_errors      int
	dropped_errors       int
	first_error_code     int
	first_error_category errors.Code
}

fn map_ctx_err(code int) IError {
	if code == bctx.err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'operation canceled')
	}
	if code == bctx.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'operation deadline exceeded')
	}
	if code == bctx.err_limit_exceeded {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'context limit exceeded')
	}
	if code == bctx.err_invalid_timeout {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid timeout')
	}
	if code == bctx.err_invalid_options {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid context options')
	}
	return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
}

fn map_cause_to_local(code int) int {
	if code == 0 {
		return 0
	}
	if code == bctx.err_canceled {
		return err_canceled
	}
	if code == bctx.err_deadline_exceeded {
		return err_deadline_exceeded
	}
	return err_uninitialized
}

fn validate_scope_cfg(cfg ScopeConfig) ! {
	if cfg.max_callbacks <= 0 || cfg.max_children <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'scope capacities must be positive')
	}
}

// Scope owns a structured child Context with deadline clamping and child constructors.
// Single owner; cancel() is thread-safe while the Scope is live.
pub struct Scope {
mut:
	ctx         bctx.Context
	cancel_h    bctx.Cancel
	initialized bool
}

// new_scope creates a Scope derived from parent with explicit capacity bounds.
pub fn new_scope(mut parent bctx.Context, cfg ScopeConfig) !Scope {
	if !parent.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized parent context')
	}
	validate_scope_cfg(cfg)!
	ctx, cancel_h := bctx.with_cancel(mut parent, bctx.ContextOptions{
		max_callbacks: cfg.max_callbacks
		max_children:  cfg.max_children
	}) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		return map_ctx_err(code)
	}
	return Scope{
		ctx:         ctx
		cancel_h:    cancel_h
		initialized: true
	}
}

// new_scope_with_timeout creates a Scope expiring after timeout (clamped to parent deadline).
pub fn new_scope_with_timeout(mut parent bctx.Context, timeout time.Duration, cfg ScopeConfig) !Scope {
	if !parent.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized parent context')
	}
	validate_scope_cfg(cfg)!
	if timeout < 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'negative scope timeout')
	}
	ctx, cancel_h := bctx.with_timeout(mut parent, timeout, bctx.ContextOptions{
		max_callbacks: cfg.max_callbacks
		max_children:  cfg.max_children
	}) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		return map_ctx_err(code)
	}
	return Scope{
		ctx:         ctx
		cancel_h:    cancel_h
		initialized: true
	}
}

// new_scope_with_deadline creates a Scope expiring at monotonic deadline_ns (clamped to parent).
pub fn new_scope_with_deadline(mut parent bctx.Context, deadline_ns u64, cfg ScopeConfig) !Scope {
	if !parent.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized parent context')
	}
	validate_scope_cfg(cfg)!
	ctx, cancel_h := bctx.with_deadline(mut parent, deadline_ns, bctx.ContextOptions{
		max_callbacks: cfg.max_callbacks
		max_children:  cfg.max_children
	}) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		return map_ctx_err(code)
	}
	return Scope{
		ctx:         ctx
		cancel_h:    cancel_h
		initialized: true
	}
}

// child derives a nested Scope from s.
pub fn (mut s Scope) child(cfg ScopeConfig) !Scope {
	if !s.initialized || !s.ctx.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scope')
	}
	return new_scope(mut s.ctx, cfg)
}

// spawn_task launches a single-value Task[T] under s.
pub fn (mut s Scope) spawn_task[T](cfg TaskConfig, work TaskFn[T], user_data voidptr) !Task[T] {
	if !s.initialized || !s.ctx.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scope')
	}
	return spawn_task[T](mut s.ctx, cfg, work, user_data)
}

// new_group creates a TaskGroup under s.
pub fn (mut s Scope) new_group(cfg GroupConfig) !TaskGroup {
	if !s.initialized || !s.ctx.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scope')
	}
	return new_group(mut s.ctx, cfg)
}

// derive_context derives a raw child (Context, Cancel) pair from s.
pub fn (mut s Scope) derive_context(cfg ScopeConfig) !(bctx.Context, bctx.Cancel) {
	if !s.initialized || !s.ctx.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scope')
	}
	validate_scope_cfg(cfg)!
	return bctx.with_cancel(mut s.ctx, bctx.ContextOptions{
		max_callbacks: cfg.max_callbacks
		max_children:  cfg.max_children
	}) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		return map_ctx_err(code)
	}
}

// check succeeds if s is active, or returns local err_uninitialized / err_canceled / err_deadline_exceeded.
pub fn (s &Scope) check() ! {
	if !s.initialized || !s.ctx.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scope')
	}
	code := s.ctx.cause_code()
	if code == 0 {
		return
	}
	if code == bctx.err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'scope canceled')
	}
	if code == bctx.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'scope deadline exceeded')
	}
	return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized scope')
}

// is_done reports whether s is uninitialized, canceled, or past its deadline.
pub fn (s &Scope) is_done() bool {
	if !s.initialized || !s.ctx.is_initialized() {
		return true
	}
	return s.ctx.is_done()
}

// cause_code returns 0 if active, or local err_uninitialized / err_canceled / err_deadline_exceeded.
pub fn (s &Scope) cause_code() int {
	if !s.initialized || !s.ctx.is_initialized() {
		return err_uninitialized
	}
	return map_cause_to_local(s.ctx.cause_code())
}

// remaining returns the remaining monotonic duration until s's effective deadline, or none.
pub fn (s &Scope) remaining() ?time.Duration {
	if !s.initialized || !s.ctx.is_initialized() {
		return none
	}
	return s.ctx.remaining()
}

// cancel cooperatively cancels s and all derived children (thread-safe while s is live).
pub fn (mut s Scope) cancel() {
	if !s.initialized {
		return
	}
	s.cancel_h.cancel()
}

// close cooperatively cancels s (alias for cancel() while keeping inspectable state until destroy()).
pub fn (mut s Scope) close() {
	s.cancel()
}

// destroy cancels s and releases all underlying context resources idempotently.
pub fn (mut s Scope) destroy() {
	if !s.initialized {
		return
	}
	s.cancel_h.close()
	s.ctx.destroy()
	s.initialized = false
}

struct TaskWaiter {
mut:
	sem    &sync.Semaphore = unsafe { nil }
	linked bool
}

fn task_cancel_wake_cb(_ int, user_data voidptr) {
	if user_data == unsafe { nil } {
		return
	}
	mut w := unsafe { &TaskWaiter(user_data) }
	if w.sem != unsafe { nil } {
		w.sem.post()
	}
}

struct TaskState[T] {
mut:
	mtx       &sync.Mutex = unsafe { nil }
	ctx       bctx.Context
	cancel_h  bctx.Cancel
	work      TaskFn[T] = unsafe { nil }
	user_data voidptr
	done      bool
	consumed  bool
	status    TaskStatus
	has_err   bool
	err_val   IError
	val       T
	waiter    &TaskWaiter = unsafe { nil }
	th        thread
	joined    bool
}

// Task is a single-owner handle to an asynchronous single-value computation.
// cancel() is thread-safe while Task is live; destroy() cancels and joins unconditionally.
pub struct Task[T] {
mut:
	state &TaskState[T] = unsafe { nil }
}

fn set_task_error[T](mut st TaskState[T], err IError) {
	code := errors.code_of(err)
	cat := errors.category_of(err)
	final_status := if cat == .canceled || code == bctx.err_canceled || code == err_canceled {
		TaskStatus.canceled
	} else {
		TaskStatus.failed
	}
	st.mtx.lock()
	st.status = final_status
	st.has_err = true
	st.err_val = err
	st.done = true
	if st.waiter != unsafe { nil } && st.waiter.sem != unsafe { nil } {
		st.waiter.sem.post()
	}
	st.mtx.unlock()
}

fn task_worker_entry[T](st_in &TaskState[T]) {
	mut st := unsafe { &TaskState[T](st_in) }
	if res := st.work(mut st.ctx, st.user_data) {
		st.mtx.lock()
		st.status = .succeeded
		st.val = res
		st.done = true
		if st.waiter != unsafe { nil } && st.waiter.sem != unsafe { nil } {
			st.waiter.sem.post()
		}
		st.mtx.unlock()
	} else {
		set_task_error(mut st, err)
	}
}

// spawn_task starts work on a dedicated OS thread with a child Context derived from parent.
pub fn spawn_task[T](mut parent bctx.Context, cfg TaskConfig, work TaskFn[T], user_data voidptr) !Task[T] {
	if !parent.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized parent context')
	}
	if cfg.max_callbacks <= 0 || cfg.max_children <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'task capacities must be positive')
	}
	if work == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil task work callback')
	}
	ctx, cancel_h := bctx.with_cancel(mut parent, bctx.ContextOptions{
		max_callbacks: cfg.max_callbacks
		max_children:  cfg.max_children
	}) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		return map_ctx_err(code)
	}
	mut st := &TaskState[T]{
		mtx:       sync.new_mutex()
		ctx:       ctx
		cancel_h:  cancel_h
		work:      work
		user_data: user_data
		status:    .running
	}
	st.th = spawn task_worker_entry[T](st)
	return Task[T]{
		state: st
	}
}

// wait blocks cooperatively until the task finishes or wait_ctx is canceled / times out.
// If wait_ctx cancels first, wait() returns err_canceled / err_deadline_exceeded WITHOUT joining
// the worker or consuming the outcome.
pub fn (mut t Task[T]) wait(mut wait_ctx bctx.Context) !T {
	if t.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized task')
	}
	if !wait_ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized wait context')
	}
	mut st := t.state
	st.mtx.lock()
	if st.consumed {
		st.mtx.unlock()
		return errors.new_literal(err_already_consumed, .conflict, 'task outcome already consumed')
	}
	if st.done {
		st.consumed = true
		has_err := st.has_err
		err_out := st.err_val
		val_out := st.val
		if has_err {
			st.has_err = false
		}
		st.mtx.unlock()
		if !st.joined {
			st.th.wait()
			st.joined = true
		}
		if has_err {
			return err_out
		}
		return val_out
	}
	st.mtx.unlock()

	wait_ctx.check() or {
		code := errors.code_of(err)
		unsafe { err.free() }
		return map_ctx_err(code)
	}

	mut sem := sync.new_semaphore()
	mut w := &TaskWaiter{
		sem: sem
	}
	mut reg := wait_ctx.on_cancel(task_cancel_wake_cb, voidptr(w)) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		sem.destroy()
		unsafe {
			free(sem)
			free(w)
		}
		if code == bctx.err_limit_exceeded {
			return errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context callback capacity exceeded')
		}
		return map_ctx_err(code)
	}

	mut got_result := false
	mut has_err := false
	mut err_out := IError{}
	mut val_out := T{}
	mut err_code_out := 0

	for {
		ctx_code := wait_ctx.cause_code()
		if ctx_code != 0 {
			st.mtx.lock()
			if w.linked && voidptr(st.waiter) == voidptr(w) {
				st.waiter = unsafe { nil }
				w.linked = false
			}
			st.mtx.unlock()
			err_code_out = ctx_code
			break
		}
		st.mtx.lock()
		if st.consumed {
			if w.linked && voidptr(st.waiter) == voidptr(w) {
				st.waiter = unsafe { nil }
				w.linked = false
			}
			st.mtx.unlock()
			err_code_out = err_already_consumed
			break
		}
		if st.done {
			st.consumed = true
			has_err = st.has_err
			err_out = st.err_val
			val_out = st.val
			if has_err {
				st.has_err = false
			}
			if w.linked && voidptr(st.waiter) == voidptr(w) {
				st.waiter = unsafe { nil }
				w.linked = false
			}
			st.mtx.unlock()
			got_result = true
			break
		}
		if !w.linked {
			st.waiter = w
			w.linked = true
		}
		st.mtx.unlock()

		if rem := wait_ctx.remaining() {
			if rem <= 0 {
				continue
			}
			slice := if rem > 20 * time.millisecond { 20 * time.millisecond } else { rem }
			w.sem.timed_wait(i64(slice))
		} else {
			w.sem.wait()
		}
	}

	reg.close()
	sem.destroy()
	unsafe {
		free(sem)
		free(w)
	}

	if !got_result {
		if err_code_out == err_already_consumed {
			return errors.new_literal(err_already_consumed, .conflict, 'task outcome already consumed')
		}
		return map_ctx_err(err_code_out)
	}
	if !st.joined {
		st.th.wait()
		st.joined = true
	}
	if has_err {
		return err_out
	}
	return val_out
}

// try_take consumes the task outcome without blocking if the task has already completed.
pub fn (mut t Task[T]) try_take() !(T, bool) {
	if t.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized task')
	}
	mut st := t.state
	st.mtx.lock()
	if st.consumed {
		st.mtx.unlock()
		return errors.new_literal(err_already_consumed, .conflict, 'task outcome already consumed')
	}
	if !st.done {
		st.mtx.unlock()
		return T{}, false
	}
	st.consumed = true
	has_err := st.has_err
	err_out := st.err_val
	val_out := st.val
	if has_err {
		st.has_err = false
	}
	st.mtx.unlock()
	if !st.joined {
		st.th.wait()
		st.joined = true
	}
	if has_err {
		return err_out
	}
	return val_out, true
}

// cancel cooperatively cancels the task's child context (thread-safe while Task is live).
pub fn (mut t Task[T]) cancel() {
	if t.state == unsafe { nil } {
		return
	}
	t.state.cancel_h.cancel()
}

// status returns the current TaskStatus of t.
pub fn (t &Task[T]) status() TaskStatus {
	if t.state == unsafe { nil } {
		return .unset
	}
	mut st := unsafe { &TaskState[T](t.state) }
	st.mtx.lock()
	s := st.status
	st.mtx.unlock()
	return s
}

// is_done reports whether t has finished execution.
pub fn (t &Task[T]) is_done() bool {
	if t.state == unsafe { nil } {
		return false
	}
	mut st := unsafe { &TaskState[T](t.state) }
	st.mtx.lock()
	d := st.done
	st.mtx.unlock()
	return d
}

// destroy cancels the task, unconditionally joins its OS thread, and frees all resources idempotently.
pub fn (mut t Task[T]) destroy() {
	if t.state == unsafe { nil } {
		return
	}
	mut st := t.state
	t.state = unsafe { nil }
	st.cancel_h.cancel()
	if !st.joined {
		st.th.wait()
		st.joined = true
	}
	if st.has_err {
		errors.destroy_error(st.err_val)
		st.has_err = false
	}
	st.cancel_h.close()
	st.ctx.destroy()
	if st.mtx != unsafe { nil } {
		st.mtx.destroy()
		unsafe { free(st.mtx) }
		st.mtx = unsafe { nil }
	}
	unsafe { free(st) }
}

struct GroupState {
mut:
	mtx                  &sync.Mutex     = unsafe { nil }
	conc_sem             &sync.Semaphore = unsafe { nil }
	done_sem             &sync.Semaphore = unsafe { nil }
	cfg                  GroupConfig
	ctx                  bctx.Context
	cancel_h             bctx.Cancel
	closed               bool
	waited               bool
	remaining_tasks      int
	total                int
	succeeded            int
	failed               int
	canceled             int
	recorded_errors      int
	dropped_errors       int
	has_first_error      bool
	first_error_code     int
	first_error_category errors.Code
	errors               []GroupErrorEntry
	threads              []thread
	joined               []bool
}

// TaskGroup is a bounded structured task group with explicit concurrency and ErrorPolicy.
// Single owner; cancel() is thread-safe while the TaskGroup is live.
pub struct TaskGroup {
mut:
	state &GroupState = unsafe { nil }
}

fn validate_group_cfg(cfg GroupConfig) ! {
	if cfg.max_tasks <= 0 || cfg.max_concurrency <= 0 || cfg.max_errors <= 0
		|| cfg.error_policy == .unset || cfg.max_callbacks <= 0 || cfg.max_children <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid task group config')
	}
}

fn group_wait_cancel_cb(_ int, user_data voidptr) {
	if user_data == unsafe { nil } {
		return
	}
	mut st := unsafe { &GroupState(user_data) }
	st.cancel_h.cancel()
	if st.done_sem != unsafe { nil } {
		st.done_sem.post()
	}
}

fn group_worker_entry(st_in &GroupState, task_idx int, work GroupWorkFn, user_data voidptr) {
	mut st := unsafe { &GroupState(st_in) }
	st.conc_sem.wait()
	defer {
		st.conc_sem.post()
		st.mtx.lock()
		st.remaining_tasks--
		if st.remaining_tasks == 0 && st.done_sem != unsafe { nil } {
			st.done_sem.post()
		}
		st.mtx.unlock()
	}
	if st.ctx.cause_code() != 0 {
		st.mtx.lock()
		st.canceled++
		st.mtx.unlock()
		return
	}
	mut task_ctx := st.ctx
	if _ := work(mut task_ctx, user_data) {
		st.mtx.lock()
		st.succeeded++
		st.mtx.unlock()
		return
	} else {
		code := errors.code_of(err)
		cat := errors.category_of(err)
		errors.destroy_error(err)
		is_cancel := cat == .canceled || code == bctx.err_canceled || code == err_canceled
		mut trigger_fail_fast := false
		st.mtx.lock()
		if is_cancel {
			st.canceled++
		} else {
			st.failed++
			if !st.has_first_error {
				st.has_first_error = true
				st.first_error_code = code
				st.first_error_category = cat
			}
			if st.errors.len < st.cfg.max_errors {
				st.errors << GroupErrorEntry{
					task_index: task_idx
					code:       code
					category:   cat
				}
				st.recorded_errors++
			} else {
				st.dropped_errors++
			}
			if st.cfg.error_policy == .fail_fast {
				trigger_fail_fast = true
			}
		}
		st.mtx.unlock()
		if trigger_fail_fast {
			st.cancel_h.cancel()
		}
		return
	}
}

// new_group creates a bounded TaskGroup derived from parent.
pub fn new_group(mut parent bctx.Context, cfg GroupConfig) !TaskGroup {
	if !parent.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized parent context')
	}
	validate_group_cfg(cfg)!
	if !memory.check_array_metadata_cap(cfg.max_tasks, u64(sizeof(voidptr)))
		|| !memory.check_array_metadata_cap(cfg.max_tasks, u64(sizeof(bool)))
		|| !memory.check_array_metadata_cap(cfg.max_errors, u64(sizeof(GroupErrorEntry))) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'task group capacity overflow')
	}
	ctx, cancel_h := bctx.with_cancel(mut parent, bctx.ContextOptions{
		max_callbacks: cfg.max_callbacks
		max_children:  cfg.max_children
	}) or {
		code := errors.code_of(err)
		unsafe { err.free() }
		return map_ctx_err(code)
	}
	max_slots := if cfg.max_concurrency < cfg.max_tasks {
		cfg.max_concurrency
	} else {
		cfg.max_tasks
	}
	mut conc_sem := sync.new_semaphore()
	for _ in 0 .. max_slots {
		conc_sem.post()
	}
	mut done_sem := sync.new_semaphore()
	mut st := &GroupState{
		mtx:      sync.new_mutex()
		conc_sem: conc_sem
		done_sem: done_sem
		cfg:      cfg
		ctx:      ctx
		cancel_h: cancel_h
		errors:   []GroupErrorEntry{cap: cfg.max_errors}
		threads:  []thread{cap: cfg.max_tasks}
		joined:   []bool{cap: cfg.max_tasks}
	}
	return TaskGroup{
		state: st
	}
}

// spawn admits a new task into g and returns its zero-based task index.
pub fn (mut g TaskGroup) spawn(work GroupWorkFn, user_data voidptr) !int {
	if g.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized task group')
	}
	if work == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil group work callback')
	}
	mut st := g.state
	st.mtx.lock()
	if st.closed || st.waited {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'task group is closed')
	}
	if st.total >= st.cfg.max_tasks {
		st.mtx.unlock()
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_tasks limit exceeded')
	}
	idx := st.total
	st.total++
	st.remaining_tasks++
	th := spawn group_worker_entry(st, idx, work, user_data)
	st.threads << th
	st.joined << false
	st.mtx.unlock()
	return idx
}

fn (st &GroupState) report_locked() GroupReport {
	return GroupReport{
		total:                st.total
		succeeded:            st.succeeded
		failed:               st.failed
		canceled:             st.canceled
		recorded_errors:      st.recorded_errors
		dropped_errors:       st.dropped_errors
		first_error_code:     st.first_error_code
		first_error_category: st.first_error_category
	}
}

// wait closes admission, propagates wait_ctx cancellation/deadlines, joins all spawned OS threads,
// and returns the GroupReport or structured error according to ErrorPolicy.
pub fn (mut g TaskGroup) wait(mut wait_ctx bctx.Context) !GroupReport {
	if g.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized task group')
	}
	if !wait_ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized wait context')
	}
	mut st := g.state
	mut has_reg := false
	mut reg_err_code := 0
	mut has_reg_err := false
	mut reg := wait_ctx.on_cancel(group_wait_cancel_cb, voidptr(st)) or {
		reg_err_code = errors.code_of(err)
		unsafe { err.free() }
		has_reg_err = true
		bctx.CancellationRegistration{}
	}
	if !has_reg_err {
		has_reg = true
	}

	st.mtx.lock()
	st.closed = true
	st.waited = true
	n_threads := st.threads.len
	st.mtx.unlock()

	if has_reg_err {
		st.cancel_h.cancel()
		for i := 0; i < n_threads; i++ {
			if !st.joined[i] {
				st.threads[i].wait()
				st.joined[i] = true
			}
		}
		if reg_err_code == bctx.err_limit_exceeded {
			return errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context callback capacity exceeded')
		}
		return map_ctx_err(reg_err_code)
	}

	mut wait_ctx_canceled := false
	for {
		if !wait_ctx_canceled && wait_ctx.cause_code() != 0 {
			wait_ctx_canceled = true
			st.cancel_h.cancel()
		}
		st.mtx.lock()
		rem_tasks := st.remaining_tasks
		st.mtx.unlock()
		if rem_tasks == 0 {
			break
		}
		if !wait_ctx_canceled {
			if rem := wait_ctx.remaining() {
				if rem <= 0 {
					wait_ctx_canceled = true
					st.cancel_h.cancel()
					continue
				}
				slice := if rem > 20 * time.millisecond { 20 * time.millisecond } else { rem }
				st.done_sem.timed_wait(i64(slice))
				continue
			}
		}
		st.done_sem.wait()
	}

	if has_reg {
		reg.close()
	}
	for i := 0; i < n_threads; i++ {
		if !st.joined[i] {
			st.threads[i].wait()
			st.joined[i] = true
		}
	}

	wait_ctx_code := wait_ctx.cause_code()
	grp_cause := st.ctx.cause_code()
	st.mtx.lock()
	rep := st.report_locked()
	st.mtx.unlock()

	if st.cfg.error_policy == .fail_fast {
		if rep.failed > 0 {
			ret_code := if rep.first_error_code == 0 {
				err_group_failed
			} else {
				rep.first_error_code
			}
			ret_cat := if rep.first_error_code == 0 {
				errors.Code.internal
			} else {
				rep.first_error_category
			}
			return errors.new_literal(ret_code, ret_cat, 'task group failed')
		}
		if wait_ctx_code != 0 {
			return map_ctx_err(wait_ctx_code)
		}
		if grp_cause != 0 {
			return map_ctx_err(grp_cause)
		}
		return rep
	}
	if rep.failed > 0 {
		return errors.new_literal(err_group_failed, .internal, 'task group failed')
	}
	if wait_ctx_code != 0 {
		return map_ctx_err(wait_ctx_code)
	}
	if grp_cause != 0 {
		return map_ctx_err(grp_cause)
	}
	return rep
}

// cancel cooperatively cancels g and all running tasks (thread-safe while g is live).
pub fn (mut g TaskGroup) cancel() {
	if g.state == unsafe { nil } {
		return
	}
	g.state.cancel_h.cancel()
}

// report returns a snapshot of g's current GroupReport.
pub fn (g &TaskGroup) report() GroupReport {
	if g.state == unsafe { nil } {
		return GroupReport{}
	}
	mut st := unsafe { &GroupState(g.state) }
	st.mtx.lock()
	rep := st.report_locked()
	st.mtx.unlock()
	return rep
}

// error_at returns the recorded GroupErrorEntry at index, or none if out of range.
pub fn (g &TaskGroup) error_at(index int) ?GroupErrorEntry {
	if g.state == unsafe { nil } || index < 0 {
		return none
	}
	mut st := unsafe { &GroupState(g.state) }
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if index >= st.errors.len {
		return none
	}
	return st.errors[index]
}

// destroy cancels g, unconditionally joins all spawned threads, and frees all resources idempotently.
pub fn (mut g TaskGroup) destroy() {
	if g.state == unsafe { nil } {
		return
	}
	mut st := g.state
	g.state = unsafe { nil }
	st.cancel_h.cancel()
	st.mtx.lock()
	st.closed = true
	n_threads := st.threads.len
	st.mtx.unlock()
	for i := 0; i < n_threads; i++ {
		if !st.joined[i] {
			st.threads[i].wait()
			st.joined[i] = true
		}
	}
	st.cancel_h.close()
	st.ctx.destroy()
	if st.conc_sem != unsafe { nil } {
		st.conc_sem.destroy()
		unsafe { free(st.conc_sem) }
		st.conc_sem = unsafe { nil }
	}
	if st.done_sem != unsafe { nil } {
		st.done_sem.destroy()
		unsafe { free(st.done_sem) }
		st.done_sem = unsafe { nil }
	}
	if st.mtx != unsafe { nil } {
		st.mtx.destroy()
		unsafe { free(st.mtx) }
		st.mtx = unsafe { nil }
	}
	if st.errors.cap > 0 {
		unsafe { st.errors.free() }
	}
	if st.threads.cap > 0 {
		unsafe { st.threads.free() }
	}
	if st.joined.cap > 0 {
		unsafe { st.joined.free() }
	}
	unsafe { free(st) }
}
