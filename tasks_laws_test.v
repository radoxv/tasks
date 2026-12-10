module tasks

import base.context as bctx
import base.errors
import sync
import sync.stdatomic
import time

struct Lcg {
mut:
	state u64
}

fn (mut r Lcg) next_u32() u32 {
	r.state = r.state * 6364136223846793005 + 1442695040888963407
	return u32(r.state >> 32)
}

fn (mut r Lcg) range(lo int, hi int) int {
	if hi <= lo {
		return lo
	}
	span := u32(hi - lo + 1)
	return lo + int(r.next_u32() % span)
}

struct LawCounters {
mut:
	active     i64
	peak       i64
	completed  i64
	saw_cancel i64
	peak_mtx   &sync.Mutex = unsafe { nil }
}

struct LawWorkerData {
mut:
	mode     int // 0=ok, 1=fail, 2=cancel
	delay_ms int
	counters &LawCounters = unsafe { nil }
}

fn law_group_worker(mut ctx bctx.Context, user_data voidptr) ! {
	mut d := unsafe { &LawWorkerData(user_data) }
	mut c := d.counters
	cur := stdatomic.add_i64(&c.active, 1)
	c.peak_mtx.lock()
	if cur > c.peak {
		c.peak = cur
	}
	c.peak_mtx.unlock()
	if d.delay_ms > 0 {
		time.sleep(time.Duration(d.delay_ms) * time.millisecond)
	}
	if ctx.is_done() {
		stdatomic.add_i64(&c.saw_cancel, 1)
	}
	stdatomic.sub_i64(&c.active, 1)
	stdatomic.add_i64(&c.completed, 1)

	if d.mode == 1 {
		return errors.new_literal(95001, .unavailable, 'law worker failure')
	}
	if d.mode == 2 || ctx.is_done() {
		return errors.new_literal(err_canceled, .canceled, 'law worker canceled')
	}
}

fn law_task_value(mut _ bctx.Context, user_data voidptr) !int {
	return unsafe { *&int(user_data) }
}

// Law 1 & 2 & 4: Join completeness, bounded concurrency, and collect_all accounting conservation.
fn test_law_group_join_concurrency_and_collect_all_accounting() {
	seed := u64(0x9e3779b97f4a7c15)
	mut rng := Lcg{
		state: seed
	}
	mut bg := bctx.background()

	for trial := 0; trial < 8; trial++ {
		max_tasks := rng.range(1, 12)
		max_conc := rng.range(1, 6)
		max_errs := rng.range(1, 5)
		n_spawn := rng.range(1, max_tasks)

		mut counters := &LawCounters{
			peak_mtx: sync.new_mutex()
		}

		mut g := new_group(mut bg, GroupConfig{
			max_tasks:       max_tasks
			max_concurrency: max_conc
			max_errors:      max_errs
			error_policy:    .collect_all
			max_callbacks:   8
			max_children:    8
		}) or {
			errors.destroy_error(err)
			counters.peak_mtx.destroy()
			unsafe {
				free(counters.peak_mtx)
				free(counters)
			}
			assert false, 'seed=${seed} trial=${trial}'
			return
		}

		mut args := []LawWorkerData{cap: n_spawn}
		for i := 0; i < n_spawn; i++ {
			args << LawWorkerData{
				mode:     rng.range(0, 2)
				delay_ms: rng.range(0, 3)
				counters: counters
			}
		}
		for i := 0; i < n_spawn; i++ {
			arg_ptr := unsafe { voidptr(&args[i]) }
			_ = g.spawn(law_group_worker, arg_ptr) or {
				errors.destroy_error(err)
				g.destroy()
				unsafe { args.free() }
				counters.peak_mtx.destroy()
				unsafe {
					free(counters.peak_mtx)
					free(counters)
				}
				assert false, 'seed=${seed} trial=${trial}'
				return
			}
		}

		if rep := g.wait(mut bg) {
			assert rep.total == n_spawn
			assert rep.failed == 0
		} else {
			assert errors.code_of(err) == err_group_failed
			errors.destroy_error(err)
		}

		rep := g.report()
		assert rep.total == n_spawn
		assert rep.succeeded + rep.failed + rep.canceled == rep.total
		assert rep.recorded_errors + rep.dropped_errors == rep.failed
		assert rep.recorded_errors <= max_errs
		assert stdatomic.load_i64(&counters.completed) == i64(n_spawn)
		expected_ceil := if max_conc < n_spawn { i64(max_conc) } else { i64(n_spawn) }
		assert counters.peak >= 1 && counters.peak <= expected_ceil

		g.destroy()
		unsafe { args.free() }
		counters.peak_mtx.destroy()
		unsafe {
			free(counters.peak_mtx)
			free(counters)
		}
	}
}

// Law 1 (early destroy) & 3: fail_fast propagation and zero orphan threads on destroy().
fn test_law_group_fail_fast_and_early_destroy_quiescence() {
	seed := u64(0x517cc1b727220a95)
	mut rng := Lcg{
		state: seed
	}
	mut bg := bctx.background()

	for trial := 0; trial < 6; trial++ {
		n_spawn := rng.range(3, 8)
		mut counters := &LawCounters{
			peak_mtx: sync.new_mutex()
		}

		mut g := new_group(mut bg, GroupConfig{
			max_tasks:       n_spawn
			max_concurrency: 2
			max_errors:      2
			error_policy:    .fail_fast
			max_callbacks:   8
			max_children:    8
		}) or {
			errors.destroy_error(err)
			counters.peak_mtx.destroy()
			unsafe {
				free(counters.peak_mtx)
				free(counters)
			}
			assert false
			return
		}
		mut args := []LawWorkerData{cap: n_spawn}
		for i := 0; i < n_spawn; i++ {
			args << LawWorkerData{
				mode:     if i == 0 { 1 } else { 0 }
				delay_ms: if i == 0 { 0 } else { 5 }
				counters: counters
			}
		}
		for i := 0; i < n_spawn; i++ {
			arg_ptr := unsafe { voidptr(&args[i]) }
			_ = g.spawn(law_group_worker, arg_ptr) or {
				errors.destroy_error(err)
				g.destroy()
				unsafe { args.free() }
				counters.peak_mtx.destroy()
				unsafe {
					free(counters.peak_mtx)
					free(counters)
				}
				assert false
				return
			}
		}
		if trial % 2 == 0 {
			if _ := g.wait(mut bg) {
				g.destroy()
				unsafe { args.free() }
				counters.peak_mtx.destroy()
				unsafe {
					free(counters.peak_mtx)
					free(counters)
				}
				assert false
				return
			} else {
				assert errors.code_of(err) == 95001
				errors.destroy_error(err)
			}
			assert g.report().failed >= 1
		}
		// destroy() must join all spawned threads even when wait() was skipped.
		g.destroy()
		assert stdatomic.load_i64(&counters.active) == 0
		unsafe { args.free() }
		counters.peak_mtx.destroy()
		unsafe {
			free(counters.peak_mtx)
			free(counters)
		}
	}
}

// Law 5 & 6: Single-consumption Task[T] law and monotonic Scope deadline clamping.
fn test_law_task_single_consumption_and_scope_deadline_clamp() {
	seed := u64(0xa24baed4963ee407)
	mut rng := Lcg{
		state: seed
	}
	mut bg := bctx.background()

	for i := 0; i < 10; i++ {
		mut val := rng.range(1, 1000)
		mut t := spawn_task[int](mut bg, TaskConfig{ max_callbacks: 2, max_children: 2 },
			law_task_value, voidptr(&val)) or {
			errors.destroy_error(err)
			assert false
			return
		}
		got := t.wait(mut bg) or {
			errors.destroy_error(err)
			t.destroy()
			assert false
			return
		}
		assert got == val
		if _ := t.wait(mut bg) {
			t.destroy()
			assert false
			return
		} else {
			assert errors.code_of(err) == err_already_consumed
			errors.destroy_error(err)
		}
		t.destroy()
	}

	now_ns := time.sys_mono_now()
	for i := 0; i < 8; i++ {
		dp := u64(rng.range(20, 200)) * u64(time.millisecond)
		dc := u64(rng.range(20, 200)) * u64(time.millisecond)
		mut p_ctx, mut p_cancel := bctx.with_deadline(mut bg, now_ns + dp, bctx.ContextOptions{
			max_callbacks: 4
			max_children:  4
		}) or {
			errors.destroy_error(err)
			assert false
			return
		}
		mut sc := new_scope_with_deadline(mut p_ctx, now_ns + dc, ScopeConfig{
			max_callbacks: 4
			max_children:  4
		}) or {
			errors.destroy_error(err)
			p_cancel.close()
			p_ctx.destroy()
			assert false
			return
		}
		min_d := if dp < dc { dp } else { dc }
		if rem := sc.remaining() {
			assert u64(rem) <= min_d
		} else {
			sc.destroy()
			p_cancel.close()
			p_ctx.destroy()
			assert false
			return
		}
		sc.destroy()
		p_cancel.close()
		p_ctx.destroy()
	}
}
