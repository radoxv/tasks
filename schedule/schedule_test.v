module schedule

import base.clock
import base.context as bctx
import base.errors
import sync.stdatomic
import time

struct OrderCapture {
mut:
	items []int
}

fn push_order_cb(_ &bctx.Context, user_data voidptr) ! {
	if user_data == unsafe { nil } {
		return
	}
	mut c := unsafe { &OrderCapture(user_data) }
	// user_data encodes (OrderCapture, item) via separate struct in test
	_ = c
}

struct OrderItemCtx {
	cap &OrderCapture
	val int
}

fn record_item_cb(_ &bctx.Context, user_data voidptr) ! {
	if user_data == unsafe { nil } {
		return
	}
	it := unsafe { &OrderItemCtx(user_data) }
	mut cap := unsafe { &OrderCapture(it.cap) }
	cap.items << it.val
}

fn noop_job_cb(_ &bctx.Context, _ voidptr) ! {}

fn fail_job_cb(_ &bctx.Context, user_data voidptr) ! {
	if user_data != unsafe { nil } {
		mut p := unsafe { &int(user_data) }
		unsafe {
			*p = *p + 1
		}
	}
	return errors.new_literal(err_invalid_input, .invalid_input, 'job failed')
}

struct ReentrantCancelCtx {
mut:
	sched  WheelScheduler
	target JobId
	out    CancelOutcome
}

fn reentrant_cancel_cb(_ &bctx.Context, user_data voidptr) ! {
	mut rc := unsafe { &ReentrantCancelCtx(user_data) }
	rc.out = rc.sched.cancel(rc.target) or {
		unsafe { err.free() }
		return
	}
}

fn test_scheduler_zero_value_uninitialized_rejected() {
	mut sch := WheelScheduler{}
	if _ := sch.after(10, noop_job_cb, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}
	mut bg := bctx.background()
	if _ := sch.tick(mut bg) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	mut s := Schedule{}
	if _ := s.next_after(clock.now_utc()) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
}

fn test_scheduler_after_multi_round_deterministic_order() {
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
	mut sch := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    8
		wheel_slots: 8
		tick_ns:     10
		max_catchup: 4
		clock:       mc_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut cap := OrderCapture{
		items: []int{cap: 4}
	}
	c1 := OrderItemCtx{
		cap: &cap
		val: 1
	}
	c2 := OrderItemCtx{
		cap: &cap
		val: 2
	}
	c3 := OrderItemCtx{
		cap: &cap
		val: 3
	}
	c4 := OrderItemCtx{
		cap: &cap
		val: 4
	}
	_ := sch.after(50, record_item_cb, voidptr(&c1)) or {
		unsafe { err.free() }
		assert false
		return
	}
	_ := sch.after(10, record_item_cb, voidptr(&c2)) or {
		unsafe { err.free() }
		assert false
		return
	}
	_ := sch.after(120, record_item_cb, voidptr(&c3)) or {
		unsafe { err.free() }
		assert false
		return
	}
	_ := sch.after(10, record_item_cb, voidptr(&c4)) or {
		unsafe { err.free() }
		assert false
		return
	}

	mc.advance(200) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut bg := bctx.background()
	rep := sch.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert rep.fired == 4
	assert !rep.has_next_due
	assert cap.items.len == 4
	assert cap.items[0] == 2 && cap.items[1] == 4 && cap.items[2] == 1 && cap.items[3] == 3
	unsafe {
		cap.items.free()
	}
	sch.destroy()
	mc.destroy()
}

fn test_scheduler_cancel_outcomes_and_mismatch() {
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
	mut sch1 := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    4
		wheel_slots: 8
		tick_ns:     10
		max_catchup: 2
		clock:       mc_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut sch2 := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    2
		wheel_slots: 4
		tick_ns:     10
		max_catchup: 1
		clock:       mc_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}

	id1 := sch1.after(20, noop_job_cb, unsafe { nil }) or {
		unsafe { err.free() }
		assert false
		return
	}
	id2 := sch1.after(20, noop_job_cb, unsafe { nil }) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert id1.is_valid()
	assert !id1.equals(id2)

	o1 := sch1.cancel(id1) or {
		unsafe { err.free() }
		assert false
		return
	}
	o2 := sch1.cancel(id1) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert o1 == .canceled
	assert o2 == .already_canceled

	mc.advance(25) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut bg := bctx.background()
	rep := sch1.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert rep.fired == 1
	o3 := sch1.cancel(id2) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert o3 == .already_fired

	if _ := sch2.cancel(id2) {
		assert false
	} else {
		assert errors.code_of(err) == err_scheduler_mismatch
		assert errors.category_of(err) == .conflict
		errors.destroy_error(err)
	}
	sch2.destroy()
	sch1.destroy()
	mc.destroy()
}

fn test_scheduler_reentrant_self_cancel_in_tick() {
	mut mc := unsafe { &clock.ManualClock(vcalloc(int(sizeof(clock.ManualClock)))) }
	assert !isnil(mc)
	unsafe {
		*mc = clock.new_manual_clock(clock.now_utc(), 0) or {
			err.free()
			free(mc)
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
		assert false
		return
	}
	mut sch := unsafe { &WheelScheduler(vcalloc(int(sizeof(WheelScheduler)))) }
	assert !isnil(sch)
	unsafe {
		*sch = new_wheel_scheduler(WheelSchedulerConfig{
			max_jobs:    4
			wheel_slots: 4
			tick_ns:     10
			max_catchup: 2
			clock:       mc_src
		}) or {
			err.free()
			free(sch)
			mc.destroy()
			free(mc)
			assert false
			return
		}
	}
	mut rc := unsafe { &ReentrantCancelCtx(vcalloc(int(sizeof(ReentrantCancelCtx)))) }
	assert !isnil(rc)
	rc.sched = *sch
	id := sch.every(10, .fixed_delay, .continue_periodic, reentrant_cancel_cb, voidptr(rc)) or {
		unsafe { err.free() }
		assert false
		return
	}
	rc.target = id
	mc.advance(10) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut bg := bctx.background()
	rep := sch.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert rep.fired == 1
	assert rc.out == .in_progress
	assert !rep.has_next_due
	assert sch.stats().active_jobs == 0
	unsafe {
		free(rc)
	}
	sch.destroy()
	unsafe {
		free(sch)
	}
	mc.destroy()
	unsafe {
		free(mc)
	}
}

fn test_scheduler_overrun_coalesce_and_catchup() {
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
	mut sch1 := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    2
		wheel_slots: 4
		tick_ns:     10
		max_catchup: 3
		clock:       mc_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	_ := sch1.every(10, .fixed_rate_coalesce, .continue_periodic, noop_job_cb, unsafe { nil }) or {
		unsafe { err.free() }
		assert false
		return
	}
	mc.advance(55) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut bg := bctx.background()
	rep1 := sch1.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert rep1.fired == 1
	assert rep1.missed_runs == 4

	mut mc2 := clock.new_manual_clock(clock.now_utc(), 0) or {
		unsafe { err.free() }
		assert false
		return
	}
	mc2_src := mc2.monotonic_source() or {
		unsafe { err.free() }
		assert false
		return
	}
	mut sch2 := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    2
		wheel_slots: 4
		tick_ns:     10
		max_catchup: 3
		clock:       mc2_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	_ := sch2.every(10, .fixed_rate_catchup, .continue_periodic, noop_job_cb, unsafe { nil }) or {
		unsafe { err.free() }
		assert false
		return
	}
	mc2.advance(55) or {
		unsafe { err.free() }
		assert false
		return
	}
	rep2 := sch2.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert rep2.fired == 3
	assert rep2.missed_runs == 2
	sch2.destroy()
	mc2.destroy()
	sch1.destroy()
	mc.destroy()
}

fn test_scheduler_overflow_limit_and_failure_policy() {
	mut mc := clock.new_manual_clock(clock.now_utc(), 0) or {
		unsafe { err.free() }
		assert false
		return
	}
	mc.advance(100) or {
		unsafe { err.free() }
		assert false
		return
	}
	mc_src := mc.monotonic_source() or {
		unsafe { err.free() }
		assert false
		return
	}
	mut sch := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    1
		wheel_slots: 4
		tick_ns:     10
		max_catchup: 1
		clock:       mc_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	if _ := sch.after(max_u64, noop_job_cb, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}

	mut fail_count := 0
	_ := sch.every(10, .fixed_delay, .cancel_periodic, fail_job_cb, voidptr(&fail_count)) or {
		unsafe { err.free() }
		assert false
		return
	}
	if _ := sch.after(10, noop_job_cb, unsafe { nil }) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	mc.advance(20) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut bg := bctx.background()
	rep := sch.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert rep.fired == 1
	assert rep.failed == 1
	assert fail_count == 1
	assert !rep.has_next_due
	assert sch.stats().active_jobs == 0
	sch.destroy()
	mc.destroy()
}

fn test_scheduler_periodic_reschedule_overflow_releases_job_slot() ! {
	mut bg := bctx.background()
	policies := [OverrunPolicy.fixed_delay, .fixed_rate_coalesce, .fixed_rate_catchup]!
	for policy in policies {
		mut mc := clock.new_manual_clock(clock.now_utc(), max_u64 - 20)!
		defer {
			mc.destroy()
		}
		mut sch := new_wheel_scheduler(WheelSchedulerConfig{
			max_jobs:    1
			wheel_slots: 4
			tick_ns:     5
			max_catchup: 2
			clock:       mc.monotonic_source()!
		})!
		defer {
			sch.destroy()
		}
		mut calls := 0
		id := sch.every(10, policy, .continue_periodic, fail_job_cb, &calls)!
		mc.advance(20)!
		if _ := sch.tick(mut bg) {
			assert false, 'the next periodic deadline must not wrap'
		} else {
			assert errors.code_of(err) == err_overflow
			errors.destroy_error(err)
		}
		st := sch.stats()
		want_calls := if policy == .fixed_rate_catchup { 2 } else { 1 }
		want_missed := if policy == .fixed_rate_coalesce { u64(1) } else { u64(0) }
		assert calls == want_calls
		assert st.total_fired == u64(want_calls) && st.total_failed == u64(want_calls)
		assert st.total_missed_runs == want_missed && st.active_jobs == 0
		assert sch.next_due_ns() == none
		assert sch.cancel(id)! == .already_fired

		replacement := sch.after(0, noop_job_cb, unsafe { nil })!
		assert !replacement.equals(id)
		assert sch.cancel(id)! == .stale
		rep := sch.tick(mut bg)!
		assert rep.fired == 1 && rep.failed == 0 && !rep.has_next_due
	}
}

fn test_scheduler_rate_modes_cancel_periodic_after_first_callback_failure() ! {
	mut bg := bctx.background()
	policies := [OverrunPolicy.fixed_rate_coalesce, .fixed_rate_catchup]!
	for policy in policies {
		mut mc := clock.new_manual_clock(clock.now_utc(), 0)!
		defer {
			mc.destroy()
		}
		mut sch := new_wheel_scheduler(WheelSchedulerConfig{
			max_jobs:    1
			wheel_slots: 4
			tick_ns:     5
			max_catchup: 3
			clock:       mc.monotonic_source()!
		})!
		defer {
			sch.destroy()
		}
		mut calls := 0
		id := sch.every(10, policy, .cancel_periodic, fail_job_cb, &calls)!
		mc.advance(40)!
		rep := sch.tick(mut bg)!
		assert calls == 1 && rep.fired == 1 && rep.failed == 1
		assert rep.missed_runs == if policy == .fixed_rate_coalesce { u64(3) } else { u64(0) }
		assert !rep.has_next_due && sch.stats().active_jobs == 0
		assert sch.cancel(id)! == .already_fired
		mc.advance(40)!
		assert sch.tick(mut bg)!.fired == 0 && calls == 1
	}
}

fn close_after_delay(s_in WheelScheduler, d time.Duration) {
	time.sleep(d)
	mut s := s_in
	s.close()
}

fn test_scheduler_run_until_close_and_cancel() {
	mut sch := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    2
		wheel_slots: 4
		tick_ns:     1_000_000
		max_catchup: 1
		clock:       bctx.system_monotonic_source()
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut bg := bctx.background()
	t := spawn close_after_delay(sch, 15 * time.millisecond)
	sch.run_until(mut bg, 5 * time.millisecond) or {
		unsafe { err.free() }
		assert false
		t.wait()
		return
	}
	t.wait()
	sch.destroy()
}

fn test_cron_leap_year_dst_and_validation() {
	mut s1 := parse_cron('30 14 29 2 *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	after1 := clock.parse('2024-02-28T23:59:00Z') or {
		unsafe { err.free() }
		assert false
		return
	}
	next1 := s1.next_after(after1) or {
		unsafe { err.free() }
		assert false
		return
	}
	str1 := next1.format_rfc3339() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert str1 == '2024-02-29T14:30:00Z'
	unsafe {
		str1.free()
	}

	// Spring-forward: 2026-03-29 01:00Z (+60 -> +120, local 02:00..03:00 skipped)
	spring_utc := clock.parse('2026-03-29T01:00:00Z') or {
		unsafe { err.free() }
		assert false
		return
	}
	tr := DstTransition{
		utc_epoch_sec:      spring_utc.unix_seconds()
		old_offset_minutes: 60
		new_offset_minutes: 120
	}
	mut trs := [tr]
	mut s_shift := parse_cron('30 2 29 3 *', TimezoneSpec{
		offset_minutes: 60
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    trs
	}) or {
		unsafe { err.free() }
		unsafe {
			trs.free()
		}
		assert false
		return
	}
	mut s_skip := parse_cron('30 2 29 3 *', TimezoneSpec{
		offset_minutes: 60
		dst_policy:     .skip_nonexistent_and_first_ambiguous
		transitions:    trs
	}) or {
		unsafe { err.free() }
		unsafe {
			trs.free()
		}
		s_shift.destroy()
		assert false
		return
	}
	unsafe {
		trs.free()
	}
	after_dst := clock.parse('2026-03-29T00:30:00+01:00') or {
		unsafe { err.free() }
		assert false
		return
	}
	next_shift := s_shift.next_after(after_dst) or {
		unsafe { err.free() }
		assert false
		return
	}
	str_shift := next_shift.format_rfc3339() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert str_shift == '2026-03-29T03:30:00+02:00'
	unsafe {
		str_shift.free()
	}
	next_skip := s_skip.next_after(after_dst) or {
		unsafe { err.free() }
		assert false
		return
	}
	str_skip := next_skip.format_rfc3339() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert str_skip == '2027-03-29T02:30:00+02:00'
	unsafe {
		str_skip.free()
	}

	// Invalid syntax & unset DST
	if mut bad := parse_cron('99 * * * *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	})
	{
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_schedule
		errors.destroy_error(err)
	}
	if mut bad2 := parse_cron('0 0 * * *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .unset
	})
	{
		bad2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_schedule
		errors.destroy_error(err)
	}

	// Impossible date Feb 30 -> err_no_next_run
	mut sched_imp := parse_cron('0 0 30 2 *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	after_imp := clock.parse('2026-01-01T00:00:00Z') or {
		unsafe { err.free() }
		assert false
		return
	}
	if _ := sched_imp.next_after(after_imp) {
		assert false
	} else {
		assert errors.code_of(err) == err_no_next_run
		assert errors.category_of(err) == .not_found
		errors.destroy_error(err)
	}
	sched_imp.destroy()
	s_skip.destroy()
	s_shift.destroy()
	s1.destroy()
}

struct CancelMidTickCtx {
mut:
	cancel bctx.Cancel
	fired1 int
	fired2 int
}

fn mid_tick_job1(_ &bctx.Context, user_data voidptr) ! {
	mut c := unsafe { &CancelMidTickCtx(user_data) }
	c.fired1++
	c.cancel.cancel()
}

fn mid_tick_job2(_ &bctx.Context, user_data voidptr) ! {
	mut c := unsafe { &CancelMidTickCtx(user_data) }
	c.fired2++
}

fn test_scheduler_interrupted_tick_does_not_strand_due_jobs() {
	mut mc := clock.new_manual_clock(clock.now_utc(), 100) or {
		unsafe { err.free() }
		assert false
		return
	}
	src := mc.monotonic_source() or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	mut sch := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    4
		wheel_slots: 8
		tick_ns:     10
		max_catchup: 2
		clock:       src
	}) or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	mut bg := bctx.background()
	mut cctx, mut cancel := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		unsafe { err.free() }
		sch.destroy()
		mc.destroy()
		assert false
		return
	}
	mut state := CancelMidTickCtx{
		cancel: cancel
	}
	sch.after(10, mid_tick_job1, voidptr(&state)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	sch.after(10, mid_tick_job2, voidptr(&state)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mc.advance(20) or {
		unsafe { err.free() }
		assert false
	}
	if _ := sch.tick(mut cctx) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	assert state.fired1 == 1
	assert state.fired2 == 0

	// Next tick with fresh ctx at SAME clock reading must fire job 2 immediately!
	mut bg2 := bctx.background()
	rep := sch.tick(mut bg2) or {
		unsafe { err.free() }
		assert false
		TickReport{}
	}
	assert rep.fired == 1
	assert state.fired2 == 1

	cancel.close()
	cctx.destroy()
	sch.destroy()
	mc.destroy()
}

struct AdvanceClockCtx {
mut:
	mc    &clock.ManualClock = unsafe { nil }
	fired int
}

fn advance_clock_job(_ &bctx.Context, user_data voidptr) ! {
	mut c := unsafe { &AdvanceClockCtx(user_data) }
	c.fired++
	c.mc.advance(7) or { return err }
}

fn failing_periodic_job(_ &bctx.Context, _ voidptr) ! {
	return errors.new_literal(err_invalid_input, .invalid_input, 'periodic fail')
}

fn noop_sched_job(_ &bctx.Context, _ voidptr) ! {}

fn test_scheduler_periodic_rescheduling_and_run_until() {
	start_ns := u64(1000)
	mut mc := clock.new_manual_clock(clock.now_utc(), start_ns) or {
		unsafe { err.free() }
		assert false
		return
	}
	src := mc.monotonic_source() or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	mut sch := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    8
		wheel_slots: 16
		tick_ns:     5
		max_catchup: 2
		clock:       src
	}) or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	mut bg := bctx.background()

	// Coalesce: period 20, advance 45 -> fires at 1020, skips 1040 (missed=1), next_due == start + 60
	sch.every(20, .fixed_rate_coalesce, .continue_periodic, noop_sched_job, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mc.advance(45) or {
		unsafe { err.free() }
		assert false
	}
	rep1 := sch.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		TickReport{}
	}
	assert rep1.fired == 1 && rep1.missed_runs == 1
	assert rep1.has_next_due && rep1.next_due_ns == start_ns + 60
	// Advance 5 -> now is 1050 (< 1060), so fired == 0; advance 10 -> 1060 -> fired == 1, missed == 0
	mc.advance(5) or {
		unsafe { err.free() }
		assert false
	}
	rep_early := sch.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		TickReport{}
	}
	assert rep_early.fired == 0 && rep_early.missed_runs == 0
	mc.advance(10) or {
		unsafe { err.free() }
		assert false
	}
	rep_on_time := sch.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		TickReport{}
	}
	assert rep_on_time.fired == 1 && rep_on_time.missed_runs == 0
	sch.destroy()
	mc.destroy()

	// Fixed-delay: callback advances ManualClock by 7 -> next_due_ns == start + 10 + 7 + 10
	mut mc2 := clock.new_manual_clock(clock.now_utc(), start_ns) or {
		unsafe { err.free() }
		assert false
		return
	}
	src2 := mc2.monotonic_source() or {
		unsafe { err.free() }
		mc2.destroy()
		assert false
		return
	}
	mut sch2 := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    4
		wheel_slots: 16
		tick_ns:     5
		max_catchup: 2
		clock:       src2
	}) or {
		unsafe { err.free() }
		mc2.destroy()
		assert false
		return
	}
	mut adv_ctx := AdvanceClockCtx{
		mc: &mc2
	}
	sch2.every(10, .fixed_delay, .continue_periodic, advance_clock_job, voidptr(&adv_ctx)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mc2.advance(10) or {
		unsafe { err.free() }
		assert false
	}
	rep2 := sch2.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		TickReport{}
	}
	assert rep2.fired == 1 && adv_ctx.fired == 1
	assert rep2.has_next_due && rep2.next_due_ns == start_ns + 10 + 7 + 10

	// Failing job under .continue_periodic stays active
	sch2.every(10, .fixed_delay, .continue_periodic, failing_periodic_job, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mc2.advance(10) or {
		unsafe { err.free() }
		assert false
	}
	rep3 := sch2.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		TickReport{}
	}
	assert rep3.failed == 1 && rep3.has_next_due && sch2.stats().active_jobs == 2
	sch2.destroy()
	mc2.destroy()

	// run_until: schedule after(2ms) incrementing atomic counter, close(), and canceled-ctx variant
	sys_src := bctx.system_monotonic_source()
	mut sch3 := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    4
		wheel_slots: 8
		tick_ns:     u64(time.millisecond)
		max_catchup: 1
		clock:       sys_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut cnt := u64(0)
	sch3.after(2 * u64(time.millisecond), fn (_ &bctx.Context, ud voidptr) ! {
		stdatomic.add_u64(unsafe { &u64(ud) }, 1)
	}, voidptr(&cnt)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	t_close := spawn close_after_delay(sch3, 20 * time.millisecond)
	sch3.run_until(mut bg, 2 * time.millisecond) or {
		unsafe { err.free() }
		assert false
	}
	t_close.wait()
	assert stdatomic.load_u64(&cnt) == 1
	sch3.destroy()

	// Canceled ctx variant returning err_canceled
	mut sch4 := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    4
		wheel_slots: 8
		tick_ns:     u64(time.millisecond)
		max_catchup: 1
		clock:       sys_src
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut cctx, mut cancel := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		unsafe { err.free() }
		sch4.destroy()
		assert false
		return
	}
	t_cancel := spawn fn (c_in bctx.Cancel) {
		time.sleep(10 * time.millisecond)
		mut c := c_in
		c.cancel()
	}(cancel)
	if _ := sch4.run_until(mut cctx, 2 * time.millisecond) {
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	t_cancel.wait()
	cancel.close()
	cctx.destroy()
	sch4.destroy()
}

fn test_cron_complex_expressions_rejects_and_subhour_dst() {
	// Complex expression verified against minute-by-minute brute-force oracle
	mut s_cx := parse_cron('*/15 9-17/4 * * 1-5,7', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut cur := clock.parse('2026-06-05T08:50:00Z') or {
		unsafe { err.free() }
		s_cx.destroy()
		assert false
		return
	}
	for _ in 0 .. 20 {
		got := s_cx.next_after(cur) or {
			unsafe { err.free() }
			assert false
			return
		}
		mut t := cur.unix_seconds() - (cur.unix_seconds() % 60) + 60
		for {
			days := t / 86400
			rem := t % 86400
			hh := int(rem / 3600)
			mm := int((rem % 3600) / 60)
			dow := int(((days + 4) % 7 + 7) % 7)
			if mm % 15 == 0 && (hh == 9 || hh == 13 || hh == 17)
				&& ((dow >= 1 && dow <= 5) || dow == 0) {
				assert got.unix_seconds() == t
				break
			}
			t += 60
		}
		cur = got
	}
	s_cx.destroy()

	// Rejects: 5-1, */0, 1,,2, 3/2, 6 fields
	bad_exprs := ['5-1 * * * *', '*/0 * * * *', '1,,2 * * * *', '3/2 * * * *', '0 0 * * * *']!
	for bad_e in bad_exprs {
		if mut s_bad := parse_cron(bad_e, TimezoneSpec{
			offset_minutes: 0
			dst_policy:     .fixed_offset
		})
		{
			s_bad.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_schedule
			errors.destroy_error(err)
		}
	}

	// DST boundary minutes (fall-back 2026-10-25T01:00Z: +120 -> +60; spring 2026-03-29T01:00Z: +60 -> +120)
	tr_spring := DstTransition{
		utc_epoch_sec:      1774746000
		old_offset_minutes: 60
		new_offset_minutes: 120
	}
	tr_fall := DstTransition{
		utc_epoch_sec:      1792890000
		old_offset_minutes: 120
		new_offset_minutes: 60
	}
	mut trs := [tr_spring, tr_fall]
	dst_exprs := ['0 3 25 10 *', '0 2 25 10 *', '0 3 29 3 *', '0 2 29 3 *']!
	for expr in dst_exprs {
		mut s_b := parse_cron(expr, TimezoneSpec{
			offset_minutes: 60
			dst_policy:     .skip_nonexistent_and_first_ambiguous
			transitions:    trs
		}) or {
			unsafe { err.free() }
			assert false
			return
		}
		after_b := clock.parse('2026-01-01T00:00:00Z') or {
			unsafe { err.free() }
			s_b.destroy()
			assert false
			return
		}
		ts_b := s_b.next_after(after_b) or {
			unsafe { err.free() }
			assert false
			return
		}
		assert ts_b.unix_seconds() > after_b.unix_seconds()
		s_b.destroy()
	}
	unsafe {
		trs.free()
	}

	// Sub-hour +30min shift: 02:00 UTC transitions 00:00 -> +00:30, so 02:00..02:29 is nonexistent.
	// Cron "15,30 2 * * *" must return 02:30+00:30 (02:00Z) BEFORE shifted 02:15->02:45+00:30 (02:15Z)!
	tr_sub_ts := clock.parse('2026-03-29T02:00:00Z') or {
		unsafe { err.free() }
		assert false
		return
	}
	tr_sub := DstTransition{
		utc_epoch_sec:      tr_sub_ts.unix_seconds()
		old_offset_minutes: 0
		new_offset_minutes: 30
	}
	mut tr_sub_arr := [tr_sub]
	mut s_sub := parse_cron('15,30 2 * * *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    tr_sub_arr
	}) or {
		unsafe { err.free() }
		unsafe {
			tr_sub_arr.free()
		}
		assert false
		return
	}
	unsafe {
		tr_sub_arr.free()
	}
	after_sub := clock.parse('2026-03-29T01:55:00Z') or {
		unsafe { err.free() }
		s_sub.destroy()
		assert false
		return
	}
	hit1 := s_sub.next_after(after_sub) or {
		unsafe { err.free() }
		assert false
		return
	}
	hit1_str := hit1.format_rfc3339() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert hit1_str == '2026-03-29T02:30:00+00:30'
	unsafe {
		hit1_str.free()
	}
	hit2 := s_sub.next_after(hit1) or {
		unsafe { err.free() }
		assert false
		return
	}
	hit2_str := hit2.format_rfc3339() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert hit2_str == '2026-03-29T02:45:00+00:30'
	unsafe {
		hit2_str.free()
	}
	s_sub.destroy()
}

fn test_wheel_scheduler_next_due_ns() {
	mut mc := clock.new_manual_clock(clock.now_utc(), 500) or {
		unsafe { err.free() }
		assert false
		return
	}
	src := mc.monotonic_source() or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	mut sch := new_wheel_scheduler(WheelSchedulerConfig{
		max_jobs:    4
		wheel_slots: 8
		tick_ns:     10
		max_catchup: 1
		clock:       src
	}) or {
		unsafe { err.free() }
		mc.destroy()
		assert false
		return
	}
	defer {
		sch.destroy()
		mc.destroy()
	}
	assert sch.next_due_ns() == none
	sch.after(50, noop_sched_job, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	sch.after(20, noop_sched_job, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	due := sch.next_due_ns() or {
		assert false
		u64(0)
	}
	assert due == 520
}

struct BoundedReadShared {
mut:
	sched Schedule
	ok0   bool
	ok1   bool
	ok2   bool
	ok3   bool
}

struct BoundedReadWorker {
	shared   &BoundedReadShared = unsafe { nil }
	idx      int
	after    clock.Timestamp
	budget   SearchBudget
	expected i64
}

fn bounded_concurrent_reader(w BoundedReadWorker) {
	mut all_ok := true
	for _ in 0 .. 200 {
		ts := w.shared.sched.next_after_bounded(w.after, w.budget) or {
			errors.destroy_error(err)
			all_ok = false
			break
		}
		if ts.unix_seconds() != w.expected {
			all_ok = false
			break
		}
	}
	mut sh := unsafe { &BoundedReadShared(w.shared) }
	match w.idx {
		0 { sh.ok0 = all_ok }
		1 { sh.ok1 = all_ok }
		2 { sh.ok2 = all_ok }
		else { sh.ok3 = all_ok }
	}
}

fn test_cron_next_after_bounded_validation_and_impossible_date() {
	// Zero-value and destroyed Schedule fail closed with err_uninitialized.
	zero_s := Schedule{}
	after_ok := clock.parse('2026-01-01T00:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	valid_budget := SearchBudget{
		max_day_probes: 32
		max_candidates: 8
	}
	if _ := zero_s.next_after_bounded(after_ok, valid_budget) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}

	mut sched_imp := parse_cron('0 0 30 2 *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}

	// Invalid timestamp fails closed with err_invalid_input.
	if _ := sched_imp.next_after_bounded(clock.Timestamp{}, valid_budget) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		assert errors.category_of(err) == .invalid_input
		errors.destroy_error(err)
	}

	// Unset (zero) and negative SearchBudget fields fail closed with err_invalid_input.
	bad_budgets := [
		SearchBudget{},
		SearchBudget{
			max_day_probes: 0
			max_candidates: 1
		},
		SearchBudget{
			max_day_probes: 1
			max_candidates: 0
		},
		SearchBudget{
			max_day_probes: -5
			max_candidates: 10
		},
		SearchBudget{
			max_day_probes: 10
			max_candidates: -1
		},
	]
	defer {
		unsafe { bad_budgets.free() }
	}
	for b in bad_budgets {
		if _ := sched_imp.next_after_bounded(after_ok, b) {
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_input
			assert errors.category_of(err) == .invalid_input
			errors.destroy_error(err)
		}
	}

	// Pathological Feb 30: bounded day probes fail closed immediately with err_limit_exceeded.
	probe_limits := [1, 31, 366, 146097]!
	for probes in probe_limits {
		if _ := sched_imp.next_after_bounded(after_ok, SearchBudget{
			max_day_probes: probes
			max_candidates: 1
		})
		{
			assert false
		} else {
			assert errors.code_of(err) == err_limit_exceeded
			assert errors.category_of(err) == .limit_exceeded
			errors.destroy_error(err)
		}
	}

	// Exact full 400-year window (2026-01-01 .. 2426-01-01 inclusive = 146,098 days) returns err_no_next_run.
	if _ := sched_imp.next_after_bounded(after_ok, SearchBudget{
		max_day_probes: 146098
		max_candidates: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_no_next_run
		assert errors.category_of(err) == .not_found
		errors.destroy_error(err)
	}

	// Destroyed schedule rejects further bounded calls.
	sched_imp.destroy()
	if _ := sched_imp.next_after_bounded(after_ok, valid_budget) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
}

fn test_cron_next_after_bounded_leap_century_month_year_and_extremes() {
	mut s_feb29 := parse_cron('30 14 29 2 *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s_feb29.destroy()
	}

	// Standard leap year 2024: exact 2 day probes (Feb 28, Feb 29), 1 candidate.
	after_2024 := clock.parse('2024-02-28T23:59:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := s_feb29.next_after_bounded(after_2024, SearchBudget{
		max_day_probes: 1
		max_candidates: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	ts_2024 := s_feb29.next_after_bounded(after_2024, SearchBudget{
		max_day_probes: 2
		max_candidates: 1
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	str_2024 := ts_2024.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert str_2024 == '2024-02-29T14:30:00Z'
	unsafe { str_2024.free() }

	// Non-leap century year 2100: 2096-02-29 -> 2104-02-29 (8*365 + 1 = 2921 days apart -> 2922 probes).
	after_2096 := clock.parse('2096-02-29T14:30:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := s_feb29.next_after_bounded(after_2096, SearchBudget{
		max_day_probes: 2921
		max_candidates: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	ts_2104 := s_feb29.next_after_bounded(after_2096, SearchBudget{
		max_day_probes: 2922
		max_candidates: 1
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	str_2104 := ts_2104.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert str_2104 == '2104-02-29T14:30:00Z'
	unsafe { str_2104.free() }

	// Leap century year 2000 & 2400 (divisible by 400): 4 years apart (1462 probes).
	after_2396 := clock.parse('2396-02-29T14:30:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	ts_2400 := s_feb29.next_after_bounded(after_2396, SearchBudget{
		max_day_probes: 1462
		max_candidates: 1
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	str_2400 := ts_2400.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert str_2400 == '2400-02-29T14:30:00Z'
	unsafe { str_2400.free() }

	// End-of-month (31st across Feb/Apr) and end-of-year rollover.
	mut s_31 := parse_cron('0 0 31 * *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s_31.destroy()
	}
	jan31 := clock.parse('2026-01-31T00:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	// Jan 31 (1) + 28 Feb days + 31 Mar days = 60 probes to reach Mar 31.
	if _ := s_31.next_after_bounded(jan31, SearchBudget{
		max_day_probes: 59
		max_candidates: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	mar31 := s_31.next_after_bounded(jan31, SearchBudget{
		max_day_probes: 60
		max_candidates: 1
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mar31_str := mar31.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert mar31_str == '2026-03-31T00:00:00Z'
	unsafe { mar31_str.free() }

	dec31 := clock.parse('2026-12-31T00:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	next_jan31 := s_31.next_after_bounded(dec31, SearchBudget{
		max_day_probes: 32
		max_candidates: 1
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	next_jan31_str := next_jan31.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert next_jan31_str == '2027-01-31T00:00:00Z'
	unsafe { next_jan31_str.free() }

	// Pre-1970 negative Unix epoch, fractional nanoseconds, year 0000, year 9999, and i64 extremes.
	mut s_every := parse_cron('* * * * *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s_every.destroy()
	}
	// Year 0000 lower boundary: -62167219201 is 1s before 0000-01-01T00:00:00Z.
	before_y0 := clock.new_timestamp(-62167219201, 0, 0, .utc_z, 0, .manual) or {
		errors.destroy_error(err)
		assert false
		return
	}
	at_y0 := s_every.next_after_bounded(before_y0, SearchBudget{
		max_day_probes: 1
		max_candidates: 1
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	at_y0_str := at_y0.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert at_y0_str == '0000-01-01T00:00:00Z'
	unsafe { at_y0_str.free() }

	pre_epoch := clock.parse('1969-12-31T23:59:00.500Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	at_epoch := s_every.next_after_bounded(pre_epoch, SearchBudget{
		max_day_probes: 2
		max_candidates: 1
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert at_epoch.unix_seconds() == 0

	// Fractional nanoseconds on same minute: 12:00:00.500Z must advance to 12:01:00Z.
	frac_ts := clock.parse('2026-06-01T12:00:00.500Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	after_frac := s_every.next_after_bounded(frac_ts, SearchBudget{
		max_day_probes: 1
		max_candidates: 1
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	after_frac_str := after_frac.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert after_frac_str == '2026-06-01T12:01:00Z'
	unsafe { after_frac_str.free() }

	// Year 9999-12-31T23:59:00Z must NOT waste probes on year 10000: returns err_no_next_run with budget=1.
	end_of_time := clock.parse('9999-12-31T23:59:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := s_every.next_after_bounded(end_of_time, SearchBudget{
		max_day_probes: 1
		max_candidates: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_no_next_run
		errors.destroy_error(err)
	}

	// Extreme i64 timestamps must not overflow and must honor the 400-year window in both
	// next_after and next_after_bounded.
	ts_max := clock.new_timestamp(max_i64, 0, 0, .utc_z, 0, .manual) or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := s_every.next_after_bounded(ts_max, SearchBudget{
		max_day_probes: 1
		max_candidates: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_no_next_run
		errors.destroy_error(err)
	}
	if _ := s_every.next_after(ts_max) {
		assert false
	} else {
		assert errors.code_of(err) == err_no_next_run
		errors.destroy_error(err)
	}
	ts_min := clock.new_timestamp(min_i64, 0, 0, .utc_z, 0, .manual) or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := s_every.next_after_bounded(ts_min, SearchBudget{
		max_day_probes: 1
		max_candidates: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_no_next_run
		errors.destroy_error(err)
	}
	if _ := s_every.next_after(ts_min) {
		assert false
	} else {
		assert errors.code_of(err) == err_no_next_run
		errors.destroy_error(err)
	}

	// Historical obsolete offset extrema (+1439 -> -1439 in 2020) must NOT inflate the 400-year
	// search window in 2026 beyond 146,098 inclusive days.
	hist_tr_ts := clock.parse('2020-01-01T00:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut hist_trs := [
		DstTransition{
			utc_epoch_sec:      hist_tr_ts.unix_seconds()
			old_offset_minutes: 1439
			new_offset_minutes: -1439
		},
	]
	mut s_hist := parse_cron('0 0 30 2 *', TimezoneSpec{
		offset_minutes: 1439
		dst_policy:     .skip_nonexistent_and_first_ambiguous
		transitions:    hist_trs
	}) or {
		errors.destroy_error(err)
		unsafe { hist_trs.free() }
		assert false
		return
	}
	unsafe { hist_trs.free() }
	defer {
		s_hist.destroy()
	}
	after_hist := clock.parse('2026-01-01T12:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := s_hist.next_after_bounded(after_hist, SearchBudget{
		max_day_probes: 146097
		max_candidates: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	if _ := s_hist.next_after_bounded(after_hist, SearchBudget{
		max_day_probes: 146098
		max_candidates: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_no_next_run
		errors.destroy_error(err)
	}
}

fn test_cron_next_after_bounded_dst_no_provisional_best_and_extreme_shifts() {
	// 1. Sub-hour spring-forward (Australia/Lord_Howe 2026-10-04 +10:30 -> +11:00 at 2026-10-03T15:30:00Z):
	//    Local 02:00..02:29 is nonexistent. Cron "15,30 2 * * *" has:
	//    - 02:15 shifted -> 02:45+11:00 (15:45Z, provisional best on candidate #1)
	//    - 02:30 normal  -> 02:30+11:00 (15:30Z, true earliest on candidate #2)
	//    With max_candidates=1 MUST fail with err_limit_exceeded (never return provisional 02:45+11:00!).
	lh_tr_ts := clock.parse('2026-10-03T15:30:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut lh_trs := [
		DstTransition{
			utc_epoch_sec:      lh_tr_ts.unix_seconds()
			old_offset_minutes: 630
			new_offset_minutes: 660
		},
	]
	mut sched_lh := parse_cron('15,30 2 * * *', TimezoneSpec{
		offset_minutes: 630
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    lh_trs
	}) or {
		errors.destroy_error(err)
		unsafe { lh_trs.free() }
		assert false
		return
	}
	unsafe { lh_trs.free() }
	defer {
		sched_lh.destroy()
	}
	after_lh := clock.parse('2026-10-03T15:25:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := sched_lh.next_after_bounded(after_lh, SearchBudget{
		max_day_probes: 2
		max_candidates: 1
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		assert errors.category_of(err) == .limit_exceeded
		errors.destroy_error(err)
	}
	hit_lh := sched_lh.next_after_bounded(after_lh, SearchBudget{
		max_day_probes: 2
		max_candidates: 2
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	lh_str := hit_lh.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert lh_str == '2026-10-04T02:30:00+11:00'
	unsafe { lh_str.free() }

	// 2. Europe/Rome summer midnight boundary: tight min_local_start_sec lets max_day_probes=1, max_candidates=1 succeed.
	rome_sp := clock.parse('2026-03-29T01:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	rome_fb := clock.parse('2026-10-25T01:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut rome_trs := [
		DstTransition{
			utc_epoch_sec:      rome_sp.unix_seconds()
			old_offset_minutes: 60
			new_offset_minutes: 120
		},
		DstTransition{
			utc_epoch_sec:      rome_fb.unix_seconds()
			old_offset_minutes: 120
			new_offset_minutes: 60
		},
	]
	mut s_rome := parse_cron('* * * * *', TimezoneSpec{
		offset_minutes: 60
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    rome_trs
	}) or {
		errors.destroy_error(err)
		unsafe { rome_trs.free() }
		assert false
		return
	}
	unsafe { rome_trs.free() }
	defer {
		s_rome.destroy()
	}
	rome_summer := clock.parse('2026-07-15T22:30:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	rome_next := s_rome.next_after_bounded(rome_summer, SearchBudget{
		max_day_probes: 1
		max_candidates: 1
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	rome_str := rome_next.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert rome_str == '2026-07-16T00:31:00+02:00'
	unsafe { rome_str.free() }

	// 3. Extreme synthetic jump (-23:00 -> +23:00 at 2026-01-02T00:00:00Z, 46-hour gap):
	//    (a) 0 4 * * * after 2026-01-02T02:00:00Z must NOT miss shifted 2026-01-01T04:00 -> 2026-01-02T03:00:00Z!
	//    (b) 0 20,23 * * * after 2026-01-02T20:00:00Z:
	//        - 2026-01-01T23:00 (gap) -> 2026-01-02T22:00:00Z (provisional, confirm_end_day = 2026-01-03)
	//        - 2026-01-03T20:00 (post-gap, 2 days later!) -> 2026-01-02T21:00:00Z (true earliest)
	//        With max_day_probes=2 MUST fail with err_limit_exceeded (never return provisional 22:00Z!).
	ext_tr_ts := clock.parse('2026-01-02T00:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut ext_trs := [
		DstTransition{
			utc_epoch_sec:      ext_tr_ts.unix_seconds()
			old_offset_minutes: -1380
			new_offset_minutes: 1380
		},
	]
	mut s_ext4 := parse_cron('0 4 * * *', TimezoneSpec{
		offset_minutes: -1380
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    ext_trs
	}) or {
		errors.destroy_error(err)
		unsafe { ext_trs.free() }
		assert false
		return
	}
	defer {
		s_ext4.destroy()
	}
	after_ext4 := clock.parse('2026-01-02T02:00:00Z') or {
		errors.destroy_error(err)
		unsafe { ext_trs.free() }
		assert false
		return
	}
	got_ext4 := s_ext4.next_after_bounded(after_ext4, SearchBudget{
		max_day_probes: 4
		max_candidates: 8
	}) or {
		errors.destroy_error(err)
		unsafe { ext_trs.free() }
		assert false
		return
	}
	expected_ext4 := clock.parse('2026-01-02T03:00:00Z') or {
		errors.destroy_error(err)
		unsafe { ext_trs.free() }
		assert false
		return
	}
	assert got_ext4.unix_seconds() == expected_ext4.unix_seconds()
	// Also verify next_after matches next_after_bounded identically.
	got_ext4_unb := s_ext4.next_after(after_ext4) or {
		errors.destroy_error(err)
		unsafe { ext_trs.free() }
		assert false
		return
	}
	assert got_ext4_unb.unix_seconds() == expected_ext4.unix_seconds()

	mut s_ext2023 := parse_cron('0 20,23 * * *', TimezoneSpec{
		offset_minutes: -1380
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    ext_trs
	}) or {
		errors.destroy_error(err)
		unsafe { ext_trs.free() }
		assert false
		return
	}
	unsafe { ext_trs.free() }
	defer {
		s_ext2023.destroy()
	}
	after_ext2023 := clock.parse('2026-01-02T20:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := s_ext2023.next_after_bounded(after_ext2023, SearchBudget{
		max_day_probes: 2
		max_candidates: 16
	})
	{
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	got_ext2023 := s_ext2023.next_after_bounded(after_ext2023, SearchBudget{
		max_day_probes: 3
		max_candidates: 16
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	expected_ext2023 := clock.parse('2026-01-02T21:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert got_ext2023.unix_seconds() == expected_ext2023.unix_seconds()

	// 4. Overlapping synthetic transitions (!transitions_local_ordered) with actual UTC-segment semantics:
	//    (a) 12:00Z (0 -> +60), 12:10Z (+60 -> +15): local 12:30 EXISTS at 12:15Z (+00:15)!
	//        Must NOT be suppressed by .skip or shifted to an inactive offset by .shift.
	t0_ts := clock.parse('2026-06-10T12:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	t0 := t0_ts.unix_seconds()
	mut ov_real_trs := [
		DstTransition{
			utc_epoch_sec:      t0
			old_offset_minutes: 0
			new_offset_minutes: 60
		},
		DstTransition{
			utc_epoch_sec:      t0 + 600
			old_offset_minutes: 60
			new_offset_minutes: 15
		},
	]
	after_ov_real := clock.parse('2026-06-10T11:59:00Z') or {
		errors.destroy_error(err)
		unsafe { ov_real_trs.free() }
		assert false
		return
	}
	ov_pols := [DstPolicy.skip_nonexistent_and_first_ambiguous,
		DstPolicy.shift_forward_and_first_ambiguous]!
	for pol in ov_pols {
		mut s_ov_real := parse_cron('30 12 * * *', TimezoneSpec{
			offset_minutes: 0
			dst_policy:     pol
			transitions:    ov_real_trs
		}) or {
			errors.destroy_error(err)
			unsafe { ov_real_trs.free() }
			assert false
			return
		}
		got_r := s_ov_real.next_after_bounded(after_ov_real, SearchBudget{
			max_day_probes: 2
			max_candidates: 4
		}) or {
			errors.destroy_error(err)
			s_ov_real.destroy()
			unsafe { ov_real_trs.free() }
			assert false
			return
		}
		assert got_r.unix_seconds() == t0 + 900 // 12:15Z
		assert got_r.offset_minutes() == 15
		r_str := got_r.format_rfc3339() or {
			errors.destroy_error(err)
			s_ov_real.destroy()
			unsafe { ov_real_trs.free() }
			assert false
			return
		}
		assert r_str == '2026-06-10T12:30:00+00:15'
		unsafe { r_str.free() }
		s_ov_real.destroy()
	}
	unsafe { ov_real_trs.free() }

	//    (b) Consecutive spring-forwards (ordered): 12:00Z (0 -> +60), 12:05Z (+60 -> +120).
	//        Local 12:30 is nonexistent; .shift produces 12:30Z whose ACTUAL active offset is +120 (+02:00).
	mut chain_trs := [
		DstTransition{
			utc_epoch_sec:      t0
			old_offset_minutes: 0
			new_offset_minutes: 60
		},
		DstTransition{
			utc_epoch_sec:      t0 + 300
			old_offset_minutes: 60
			new_offset_minutes: 120
		},
	]
	mut s_chain := parse_cron('30 12 * * *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    chain_trs
	}) or {
		errors.destroy_error(err)
		unsafe { chain_trs.free() }
		assert false
		return
	}
	unsafe { chain_trs.free() }
	defer {
		s_chain.destroy()
	}
	got_chain := s_chain.next_after_bounded(after_ov_real, SearchBudget{
		max_day_probes: 2
		max_candidates: 4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert got_chain.unix_seconds() == t0 + 1800 // 12:30Z
	assert got_chain.offset_minutes() == 120
	chain_str := got_chain.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert chain_str == '2026-06-10T14:30:00+02:00'
	unsafe { chain_str.free() }

	//    (c) Earliest-possible-UTC immediate confirmation: 12:00Z (0 -> +60), .shift, * * * * *,
	//        after = 11:59:00Z, budget = (1, 1). Candidate #1 (12:00 -> 12:00Z) equals
	//        earliest_possible_utc and confirms immediately without exhausting budget.
	mut opt_trs := [
		DstTransition{
			utc_epoch_sec:      t0
			old_offset_minutes: 0
			new_offset_minutes: 60
		},
	]
	mut s_opt := parse_cron('* * * * *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    opt_trs
	}) or {
		errors.destroy_error(err)
		unsafe { opt_trs.free() }
		assert false
		return
	}
	unsafe { opt_trs.free() }
	defer {
		s_opt.destroy()
	}
	got_opt := s_opt.next_after_bounded(after_ov_real, SearchBudget{
		max_day_probes: 1
		max_candidates: 1
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert got_opt.unix_seconds() == t0
	assert got_opt.offset_minutes() == 60

	//    (d) Overlapping-table exact provisional-candidate boundary:
	//        12:00Z (0 -> +120), 12:30Z (+120 -> +30), cron "5,45 12,13 * * *", after = 12:10:00Z.
	//        Candidate #1 (12:45) is nonexistent -> provisional 12:45Z (+30);
	//        Candidate #2 (13:05) exists on seg 2 -> true earliest 12:35Z (+30);
	//        Candidate #3 (13:45) exists on seg 2 -> 13:15Z (confirms).
	//        Budgets 1 and 2 MUST fail with err_limit_exceeded; budget 3 confirms 12:35Z.
	mut ov_prov_trs := [
		DstTransition{
			utc_epoch_sec:      t0
			old_offset_minutes: 0
			new_offset_minutes: 120
		},
		DstTransition{
			utc_epoch_sec:      t0 + 1800
			old_offset_minutes: 120
			new_offset_minutes: 30
		},
	]
	mut s_ov := parse_cron('5,45 12,13 * * *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    ov_prov_trs
	}) or {
		errors.destroy_error(err)
		unsafe { ov_prov_trs.free() }
		assert false
		return
	}
	unsafe { ov_prov_trs.free() }
	defer {
		s_ov.destroy()
	}
	after_ov := clock.parse('2026-06-10T12:10:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	ov_tight_cands := [1, 2]!
	for c_lim in ov_tight_cands {
		if _ := s_ov.next_after_bounded(after_ov, SearchBudget{
			max_day_probes: 2
			max_candidates: c_lim
		})
		{
			assert false
		} else {
			assert errors.code_of(err) == err_limit_exceeded
			errors.destroy_error(err)
		}
	}
	got_ov := s_ov.next_after_bounded(after_ov, SearchBudget{
		max_day_probes: 2
		max_candidates: 3
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert got_ov.unix_seconds() == t0 + 2100 // 12:35Z
	assert got_ov.offset_minutes() == 30
	ov_str := got_ov.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert ov_str == '2026-06-10T13:05:00+00:30'
	unsafe { ov_str.free() }

	// 5. Concurrent read-only next_after_bounded safety across threads (TSan).
	mut conc_trs := [
		DstTransition{
			utc_epoch_sec:      rome_sp.unix_seconds()
			old_offset_minutes: 60
			new_offset_minutes: 120
		},
		DstTransition{
			utc_epoch_sec:      rome_fb.unix_seconds()
			old_offset_minutes: 120
			new_offset_minutes: 60
		},
	]
	mut shared := &BoundedReadShared{}
	shared.sched = parse_cron('* * * * *', TimezoneSpec{
		offset_minutes: 60
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    conc_trs
	}) or {
		errors.destroy_error(err)
		unsafe { conc_trs.free() }
		unsafe { free(shared) }
		assert false
		return
	}
	unsafe { conc_trs.free() }
	w_budget := SearchBudget{
		max_day_probes: 1
		max_candidates: 1
	}
	exp_rome := rome_next.unix_seconds()
	t1 := spawn bounded_concurrent_reader(BoundedReadWorker{
		shared:   shared
		idx:      0
		after:    rome_summer
		budget:   w_budget
		expected: exp_rome
	})
	t2 := spawn bounded_concurrent_reader(BoundedReadWorker{
		shared:   shared
		idx:      1
		after:    rome_summer
		budget:   w_budget
		expected: exp_rome
	})
	t3 := spawn bounded_concurrent_reader(BoundedReadWorker{
		shared:   shared
		idx:      2
		after:    rome_summer
		budget:   w_budget
		expected: exp_rome
	})
	t4 := spawn bounded_concurrent_reader(BoundedReadWorker{
		shared:   shared
		idx:      3
		after:    rome_summer
		budget:   w_budget
		expected: exp_rome
	})
	t1.wait()
	t2.wait()
	t3.wait()
	t4.wait()
	all_ok := shared.ok0 && shared.ok1 && shared.ok2 && shared.ok3
	shared.sched.destroy()
	unsafe { free(shared) }
	assert all_ok
}
