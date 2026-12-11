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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	mc_src := mc.monotonic_source() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	_ := sch.after(10, record_item_cb, voidptr(&c2)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	_ := sch.after(120, record_item_cb, voidptr(&c3)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	_ := sch.after(10, record_item_cb, voidptr(&c4)) or {
		errors.destroy_error(err)
		assert false
		return
	}

	mc.advance(200) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut bg := bctx.background()
	rep := sch.tick(mut bg) or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	mc_src := mc.monotonic_source() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}

	id1 := sch1.after(20, noop_job_cb, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	id2 := sch1.after(20, noop_job_cb, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert id1.is_valid()
	assert !id1.equals(id2)

	o1 := sch1.cancel(id1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	o2 := sch1.cancel(id1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert o1 == .canceled
	assert o2 == .already_canceled

	mc.advance(25) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut bg := bctx.background()
	rep := sch1.tick(mut bg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert rep.fired == 1
	o3 := sch1.cancel(id2) or {
		errors.destroy_error(err)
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
	unsafe {
		*mc = clock.new_manual_clock(clock.now_utc(), 0) or {
			errors.destroy_error(err)
			free(mc)
			assert false
			return
		}
	}
	mc_src := mc.monotonic_source() or {
		errors.destroy_error(err)
		mc.destroy()
		unsafe {
			free(mc)
		}
		assert false
		return
	}
	mut sch := unsafe { &WheelScheduler(vcalloc(int(sizeof(WheelScheduler)))) }
	unsafe {
		*sch = new_wheel_scheduler(WheelSchedulerConfig{
			max_jobs:    4
			wheel_slots: 4
			tick_ns:     10
			max_catchup: 2
			clock:       mc_src
		}) or {
			errors.destroy_error(err)
			free(sch)
			mc.destroy()
			free(mc)
			assert false
			return
		}
	}
	mut rc := unsafe { &ReentrantCancelCtx(vcalloc(int(sizeof(ReentrantCancelCtx)))) }
	rc.sched = *sch
	id := sch.every(10, .fixed_delay, .continue_periodic, reentrant_cancel_cb, voidptr(rc)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	rc.target = id
	mc.advance(10) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut bg := bctx.background()
	rep := sch.tick(mut bg) or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	mc_src := mc.monotonic_source() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	_ := sch1.every(10, .fixed_rate_coalesce, .continue_periodic, noop_job_cb, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mc.advance(55) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut bg := bctx.background()
	rep1 := sch1.tick(mut bg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert rep1.fired == 1
	assert rep1.missed_runs == 4

	mut mc2 := clock.new_manual_clock(clock.now_utc(), 0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mc2_src := mc2.monotonic_source() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	_ := sch2.every(10, .fixed_rate_catchup, .continue_periodic, noop_job_cb, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mc2.advance(55) or {
		errors.destroy_error(err)
		assert false
		return
	}
	rep2 := sch2.tick(mut bg) or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	mc.advance(100) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mc_src := mc.monotonic_source() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	mut bg := bctx.background()
	rep := sch.tick(mut bg) or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	mut bg := bctx.background()
	t := spawn close_after_delay(sch, 15 * time.millisecond)
	sch.run_until(mut bg, 5 * time.millisecond) or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	after1 := clock.parse('2024-02-28T23:59:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	next1 := s1.next_after(after1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	str1 := next1.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert str1 == '2024-02-29T14:30:00Z'
	unsafe {
		str1.free()
	}

	// Spring-forward: 2026-03-29 01:00Z (+60 -> +120, local 02:00..03:00 skipped)
	spring_utc := clock.parse('2026-03-29T01:00:00Z') or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	next_shift := s_shift.next_after(after_dst) or {
		errors.destroy_error(err)
		assert false
		return
	}
	str_shift := next_shift.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert str_shift == '2026-03-29T03:30:00+02:00'
	unsafe {
		str_shift.free()
	}
	next_skip := s_skip.next_after(after_dst) or {
		errors.destroy_error(err)
		assert false
		return
	}
	str_skip := next_skip.format_rfc3339() or {
		errors.destroy_error(err)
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
	mut s_imp := parse_cron('0 0 30 2 *', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	after_imp := clock.parse('2026-01-01T00:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := s_imp.next_after(after_imp) {
		assert false
	} else {
		assert errors.code_of(err) == err_no_next_run
		assert errors.category_of(err) == .not_found
		errors.destroy_error(err)
	}
	s_imp.destroy()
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
		errors.destroy_error(err)
		assert false
		return
	}
	src := mc.monotonic_source() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		mc.destroy()
		assert false
		return
	}
	mut bg := bctx.background()
	mut cctx, mut cancel := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		sch.destroy()
		mc.destroy()
		assert false
		return
	}
	mut state := CancelMidTickCtx{
		cancel: cancel
	}
	_ = sch.after(10, mid_tick_job1, voidptr(&state)) or {
		errors.destroy_error(err)
		assert false
		JobId{}
	}
	_ = sch.after(10, mid_tick_job2, voidptr(&state)) or {
		errors.destroy_error(err)
		assert false
		JobId{}
	}
	mc.advance(20) or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	src := mc.monotonic_source() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		mc.destroy()
		assert false
		return
	}
	mut bg := bctx.background()

	// Coalesce: period 20, advance 45 -> fires at 1020, skips 1040 (missed=1), next_due == start + 60
	_ = sch.every(20, .fixed_rate_coalesce, .continue_periodic, noop_sched_job, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		JobId{}
	}
	mc.advance(45) or {
		errors.destroy_error(err)
		assert false
	}
	rep1 := sch.tick(mut bg) or {
		errors.destroy_error(err)
		assert false
		TickReport{}
	}
	assert rep1.fired == 1 && rep1.missed_runs == 1
	assert rep1.has_next_due && rep1.next_due_ns == start_ns + 60
	// Advance 5 -> now is 1050 (< 1060), so fired == 0; advance 10 -> 1060 -> fired == 1, missed == 0
	mc.advance(5) or {
		errors.destroy_error(err)
		assert false
	}
	rep_early := sch.tick(mut bg) or {
		errors.destroy_error(err)
		assert false
		TickReport{}
	}
	assert rep_early.fired == 0 && rep_early.missed_runs == 0
	mc.advance(10) or {
		errors.destroy_error(err)
		assert false
	}
	rep_on_time := sch.tick(mut bg) or {
		errors.destroy_error(err)
		assert false
		TickReport{}
	}
	assert rep_on_time.fired == 1 && rep_on_time.missed_runs == 0
	sch.destroy()
	mc.destroy()

	// Fixed-delay: callback advances ManualClock by 7 -> next_due_ns == start + 10 + 7 + 10
	mut mc2 := clock.new_manual_clock(clock.now_utc(), start_ns) or {
		errors.destroy_error(err)
		assert false
		return
	}
	src2 := mc2.monotonic_source() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		mc2.destroy()
		assert false
		return
	}
	mut adv_ctx := AdvanceClockCtx{
		mc: &mc2
	}
	_ = sch2.every(10, .fixed_delay, .continue_periodic, advance_clock_job, voidptr(&adv_ctx)) or {
		errors.destroy_error(err)
		assert false
		JobId{}
	}
	mc2.advance(10) or {
		errors.destroy_error(err)
		assert false
	}
	rep2 := sch2.tick(mut bg) or {
		errors.destroy_error(err)
		assert false
		TickReport{}
	}
	assert rep2.fired == 1 && adv_ctx.fired == 1
	assert rep2.has_next_due && rep2.next_due_ns == start_ns + 10 + 7 + 10

	// Failing job under .continue_periodic stays active
	_ = sch2.every(10, .fixed_delay, .continue_periodic, failing_periodic_job, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		JobId{}
	}
	mc2.advance(10) or {
		errors.destroy_error(err)
		assert false
	}
	rep3 := sch2.tick(mut bg) or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	mut cnt := u64(0)
	_ = sch3.after(2 * u64(time.millisecond), fn (_ &bctx.Context, ud voidptr) ! {
		stdatomic.add_u64(unsafe { &u64(ud) }, 1)
	}, voidptr(&cnt)) or {
		errors.destroy_error(err)
		assert false
		JobId{}
	}
	t_close := spawn close_after_delay(sch3, 20 * time.millisecond)
	sch3.run_until(mut bg, 2 * time.millisecond) or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	mut cctx, mut cancel := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	mut cur := clock.parse('2026-06-05T08:50:00Z') or {
		errors.destroy_error(err)
		s_cx.destroy()
		assert false
		return
	}
	for _ in 0 .. 20 {
		got := s_cx.next_after(cur) or {
			errors.destroy_error(err)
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
			errors.destroy_error(err)
			assert false
			return
		}
		after_b := clock.parse('2026-01-01T00:00:00Z') or {
			errors.destroy_error(err)
			s_b.destroy()
			assert false
			return
		}
		ts_b := s_b.next_after(after_b) or {
			errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		s_sub.destroy()
		assert false
		return
	}
	hit1 := s_sub.next_after(after_sub) or {
		errors.destroy_error(err)
		assert false
		return
	}
	hit1_str := hit1.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert hit1_str == '2026-03-29T02:30:00+00:30'
	unsafe {
		hit1_str.free()
	}
	hit2 := s_sub.next_after(hit1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	hit2_str := hit2.format_rfc3339() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	src := mc.monotonic_source() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		mc.destroy()
		assert false
		return
	}
	defer {
		sch.destroy()
		mc.destroy()
	}
	assert sch.next_due_ns() == none
	_ = sch.after(50, noop_sched_job, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		JobId{}
	}
	_ = sch.after(20, noop_sched_job, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		JobId{}
	}
	due := sch.next_due_ns() or {
		assert false
		u64(0)
	}
	assert due == 520
}
