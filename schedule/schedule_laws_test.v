module schedule

import base.clock
import base.context as bctx
import base.errors

struct SchedLawRng {
mut:
	state u64
}

fn (mut r SchedLawRng) next() u64 {
	r.state = r.state * 6364136223846793005 + 1442695040888963407
	return r.state
}

fn (mut r SchedLawRng) next_in(n u64) u64 {
	return r.next() % n
}

struct ModelJob {
mut:
	id     JobId
	tag    u64
	due_ns u64
	seq    u64
	alive  bool
}

struct WheelLog {
mut:
	tags []u64
}

struct WheelItem {
	log &WheelLog
	tag u64
}

fn wheel_log_cb(_ &bctx.Context, user_data voidptr) ! {
	it := unsafe { &WheelItem(user_data) }
	mut lg := unsafe { &WheelLog(it.log) }
	lg.tags << it.tag
}

fn test_law_timing_wheel_refinement_oracle() {
	seed := u64(0x51A0_CAFE_BABE_1234)
	mut rng := SchedLawRng{
		state: seed
	}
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
			max_jobs:    32
			wheel_slots: 8
			tick_ns:     10
			max_catchup: 4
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

	mut actual_log := unsafe { &WheelLog(vcalloc(int(sizeof(WheelLog)))) }
	assert !isnil(actual_log)
	actual_log.tags = []u64{cap: 128}
	mut items := []WheelItem{cap: 128}
	mut model := []ModelJob{cap: 128}

	mut bg := bctx.background()
	mut next_seq := u64(1)
	mut now_ns := mc_src.now_ns()

	for step in 0 .. 60 {
		op := rng.next_in(4)
		if op <= 1 && sch.stats().active_jobs < 24 {
			delay := rng.next_in(250) + 1
			tag := u64(step + 1)
			items << WheelItem{
				log: actual_log
				tag: tag
			}
			jid := sch.after(delay, wheel_log_cb, unsafe { voidptr(&items[items.len - 1]) }) or {
				unsafe { err.free() }
				assert false
				return
			}
			model << ModelJob{
				id:     jid
				tag:    tag
				due_ns: now_ns + delay
				seq:    next_seq
				alive:  true
			}
			next_seq++
		} else if op == 2 && model.len > 0 {
			idx := int(rng.next_in(u64(model.len)))
			if model[idx].alive {
				out := sch.cancel(model[idx].id) or {
					unsafe { err.free() }
					assert false
					return
				}
				assert out == .canceled
				model[idx].alive = false
			}
		} else {
			adv := rng.next_in(80) + 1
			mc.advance(i64(adv)) or {
				unsafe { err.free() }
				assert false
				return
			}
			now_ns += adv
			before_len := actual_log.tags.len
			rep := sch.tick(mut bg) or {
				unsafe { err.free() }
				assert false
				return
			}

			// Collect due jobs from model sorted by (due_ns, seq)
			mut expected := []ModelJob{cap: model.len}
			for mut mj in model {
				if mj.alive && mj.due_ns <= now_ns {
					expected << mj
					mj.alive = false
				}
			}
			for i := 1; i < expected.len; i++ {
				key := expected[i]
				mut j := i - 1
				for j >= 0
					&& (expected[j].due_ns > key.due_ns || (expected[j].due_ns == key.due_ns && expected[j].seq > key.seq)) {
					expected[j + 1] = expected[j]
					j--
				}
				expected[j + 1] = key
			}
			assert rep.fired == expected.len
			assert actual_log.tags.len - before_len == expected.len
			for k in 0 .. expected.len {
				assert actual_log.tags[before_len + k] == expected[k].tag
			}
			unsafe {
				expected.free()
			}
		}
	}
	unsafe {
		model.free()
		items.free()
		actual_log.tags.free()
		free(actual_log)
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

fn law_noop_cb(_ &bctx.Context, _ voidptr) ! {}

fn test_law_generational_job_id_tombstones_and_stale() {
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
	id1 := sch.after(10, law_noop_cb, unsafe { nil }) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert sch.cancel(id1) or {
		unsafe { err.free() }
		CancelOutcome.unset
	} == .canceled
	assert sch.cancel(id1) or {
		unsafe { err.free() }
		CancelOutcome.unset
	} == .already_canceled

	// Reuse the single slot for gen 2 -> id1 becomes .stale!
	id2 := sch.after(10, law_noop_cb, unsafe { nil }) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert sch.cancel(id1) or {
		unsafe { err.free() }
		CancelOutcome.unset
	} == .stale

	mc.advance(15) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut bg := bctx.background()
	_ := sch.tick(mut bg) or {
		unsafe { err.free() }
		assert false
		return
	}
	assert sch.cancel(id2) or {
		unsafe { err.free() }
		CancelOutcome.unset
	} == .already_fired
	sch.destroy()
	mc.destroy()
}

fn oracle_matches_cron_day(y i64, m int, d int, dow int, allowed_doms []int, allowed_dows []int) bool {
	mut dom_ok := allowed_doms.len == 0
	for v in allowed_doms {
		if v == d {
			dom_ok = true
			break
		}
	}
	mut dow_ok := allowed_dows.len == 0
	for v in allowed_dows {
		if v == dow {
			dow_ok = true
			break
		}
	}
	_ = y
	_ = m
	if allowed_doms.len > 0 && allowed_dows.len > 0 {
		return dom_ok || dow_ok
	}
	return dom_ok && dow_ok
}

fn test_law_cron_dst_bruteforce_minute_oracle() {
	// Test fall-back overlap (first occurrence) and fixed-offset Vixie dom/dow OR semantics
	// against an independent minute-by-minute brute-force scanner.
	fall_utc := clock.parse('2026-10-25T01:00:00Z') or {
		unsafe { err.free() }
		assert false
		return
	}
	tr_fall := DstTransition{
		utc_epoch_sec:      fall_utc.unix_seconds()
		old_offset_minutes: 120
		new_offset_minutes: 60
	}
	mut trs := [tr_fall]
	mut sch := parse_cron('15 2 25 10 *', TimezoneSpec{
		offset_minutes: 120
		dst_policy:     .skip_nonexistent_and_first_ambiguous
		transitions:    trs
	}) or {
		unsafe { err.free() }
		unsafe {
			trs.free()
		}
		assert false
		return
	}
	unsafe {
		trs.free()
	}
	// Before overlap: should hit FIRST 02:15 (+02:00, which is 00:15Z)
	before := clock.parse('2026-10-25T00:00:00Z') or {
		unsafe { err.free() }
		assert false
		return
	}
	first_hit := sch.next_after(before) or {
		unsafe { err.free() }
		assert false
		return
	}
	first_str := first_hit.format_rfc3339() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert first_str == '2026-10-25T02:15:00+02:00'
	unsafe {
		first_str.free()
	}

	// After first occurrence (e.g. at 00:20Z = 02:20+02:00): must NOT fire on second 02:15+01:00; must advance to 2027!
	after_first := clock.parse('2026-10-25T00:20:00Z') or {
		unsafe { err.free() }
		assert false
		return
	}
	second_hit := sch.next_after(after_first) or {
		unsafe { err.free() }
		assert false
		return
	}
	second_str := second_hit.format_rfc3339() or {
		unsafe { err.free() }
		assert false
		return
	}
	assert second_str == '2027-10-25T02:15:00+01:00'
	unsafe {
		second_str.free()
	}

	// Independent brute-force minute scanner for Vixie dom/dow OR rule: "30 9 15 * 1" (15th OR Monday)
	mut sch_or := parse_cron('30 9 15 * 1', TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	}) or {
		unsafe { err.free() }
		assert false
		return
	}
	mut cur := clock.parse('2026-06-01T00:00:00Z') or {
		unsafe { err.free() }
		assert false
		return
	}
	mut allowed_doms := [15]
	mut allowed_dows := [1]
	for _ in 0 .. 12 {
		got := sch_or.next_after(cur) or {
			unsafe { err.free() }
			assert false
			return
		}
		// Brute-force scan minute-by-minute from cur + 60s
		mut t := cur.unix_seconds() - (cur.unix_seconds() % 60) + 60
		for {
			days := t / 86400
			rem := t % 86400
			hh := int(rem / 3600)
			mm := int((rem % 3600) / 60)
			y, m, d := sched_civil_from_days(days)
			dow := int(((days + 4) % 7 + 7) % 7)
			if hh == 9 && mm == 30 && oracle_matches_cron_day(y, m, d, dow, allowed_doms, allowed_dows) {
				assert got.unix_seconds() == t
				break
			}
			t += 60
		}
		cur = got
	}
	unsafe {
		allowed_doms.free()
		allowed_dows.free()
	}
	sch_or.destroy()
	sch.destroy()
}

fn test_law_cron_minute_by_minute_walking_across_dst() {
	spring_utc := clock.parse('2026-03-29T01:00:00Z') or {
		unsafe { err.free() }
		assert false
		return
	}
	fall_utc := clock.parse('2026-10-25T01:00:00Z') or {
		unsafe { err.free() }
		assert false
		return
	}
	mut trs := [
		DstTransition{
			utc_epoch_sec:      spring_utc.unix_seconds()
			old_offset_minutes: 60
			new_offset_minutes: 120
		},
		DstTransition{
			utc_epoch_sec:      fall_utc.unix_seconds()
			old_offset_minutes: 120
			new_offset_minutes: 60
		},
	]
	mut sch := parse_cron('* * * * *', TimezoneSpec{
		offset_minutes: 60
		dst_policy:     .skip_nonexistent_and_first_ambiguous
		transitions:    trs
	}) or {
		unsafe { err.free() }
		unsafe {
			trs.free()
		}
		assert false
		return
	}
	unsafe {
		trs.free()
	}

	// Walk minute-by-minute across spring-forward (00:55Z .. 01:10Z):
	// Every valid minute in * * * * * advances strictly by 60 UTC seconds.
	mut cur_sp := clock.parse('2026-03-29T00:55:00Z') or {
		unsafe { err.free() }
		sch.destroy()
		assert false
		return
	}
	for _ in 0 .. 15 {
		nxt := sch.next_after(cur_sp) or {
			unsafe { err.free() }
			assert false
			return
		}
		assert nxt.unix_seconds() == cur_sp.unix_seconds() + 60
		cur_sp = nxt
	}

	// Walk minute-by-minute across fall-back (00:55Z .. 01:10Z):
	// Even across the repeated 02:00..02:59 local hour, UTC advances strictly by 60s
	// until 01:00Z (second occurrence of 02:00..02:59 is skipped, so 00:59Z -> 02:00Z = 3660s?
	// Wait: at 00:59Z (02:59+02:00), next real local minute is 03:00+01:00 = 02:00Z!).
	mut cur_fb := clock.parse('2026-10-25T00:55:00Z') or {
		unsafe { err.free() }
		sch.destroy()
		assert false
		return
	}
	mut saw_jump := false
	for _ in 0 .. 15 {
		nxt := sch.next_after(cur_fb) or {
			unsafe { err.free() }
			assert false
			return
		}
		delta := nxt.unix_seconds() - cur_fb.unix_seconds()
		if cur_fb.unix_seconds() == fall_utc.unix_seconds() - 60 {
			// 00:59Z -> 02:00Z (skips ambiguous second 02:00..02:59+01:00)
			assert delta == 3660
			saw_jump = true
		} else {
			assert delta == 60
		}
		cur_fb = nxt
	}
	assert saw_jump
	sch.destroy()
}

// Independent proleptic Gregorian calendar conversion (does not call sched_civil_from_days).
fn oracle_is_leap(y i64) bool {
	return (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

fn oracle_days_in_month(y i64, m int) int {
	match m {
		1, 3, 5, 7, 8, 10, 12 { return 31 }
		4, 6, 9, 11 { return 30 }
		2 { return if oracle_is_leap(y) { 29 } else { 28 } }
		else { return 0 }
	}
}

fn oracle_days_to_civil(days_since_epoch i64) (i64, int, int, int) {
	// Shift origin to 0000-01-01 (day -719528 from 1970-01-01).
	mut rem := days_since_epoch + 719528
	mut cycles := rem / 146097
	rem -= cycles * 146097
	if rem < 0 {
		rem += 146097
		cycles--
	}
	mut y := cycles * 400
	for {
		ydays := if oracle_is_leap(y) { i64(366) } else { i64(365) }
		if rem < ydays {
			break
		}
		rem -= ydays
		y++
	}
	mut m := 1
	for {
		mdays := i64(oracle_days_in_month(y, m))
		if rem < mdays {
			break
		}
		rem -= mdays
		m++
	}
	day := int(rem) + 1
	mut dow := int((days_since_epoch + 4) % 7)
	if dow < 0 {
		dow += 7
	}
	return y, m, day, dow
}

fn oracle_int_in(val int, xs []int) bool {
	if xs.len == 0 {
		return true
	}
	for x in xs {
		if x == val {
			return true
		}
	}
	return false
}

fn oracle_active_offset_at_utc(utc_sec i64, tz_off int, policy DstPolicy, trs []DstTransition) int {
	if policy == .fixed_offset || trs.len == 0 {
		return tz_off
	}
	mut off := trs[0].old_offset_minutes
	for tr in trs {
		if utc_sec >= tr.utc_epoch_sec {
			off = tr.new_offset_minutes
		}
	}
	return off
}

// Independent reference resolver built strictly from actual UTC offset segments:
// 1. Check every UTC segment [u_{k-1}, u_k) in ascending UTC order for true existence of local_naive_sec.
// 2. Only when no actual UTC occurrence exists, apply nonexistent-time policy (skip or shift with active UTC offset).
fn oracle_resolve_utc_segments(local_naive_sec i64, tz_off int, policy DstPolicy, trs []DstTransition) (bool, i64, int) {
	if policy == .fixed_offset || trs.len == 0 {
		return true, local_naive_sec - i64(tz_off) * 60, tz_off
	}
	for seg := 0; seg <= trs.len; seg++ {
		seg_off := if seg == 0 {
			trs[0].old_offset_minutes
		} else {
			trs[seg - 1].new_offset_minutes
		}
		cand_utc := local_naive_sec - i64(seg_off) * 60
		lo_ok := if seg == 0 { true } else { cand_utc >= trs[seg - 1].utc_epoch_sec }
		hi_ok := if seg == trs.len { true } else { cand_utc < trs[seg].utc_epoch_sec }
		if lo_ok && hi_ok {
			return true, cand_utc, seg_off
		}
	}
	if policy == .skip_nonexistent_and_first_ambiguous {
		return false, 0, 0
	}
	for tr in trs {
		if tr.new_offset_minutes > tr.old_offset_minutes {
			old_local := tr.utc_epoch_sec + i64(tr.old_offset_minutes) * 60
			new_local := tr.utc_epoch_sec + i64(tr.new_offset_minutes) * 60
			if local_naive_sec >= old_local && local_naive_sec < new_local {
				cand_utc := local_naive_sec - i64(tr.old_offset_minutes) * 60
				cand_off := oracle_active_offset_at_utc(cand_utc, tz_off, policy, trs)
				return true, cand_utc, cand_off
			}
		}
	}
	return false, 0, 0
}

struct OracleCronSpec {
	mins   []int // empty = '*'
	hours  []int // empty = '*'
	doms   []int // empty = '*'
	months []int // empty = '*'
	dows   []int // empty = '*'
}

// Independent brute-force minute-by-minute scanner (no production masks, no sched_civil_from_days).
fn oracle_next_after_bruteforce(after_utc i64, tz_off int, policy DstPolicy, trs []DstTransition, spec OracleCronSpec, scan_days int) (bool, i64, int) {
	mut min_off := tz_off
	if policy != .fixed_offset && trs.len > 0 {
		min_off = trs[0].old_offset_minutes
		for tr in trs {
			if tr.old_offset_minutes < min_off {
				min_off = tr.old_offset_minutes
			}
			if tr.new_offset_minutes < min_off {
				min_off = tr.new_offset_minutes
			}
		}
	}
	start_sec := after_utc + i64(min_off) * 60 - 3 * 86400
	mut start_day := start_sec / 86400
	if start_sec % 86400 < 0 {
		start_day--
	}
	mut found := false
	mut best_utc := i64(0)
	mut best_off := 0
	total_mins := scan_days * 1440
	for m_off in 0 .. total_mins {
		local_naive := start_day * 86400 + i64(m_off) * 60
		d := start_day + i64(m_off / 1440)
		rem_m := m_off % 1440
		hh := rem_m / 60
		mm := rem_m % 60
		if !oracle_int_in(mm, spec.mins) || !oracle_int_in(hh, spec.hours) {
			continue
		}
		y, m, day, dow := oracle_days_to_civil(d)
		if y < 0 || y > 9999 {
			continue
		}
		if !oracle_int_in(m, spec.months) {
			continue
		}
		if !oracle_matches_cron_day(y, m, day, dow, spec.doms, spec.dows) {
			continue
		}
		valid, cand_utc, cand_off := oracle_resolve_utc_segments(local_naive, tz_off,
			policy, trs)
		if valid && cand_utc > after_utc {
			if !found || cand_utc < best_utc {
				found = true
				best_utc = cand_utc
				best_off = cand_off
			}
		}
	}
	return found, best_utc, best_off
}

fn test_law_next_after_bounded_differential_and_budget_monotonicity() {
	// 1. Multi-year (100-year, 200-transition) DST table across BOTH spring-forward (March 2050)
	//    AND fall-back (October 2050) verified against independent UTC-segment minute oracle.
	base_sp := clock.parse('2000-03-26T01:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	base_fb := clock.parse('2000-10-29T01:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut trs_200 := []DstTransition{cap: 200}
	defer {
		unsafe { trs_200.free() }
	}
	for y in 0 .. 100 {
		off_y := i64(y) * 365 * 86400 + i64(y / 4) * 86400
		trs_200 << DstTransition{
			utc_epoch_sec:      base_sp.unix_seconds() + off_y
			old_offset_minutes: 60
			new_offset_minutes: 120
		}
		trs_200 << DstTransition{
			utc_epoch_sec:      base_fb.unix_seconds() + off_y
			old_offset_minutes: 120
			new_offset_minutes: 60
		}
	}

	policies := [DstPolicy.skip_nonexistent_and_first_ambiguous,
		DstPolicy.shift_forward_and_first_ambiguous]!
	season_starts := ['2050-03-25T23:50:00Z', '2050-10-28T23:50:00Z']!
	spec_200_mins := [0, 15, 30, 45]
	spec_200_hours := [1, 2, 3]
	defer {
		unsafe {
			spec_200_mins.free()
			spec_200_hours.free()
		}
	}
	spec_200 := OracleCronSpec{
		mins:  spec_200_mins
		hours: spec_200_hours
	}
	for pol in policies {
		mut s := parse_cron('0,15,30,45 1,2,3 * * *', TimezoneSpec{
			offset_minutes: 60
			dst_policy:     pol
			transitions:    trs_200
		}) or {
			errors.destroy_error(err)
			assert false
			return
		}
		for start_str in season_starts {
			mut cur := clock.parse(start_str) or {
				errors.destroy_error(err)
				s.destroy()
				assert false
				return
			}
			for _ in 0 .. 20 {
				got_unb := s.next_after(cur) or {
					errors.destroy_error(err)
					s.destroy()
					assert false
					return
				}
				got_bnd := s.next_after_bounded(cur, SearchBudget{
					max_day_probes: 10
					max_candidates: 64
				}) or {
					errors.destroy_error(err)
					s.destroy()
					assert false
					return
				}
				ok_o, exp_utc, exp_off := oracle_next_after_bruteforce(cur.unix_seconds(),
					60, pol, trs_200, spec_200, 10)
				assert ok_o
				assert got_unb.unix_seconds() == exp_utc
				assert got_unb.offset_minutes() == exp_off
				assert got_bnd.unix_seconds() == exp_utc
				assert got_bnd.offset_minutes() == exp_off
				cur = got_bnd
			}
		}
		s.destroy()
	}

	// 2. Extreme synthetic transition (-23:00 -> +23:00) differential oracle + full 2D budget
	//    monotonicity law (both max_day_probes and max_candidates axes monotone, 0 provisional best).
	ext_t := clock.parse('2026-01-02T00:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut ext_trs := [
		DstTransition{
			utc_epoch_sec:      ext_t.unix_seconds()
			old_offset_minutes: -1380
			new_offset_minutes: 1380
		},
	]
	defer {
		unsafe { ext_trs.free() }
	}
	mut s_ext := parse_cron('0,30 4,20,23 * * *', TimezoneSpec{
		offset_minutes: -1380
		dst_policy:     .shift_forward_and_first_ambiguous
		transitions:    ext_trs
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		s_ext.destroy()
	}
	ext_mins := [0, 30]
	ext_hours := [4, 20, 23]
	defer {
		unsafe {
			ext_mins.free()
			ext_hours.free()
		}
	}
	ext_spec := OracleCronSpec{
		mins:  ext_mins
		hours: ext_hours
	}
	probe_times := [
		'2026-01-01T22:00:00Z',
		'2026-01-02T00:00:00Z',
		'2026-01-02T02:00:00Z',
		'2026-01-02T20:00:00Z',
		'2026-01-02T22:30:00Z',
		'2026-01-03T01:00:00Z',
	]!
	for pt in probe_times {
		after := clock.parse(pt) or {
			errors.destroy_error(err)
			assert false
			return
		}
		ok_o, exp_utc, exp_off := oracle_next_after_bruteforce(after.unix_seconds(), -1380,
			.shift_forward_and_first_ambiguous, ext_trs, ext_spec, 10)
		assert ok_o

		unb := s_ext.next_after(after) or {
			errors.destroy_error(err)
			assert false
			return
		}
		assert unb.unix_seconds() == exp_utc
		assert unb.offset_minutes() == exp_off

		// 2D sweep: once (d, c) succeeds, every (d', c') with d' >= d and c' >= c must succeed
		// with the exact same (exp_utc, exp_off); failures must always be err_limit_exceeded.
		mut prev_min_c := 1000
		for d_lim in 1 .. 7 {
			mut min_c_this_d := 1000
			for c_lim in 1 .. 18 {
				if ts := s_ext.next_after_bounded(after, SearchBudget{
					max_day_probes: d_lim
					max_candidates: c_lim
				})
				{
					assert ts.unix_seconds() == exp_utc
					assert ts.offset_minutes() == exp_off
					if c_lim < min_c_this_d {
						min_c_this_d = c_lim
					}
				} else {
					assert c_lim < min_c_this_d
					assert c_lim < prev_min_c
					assert errors.code_of(err) == err_limit_exceeded
					errors.destroy_error(err)
				}
			}
			assert min_c_this_d <= prev_min_c
			prev_min_c = min_c_this_d
		}
		assert prev_min_c < 1000
	}

	// 3. Seeded randomized differential fuzzing over 120 synthetic continuous transition tables
	//    (ordered, overlapping, chained spring-forwards, double fall-backs, zero-delta, ±1439)
	//    across both DST policies against the independent UTC-segment minute-by-minute oracle.
	mut rng := SchedLawRng{
		state: u64(0xD570_2026_0200_BEEF)
	}
	base_fuzz_ts := clock.parse('2026-06-10T12:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	base_fuzz := base_fuzz_ts.unix_seconds()
	fuzz_mins := [5, 30, 45]
	fuzz_hours := [0, 1, 12, 13, 23]
	defer {
		unsafe {
			fuzz_mins.free()
			fuzz_hours.free()
		}
	}
	fuzz_spec := OracleCronSpec{
		mins:  fuzz_mins
		hours: fuzz_hours
	}
	for _ in 0 .. 60 {
		n_tr := int(rng.next_in(4)) + 1
		mut f_trs := []DstTransition{cap: n_tr}
		mut cur_t := base_fuzz + i64(rng.next_in(3600))
		mut cur_off := int(rng.next_in(2879)) - 1439
		for _ in 0 .. n_tr {
			// Mix tight overlaps (60s..3600s) and wider gaps (up to 48h).
			step_s := if rng.next_in(2) == 0 {
				i64(rng.next_in(3600)) + 60
			} else {
				i64(rng.next_in(172800)) + 60
			}
			cur_t += step_s
			next_off := if rng.next_in(8) == 0 {
				cur_off // zero-delta transition
			} else {
				int(rng.next_in(2879)) - 1439
			}
			f_trs << DstTransition{
				utc_epoch_sec:      cur_t
				old_offset_minutes: cur_off
				new_offset_minutes: next_off
			}
			cur_off = next_off
		}
		after_off := i64(rng.next_in(7200)) - 1800
		after_f := clock.new_timestamp(base_fuzz + after_off, 0, 0, .utc_z, 0, .manual) or {
			errors.destroy_error(err)
			unsafe { f_trs.free() }
			assert false
			return
		}
		for pol in policies {
			mut s_f := parse_cron('5,30,45 0,1,12,13,23 * * *', TimezoneSpec{
				offset_minutes: f_trs[0].old_offset_minutes
				dst_policy:     pol
				transitions:    f_trs
			}) or {
				errors.destroy_error(err)
				unsafe { f_trs.free() }
				assert false
				return
			}
			ok_o, exp_utc, exp_off := oracle_next_after_bruteforce(after_f.unix_seconds(),
				f_trs[0].old_offset_minutes, pol, f_trs, fuzz_spec, 12)
			assert ok_o
			unb := s_f.next_after(after_f) or {
				errors.destroy_error(err)
				s_f.destroy()
				unsafe { f_trs.free() }
				assert false
				return
			}
			assert unb.unix_seconds() == exp_utc
			assert unb.offset_minutes() == exp_off
			// Verify tight candidate sweep never returns a provisional best.
			mut ok_seen := false
			for c_lim in 1 .. 48 {
				if ts := s_f.next_after_bounded(after_f, SearchBudget{
					max_day_probes: 10
					max_candidates: c_lim
				})
				{
					assert ts.unix_seconds() == exp_utc
					assert ts.offset_minutes() == exp_off
					ok_seen = true
				} else {
					assert !ok_seen
					assert errors.code_of(err) == err_limit_exceeded
					errors.destroy_error(err)
				}
			}
			assert ok_seen
			s_f.destroy()
		}
		unsafe { f_trs.free() }
	}
}
