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
			max_jobs:    32
			wheel_slots: 8
			tick_ns:     10
			max_catchup: 4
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

	mut actual_log := unsafe { &WheelLog(vcalloc(int(sizeof(WheelLog)))) }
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
				errors.destroy_error(err)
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
					errors.destroy_error(err)
					assert false
					return
				}
				assert out == .canceled
				model[idx].alive = false
			}
		} else {
			adv := rng.next_in(80) + 1
			mc.advance(i64(adv)) or {
				errors.destroy_error(err)
				assert false
				return
			}
			now_ns += adv
			before_len := actual_log.tags.len
			rep := sch.tick(mut bg) or {
				errors.destroy_error(err)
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
	id1 := sch.after(10, law_noop_cb, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert sch.cancel(id1) or {
		errors.destroy_error(err)
		CancelOutcome.unset
	} == .canceled
	assert sch.cancel(id1) or {
		errors.destroy_error(err)
		CancelOutcome.unset
	} == .already_canceled

	// Reuse the single slot for gen 2 -> id1 becomes .stale!
	id2 := sch.after(10, law_noop_cb, unsafe { nil }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert sch.cancel(id1) or {
		errors.destroy_error(err)
		CancelOutcome.unset
	} == .stale

	mc.advance(15) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut bg := bctx.background()
	_ := sch.tick(mut bg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert sch.cancel(id2) or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	first_hit := sch.next_after(before) or {
		errors.destroy_error(err)
		assert false
		return
	}
	first_str := first_hit.format_rfc3339() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert first_str == '2026-10-25T02:15:00+02:00'
	unsafe {
		first_str.free()
	}

	// After first occurrence (e.g. at 00:20Z = 02:20+02:00): must NOT fire on second 02:15+01:00; must advance to 2027!
	after_first := clock.parse('2026-10-25T00:20:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	second_hit := sch.next_after(after_first) or {
		errors.destroy_error(err)
		assert false
		return
	}
	second_str := second_hit.format_rfc3339() or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	mut cur := clock.parse('2026-06-01T00:00:00Z') or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut allowed_doms := [15]
	mut allowed_dows := [1]
	for _ in 0 .. 12 {
		got := sch_or.next_after(cur) or {
			errors.destroy_error(err)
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
		errors.destroy_error(err)
		assert false
		return
	}
	fall_utc := clock.parse('2026-10-25T01:00:00Z') or {
		errors.destroy_error(err)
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
		errors.destroy_error(err)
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
		errors.destroy_error(err)
		sch.destroy()
		assert false
		return
	}
	for _ in 0 .. 15 {
		nxt := sch.next_after(cur_sp) or {
			errors.destroy_error(err)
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
		errors.destroy_error(err)
		sch.destroy()
		assert false
		return
	}
	mut saw_jump := false
	for _ in 0 .. 15 {
		nxt := sch.next_after(cur_fb) or {
			errors.destroy_error(err)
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
