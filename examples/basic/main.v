module main

import base.clock as bclock
import base.context as bctx
import base.errors
import sync.stdatomic
import tasks
import tasks.actors
import tasks.byteio
import tasks.reactor
import tasks.resilience
import tasks.schedule
import tasks.workers
import tasks.workers.stealing
import time

struct TourCounter {
mut:
	value u64
}

fn core_work(mut ctx bctx.Context, user_data voidptr) ! {
	_ = ctx
	mut c := unsafe { &TourCounter(user_data) }
	stdatomic.add_u64(&c.value, 10)
}

fn double_map(mut ctx bctx.Context, x int, _ voidptr) !int {
	_ = ctx
	return x * 2
}

fn steal_work(mut local stealing.WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	_ = local
	_ = ctx
	mut c := unsafe { &TourCounter(user_data) }
	stdatomic.add_u64(&c.value, 5)
}

struct DemoActorState {
mut:
	total int
}

fn actor_add(mut ctx bctx.Context, mut state DemoActorState, msg int) ! {
	_ = ctx
	state.total += msg
}

fn sched_fire(mut ctx bctx.Context, user_data voidptr) ! {
	_ = ctx
	mut c := unsafe { &TourCounter(user_data) }
	stdatomic.add_u64(&c.value, 1)
}

fn demo_core(mut root bctx.Context) ! {
	mut scope := tasks.new_scope_with_timeout(mut root, 5 * time.second, tasks.ScopeConfig{
		max_callbacks: 8
		max_children:  8
	})!
	defer {
		scope.destroy()
	}
	mut group := scope.new_group(tasks.GroupConfig{
		max_tasks:       4
		max_concurrency: 2
		max_errors:      4
		error_policy:    .fail_fast
		max_callbacks:   8
		max_children:    8
	})!
	defer {
		group.destroy()
	}
	mut cctx := TourCounter{}
	for _ in 0 .. 4 {
		_ = group.spawn(core_work, voidptr(&cctx))!
	}
	rep := group.wait(mut root)!
	msg := '[tasks] succeeded=${rep.succeeded} sum=${stdatomic.load_u64(&cctx.value)}'
	println(msg)
	unsafe { msg.free() }
}

fn demo_workers(mut root bctx.Context) ! {
	mut pool := workers.new_pool(workers.PoolConfig{
		worker_count:   2
		queue_capacity: 8
		max_callbacks:  8
		max_children:   8
	})!
	defer {
		pool.destroy()
	}
	pool.start()!
	input := [1, 2, 3, 4]
	defer {
		unsafe { input.free() }
	}
	mut output := []int{len: 4, cap: 4}
	defer {
		unsafe { output.free() }
	}
	workers.map_into[int, int](mut pool, mut root, workers.BatchOptions{
		chunk_size:    2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	}, input, mut output, double_map, unsafe { nil })!
	pool.stop(.drain)!
	st := pool.stats()
	msg := '[tasks.workers] completed=${st.completed} mapped=[${output[0]}, ${output[1]}, ${output[2]}, ${output[3]}]'
	println(msg)
	unsafe { msg.free() }
}

fn demo_stealing_deque() {
	mut dq_box := &stealing.WorkDeque[int]{}
	dq_tmp := stealing.new_work_deque[int](stealing.WorkDequeConfig{
		capacity:     4
		max_stealers: 1
	}) or {
		errors.destroy_error(err)
		unsafe { free(dq_box) }
		exit(1)
	}
	unsafe {
		*dq_box = dq_tmp
	}
	mut stealer_box := &stealing.WorkStealer[int]{}
	stealer_tmp := dq_box.clone_stealer() or {
		errors.destroy_error(err)
		dq_box.destroy()
		unsafe {
			free(dq_box)
			free(stealer_box)
		}
		exit(1)
	}
	unsafe {
		*stealer_box = stealer_tmp
	}
	_ = dq_box.try_push_bottom(10) or {
		errors.destroy_error(err)
		stealer_box.destroy()
		dq_box.destroy()
		unsafe {
			free(stealer_box)
			free(dq_box)
		}
		exit(1)
	}
	_ = dq_box.try_push_bottom(20) or {
		errors.destroy_error(err)
		stealer_box.destroy()
		dq_box.destroy()
		unsafe {
			free(stealer_box)
			free(dq_box)
		}
		exit(1)
	}
	mut stolen := 0
	if v := stealer_box.steal() {
		stolen = v
	}
	mut popped := 0
	if v := dq_box.pop_bottom() {
		popped = v
	}
	stealer_box.destroy()
	dq_box.destroy()
	unsafe {
		free(stealer_box)
		free(dq_box)
	}
	if stolen == 10 && popped == 20 {
		println('[tasks.workers.stealing] deque stolen=10 popped=20')
	}
}

fn demo_stealing_scheduler(mut root bctx.Context, mut counter TourCounter) ! {
	mut sched := stealing.new_scheduler(stealing.SchedulerConfig{
		worker_count:          2
		deque_capacity:        8
		global_queue_capacity: 16
		max_callbacks:         8
		max_children:          8
	})!
	defer {
		sched.destroy()
	}
	sched.start()!
	mut jg := sched.new_join_group(mut root, stealing.JoinGroupConfig{
		max_tasks:     4
		error_policy:  .fail_fast
		max_callbacks: 8
		max_children:  8
	})!
	defer {
		jg.destroy()
	}
	for _ in 0 .. 3 {
		jg.fork(steal_work, voidptr(&counter))!
	}
	jg.wait(mut root)!
	sched.stop(.drain)!
	msg := '[tasks.workers.stealing] join_sum=${stdatomic.load_u64(&counter.value)}'
	println(msg)
	unsafe { msg.free() }
}

fn demo_stealing(mut root bctx.Context) ! {
	demo_stealing_deque()
	mut counter := TourCounter{}
	demo_stealing_scheduler(mut root, mut counter)!
}

fn demo_byteio(mut root bctx.Context) ! {
	mut pipe := byteio.new_byte_pipe(byteio.BytePipeConfig{
		capacity: 64
	})!
	defer {
		pipe.destroy()
	}
	payload := 'alpha\nbeta\n'.bytes()
	defer {
		unsafe { payload.free() }
	}
	_ = pipe.write_ctx(mut root, payload)!
	pipe.close_write()

	mut lr := byteio.new_line_reader(byteio.LineReaderConfig{
		buf_size:       32
		max_line_bytes: 32
	})!
	defer {
		lr.destroy()
	}
	mut buf := []u8{len: 32, cap: 32}
	defer {
		unsafe { buf.free() }
	}
	r1 := lr.read_line_into(mut root, mut pipe, mut buf)!
	r2 := lr.read_line_into(mut root, mut pipe, mut buf)!
	msg := '[tasks.byteio] line1_len=${r1.len} line2_len=${r2.len}'
	println(msg)
	unsafe { msg.free() }
}

fn demo_reactor() ! {
	wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
	mut mc := bclock.new_manual_clock(wall, 0)!
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source()!
	mut mctx := bctx.background_with_clock(src)!
	mut rx := reactor.new_reactor(reactor.ReactorConfig{
		max_registrations: 4
		max_timers:        4
		max_completions:   4
		poll_step:         5 * time.millisecond
		clock:             src
	})!
	defer {
		rx.destroy()
	}
	_ = rx.after(10_000_000, 101)!
	rx.wake()!
	mut evs := []reactor.Event{len: 4, cap: 4}
	defer {
		unsafe { evs.free() }
	}
	n1 := rx.wait_into(mut mctx, mut evs)!
	mc.advance(10 * time.millisecond)!
	n2 := rx.wait_into(mut mctx, mut evs)!
	msg := '[tasks.reactor] wake_events=${n1} timer_events=${n2} token=${evs[0].token}'
	println(msg)
	unsafe { msg.free() }
}

fn demo_actors(mut root bctx.Context) ! {
	mut actor := actors.new_actor[DemoActorState, int](actors.ActorConfig{
		mailbox_capacity: 8
		max_callbacks:    4
		max_children:     4
		on_handler_error: .continue_running
	}, DemoActorState{}, actor_add)!
	defer {
		actor.destroy()
	}
	actor.start()!
	mut aref := actor.actor_ref()!
	defer {
		aref.destroy()
	}
	aref.send(mut root, 10)!
	aref.send(mut root, 25)!
	actor.stop(.drain)!
	snap := actor.state_copy()!

	wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
	mut mc := bclock.new_manual_clock(wall, 0)!
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source()!
	mut sup := actors.new_supervisor(actors.SupervisorConfig{
		max_children: 2
		max_restarts: 2
		window_ns:    1_000_000_000
		strategy:     .one_for_one
		clock:        src
	})!
	defer {
		sup.destroy()
	}
	ch := sup.add_child(actors.ChildSpec{
		id:      1
		restart: .on_failure
	})!
	dec := sup.evaluate_failure(ch)!
	msg := '[tasks.actors] actor_state=${snap.total} supervisor_restarted=${dec == .restarted_one}'
	println(msg)
	unsafe { msg.free() }
}

fn demo_schedule() ! {
	wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual)!
	mut mc := bclock.new_manual_clock(wall, 0)!
	defer {
		mc.destroy()
	}
	src := mc.monotonic_source()!
	mut mctx := bctx.background_with_clock(src)!
	mut ws := schedule.new_wheel_scheduler(schedule.WheelSchedulerConfig{
		max_jobs:    4
		wheel_slots: 16
		tick_ns:     1_000_000
		max_catchup: 2
		clock:       src
	})!
	defer {
		ws.destroy()
	}
	mut fired := TourCounter{}
	_ = ws.after(5_000_000, sched_fire, voidptr(&fired))!
	mc.advance(5 * time.millisecond)!
	rep := ws.tick(mut mctx)!

	tz := schedule.TimezoneSpec{
		offset_minutes: 0
		dst_policy:     .fixed_offset
	}
	mut cron := schedule.parse_cron('0 9 * * 1-5', tz)!
	defer {
		cron.destroy()
	}
	next_ts := cron.next_after_bounded(wall, schedule.SearchBudget{
		max_day_probes: 7
		max_candidates: 1
	})!
	ts_str := next_ts.format_rfc3339()!
	defer {
		unsafe { ts_str.free() }
	}
	msg := '[tasks.schedule] fired=${rep.fired} next_cron=${ts_str}'
	println(msg)
	unsafe { msg.free() }
}

fn demo_resilience_limiter(src bctx.MonotonicClockRef) bool {
	mut lim_box := &resilience.Limiter{}
	lim_tmp := resilience.new_limiter(resilience.LimiterConfig{
		rate_per_sec: 10
		burst:        2
		clock:        src
		poll_step:    time.millisecond
	}) or {
		unsafe { err.free() }
		unsafe { free(lim_box) }
		return false
	}
	unsafe {
		*lim_box = lim_tmp
	}
	ok := lim_box.try_acquire(2) or {
		unsafe { err.free() }
		lim_box.destroy()
		unsafe { free(lim_box) }
		return false
	}
	lim_box.destroy()
	unsafe { free(lim_box) }
	return ok
}

fn demo_resilience_bulkhead(mut root bctx.Context) !bool {
	mut bh := resilience.new_bulkhead(resilience.BulkheadConfig{
		max_concurrent: 1
		max_waiters:    1
		max_callbacks:  4
	})!
	defer {
		bh.destroy()
	}
	mut permit := bh.acquire(mut root)!
	defer {
		permit.release()
	}
	return permit.is_active()
}

fn demo_resilience(mut root bctx.Context) {
	wall := bclock.new_timestamp(0, 0, 0, .utc_z, 0, .manual) or {
		errors.destroy_error(err)
		exit(1)
	}
	mut mc_box := &bclock.ManualClock{}
	mc_tmp := bclock.new_manual_clock(wall, 0) or {
		errors.destroy_error(err)
		unsafe { free(mc_box) }
		exit(1)
	}
	unsafe {
		*mc_box = mc_tmp
	}
	src := mc_box.monotonic_source() or {
		errors.destroy_error(err)
		mc_box.destroy()
		unsafe { free(mc_box) }
		exit(1)
	}
	mut br_box := &resilience.Breaker{}
	br_tmp := resilience.new_breaker(resilience.BreakerConfig{
		failure_threshold:    1
		success_threshold:    1
		open_duration_ns:     10_000_000
		half_open_max_probes: 1
		probe_timeout_ns:     50_000_000
		clock:                src
	}) or {
		errors.destroy_error(err)
		mc_box.destroy()
		unsafe {
			free(br_box)
			free(mc_box)
		}
		exit(1)
	}
	unsafe {
		*br_box = br_tmp
	}
	mut p1 := br_box.allow() or {
		errors.destroy_error(err)
		br_box.destroy()
		mc_box.destroy()
		unsafe {
			free(br_box)
			free(mc_box)
		}
		exit(1)
	}
	br_box.record_failure(mut p1) or {
		errors.destroy_error(err)
		br_box.destroy()
		mc_box.destroy()
		unsafe {
			free(br_box)
			free(mc_box)
		}
		exit(1)
	}
	mc_box.advance(10 * time.millisecond) or {
		errors.destroy_error(err)
		br_box.destroy()
		mc_box.destroy()
		unsafe {
			free(br_box)
			free(mc_box)
		}
		exit(1)
	}
	mut p2 := br_box.allow() or {
		errors.destroy_error(err)
		br_box.destroy()
		mc_box.destroy()
		unsafe {
			free(br_box)
			free(mc_box)
		}
		exit(1)
	}
	br_box.record_success(mut p2) or {
		errors.destroy_error(err)
		br_box.destroy()
		mc_box.destroy()
		unsafe {
			free(br_box)
			free(mc_box)
		}
		exit(1)
	}
	br_closed := br_box.state() == .closed
	br_box.destroy()
	unsafe { free(br_box) }
	acquired := demo_resilience_limiter(src)
	bh_active := demo_resilience_bulkhead(mut root) or {
		errors.destroy_error(err)
		mc_box.destroy()
		unsafe { free(mc_box) }
		exit(1)
	}
	mc_box.destroy()
	unsafe { free(mc_box) }
	if br_closed && acquired && bh_active {
		println('[tasks.resilience] breaker_closed=true limiter_ok=true bulkhead_active=true')
	}
}

fn run_tour() ! {
	mut root := bctx.background()
	demo_core(mut root)!
	demo_workers(mut root)!
	demo_stealing(mut root)!
	demo_byteio(mut root)!
	demo_reactor()!
	demo_actors(mut root)!
	demo_schedule()!
	demo_resilience(mut root)
}

fn main() {
	run_tour() or {
		errors.destroy_error(err)
		exit(1)
	}
}
