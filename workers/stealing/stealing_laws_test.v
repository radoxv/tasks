module stealing

import base.context as bctx
import base.errors
import sync.stdatomic
import time

struct LcgRng {
mut:
	state u64
}

fn (mut r LcgRng) next_u32() u32 {
	r.state = r.state * 6364136223846793005 + 1442695040888963407
	return u32(r.state >> 32)
}

struct ConsThiefArg {
mut:
	stealer   WorkStealer[int]
	done_flag &u64 = unsafe { nil }
	seen      &u64 = unsafe { nil }
	max_n     int
}

fn cons_thief_worker(arg_in &ConsThiefArg) {
	mut arg := unsafe { &ConsThiefArg(arg_in) }
	for {
		if tok := arg.stealer.steal() {
			if tok >= 0 && tok < arg.max_n {
				stdatomic.add_u64(unsafe { &arg.seen[tok] }, 1)
			}
			continue
		}
		if stdatomic.load_u64(arg.done_flag) == 1 && arg.stealer.len() == 0 {
			break
		}
		time.sleep(100 * time.microsecond)
	}
}

struct FibNode {
	n     int
	sched Scheduler
	res   &int = unsafe { nil }
}

fn seq_fib(n int) int {
	if n <= 1 {
		return n
	}
	return seq_fib(n - 1) + seq_fib(n - 2)
}

fn par_fib_task(mut local WorkerLocal, mut ctx bctx.Context, user_data voidptr) ! {
	mut node := unsafe { &FibNode(user_data) }
	if node.n <= 2 {
		unsafe {
			*node.res = seq_fib(node.n)
		}
		return
	}
	mut jg := node.sched.new_join_group(mut ctx, JoinGroupConfig{
		max_tasks:     2
		error_policy:  .fail_fast
		max_callbacks: 4
		max_children:  4
	})!
	defer {
		jg.destroy()
	}
	mut r1 := 0
	mut r2 := 0
	mut left := FibNode{
		n:     node.n - 1
		sched: node.sched
		res:   &r1
	}
	mut right := FibNode{
		n:     node.n - 2
		sched: node.sched
		res:   &r2
	}
	jg.fork_local(mut local, par_fib_task, voidptr(&left))!
	jg.fork_local(mut local, par_fib_task, voidptr(&right))!
	jg.wait(mut ctx)!
	unsafe {
		*node.res = r1 + r2
	}
}

fn test_law_single_threaded_deque_refinement() {
	seed := u64(0x123456789abcdef0)
	mut rng := LcgRng{
		state: seed
	}
	caps := [2, 4, 8, 16]
	defer {
		unsafe { caps.free() }
	}
	for cap in caps {
		mut dq := unsafe { &WorkDeque[int](voidptr(vcalloc(int(sizeof(WorkDeque[int]))))) }
		unsafe {
			*dq = new_work_deque[int](WorkDequeConfig{
				capacity:     cap
				max_stealers: 2
			}) or {
				errors.destroy_error(err)
				free(dq)
				assert false, 'seed=${seed}'
				return
			}
		}
		mut model := []int{cap: 120}
		mut head := 0
		for step := 0; step < 120; step++ {
			op := rng.next_u32() % 3
			active_len := model.len - head
			if op == 0 {
				val := int(rng.next_u32() % 10000)
				pushed := dq.try_push_bottom(val) or {
					errors.destroy_error(err)
					assert false
					false
				}
				if active_len < cap {
					assert pushed
					model << val
				} else {
					assert !pushed
				}
			} else if op == 1 {
				got := dq.pop_bottom()
				if active_len == 0 {
					assert got == none
				} else {
					expected := model.pop()
					if g := got {
						assert g == expected
					} else {
						assert false
					}
				}
			} else {
				got := dq.steal()
				if active_len == 0 {
					assert got == none
				} else {
					expected := model[head]
					head++
					if g := got {
						assert g == expected
					} else {
						assert false
					}
				}
			}
			assert dq.len() == model.len - head
		}
		unsafe { model.free() }
		dq.destroy()
		unsafe { free(dq) }
	}
}

fn test_law_multithreaded_chase_lev_conservation() {
	n_tokens := 120
	mut dq := unsafe { &WorkDeque[int](voidptr(vcalloc(int(sizeof(WorkDeque[int]))))) }
	unsafe {
		*dq = new_work_deque[int](WorkDequeConfig{
			capacity:     16
			max_stealers: 3
		}) or {
			errors.destroy_error(err)
			free(dq)
			assert false
			return
		}
	}
	defer {
		dq.destroy()
		unsafe { free(dq) }
	}
	mut seen := []u64{len: n_tokens, cap: n_tokens}
	defer {
		unsafe { seen.free() }
	}
	mut done_flag := unsafe { &u64(voidptr(vcalloc(int(sizeof(u64))))) }
	defer {
		unsafe { free(done_flag) }
	}

	mut thieves := []thread{cap: 3}
	mut args := []ConsThiefArg{cap: 3}
	for _ in 0 .. 3 {
		st := dq.clone_stealer() or {
			errors.destroy_error(err)
			assert false
			return
		}
		args << ConsThiefArg{
			stealer:   st
			done_flag: done_flag
			seen:      seen.data
			max_n:     n_tokens
		}
	}
	for i in 0 .. 3 {
		thieves << spawn cons_thief_worker(unsafe { &args[i] })
	}

	for i := 0; i < n_tokens; i++ {
		for {
			pushed := dq.try_push_bottom(i) or {
				errors.destroy_error(err)
				false
			}
			if pushed {
				break
			}
			if p := dq.pop_bottom() {
				stdatomic.add_u64(unsafe { &seen[p] }, 1)
			}
		}
		if (i % 4) == 0 {
			if p := dq.pop_bottom() {
				stdatomic.add_u64(unsafe { &seen[p] }, 1)
			}
		}
	}
	for {
		if p := dq.pop_bottom() {
			stdatomic.add_u64(unsafe { &seen[p] }, 1)
		} else {
			break
		}
	}
	stdatomic.store_u64(done_flag, 1)
	for i in 0 .. 3 {
		thieves[i].wait()
		args[i].stealer.destroy()
	}
	unsafe {
		thieves.free()
		args.free()
	}
	for i := 0; i < n_tokens; i++ {
		assert stdatomic.load_u64(unsafe { &seen[i] }) == 1
	}
}

fn test_law_fork_join_completeness_and_helping_wait() {
	for wc in [1, 3] {
		mut s := new_scheduler(SchedulerConfig{
			worker_count:          wc
			deque_capacity:        8
			global_queue_capacity: 32
			max_callbacks:         8
			max_children:          8
		}) or {
			errors.destroy_error(err)
			assert false
			return
		}
		s.start() or {
			errors.destroy_error(err)
			s.destroy()
			assert false
			return
		}
		mut ctx := bctx.background()
		mut jg := s.new_join_group(mut ctx, JoinGroupConfig{
			max_tasks:     4
			error_policy:  .fail_fast
			max_callbacks: 4
			max_children:  4
		}) or {
			errors.destroy_error(err)
			s.destroy()
			assert false
			return
		}
		mut res := 0
		mut root := FibNode{
			n:     8
			sched: s
			res:   &res
		}
		jg.fork(par_fib_task, voidptr(&root)) or {
			errors.destroy_error(err)
			jg.destroy()
			s.destroy()
			assert false
			return
		}
		jg.wait(mut ctx) or {
			errors.destroy_error(err)
			jg.destroy()
			s.destroy()
			assert false
			return
		}
		assert res == seq_fib(8)
		jg.destroy()
		s.stop(.drain) or {
			errors.destroy_error(err)
			assert false
		}
		s.destroy()
	}
}
