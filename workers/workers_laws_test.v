module workers

import base.context as bctx
import base.errors
import sync.stdatomic

struct LcgRng {
mut:
	state u64
}

fn (mut r LcgRng) next_u32() u32 {
	r.state = r.state * 6364136223846793005 + 1442695040888963407
	return u32(r.state >> 32)
}

fn law_transform(mut _ bctx.Context, x int, _ voidptr) !int {
	return x * 3 - 7
}

fn law_inc_work(mut _ bctx.Context, user_data voidptr) ! {
	mut cnt := unsafe { &u64(user_data) }
	stdatomic.add_u64(cnt, 1)
}

fn law_fail_work(mut _ bctx.Context, _ voidptr) ! {
	return errors.new_literal(91500, .internal, 'law fail')
}

fn test_law_partition_disjointness_and_exact_coverage() {
	seed := u64(0x9e3779b97f4a7c15)
	mut rng := LcgRng{
		state: seed
	}
	for trial := 0; trial < 40; trial++ {
		total_len := int(rng.next_u32() % 200)
		chunk_size := int(rng.next_u32() % 25) + 1
		needed := if total_len == 0 { 0 } else { (total_len - 1) / chunk_size + 1 }
		mut parts := []Partition{len: needed + 1, cap: needed + 1}
		n := compute_partitions_into(total_len, chunk_size, mut parts) or {
			errors.destroy_error(err)
			assert false, 'seed=${seed} trial=${trial}'
			unsafe { parts.free() }
			return
		}
		assert n == needed
		mut covered := []int{len: total_len, cap: total_len}
		mut sum_len := 0
		for i := 0; i < n; i++ {
			assert parts[i].index == i
			if i == 0 {
				assert parts[i].start == 0
			} else {
				assert parts[i].start == parts[i - 1].end
			}
			len_i := parts[i].end - parts[i].start
			assert len_i > 0 && len_i <= chunk_size
			sum_len += len_i
			for j := parts[i].start; j < parts[i].end; j++ {
				covered[j]++
			}
		}
		if n > 0 {
			assert parts[n - 1].end == total_len
		}
		assert sum_len == total_len
		for j := 0; j < total_len; j++ {
			assert covered[j] == 1
		}
		unsafe {
			parts.free()
			covered.free()
		}
	}
}

fn test_law_map_into_order_preserving_refinement() {
	seed := u64(0x517cc1b727220a95)
	mut rng := LcgRng{
		state: seed
	}
	worker_counts := [1, 2, 4]
	chunk_sizes := [1, 3, 7]
	defer {
		unsafe {
			worker_counts.free()
			chunk_sizes.free()
		}
	}
	for wc in worker_counts {
		mut p := new_pool(PoolConfig{
			worker_count:   wc
			queue_capacity: 16
			max_callbacks:  4
			max_children:   4
		}) or {
			errors.destroy_error(err)
			assert false
			return
		}
		p.start() or {
			errors.destroy_error(err)
			p.destroy()
			assert false
			return
		}
		mut ctx := bctx.background()
		for cs in chunk_sizes {
			n := int(rng.next_u32() % 64) + 1
			mut inp := []int{len: n, cap: n}
			mut out := []int{len: n, cap: n}
			mut oracle := []int{len: n, cap: n}
			for i := 0; i < n; i++ {
				v := int(rng.next_u32() % 1000) - 500
				inp[i] = v
				oracle[i] = v * 3 - 7
			}
			map_into[int, int](mut p, mut ctx, BatchOptions{
				chunk_size:    cs
				error_policy:  .fail_fast
				max_callbacks: 4
				max_children:  4
			}, inp, mut out, law_transform, unsafe { nil }) or {
				errors.destroy_error(err)
				unsafe {
					inp.free()
					out.free()
					oracle.free()
				}
				p.destroy()
				assert false
				return
			}
			assert out == oracle
			unsafe {
				inp.free()
				out.free()
				oracle.free()
			}
		}
		p.stop(.drain) or {
			errors.destroy_error(err)
			assert false
		}
		p.destroy()
	}
}

fn test_law_shutdown_conservation() {
	seed := u64(0xdeadbeefcafebabe)
	mut rng := LcgRng{
		state: seed
	}
	for trial := 0; trial < 8; trial++ {
		n_jobs := int(rng.next_u32() % 20) + 1
		use_cancel := (trial % 2) == 1
		mut p := unsafe { &Pool(voidptr(vcalloc(int(sizeof(Pool))))) }
		unsafe {
			*p = new_pool(PoolConfig{
				worker_count:   2
				queue_capacity: 32
				max_callbacks:  4
				max_children:   4
			}) or {
				errors.destroy_error(err)
				free(p)
				assert false
				return
			}
		}
		p.start() or {
			errors.destroy_error(err)
			p.destroy()
			unsafe { free(p) }
			assert false
			return
		}
		mut ran := unsafe { &u64(voidptr(vcalloc(int(sizeof(u64))))) }
		mut k := u64(0)
		mut kf := u64(0)
		for i := 0; i < n_jobs; i++ {
			if (i % 5) == 0 {
				pushed := p.try_submit(law_fail_work, unsafe { nil }) or {
					errors.destroy_error(err)
					false
				}
				if pushed {
					k++
					kf++
				}
			} else {
				pushed := p.try_submit(law_inc_work, voidptr(ran)) or {
					errors.destroy_error(err)
					false
				}
				if pushed {
					k++
				}
			}
		}
		mode := if use_cancel { ShutdownMode.cancel_now } else { ShutdownMode.drain }
		p.stop(mode) or {
			errors.destroy_error(err)
			p.destroy()
			unsafe {
				free(ran)
				free(p)
			}
			assert false
			return
		}
		st := p.stats()
		assert st.submitted == k
		if !use_cancel {
			assert st.completed + st.failed == st.submitted
			assert st.failed == kf
			assert stdatomic.load_u64(ran) == k - kf
			assert st.discarded == 0
		} else {
			assert st.completed + st.failed + st.discarded == st.submitted
		}
		p.destroy()
		unsafe {
			free(ran)
			free(p)
		}
	}
}
