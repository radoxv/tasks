module actors

import collections.slots
import memory
import base.errors
import sync

// DrrConfig configures explicit positive bounds for a DrrDispatcher[M].
pub struct DrrConfig {
pub:
	max_queues int
}

// DrrQueueConfig configures one bounded FIFO mailbox class in a DrrDispatcher[M].
// Every bound is explicit and positive; max_deficit must satisfy max_deficit >= max_cost
// and max_deficit >= quantum so no admitted message can ever starve.
pub struct DrrQueueConfig {
pub:
	class_id    u64
	capacity    int
	quantum     u64
	max_cost    u64
	max_deficit u64
}

// DrrQueueHandle is an opaque generational handle to a registered DRR mailbox.
pub struct DrrQueueHandle {
	dispatcher_id u64
	slot_handle   slots.Handle
	cls_id        u64
}

// is_valid reports whether h holds a non-zero dispatcher ID and generational slot handle.
pub fn (h DrrQueueHandle) is_valid() bool {
	return h.dispatcher_id != 0 && h.slot_handle.is_valid()
}

// class_id returns the caller-supplied class identifier bound to h.
pub fn (h DrrQueueHandle) class_id() u64 {
	return h.cls_id
}

// equals reports whether h and other refer to the same dispatcher queue and generation.
pub fn (h DrrQueueHandle) equals(other DrrQueueHandle) bool {
	return h.dispatcher_id == other.dispatcher_id && h.slot_handle.equals(other.slot_handle)
}

// DrrDelivery[M] represents a single message selected by DrrDispatcher[M].
pub struct DrrDelivery[M] {
pub:
	handle   DrrQueueHandle
	class_id u64
	msg      M
	cost     u64
}

// DrrQueueStats reports per-mailbox counters and current DRR deficit credit.
pub struct DrrQueueStats {
pub:
	class_id      u64
	queued        int
	capacity      int
	quantum       u64
	deficit       u64
	rounds        u64
	enqueued      u64
	dispatched    u64
	served_cost   u64
	rejected_full u64
	active        bool
}

// DrrStats reports aggregate dispatcher counters and closure state.
// Conservation invariant: enqueued == dispatched + (sum of queued across live mailboxes) + dropped.
pub struct DrrStats {
pub:
	queue_count   int
	active_queues int
	enqueued      u64
	dispatched    u64
	dropped       u64
	served_cost   u64
	rejected_full u64
	closed        bool
}

struct DrrItem[M] {
	msg  M
	cost u64
}

struct DrrQueueEntry[M] {
mut:
	live          bool
	handle        DrrQueueHandle
	cfg           DrrQueueConfig
	ring          memory.Buffer[DrrItem[M]]
	head          int
	len           int
	deficit       u64
	rounds        u64
	enqueued      u64
	dispatched    u64
	served_cost   u64
	rejected_full u64
	in_active     bool
	prev_active   int = -1
	next_active   int = -1
}

struct DrrDispatcherState[M] {
mut:
	mtx               &sync.Mutex = unsafe { nil }
	ref_count         u64
	dispatcher_id     u64
	max_queues        int
	slot_map          slots.SlotMap[u8]
	queues            []DrrQueueEntry[M]
	queue_count       int
	active_head       int = -1
	active_count      int
	turn_credited     bool
	total_enqueued    u64
	total_dispatched  u64
	total_dropped     u64
	total_served_cost u64
	total_rejected    u64
	closed            bool
}

// DrrDispatcher[M] is a bounded, zero-hidden-thread Deficit Round Robin (Shreedhar-Varghese)
// multi-mailbox scheduler supporting per-class quanta and variable message costs.
// Ref-counted via clone_handle(); thread-safe across producers and dispatcher; call destroy() idempotently.
pub struct DrrDispatcher[M] {
mut:
	state &DrrDispatcherState[M] = unsafe { nil }
}

fn drr_add_capped(cur u64, add u64, cap u64) u64 {
	if cur >= cap {
		return cap
	}
	room := cap - cur
	if add >= room {
		return cap
	}
	return cur + add
}

fn drr_add_rounds_capped(cur u64, rounds u64, quantum u64, cap u64) u64 {
	if cur >= cap || rounds == 0 || quantum == 0 {
		return if cur > cap { cap } else { cur }
	}
	room := cap - cur
	if quantum >= room || rounds > room / quantum {
		return cap
	}
	return cur + rounds * quantum
}

fn drr_map_slot_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	return match code {
		slots.err_exhausted {
			errors.new_literal(err_limit_exceeded, .limit_exceeded, 'drr dispatcher queue capacity exceeded')
		}
		slots.err_stale_handle {
			errors.new_literal(err_stale_ref, .conflict, 'drr queue handle is stale')
		}
		slots.err_store_mismatch {
			errors.new_literal(err_system_mismatch, .conflict, 'drr queue handle belongs to another dispatcher')
		}
		else {
			errors.new_literal(err_invalid_input, .invalid_input, 'invalid drr queue handle')
		}
	}
}

fn drr_link_active_tail[M](mut st DrrDispatcherState[M], idx int) {
	if st.queues[idx].in_active {
		return
	}
	st.queues[idx].in_active = true
	if st.active_count == 0 || st.active_head < 0 {
		st.queues[idx].prev_active = idx
		st.queues[idx].next_active = idx
		st.active_head = idx
		st.active_count = 1
		st.turn_credited = false
		return
	}
	head := st.active_head
	tail := st.queues[head].prev_active
	st.queues[idx].prev_active = tail
	st.queues[idx].next_active = head
	st.queues[tail].next_active = idx
	st.queues[head].prev_active = idx
	st.active_count++
}

fn drr_unlink_active[M](mut st DrrDispatcherState[M], idx int) {
	if !st.queues[idx].in_active {
		return
	}
	st.queues[idx].in_active = false
	if st.active_count <= 1 {
		st.queues[idx].prev_active = -1
		st.queues[idx].next_active = -1
		st.active_head = -1
		st.active_count = 0
		st.turn_credited = false
		return
	}
	prev_i := st.queues[idx].prev_active
	next_i := st.queues[idx].next_active
	st.queues[prev_i].next_active = next_i
	st.queues[next_i].prev_active = prev_i
	st.queues[idx].prev_active = -1
	st.queues[idx].next_active = -1
	st.active_count--
	if st.active_head == idx {
		st.active_head = next_i
		st.turn_credited = false
	}
}

fn drr_resolve_idx_locked[M](st &DrrDispatcherState[M], h DrrQueueHandle) !int {
	if !h.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid drr queue handle')
	}
	if h.dispatcher_id != st.dispatcher_id {
		return errors.new_literal(err_system_mismatch, .conflict, 'drr queue handle belongs to another dispatcher')
	}
	_ = st.slot_map.get_checked(h.slot_handle) or { return drr_map_slot_err(err) }
	idx := int(h.slot_handle.index())
	if idx < 0 || idx >= st.max_queues || !st.queues[idx].live {
		return errors.new_literal(err_stale_ref, .conflict, 'drr queue handle is stale')
	}
	return idx
}

fn drr_pop_one_locked[M](mut st DrrDispatcherState[M]) (DrrDelivery[M], bool) {
	if st.active_count == 0 || st.active_head < 0 {
		return DrrDelivery[M]{}, false
	}
	mut skipped := 0
	for st.active_count > 0 && st.active_head >= 0 {
		idx := st.active_head
		if !st.turn_credited {
			st.queues[idx].deficit = drr_add_capped(st.queues[idx].deficit, st.queues[idx].cfg.quantum,
				st.queues[idx].cfg.max_deficit)
			st.queues[idx].rounds = drr_add_capped(st.queues[idx].rounds, 1, max_u64)
			st.turn_credited = true
		}
		item := st.queues[idx].ring.at(st.queues[idx].head) or {
			errors.destroy_error(err)
			drr_unlink_active(mut st, idx)
			skipped = 0
			continue
		}
		if item.cost <= st.queues[idx].deficit {
			next_head := st.queues[idx].head + 1
			st.queues[idx].head = if next_head >= st.queues[idx].cfg.capacity {
				0
			} else {
				next_head
			}
			st.queues[idx].len--
			st.queues[idx].deficit -= item.cost
			st.queues[idx].dispatched = drr_add_capped(st.queues[idx].dispatched, 1, max_u64)
			st.queues[idx].served_cost = drr_add_capped(st.queues[idx].served_cost, item.cost,
				max_u64)
			st.total_dispatched = drr_add_capped(st.total_dispatched, 1, max_u64)
			st.total_served_cost = drr_add_capped(st.total_served_cost, item.cost, max_u64)
			deliv := DrrDelivery[M]{
				handle:   st.queues[idx].handle
				class_id: st.queues[idx].cfg.class_id
				msg:      item.msg
				cost:     item.cost
			}
			if st.queues[idx].len == 0 {
				// Shreedhar-Varghese rule: reset deficit when queue drains to idle.
				st.queues[idx].deficit = 0
				drr_unlink_active(mut st, idx)
				st.turn_credited = false
			}
			return deliv, true
		}
		// Head message exceeds remaining deficit; retain credit and rotate to tail.
		st.turn_credited = false
		st.active_head = st.queues[idx].next_active
		skipped++
		if skipped >= st.active_count {
			// Every active queue's head cost exceeds its current deficit; fast-forward
			// by the exact minimum number of full empty rounds in O(active_count).
			mut min_extra := max_u64
			mut cur_i := st.active_head
			for _ in 0 .. st.active_count {
				head_it := st.queues[cur_i].ring.at(st.queues[cur_i].head) or {
					errors.destroy_error(err)
					cur_i = st.queues[cur_i].next_active
					continue
				}
				if head_it.cost > st.queues[cur_i].deficit {
					need := head_it.cost - st.queues[cur_i].deficit
					q_step := st.queues[cur_i].cfg.quantum
					rem_r := (need - 1) / q_step + 1
					if rem_r < min_extra {
						min_extra = rem_r
					}
				} else {
					min_extra = 1
				}
				cur_i = st.queues[cur_i].next_active
			}
			if min_extra > 1 && min_extra < max_u64 {
				bulk := min_extra - 1
				mut ci := st.active_head
				for _ in 0 .. st.active_count {
					st.queues[ci].deficit = drr_add_rounds_capped(st.queues[ci].deficit,
						bulk, st.queues[ci].cfg.quantum, st.queues[ci].cfg.max_deficit)
					st.queues[ci].rounds = drr_add_capped(st.queues[ci].rounds, bulk,
						max_u64)
					ci = st.queues[ci].next_active
				}
			}
			skipped = 0
		}
	}
	return DrrDelivery[M]{}, false
}

// new_drr_dispatcher constructs a bounded Deficit Round Robin dispatcher without spawning threads.
pub fn new_drr_dispatcher[M](cfg DrrConfig) !DrrDispatcher[M] {
	if cfg.max_queues < 1 || i64(cfg.max_queues) > i64(max_i32) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'drr max_queues must be positive')
	}
	if !memory.check_array_metadata_cap(cfg.max_queues, u64(sizeof(DrrQueueEntry[M]))) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'drr max_queues exceeds array metadata capacity')
	}
	did := next_actor_id()!
	mut sm := slots.new_slot_map[u8](slots.SlotMapConfig{
		capacity:       cfg.max_queues
		max_generation: max_u32
		wrap_policy:    .retire_slot
	}) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'drr slot map allocation failed')
	}
	st := &DrrDispatcherState[M]{
		mtx:           sync.new_mutex()
		ref_count:     1
		dispatcher_id: did
		max_queues:    cfg.max_queues
		slot_map:      sm
		queues:        []DrrQueueEntry[M]{len: cfg.max_queues, cap: cfg.max_queues}
	}
	return DrrDispatcher[M]{
		state: st
	}
}

// clone_handle returns an independent ref-counted handle sharing the same DRR dispatcher state.
pub fn (d &DrrDispatcher[M]) clone_handle() !DrrDispatcher[M] {
	if d.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized drr dispatcher')
	}
	mut st := unsafe { &DrrDispatcherState[M](d.state) }
	st.mtx.lock()
	st.ref_count++
	st.mtx.unlock()
	return DrrDispatcher[M]{
		state: st
	}
}

// add_queue registers a bounded mailbox class with explicit quantum, max_cost, and max_deficit.
pub fn (mut d DrrDispatcher[M]) add_queue(cfg DrrQueueConfig) !DrrQueueHandle {
	if d.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized drr dispatcher')
	}
	if cfg.capacity < 1 || cfg.quantum == 0 || cfg.max_cost == 0
		|| cfg.max_deficit < cfg.max_cost || cfg.max_deficit < cfg.quantum {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid drr queue config')
	}
	mut st := d.state
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if st.closed {
		return errors.new_literal(err_closed, .closed, 'drr dispatcher is closed')
	}
	mut ring := memory.buffer[DrrItem[M]](cfg.capacity) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'drr queue buffer allocation failed')
	}
	sh := st.slot_map.insert(1) or {
		ring.destroy()
		return drr_map_slot_err(err)
	}
	idx := int(sh.index())
	qh := DrrQueueHandle{
		dispatcher_id: st.dispatcher_id
		slot_handle:   sh
		cls_id:        cfg.class_id
	}
	st.queues[idx] = DrrQueueEntry[M]{
		live:   true
		handle: qh
		cfg:    cfg
		ring:   ring
	}
	st.queue_count++
	return qh
}

// remove_queue removes a registered mailbox, releases its ring buffer, records any
// remaining queued items in DrrStats.dropped (payload domain M is externally owned/POD
// under -gc none), and retires its handle generation.
pub fn (mut d DrrDispatcher[M]) remove_queue(mut h DrrQueueHandle) ! {
	if d.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized drr dispatcher')
	}
	mut st := d.state
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	idx := drr_resolve_idx_locked(st, h)!
	_ = st.slot_map.remove(h.slot_handle) or { return drr_map_slot_err(err) }
	if st.queues[idx].len > 0 {
		st.total_dropped = drr_add_capped(st.total_dropped, u64(st.queues[idx].len), max_u64)
	}
	drr_unlink_active(mut st, idx)
	st.queues[idx].ring.destroy()
	st.queues[idx] = DrrQueueEntry[M]{}
	st.queue_count--
	h = DrrQueueHandle{}
}

// try_enqueue appends (msg, cost) to the FIFO mailbox identified by h without blocking.
// Returns false and increments rejected_full without enqueueing when the target mailbox is at capacity.
// Rejects cost == 0 or cost > max_cost fail-closed without mutating state.
pub fn (mut d DrrDispatcher[M]) try_enqueue(h DrrQueueHandle, msg M, cost u64) !bool {
	if d.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized drr dispatcher')
	}
	if cost == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'drr message cost must be >= 1')
	}
	mut st := d.state
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	if st.closed {
		return errors.new_literal(err_closed, .closed, 'drr dispatcher is closed')
	}
	idx := drr_resolve_idx_locked(st, h)!
	if cost > st.queues[idx].cfg.max_cost {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'drr message cost exceeds queue max_cost')
	}
	if st.queues[idx].len >= st.queues[idx].cfg.capacity {
		st.queues[idx].rejected_full = drr_add_capped(st.queues[idx].rejected_full, 1,
			max_u64)
		st.total_rejected = drr_add_capped(st.total_rejected, 1, max_u64)
		return false
	}
	tail := (st.queues[idx].head + st.queues[idx].len) % st.queues[idx].cfg.capacity
	st.queues[idx].ring.set(tail, DrrItem[M]{
		msg:  msg
		cost: cost
	}) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_input, .invalid_input, 'drr queue ring write failed')
	}
	was_empty := st.queues[idx].len == 0
	st.queues[idx].len++
	st.queues[idx].enqueued = drr_add_capped(st.queues[idx].enqueued, 1, max_u64)
	st.total_enqueued = drr_add_capped(st.total_enqueued, 1, max_u64)
	if was_empty {
		st.queues[idx].deficit = 0
		drr_link_active_tail(mut st, idx)
	}
	return true
}

// try_dispatch selects and dequeues the next message according to Deficit Round Robin.
// Returns (zero, false) when all mailboxes are empty. Already-queued messages remain drainable after close().
pub fn (mut d DrrDispatcher[M]) try_dispatch() !(DrrDelivery[M], bool) {
	if d.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized drr dispatcher')
	}
	mut st := d.state
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	return drr_pop_one_locked(mut st)
}

// dispatch_into dequeues up to out.len messages in exact DRR order into out[0..n], returning n.
// Fails closed on uninitialized dispatcher or empty out slice.
pub fn (mut d DrrDispatcher[M]) dispatch_into(mut out []DrrDelivery[M]) !int {
	if d.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized drr dispatcher')
	}
	if out.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'output delivery buffer must be non-empty')
	}
	mut st := d.state
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	mut n := 0
	for n < out.len {
		deliv, ok := drr_pop_one_locked(mut st)
		if !ok {
			break
		}
		out[n] = deliv
		n++
	}
	return n
}

// close monotonically closes admission to d; already-queued messages may still be drained via try_dispatch/dispatch_into.
pub fn (mut d DrrDispatcher[M]) close() {
	if d.state == unsafe { nil } {
		return
	}
	mut st := d.state
	st.mtx.lock()
	st.closed = true
	st.mtx.unlock()
}

// is_closed reports whether d is closed or uninitialized.
pub fn (d &DrrDispatcher[M]) is_closed() bool {
	if d.state == unsafe { nil } {
		return true
	}
	mut st := unsafe { &DrrDispatcherState[M](d.state) }
	st.mtx.lock()
	c := st.closed
	st.mtx.unlock()
	return c
}

// queue_stats returns a point-in-time snapshot of counters and deficit for mailbox h.
pub fn (d &DrrDispatcher[M]) queue_stats(h DrrQueueHandle) !DrrQueueStats {
	if d.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized drr dispatcher')
	}
	mut st := unsafe { &DrrDispatcherState[M](d.state) }
	st.mtx.lock()
	defer {
		st.mtx.unlock()
	}
	idx := drr_resolve_idx_locked(st, h)!
	q := st.queues[idx]
	return DrrQueueStats{
		class_id:      q.cfg.class_id
		queued:        q.len
		capacity:      q.cfg.capacity
		quantum:       q.cfg.quantum
		deficit:       q.deficit
		rounds:        q.rounds
		enqueued:      q.enqueued
		dispatched:    q.dispatched
		served_cost:   q.served_cost
		rejected_full: q.rejected_full
		active:        q.in_active
	}
}

// stats returns aggregate counters and state for d.
pub fn (d &DrrDispatcher[M]) stats() DrrStats {
	if d.state == unsafe { nil } {
		return DrrStats{}
	}
	mut st := unsafe { &DrrDispatcherState[M](d.state) }
	st.mtx.lock()
	out := DrrStats{
		queue_count:   st.queue_count
		active_queues: st.active_count
		enqueued:      st.total_enqueued
		dispatched:    st.total_dispatched
		dropped:       st.total_dropped
		served_cost:   st.total_served_cost
		rejected_full: st.total_rejected
		closed:        st.closed
	}
	st.mtx.unlock()
	return out
}

// destroy releases this handle reference; when the last handle drops it frees all mailbox rings and state idempotently.
pub fn (mut d DrrDispatcher[M]) destroy() {
	if d.state == unsafe { nil } {
		return
	}
	mut st := d.state
	d.state = unsafe { nil }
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
	for i := 0; i < st.queues.len; i++ {
		if st.queues[i].live {
			if st.queues[i].len > 0 {
				st.total_dropped = drr_add_capped(st.total_dropped, u64(st.queues[i].len),
					max_u64)
			}
			st.queues[i].ring.destroy()
			st.queues[i].live = false
		}
	}
	st.slot_map.destroy()
	st.mtx.destroy()
	unsafe {
		st.queues.free()
		free(st.mtx)
		free(st)
	}
}
