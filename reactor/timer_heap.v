module reactor

import collections.slots
import memory

struct TimerNode {
	due_ns u64
	seq    u64
	handle slots.Handle
}

struct TimerIndex {
	position   int // One-based; zero means not queued.
	generation u32
}

struct TimerHeap {
mut:
	nodes       memory.Buffer[TimerNode]
	index       memory.Buffer[TimerIndex]
	len         int
	node_visits u64
	index_reads u64
}

fn (mut h TimerHeap) init(capacity int) ! {
	h.nodes = memory.buffer[TimerNode](capacity)!
	h.index = memory.buffer[TimerIndex](capacity)!
}

fn (mut h TimerHeap) destroy() {
	h.nodes.destroy()
	h.index.destroy()
	h.len = 0
}

fn (mut h TimerHeap) node(i int) TimerNode {
	$if test {
		h.node_visits++
	}
	return h.nodes.at(i) or { panic(err) }
}

fn (mut h TimerHeap) slot_index(i int) TimerIndex {
	$if test {
		h.index_reads++
	}
	return h.index.at(i) or { panic(err) }
}

fn (mut h TimerHeap) put(i int, node TimerNode) {
	h.nodes.set(i, node) or { panic(err) }
	h.index.set(int(node.handle.index()), TimerIndex{
		position:   i + 1
		generation: node.handle.generation()
	}) or { panic(err) }
}

fn (a TimerNode) precedes(b TimerNode) bool {
	return a.due_ns < b.due_ns || (a.due_ns == b.due_ns && a.seq < b.seq)
}

fn (mut h TimerHeap) first() ?TimerNode {
	if h.len == 0 {
		return none
	}
	return h.node(0)
}

fn (mut h TimerHeap) push(node TimerNode) {
	i := h.len
	h.len++
	h.sift_up(i, node)
}

fn (mut h TimerHeap) sift_up(start int, node TimerNode) {
	mut i := start
	for i > 0 {
		p := (i - 1) / 2
		parent := h.node(p)
		if !node.precedes(parent) {
			break
		}
		h.put(i, parent)
		i = p
	}
	h.put(i, node)
}

fn (mut h TimerHeap) sift_down(start int, node TimerNode) {
	mut i := start
	for i < h.len / 2 {
		mut child := i * 2 + 1
		mut next := h.node(child)
		if child + 1 < h.len {
			right := h.node(child + 1)
			if right.precedes(next) {
				child++
				next = right
			}
		}
		if !next.precedes(node) {
			break
		}
		h.put(i, next)
		i = child
	}
	h.put(i, node)
}

fn (mut h TimerHeap) remove(handle slots.Handle) {
	slot := int(handle.index())
	i := h.slot_index(slot).position - 1
	h.index.set(slot, TimerIndex{ generation: handle.generation() }) or { panic(err) }
	h.len--
	last := h.node(h.len)
	h.nodes.set(h.len, TimerNode{}) or { panic(err) }
	if i == h.len {
		return
	}

	if i > 0 && last.precedes(h.node((i - 1) / 2)) {
		h.sift_up(i, last)
	} else {
		h.sift_down(i, last)
	}
}
