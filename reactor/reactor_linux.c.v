module reactor

import sync.stdatomic
import time

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>

@[typedef]
union C.epoll_data_t {
mut:
	ptr voidptr
	fd  i32
	u32 u32
	u64 u64
}

struct C.epoll_event {
mut:
	events u32
	data   C.epoll_data_t
}

fn C.epoll_create1(flags i32) i32
fn C.epoll_ctl(epfd i32, op i32, fd i32, event &C.epoll_event) i32
fn C.epoll_wait(epfd i32, events &C.epoll_event, maxevents i32, timeout i32) i32
fn C.eventfd(initval u32, flags i32) i32
fn C.read(fd i32, buf voidptr, count uint) int
fn C.write(fd i32, buf voidptr, count uint) int
fn C.close(fd i32) i32

const wake_cookie = u64(0xffff_ffff) << 32

struct PlatformBackend {
mut:
	epfd          int            = -1
	evfd          int            = -1
	events_buf    &C.epoll_event = unsafe { nil }
	events_cap    int
	wake_notified u64
	wake_syscalls u64
}

fn platform_capabilities() BackendCapabilities {
	return BackendCapabilities{
		backend:             .epoll
		native_fd_readiness: true
		native_wakeup_fd:    true
		native_io_uring:     false
	}
}

fn platform_poll_capacity_valid(max_regs int) bool {
	// Linux rejects maxevents larger than INT_MAX / sizeof(struct epoll_event).
	return max_regs < max_i32 / int(sizeof(C.epoll_event))
}

fn platform_init(mut pb PlatformBackend, max_regs int) int {
	events_cap := max_regs + 1 // One kernel entry per registration, plus eventfd.
	ep := int(C.epoll_create1(i32(C.EPOLL_CLOEXEC)))
	if ep < 0 {
		return -1
	}
	ev := int(C.eventfd(0, i32(C.EFD_NONBLOCK | C.EFD_CLOEXEC)))
	if ev < 0 {
		C.close(i32(ep))
		return -1
	}
	mut e := C.epoll_event{
		events: u32(C.EPOLLIN)
	}
	e.data.u64 = wake_cookie
	if C.epoll_ctl(i32(ep), i32(C.EPOLL_CTL_ADD), i32(ev), &e) < 0 {
		C.close(i32(ev))
		C.close(i32(ep))
		return -1
	}
	buf := unsafe { &C.epoll_event(malloc_noscan(events_cap * int(sizeof(C.epoll_event)))) }
	if buf == unsafe { nil } {
		C.close(i32(ev))
		C.close(i32(ep))
		return -1
	}
	pb.epfd = ep
	pb.evfd = ev
	pb.events_buf = buf
	pb.events_cap = events_cap
	stdatomic.store_u64(&pb.wake_notified, 0)
	stdatomic.store_u64(&pb.wake_syscalls, 0)
	return 0
}

fn platform_destroy(mut pb PlatformBackend) {
	if pb.evfd >= 0 {
		C.close(i32(pb.evfd))
		pb.evfd = -1
	}
	if pb.epfd >= 0 {
		C.close(i32(pb.epfd))
		pb.epfd = -1
	}
	if pb.events_buf != unsafe { nil } {
		unsafe { free(pb.events_buf) }
		pb.events_buf = unsafe { nil }
	}
	pb.events_cap = 0
}

fn interest_to_epoll_mask(interest Interest) u32 {
	mut mask := u32(C.EPOLLRDHUP)
	if interest.readable {
		mask |= u32(C.EPOLLIN)
	}
	if interest.writable {
		mask |= u32(C.EPOLLOUT)
	}
	return mask
}

fn platform_register_fd(mut pb PlatformBackend, fd int, interest Interest, cookie u64) int {
	mut e := C.epoll_event{
		events: interest_to_epoll_mask(interest)
	}
	e.data.u64 = cookie
	return int(C.epoll_ctl(i32(pb.epfd), i32(C.EPOLL_CTL_ADD), i32(fd), &e))
}

fn platform_modify_fd(mut pb PlatformBackend, fd int, interest Interest, cookie u64) int {
	mut e := C.epoll_event{
		events: interest_to_epoll_mask(interest)
	}
	e.data.u64 = cookie
	return int(C.epoll_ctl(i32(pb.epfd), i32(C.EPOLL_CTL_MOD), i32(fd), &e))
}

fn platform_deregister_fd(mut pb PlatformBackend, fd int) int {
	if C.epoll_ctl(i32(pb.epfd), i32(C.EPOLL_CTL_DEL), i32(fd), unsafe { nil }) < 0 {
		err_no := C.errno
		if err_no == C.ENOENT {
			return 0
		}
		if err_no == C.EBADF && C.fcntl(i32(pb.epfd), i32(C.F_GETFD)) >= 0
			&& C.fcntl(i32(fd), i32(C.F_GETFD)) < 0 && C.errno == C.EBADF {
			// The watched descriptor is already closed, not the backend.
			return 0
		}
		return -1
	}
	return 0
}

fn platform_is_wake_notified(pb &PlatformBackend) bool {
	return stdatomic.load_u64(&pb.wake_notified) == 1
}

fn platform_write_evfd(mut pb PlatformBackend) int {
	if pb.evfd < 0 {
		return -1
	}
	mut val := u64(1)
	for {
		n := C.write(i32(pb.evfd), &val, uint(sizeof(u64)))
		if n == int(sizeof(u64)) {
			stdatomic.add_u64(&pb.wake_syscalls, 1)
			return 0
		}
		err_no := C.errno
		if err_no == C.EINTR {
			continue
		}
		if err_no == C.EAGAIN || err_no == C.EWOULDBLOCK {
			return 0
		}
		return -1
	}
	return 0
}

// Must be called while holding st.wake_mtx.
// Publishes wake_notified = 1 only AFTER the kernel eventfd token is committed,
// so wake_notified == 1 strictly implies a live readable token in evfd.
fn platform_wake(mut pb PlatformBackend) int {
	if pb.evfd < 0 {
		return -1
	}
	if stdatomic.load_u64(&pb.wake_notified) == 1 {
		return 0
	}
	rc := platform_write_evfd(mut pb)
	if rc < 0 {
		return rc
	}
	stdatomic.store_u64(&pb.wake_notified, 1)
	return 0
}

// Must be called while holding st.wake_mtx.
fn platform_wake_force(mut pb PlatformBackend) int {
	if pb.evfd < 0 {
		return -1
	}
	rc := platform_write_evfd(mut pb)
	if rc == 0 {
		stdatomic.store_u64(&pb.wake_notified, 1)
	}
	return rc
}

// Must be called while holding st.wake_mtx.
fn platform_drain_wake(mut pb PlatformBackend) {
	if pb.evfd < 0 {
		stdatomic.store_u64(&pb.wake_notified, 0)
		return
	}
	mut val := u64(0)
	for {
		n := C.read(i32(pb.evfd), &val, uint(sizeof(u64)))
		if n <= 0 {
			err_no := C.errno
			if err_no == C.EINTR {
				continue
			}
			break
		}
	}
	stdatomic.store_u64(&pb.wake_notified, 0)
}

fn platform_epoll_wait(mut pb PlatformBackend, timeout_ms int, max_events int) int {
	n_req := if max_events > pb.events_cap { pb.events_cap } else { max_events }
	if n_req <= 0 {
		return 0
	}
	mut rem_ms := timeout_ms
	start_ns := if timeout_ms > 0 { time.sys_mono_now() } else { i64(0) }
	for {
		n := int(C.epoll_wait(i32(pb.epfd), pb.events_buf, i32(n_req), i32(rem_ms)))
		if n >= 0 {
			return n
		}
		if C.errno == C.EINTR {
			if timeout_ms > 0 {
				elapsed_ms := (time.sys_mono_now() - start_ns) / 1_000_000
				if elapsed_ms >= i64(timeout_ms) {
					return 0
				}
				rem_ms = timeout_ms - int(elapsed_ms)
			}
			continue
		}
		return -1
	}
	return 0
}

fn platform_event_at(pb &PlatformBackend, idx int) RawPollEvent {
	ev := unsafe { pb.events_buf[idx] }
	cookie := unsafe { ev.data.u64 }
	if cookie == wake_cookie {
		return RawPollEvent{
			cookie:  wake_cookie
			is_wake: true
		}
	}
	return RawPollEvent{
		cookie:      cookie
		readable:    (ev.events & u32(C.EPOLLIN)) != 0
		writable:    (ev.events & u32(C.EPOLLOUT)) != 0
		read_hangup: (ev.events & u32(C.EPOLLRDHUP)) != 0
		hangup:      (ev.events & u32(C.EPOLLHUP)) != 0
		error_flag:  (ev.events & u32(C.EPOLLERR)) != 0
	}
}
