module reactor

import time

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#include <errno.h>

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

fn C.epoll_create1(flags int) int
fn C.epoll_ctl(epfd int, op int, fd int, event &C.epoll_event) int
fn C.epoll_wait(epfd int, events &C.epoll_event, maxevents int, timeout int) int
fn C.eventfd(initval u32, flags int) int
fn C.read(fd int, buf voidptr, count uint) int
fn C.write(fd int, buf voidptr, count uint) int
fn C.close(fd int) int

const wake_cookie = u64(0xffff_ffff) << 32
const max_epoll_batch = 64

struct PlatformBackend {
mut:
	epfd       int            = -1
	evfd       int            = -1
	events_buf &C.epoll_event = unsafe { nil }
	events_cap int
}

fn platform_capabilities() BackendCapabilities {
	return BackendCapabilities{
		backend:             .epoll
		native_fd_readiness: true
		native_wakeup_fd:    true
		native_io_uring:     false
	}
}

fn platform_init(mut pb PlatformBackend) int {
	ep := C.epoll_create1(C.EPOLL_CLOEXEC)
	if ep < 0 {
		return -1
	}
	ev := C.eventfd(0, C.EFD_NONBLOCK | C.EFD_CLOEXEC)
	if ev < 0 {
		C.close(ep)
		return -1
	}
	mut e := C.epoll_event{
		events: u32(C.EPOLLIN)
	}
	e.data.u64 = wake_cookie
	if C.epoll_ctl(ep, C.EPOLL_CTL_ADD, ev, &e) < 0 {
		C.close(ev)
		C.close(ep)
		return -1
	}
	buf := unsafe { &C.epoll_event(malloc_noscan(max_epoll_batch * int(sizeof(C.epoll_event)))) }
	if buf == unsafe { nil } {
		C.close(ev)
		C.close(ep)
		return -1
	}
	pb.epfd = ep
	pb.evfd = ev
	pb.events_buf = buf
	pb.events_cap = max_epoll_batch
	return 0
}

fn platform_destroy(mut pb PlatformBackend) {
	if pb.evfd >= 0 {
		C.close(pb.evfd)
		pb.evfd = -1
	}
	if pb.epfd >= 0 {
		C.close(pb.epfd)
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
	return C.epoll_ctl(pb.epfd, C.EPOLL_CTL_ADD, fd, &e)
}

fn platform_modify_fd(mut pb PlatformBackend, fd int, interest Interest, cookie u64) int {
	mut e := C.epoll_event{
		events: interest_to_epoll_mask(interest)
	}
	e.data.u64 = cookie
	return C.epoll_ctl(pb.epfd, C.EPOLL_CTL_MOD, fd, &e)
}

fn platform_deregister_fd(mut pb PlatformBackend, fd int) int {
	if C.epoll_ctl(pb.epfd, C.EPOLL_CTL_DEL, fd, unsafe { nil }) < 0 {
		err_no := C.errno
		if err_no == C.ENOENT || err_no == C.EBADF {
			return 0
		}
		return -1
	}
	return 0
}

fn platform_wake(mut pb PlatformBackend) int {
	if pb.evfd < 0 {
		return -1
	}
	mut val := u64(1)
	for {
		n := C.write(pb.evfd, &val, uint(sizeof(u64)))
		if n == int(sizeof(u64)) {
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

fn platform_drain_wake(pb &PlatformBackend) {
	if pb.evfd < 0 {
		return
	}
	mut val := u64(0)
	for {
		n := C.read(pb.evfd, &val, uint(sizeof(u64)))
		if n <= 0 {
			err_no := C.errno
			if err_no == C.EINTR {
				continue
			}
			break
		}
	}
}

struct RawPollEvent {
	cookie     u64
	is_wake    bool
	readable   bool
	writable   bool
	hangup     bool
	error_flag bool
}

fn platform_epoll_wait(mut pb PlatformBackend, timeout_ms int, max_events int) int {
	n_req := if max_events > pb.events_cap { pb.events_cap } else { max_events }
	if n_req <= 0 {
		return 0
	}
	mut rem_ms := timeout_ms
	start_ns := if timeout_ms > 0 { time.sys_mono_now() } else { i64(0) }
	for {
		n := C.epoll_wait(pb.epfd, pb.events_buf, n_req, rem_ms)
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
		cookie:     cookie
		is_wake:    false
		readable:   (ev.events & u32(C.EPOLLIN)) != 0
		writable:   (ev.events & u32(C.EPOLLOUT)) != 0
		hangup:     (ev.events & (u32(C.EPOLLHUP) | u32(C.EPOLLRDHUP))) != 0
		error_flag: (ev.events & u32(C.EPOLLERR)) != 0
	}
}
