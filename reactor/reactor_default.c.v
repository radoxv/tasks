module reactor

import sync
import sync.stdatomic
import time

struct PlatformBackend {
mut:
	wake_sem      &sync.Semaphore = unsafe { nil }
	wake_pending  u64
	wake_syscalls u64
}

fn platform_capabilities() BackendCapabilities {
	return BackendCapabilities{
		backend:             .portable
		native_fd_readiness: false
		native_wakeup_fd:    false
		native_io_uring:     false
	}
}

fn platform_init(mut pb PlatformBackend) int {
	pb.wake_sem = sync.new_semaphore()
	stdatomic.store_u64(&pb.wake_pending, 0)
	stdatomic.store_u64(&pb.wake_syscalls, 0)
	return 0
}

fn platform_destroy(mut pb PlatformBackend) {
	if pb.wake_sem != unsafe { nil } {
		pb.wake_sem.destroy()
		unsafe { free(pb.wake_sem) }
		pb.wake_sem = unsafe { nil }
	}
}

fn platform_register_fd(mut pb PlatformBackend, fd int, interest Interest, cookie u64) int {
	_ = pb
	_ = fd
	_ = interest
	_ = cookie
	return -2
}

fn platform_modify_fd(mut pb PlatformBackend, fd int, interest Interest, cookie u64) int {
	_ = pb
	_ = fd
	_ = interest
	_ = cookie
	return -2
}

fn platform_deregister_fd(mut pb PlatformBackend, fd int) int {
	_ = pb
	_ = fd
	return -2
}

fn platform_is_wake_notified(pb &PlatformBackend) bool {
	return stdatomic.load_u64(&pb.wake_pending) == 1
}

// Must be called while holding st.wake_mtx.
// Posts the semaphore token BEFORE publishing wake_pending = 1.
fn platform_wake(mut pb PlatformBackend) int {
	if stdatomic.load_u64(&pb.wake_pending) == 1 {
		return 0
	}
	if pb.wake_sem != unsafe { nil } {
		pb.wake_sem.post()
		stdatomic.add_u64(&pb.wake_syscalls, 1)
	}
	stdatomic.store_u64(&pb.wake_pending, 1)
	return 0
}

fn platform_wake_force(mut pb PlatformBackend) int {
	if pb.wake_sem != unsafe { nil } {
		pb.wake_sem.post()
		stdatomic.add_u64(&pb.wake_syscalls, 1)
	}
	stdatomic.store_u64(&pb.wake_pending, 1)
	return 0
}

// Must be called while holding st.wake_mtx.
fn platform_drain_wake(mut pb PlatformBackend) {
	if pb.wake_sem != unsafe { nil } {
		for pb.wake_sem.try_wait() {
		}
	}
	stdatomic.store_u64(&pb.wake_pending, 0)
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
	_ = max_events
	if stdatomic.load_u64(&pb.wake_pending) == 1 {
		return 1
	}
	if pb.wake_sem == unsafe { nil } {
		return 0
	}
	if timeout_ms <= 0 {
		return if pb.wake_sem.try_wait() { 1 } else { 0 }
	}
	start_ns := time.sys_mono_now()
	total_ns := i64(timeout_ms) * 1_000_000
	for {
		if stdatomic.load_u64(&pb.wake_pending) == 1 {
			return 1
		}
		elapsed_ns := time.sys_mono_now() - start_ns
		if elapsed_ns >= total_ns {
			break
		}
		rem_ns := total_ns - elapsed_ns
		if pb.wake_sem.timed_wait(time.Duration(rem_ns)) {
			return 1
		}
	}
	return if stdatomic.load_u64(&pb.wake_pending) == 1 { 1 } else { 0 }
}

fn platform_event_at(pb &PlatformBackend, idx int) RawPollEvent {
	_ = pb
	_ = idx
	return RawPollEvent{
		is_wake: true
	}
}
