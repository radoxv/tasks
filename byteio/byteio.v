// Module byteio provides native-first, zero-boxing byte I/O utilities, bounded
// LineReader / ByteWriter buffers, BoundedReader, and a thread-safe ref-counted
// BytePipe with cooperative Context cancellation and explicit half-close.
module byteio

import base.errors
import base.context as bctx
import base.resources
import memory
import io
import sync
import time

pub const err_invalid_config = 30301
pub const err_uninitialized = 30302
pub const err_closed = 30303
pub const err_canceled = 30304
pub const err_deadline_exceeded = 30305
pub const err_unexpected_eof = 30306
pub const err_short_write = 30307
pub const err_limit_exceeded = 30308
pub const err_line_too_long = 30309
pub const err_buffer_too_small = 30310
pub const err_invalid_context = 30311
pub const err_invalid_input = 30312
pub const err_zero_progress = 30313
pub const err_context_callbacks_full = 30314

pub type ReadFn = fn (voidptr, mut []u8) !int

pub type WriteFn = fn (voidptr, []u8) !int

pub struct TransferProgress {
pub mut:
	bytes_read    u64
	bytes_written u64
}

pub struct CopyOptions {
pub:
	buf_size  int
	max_bytes resources.Limit
}

pub struct CopyResult {
pub:
	bytes_copied u64
	reached_eof  bool
}

pub struct LineReaderConfig {
pub:
	buf_size       int
	max_line_bytes int
}

pub struct LineResult {
pub:
	len         int
	has_newline bool
	eof         bool
}

pub struct ByteWriterConfig {
pub:
	buf_size int
}

pub struct BytePipeConfig {
pub:
	capacity     int
	zero_on_read bool
}

fn map_ctx_err(code int) IError {
	if code == bctx.err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'byteio operation canceled')
	}
	if code == bctx.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'byteio operation deadline exceeded')
	}
	if code == bctx.err_limit_exceeded {
		return errors.new_literal(err_context_callbacks_full, .limit_exceeded, 'context callback capacity exceeded')
	}
	return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
}

// is_eof reports whether err represents io.Eof.
pub fn is_eof(err IError) bool {
	return err is io.Eof
}

// ReaderRef is a zero-boxing dynamic reader adapter safe under -gc none.
pub struct ReaderRef {
	read_fn   ReadFn = unsafe { nil }
	user_data voidptr
}

// new_reader_ref constructs a ReaderRef from a non-nil ReadFn and borrowed user_data.
pub fn new_reader_ref(read_fn ReadFn, user_data voidptr) !ReaderRef {
	if read_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil read callback')
	}
	return ReaderRef{
		read_fn:   read_fn
		user_data: user_data
	}
}

// read invokes the underlying read callback into buf.
pub fn (r &ReaderRef) read(mut buf []u8) !int {
	if r.read_fn == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized reader ref')
	}
	n := r.read_fn(r.user_data, mut buf)!
	if n < 0 || n > buf.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'reader returned out-of-bounds count')
	}
	return n
}

// WriterRef is a zero-boxing dynamic writer adapter safe under -gc none.
pub struct WriterRef {
	write_fn  WriteFn = unsafe { nil }
	user_data voidptr
}

// new_writer_ref constructs a WriterRef from a non-nil WriteFn and borrowed user_data.
pub fn new_writer_ref(write_fn WriteFn, user_data voidptr) !WriterRef {
	if write_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_input, .invalid_input, 'nil write callback')
	}
	return WriterRef{
		write_fn:  write_fn
		user_data: user_data
	}
}

// write invokes the underlying write callback from buf.
pub fn (w &WriterRef) write(buf []u8) !int {
	if w.write_fn == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized writer ref')
	}
	n := w.write_fn(w.user_data, buf)!
	if n < 0 || n > buf.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'writer returned out-of-bounds count')
	}
	return n
}

fn check_ctx(ctx &bctx.Context) ! {
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		return map_ctx_err(code)
	}
}

// read_exact_ctx reads exactly dst.len bytes from r, checking ctx before every read call.
// If progress != nil, records exact bytes_read even on error.
pub fn read_exact_ctx[R](mut ctx bctx.Context, mut r R, mut dst []u8, mut progress &TransferProgress) !int {
	check_ctx(&ctx)!
	mut off := 0
	for off < dst.len {
		check_ctx(&ctx)!
		n := r.read(mut dst[off..]) or {
			if is_eof(err) {
				errors.destroy_error(err)
				return errors.new_literal(err_unexpected_eof, .corrupt, 'unexpected eof before filling buffer')
			}
			return err
		}
		if n < 0 || n > dst.len - off {
			return errors.new_literal(err_invalid_input, .invalid_input, 'reader returned out-of-bounds count')
		}
		if n == 0 {
			return errors.new_literal(err_zero_progress, .internal, 'reader returned zero bytes without eof')
		}
		off += n
		if progress != unsafe { nil } {
			progress.bytes_read += u64(n)
		}
	}
	return off
}

// write_all_ctx writes all bytes of src to w, checking ctx before every write call.
// If progress != nil, records exact bytes_written even on error.
pub fn write_all_ctx[W](mut ctx bctx.Context, mut w W, src []u8, mut progress &TransferProgress) !int {
	check_ctx(&ctx)!
	mut off := 0
	for off < src.len {
		check_ctx(&ctx)!
		n := w.write(src[off..])!
		if n < 0 || n > src.len - off {
			return errors.new_literal(err_invalid_input, .invalid_input, 'writer returned out-of-bounds count')
		}
		if n == 0 {
			return errors.new_literal(err_short_write, .internal, 'writer made zero progress')
		}
		off += n
		if progress != unsafe { nil } {
			progress.bytes_written += u64(n)
		}
	}
	return off
}

// copy_bounded_ctx copies from src to dst up to opts.max_bytes using opts.buf_size chunks.
// Rejects .unset max_bytes or non-positive buf_size; never writes past finite max_bytes.
pub fn copy_bounded_ctx[R, W](mut ctx bctx.Context, mut dst W, mut src R, opts CopyOptions, mut progress &TransferProgress) !CopyResult {
	check_ctx(&ctx)!
	if opts.buf_size <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'copy buf_size must be positive')
	}
	opts.max_bytes.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid copy max_bytes limit')
	}
	mut buf := []u8{len: opts.buf_size}
	defer {
		unsafe { buf.free() }
	}
	mut total_copied := u64(0)
	is_finite := opts.max_bytes.kind() == .finite
	limit_val := opts.max_bytes.value()

	for {
		check_ctx(&ctx)!
		mut to_read := opts.buf_size
		if is_finite {
			rem := limit_val - total_copied
			if rem == 0 {
				probe_n := src.read(mut buf[..1]) or {
					if is_eof(err) {
						errors.destroy_error(err)
						return CopyResult{
							bytes_copied: total_copied
							reached_eof:  true
						}
					}
					return err
				}
				if probe_n < 0 || probe_n > 1 {
					return errors.new_literal(err_invalid_input, .invalid_input, 'reader returned out-of-bounds count')
				}
				if probe_n == 0 {
					return errors.new_literal(err_zero_progress, .internal, 'reader returned zero bytes without eof')
				}
				if progress != unsafe { nil } {
					progress.bytes_read += u64(probe_n)
				}
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'copy max_bytes exceeded')
			}
			if rem < u64(to_read) {
				to_read = int(rem)
			}
		}
		n := src.read(mut buf[..to_read]) or {
			if is_eof(err) {
				errors.destroy_error(err)
				return CopyResult{
					bytes_copied: total_copied
					reached_eof:  true
				}
			}
			return err
		}
		if n < 0 || n > to_read {
			return errors.new_literal(err_invalid_input, .invalid_input, 'reader returned out-of-bounds count')
		}
		if n == 0 {
			return errors.new_literal(err_zero_progress, .internal, 'reader returned zero bytes without eof')
		}
		if progress != unsafe { nil } {
			progress.bytes_read += u64(n)
		}
		written := write_all_ctx(mut ctx, mut dst, buf[..n], mut progress)!
		total_copied += u64(written)
	}
	return CopyResult{
		bytes_copied: total_copied
		reached_eof:  true
	}
}

// LineReader is a single-owner bounded buffered reader enforcing max_line_bytes.
// Bind to one logical source between reset() calls; call destroy() under -gc none.
pub struct LineReader {
mut:
	buf            []u8
	head           int
	tail           int
	max_line_bytes int
	eof_reached    bool
	initialized    bool
}

// new_line_reader constructs a LineReader from an explicit LineReaderConfig.
pub fn new_line_reader(cfg LineReaderConfig) !LineReader {
	if cfg.buf_size <= 0 || cfg.max_line_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'line reader bounds must be positive')
	}
	if !memory.check_array_metadata_cap(cfg.buf_size, 1) || cfg.max_line_bytes >= max_int - 64
		|| !memory.check_array_metadata_cap(cfg.max_line_bytes + 1, 1) {
		return errors.new_literal(err_invalid_config, .invalid_input, 'line reader bounds overflow')
	}
	alloc_len := if cfg.buf_size > cfg.max_line_bytes + 1 {
		cfg.buf_size
	} else {
		cfg.max_line_bytes + 1
	}
	return LineReader{
		buf:            []u8{len: alloc_len}
		max_line_bytes: cfg.max_line_bytes
		initialized:    true
	}
}

// read_from reads up to dst.len bytes from buffered data or r.
pub fn (mut lr LineReader) read_from[R](mut ctx bctx.Context, mut r R, mut dst []u8) !int {
	if !lr.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized line reader')
	}
	check_ctx(&ctx)!
	if dst.len == 0 {
		return 0
	}
	if lr.tail > lr.head {
		avail := lr.tail - lr.head
		n := if dst.len < avail { dst.len } else { avail }
		for i := 0; i < n; i++ {
			dst[i] = lr.buf[lr.head + i]
		}
		lr.head += n
		if lr.head == lr.tail {
			lr.head = 0
			lr.tail = 0
		}
		return n
	}
	if lr.eof_reached {
		return io.Eof{}
	}
	n := r.read(mut dst)!
	if n < 0 || n > dst.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'reader returned out-of-bounds count')
	}
	if n == 0 {
		return errors.new_literal(err_zero_progress, .internal, 'reader returned zero bytes without eof')
	}
	return n
}

// read_line_into reads the next LF-delimited line (including '\n' when present) into dst.
// Enforces max_line_bytes strictly and never allocates an unbounded line buffer.
// Preserves both dst and lr's buffered state if an error (e.g., err_buffer_too_small) is returned.
pub fn (mut lr LineReader) read_line_into[R](mut ctx bctx.Context, mut r R, mut dst []u8) !LineResult {
	if !lr.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized line reader')
	}
	check_ctx(&ctx)!
	mut scanned := lr.head

	for {
		for scanned < lr.tail {
			if lr.buf[scanned] == `\n` {
				line_len := scanned - lr.head + 1
				if line_len > lr.max_line_bytes {
					return errors.new_literal(err_line_too_long, .limit_exceeded, 'line exceeded max_line_bytes')
				}
				if line_len > dst.len {
					return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for line')
				}
				for i := 0; i < line_len; i++ {
					dst[i] = lr.buf[lr.head + i]
				}
				lr.head += line_len
				if lr.head == lr.tail {
					lr.head = 0
					lr.tail = 0
				}
				return LineResult{
					len:         line_len
					has_newline: true
					eof:         false
				}
			}
			scanned++
		}

		unread := lr.tail - lr.head
		if unread > lr.max_line_bytes {
			return errors.new_literal(err_line_too_long, .limit_exceeded, 'line exceeded max_line_bytes')
		}

		if lr.eof_reached {
			if unread > dst.len {
				return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for line')
			}
			for i := 0; i < unread; i++ {
				dst[i] = lr.buf[lr.head + i]
			}
			lr.head = 0
			lr.tail = 0
			return LineResult{
				len:         unread
				has_newline: false
				eof:         true
			}
		}

		if lr.head > 0 {
			for i := 0; i < unread; i++ {
				lr.buf[i] = lr.buf[lr.head + i]
			}
			lr.head = 0
			lr.tail = unread
			scanned = unread
		}

		check_ctx(&ctx)!
		n := r.read(mut lr.buf[lr.tail..]) or {
			if is_eof(err) {
				errors.destroy_error(err)
				lr.eof_reached = true
				if unread > dst.len {
					return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for line')
				}
				for i := 0; i < unread; i++ {
					dst[i] = lr.buf[lr.head + i]
				}
				lr.head = 0
				lr.tail = 0
				return LineResult{
					len:         unread
					has_newline: false
					eof:         true
				}
			}
			return err
		}
		avail_space := lr.buf.len - lr.tail
		if n < 0 || n > avail_space {
			return errors.new_literal(err_invalid_input, .invalid_input, 'reader returned out-of-bounds count')
		}
		if n == 0 {
			return errors.new_literal(err_zero_progress, .internal, 'reader returned zero bytes without eof')
		}
		lr.tail += n
	}
	return LineResult{
		len:         0
		has_newline: false
		eof:         true
	}
}

// buffered returns the number of unread buffered bytes in lr.
pub fn (lr &LineReader) buffered() int {
	if !lr.initialized || lr.tail <= lr.head {
		return 0
	}
	return lr.tail - lr.head
}

// cap returns the internal buffer capacity of lr.
pub fn (lr &LineReader) cap() int {
	return if lr.initialized { lr.buf.len } else { 0 }
}

// reset clears buffered state so lr can be bound to a new logical source.
pub fn (mut lr LineReader) reset() {
	if !lr.initialized {
		return
	}
	lr.head = 0
	lr.tail = 0
	lr.eof_reached = false
}

// destroy frees lr's internal buffer idempotently.
pub fn (mut lr LineReader) destroy() {
	if !lr.initialized {
		return
	}
	if lr.buf.cap > 0 {
		unsafe { lr.buf.free() }
	}
	lr.head = 0
	lr.tail = 0
	lr.max_line_bytes = 0
	lr.eof_reached = false
	lr.initialized = false
}

// ByteWriter is a single-owner bounded buffered writer with static generic dispatch.
// Bind to one logical sink between reset() calls; call destroy() under -gc none.
pub struct ByteWriter {
mut:
	buf         []u8
	pos         int
	initialized bool
}

// new_byte_writer constructs a ByteWriter from an explicit ByteWriterConfig.
pub fn new_byte_writer(cfg ByteWriterConfig) !ByteWriter {
	if cfg.buf_size <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'byte writer buf_size must be positive')
	}
	return ByteWriter{
		buf:         []u8{len: cfg.buf_size}
		initialized: true
	}
}

// write_to buffers src or flushes directly to w without interface boxing.
pub fn (mut bw ByteWriter) write_to[W](mut ctx bctx.Context, mut w W, src []u8) !int {
	if !bw.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized byte writer')
	}
	check_ctx(&ctx)!
	if src.len == 0 {
		return 0
	}
	if src.len <= bw.buf.len - bw.pos {
		for i := 0; i < src.len; i++ {
			bw.buf[bw.pos + i] = src[i]
		}
		bw.pos += src.len
		return src.len
	}
	if bw.pos > 0 {
		bw.flush_to(mut ctx, mut w)!
	}
	if src.len >= bw.buf.len {
		return write_all_ctx(mut ctx, mut w, src, unsafe { nil })
	}
	for i := 0; i < src.len; i++ {
		bw.buf[i] = src[i]
	}
	bw.pos = src.len
	return src.len
}

// flush_to writes all currently buffered bytes in bw to w.
pub fn (mut bw ByteWriter) flush_to[W](mut ctx bctx.Context, mut w W) ! {
	if !bw.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized byte writer')
	}
	check_ctx(&ctx)!
	if bw.pos == 0 {
		return
	}
	mut prog := TransferProgress{}
	write_all_ctx(mut ctx, mut w, bw.buf[..bw.pos], mut &prog) or {
		wrote := int(prog.bytes_written)
		if wrote > 0 && wrote < bw.pos {
			rem := bw.pos - wrote
			for i := 0; i < rem; i++ {
				bw.buf[i] = bw.buf[wrote + i]
			}
			bw.pos = rem
		} else if wrote >= bw.pos {
			bw.pos = 0
		}
		return err
	}
	bw.pos = 0
}

// buffered returns the number of unflushed bytes in bw.
pub fn (bw &ByteWriter) buffered() int {
	return if bw.initialized { bw.pos } else { 0 }
}

// cap returns the internal buffer capacity of bw.
pub fn (bw &ByteWriter) cap() int {
	return if bw.initialized { bw.buf.len } else { 0 }
}

// reset discards any buffered bytes so bw can be bound to a new logical sink.
pub fn (mut bw ByteWriter) reset() {
	if !bw.initialized {
		return
	}
	bw.pos = 0
}

// destroy frees bw's internal buffer idempotently.
pub fn (mut bw ByteWriter) destroy() {
	if !bw.initialized {
		return
	}
	if bw.buf.cap > 0 {
		unsafe { bw.buf.free() }
	}
	bw.pos = 0
	bw.initialized = false
}

// BoundedReader wraps a ReaderRef and enforces a strict byte read ceiling.
pub struct BoundedReader {
mut:
	src         ReaderRef
	rem         u64
	initialized bool
}

// new_bounded_reader constructs a BoundedReader over src capped at limit bytes.
pub fn new_bounded_reader(src ReaderRef, limit u64) !BoundedReader {
	if src.read_fn == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized reader ref')
	}
	return BoundedReader{
		src:         src
		rem:         limit
		initialized: true
	}
}

// read reads up to min(buf.len, remaining()) bytes from src, returning io.Eof once limit is reached.
pub fn (mut b BoundedReader) read(mut buf []u8) !int {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized bounded reader')
	}
	if buf.len == 0 {
		return 0
	}
	if b.rem == 0 {
		return io.Eof{}
	}
	to_read := if u64(buf.len) > b.rem { int(b.rem) } else { buf.len }
	n := b.src.read(mut buf[..to_read])!
	if n < 0 || n > to_read {
		return errors.new_literal(err_invalid_input, .invalid_input, 'reader returned out-of-bounds count')
	}
	if n == 0 {
		return errors.new_literal(err_zero_progress, .internal, 'reader returned zero bytes without eof')
	}
	b.rem -= u64(n)
	return n
}

// remaining returns the number of bytes left before BoundedReader returns io.Eof.
pub fn (b &BoundedReader) remaining() u64 {
	return if b.initialized { b.rem } else { 0 }
}

struct PipeWaiter {
mut:
	sem    &sync.Semaphore = unsafe { nil }
	linked bool
	prev   &PipeWaiter = unsafe { nil }
	next   &PipeWaiter = unsafe { nil }
}

fn pipe_cancel_wake_cb(_ int, user_data voidptr) {
	if user_data == unsafe { nil } {
		return
	}
	mut w := unsafe { &PipeWaiter(user_data) }
	if w.sem != unsafe { nil } {
		w.sem.post()
	}
}

struct PipeState {
mut:
	mtx          &sync.Mutex = unsafe { nil }
	ref_count    u64
	buf          &u8 = unsafe { nil }
	capacity     int
	head         int
	count        int
	zero_on_read bool
	write_closed bool
	closed       bool
	read_head    &PipeWaiter = unsafe { nil }
	read_tail    &PipeWaiter = unsafe { nil }
	write_head   &PipeWaiter = unsafe { nil }
	write_tail   &PipeWaiter = unsafe { nil }
}

fn append_read_waiter(mut st PipeState, w_in &PipeWaiter) {
	mut w := unsafe { &PipeWaiter(w_in) }
	w.prev = st.read_tail
	w.next = unsafe { nil }
	w.linked = true
	if st.read_tail != unsafe { nil } {
		st.read_tail.next = w
	} else {
		st.read_head = w
	}
	st.read_tail = w
}

fn append_write_waiter(mut st PipeState, w_in &PipeWaiter) {
	mut w := unsafe { &PipeWaiter(w_in) }
	w.prev = st.write_tail
	w.next = unsafe { nil }
	w.linked = true
	if st.write_tail != unsafe { nil } {
		st.write_tail.next = w
	} else {
		st.write_head = w
	}
	st.write_tail = w
}

fn unlink_read_waiter(mut st PipeState, w_in &PipeWaiter) {
	mut w := unsafe { &PipeWaiter(w_in) }
	if !w.linked {
		return
	}
	if w.prev != unsafe { nil } {
		w.prev.next = w.next
	} else {
		st.read_head = w.next
	}
	if w.next != unsafe { nil } {
		w.next.prev = w.prev
	} else {
		st.read_tail = w.prev
	}
	w.prev = unsafe { nil }
	w.next = unsafe { nil }
	w.linked = false
}

fn unlink_write_waiter(mut st PipeState, w_in &PipeWaiter) {
	mut w := unsafe { &PipeWaiter(w_in) }
	if !w.linked {
		return
	}
	if w.prev != unsafe { nil } {
		w.prev.next = w.next
	} else {
		st.write_head = w.next
	}
	if w.next != unsafe { nil } {
		w.next.prev = w.prev
	} else {
		st.write_tail = w.prev
	}
	w.prev = unsafe { nil }
	w.next = unsafe { nil }
	w.linked = false
}

fn wake_one_read_waiter(mut st PipeState) {
	if st.read_head != unsafe { nil } {
		mut w := st.read_head
		unlink_read_waiter(mut st, w)
		w.sem.post()
	}
}

fn wake_one_write_waiter(mut st PipeState) {
	if st.write_head != unsafe { nil } {
		mut w := st.write_head
		unlink_write_waiter(mut st, w)
		w.sem.post()
	}
}

fn wake_all_read_waiters(mut st PipeState) {
	for st.read_head != unsafe { nil } {
		mut w := st.read_head
		unlink_read_waiter(mut st, w)
		w.sem.post()
	}
}

fn wake_all_write_waiters(mut st PipeState) {
	for st.write_head != unsafe { nil } {
		mut w := st.write_head
		unlink_write_waiter(mut st, w)
		w.sem.post()
	}
}

fn ring_wrap(head int, off int, cap_ int) int {
	return int((u64(head) + u64(off)) % u64(cap_))
}

fn copy_out_ring(mut st PipeState, mut dst []u8) int {
	n := if dst.len < st.count { dst.len } else { st.count }
	for i := 0; i < n; i++ {
		idx := ring_wrap(st.head, i, st.capacity)
		unsafe {
			dst[i] = st.buf[idx]
			if st.zero_on_read {
				st.buf[idx] = 0
			}
		}
	}
	st.head = ring_wrap(st.head, n, st.capacity)
	st.count -= n
	return n
}

fn copy_in_ring(mut st PipeState, src []u8) int {
	space := st.capacity - st.count
	n := if src.len < space { src.len } else { space }
	base := ring_wrap(st.head, st.count, st.capacity)
	for i := 0; i < n; i++ {
		idx := ring_wrap(base, i, st.capacity)
		unsafe {
			st.buf[idx] = src[i]
		}
	}
	st.count += n
	return n
}

// BytePipe is a thread-safe, ref-counted bounded ring pipe implementing native
// io.Reader/io.Writer plus cooperatively cancelable read_ctx/write_ctx and half-close.
pub struct BytePipe {
mut:
	state &PipeState = unsafe { nil }
}

// new_byte_pipe constructs a BytePipe from an explicit BytePipeConfig.
pub fn new_byte_pipe(cfg BytePipeConfig) !BytePipe {
	if cfg.capacity <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'pipe capacity must be positive')
	}
	_ = memory.checked_mul_u64(u64(cfg.capacity), 1) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'pipe capacity overflow')
	}
	raw := unsafe { vcalloc(cfg.capacity) }
	if raw == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'pipe allocation failed')
	}
	st := &PipeState{
		mtx:          sync.new_mutex()
		ref_count:    1
		buf:          unsafe { &u8(raw) }
		capacity:     cfg.capacity
		zero_on_read: cfg.zero_on_read
	}
	return BytePipe{
		state: st
	}
}

// clone_handle increments the shared reference count and returns an independent handle.
pub fn (p &BytePipe) clone_handle() !BytePipe {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized byte pipe')
	}
	mut st := unsafe { &PipeState(p.state) }
	st.mtx.lock()
	st.ref_count++
	st.mtx.unlock()
	return BytePipe{
		state: st
	}
}

// try_read attempts to read up to buf.len bytes without blocking.
// Returns (n, true) on data, (0, false) when empty while open, or io.Eof{} when write_closed and drained.
pub fn (mut p BytePipe) try_read(mut buf []u8) !(int, bool) {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized byte pipe')
	}
	mut st := p.state
	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'byte pipe is closed')
	}
	if st.count == 0 {
		wc := st.write_closed
		st.mtx.unlock()
		if wc {
			return io.Eof{}
		}
		return 0, false
	}
	if buf.len == 0 {
		st.mtx.unlock()
		return 0, true
	}
	n := copy_out_ring(mut st, mut buf)
	wake_one_write_waiter(mut st)
	if st.count > 0 {
		wake_one_read_waiter(mut st)
	}
	st.mtx.unlock()
	return n, true
}

// try_write attempts to write up to buf.len bytes without blocking.
// Returns (n, true) on write, (0, false) when full while open, or err_closed.
pub fn (mut p BytePipe) try_write(buf []u8) !(int, bool) {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized byte pipe')
	}
	mut st := p.state
	st.mtx.lock()
	if st.closed || st.write_closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'byte pipe write side is closed')
	}
	if st.count >= st.capacity {
		st.mtx.unlock()
		return 0, false
	}
	if buf.len == 0 {
		st.mtx.unlock()
		return 0, true
	}
	n := copy_in_ring(mut st, buf)
	wake_one_read_waiter(mut st)
	if st.count < st.capacity {
		wake_one_write_waiter(mut st)
	}
	st.mtx.unlock()
	return n, true
}

// read_ctx reads >= 1 byte cooperatively, waking mid-wait if ctx cancels or times out.
pub fn (mut p BytePipe) read_ctx(mut ctx bctx.Context, mut buf []u8) !int {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized byte pipe')
	}
	check_ctx(&ctx)!
	mut st := p.state
	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'byte pipe is closed')
	}
	if buf.len == 0 {
		st.mtx.unlock()
		return 0
	}
	if st.count > 0 {
		n := copy_out_ring(mut st, mut buf)
		wake_one_write_waiter(mut st)
		if st.count > 0 {
			wake_one_read_waiter(mut st)
		}
		st.mtx.unlock()
		return n
	}
	if st.write_closed {
		st.mtx.unlock()
		return io.Eof{}
	}
	st.mtx.unlock()

	mut sem := sync.new_semaphore()
	mut w := &PipeWaiter{
		sem: sem
	}
	mut reg := ctx.on_cancel(pipe_cancel_wake_cb, voidptr(w)) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		sem.destroy()
		unsafe {
			free(sem)
			free(w)
		}
		return map_ctx_err(code)
	}

	mut read_n := 0
	mut is_ok := false
	mut err_code := 0
	mut got_eof := false

	for {
		ctx_code := ctx.cause_code()
		if ctx_code != 0 {
			st.mtx.lock()
			if w.linked {
				unlink_read_waiter(mut st, w)
			} else if !st.closed && st.count > 0 {
				wake_one_read_waiter(mut st)
			}
			st.mtx.unlock()
			err_code = ctx_code
			break
		}
		st.mtx.lock()
		if st.closed {
			if w.linked {
				unlink_read_waiter(mut st, w)
			}
			st.mtx.unlock()
			err_code = err_closed
			break
		}
		if st.count > 0 {
			read_n = copy_out_ring(mut st, mut buf)
			wake_one_write_waiter(mut st)
			if w.linked {
				unlink_read_waiter(mut st, w)
			}
			if st.count > 0 {
				wake_one_read_waiter(mut st)
			}
			st.mtx.unlock()
			is_ok = true
			break
		}
		if st.write_closed {
			if w.linked {
				unlink_read_waiter(mut st, w)
			}
			st.mtx.unlock()
			got_eof = true
			break
		}
		if !w.linked {
			append_read_waiter(mut st, w)
		}
		st.mtx.unlock()

		if rem := ctx.remaining() {
			if rem <= 0 {
				continue
			}
			slice := if rem > 20 * time.millisecond { 20 * time.millisecond } else { rem }
			w.sem.timed_wait(i64(slice))
		} else {
			w.sem.wait()
		}
	}

	reg.close()
	sem.destroy()
	unsafe {
		free(sem)
		free(w)
	}
	if is_ok {
		return read_n
	}
	if got_eof {
		return io.Eof{}
	}
	if err_code == err_closed {
		return errors.new_literal(err_closed, .closed, 'byte pipe is closed')
	}
	return map_ctx_err(err_code)
}

// write_ctx writes >= 1 byte cooperatively, waking mid-wait if ctx cancels or times out.
pub fn (mut p BytePipe) write_ctx(mut ctx bctx.Context, buf []u8) !int {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized byte pipe')
	}
	check_ctx(&ctx)!
	mut st := p.state
	st.mtx.lock()
	if st.closed || st.write_closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'byte pipe write side is closed')
	}
	if buf.len == 0 {
		st.mtx.unlock()
		return 0
	}
	if st.count < st.capacity {
		n := copy_in_ring(mut st, buf)
		wake_one_read_waiter(mut st)
		if st.count < st.capacity {
			wake_one_write_waiter(mut st)
		}
		st.mtx.unlock()
		return n
	}
	st.mtx.unlock()

	mut sem := sync.new_semaphore()
	mut w := &PipeWaiter{
		sem: sem
	}
	mut reg := ctx.on_cancel(pipe_cancel_wake_cb, voidptr(w)) or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		sem.destroy()
		unsafe {
			free(sem)
			free(w)
		}
		return map_ctx_err(code)
	}

	mut wrote_n := 0
	mut is_ok := false
	mut err_code := 0

	for {
		ctx_code := ctx.cause_code()
		if ctx_code != 0 {
			st.mtx.lock()
			if w.linked {
				unlink_write_waiter(mut st, w)
			} else if !st.closed && !st.write_closed && st.count < st.capacity {
				wake_one_write_waiter(mut st)
			}
			st.mtx.unlock()
			err_code = ctx_code
			break
		}
		st.mtx.lock()
		if st.closed || st.write_closed {
			if w.linked {
				unlink_write_waiter(mut st, w)
			}
			st.mtx.unlock()
			err_code = err_closed
			break
		}
		if st.count < st.capacity {
			wrote_n = copy_in_ring(mut st, buf)
			wake_one_read_waiter(mut st)
			if w.linked {
				unlink_write_waiter(mut st, w)
			}
			if st.count < st.capacity {
				wake_one_write_waiter(mut st)
			}
			st.mtx.unlock()
			is_ok = true
			break
		}
		if !w.linked {
			append_write_waiter(mut st, w)
		}
		st.mtx.unlock()

		if rem := ctx.remaining() {
			if rem <= 0 {
				continue
			}
			slice := if rem > 20 * time.millisecond { 20 * time.millisecond } else { rem }
			w.sem.timed_wait(i64(slice))
		} else {
			w.sem.wait()
		}
	}

	reg.close()
	sem.destroy()
	unsafe {
		free(sem)
		free(w)
	}
	if is_ok {
		return wrote_n
	}
	if err_code == err_closed {
		return errors.new_literal(err_closed, .closed, 'byte pipe write side is closed')
	}
	return map_ctx_err(err_code)
}

// read implements vlib io.Reader, blocking until >= 1 byte is available or pipe closes/EOFs.
pub fn (mut p BytePipe) read(mut buf []u8) !int {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized byte pipe')
	}
	mut st := p.state
	st.mtx.lock()
	if st.closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'byte pipe is closed')
	}
	if buf.len == 0 {
		st.mtx.unlock()
		return 0
	}
	if st.count > 0 {
		n := copy_out_ring(mut st, mut buf)
		wake_one_write_waiter(mut st)
		if st.count > 0 {
			wake_one_read_waiter(mut st)
		}
		st.mtx.unlock()
		return n
	}
	if st.write_closed {
		st.mtx.unlock()
		return io.Eof{}
	}

	mut sem := sync.new_semaphore()
	mut w := &PipeWaiter{
		sem: sem
	}
	mut read_n := 0
	mut is_ok := false
	mut got_eof := false

	append_read_waiter(mut st, w)
	st.mtx.unlock()

	for {
		w.sem.wait()
		st.mtx.lock()
		if st.closed {
			if w.linked {
				unlink_read_waiter(mut st, w)
			}
			st.mtx.unlock()
			break
		}
		if st.count > 0 {
			read_n = copy_out_ring(mut st, mut buf)
			wake_one_write_waiter(mut st)
			if w.linked {
				unlink_read_waiter(mut st, w)
			}
			if st.count > 0 {
				wake_one_read_waiter(mut st)
			}
			st.mtx.unlock()
			is_ok = true
			break
		}
		if st.write_closed {
			if w.linked {
				unlink_read_waiter(mut st, w)
			}
			st.mtx.unlock()
			got_eof = true
			break
		}
		if !w.linked {
			append_read_waiter(mut st, w)
		}
		st.mtx.unlock()
	}

	sem.destroy()
	unsafe {
		free(sem)
		free(w)
	}
	if is_ok {
		return read_n
	}
	if got_eof {
		return io.Eof{}
	}
	return errors.new_literal(err_closed, .closed, 'byte pipe is closed')
}

// write implements vlib io.Writer, blocking until >= 1 byte is written or pipe closes.
pub fn (mut p BytePipe) write(buf []u8) !int {
	if p.state == unsafe { nil } {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized byte pipe')
	}
	mut st := p.state
	st.mtx.lock()
	if st.closed || st.write_closed {
		st.mtx.unlock()
		return errors.new_literal(err_closed, .closed, 'byte pipe write side is closed')
	}
	if buf.len == 0 {
		st.mtx.unlock()
		return 0
	}
	if st.count < st.capacity {
		n := copy_in_ring(mut st, buf)
		wake_one_read_waiter(mut st)
		if st.count < st.capacity {
			wake_one_write_waiter(mut st)
		}
		st.mtx.unlock()
		return n
	}

	mut sem := sync.new_semaphore()
	mut w := &PipeWaiter{
		sem: sem
	}
	mut wrote_n := 0
	mut is_ok := false

	append_write_waiter(mut st, w)
	st.mtx.unlock()

	for {
		w.sem.wait()
		st.mtx.lock()
		if st.closed || st.write_closed {
			if w.linked {
				unlink_write_waiter(mut st, w)
			}
			st.mtx.unlock()
			break
		}
		if st.count < st.capacity {
			wrote_n = copy_in_ring(mut st, buf)
			wake_one_read_waiter(mut st)
			if w.linked {
				unlink_write_waiter(mut st, w)
			}
			if st.count < st.capacity {
				wake_one_write_waiter(mut st)
			}
			st.mtx.unlock()
			is_ok = true
			break
		}
		if !w.linked {
			append_write_waiter(mut st, w)
		}
		st.mtx.unlock()
	}

	sem.destroy()
	unsafe {
		free(sem)
		free(w)
	}
	if is_ok {
		return wrote_n
	}
	return errors.new_literal(err_closed, .closed, 'byte pipe write side is closed')
}

// close_write closes the write half of p while allowing readers to drain buffered bytes before io.Eof.
pub fn (mut p BytePipe) close_write() {
	if p.state == unsafe { nil } {
		return
	}
	mut st := p.state
	st.mtx.lock()
	st.write_closed = true
	wake_all_read_waiters(mut st)
	wake_all_write_waiters(mut st)
	st.mtx.unlock()
}

// close immediately closes both ends of p and wakes all blocked readers and writers.
pub fn (mut p BytePipe) close() {
	if p.state == unsafe { nil } {
		return
	}
	mut st := p.state
	st.mtx.lock()
	st.closed = true
	st.write_closed = true
	wake_all_read_waiters(mut st)
	wake_all_write_waiters(mut st)
	st.mtx.unlock()
}

// len returns the number of buffered bytes currently in p.
pub fn (p &BytePipe) len() int {
	if p.state == unsafe { nil } {
		return 0
	}
	mut st := unsafe { &PipeState(p.state) }
	st.mtx.lock()
	n := st.count
	st.mtx.unlock()
	return n
}

// cap returns the fixed capacity of p.
pub fn (p &BytePipe) cap() int {
	if p.state == unsafe { nil } {
		return 0
	}
	return p.state.capacity
}

// is_closed reports whether p is fully closed (or uninitialized).
pub fn (p &BytePipe) is_closed() bool {
	if p.state == unsafe { nil } {
		return true
	}
	mut st := unsafe { &PipeState(p.state) }
	st.mtx.lock()
	c := st.closed
	st.mtx.unlock()
	return c
}

// destroy drops this handle's reference and frees shared state when ref_count reaches 0.
pub fn (mut p BytePipe) destroy() {
	if p.state == unsafe { nil } {
		return
	}
	mut st := p.state
	p.state = unsafe { nil }
	st.mtx.lock()
	if st.ref_count > 0 {
		st.ref_count--
	}
	should_free := st.ref_count == 0
	if should_free {
		st.closed = true
		st.write_closed = true
		wake_all_read_waiters(mut st)
		wake_all_write_waiters(mut st)
	}
	st.mtx.unlock()
	if !should_free {
		return
	}
	if st.buf != unsafe { nil } {
		if st.zero_on_read {
			for i := 0; i < st.capacity; i++ {
				unsafe {
					st.buf[i] = 0
				}
			}
		}
		unsafe { free(st.buf) }
		st.buf = unsafe { nil }
	}
	if st.mtx != unsafe { nil } {
		st.mtx.destroy()
		unsafe { free(st.mtx) }
		st.mtx = unsafe { nil }
	}
	unsafe { free(st) }
}
