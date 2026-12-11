module byteio

import base.context as bctx
import base.errors
import base.resources
import io
import sync
import sync.stdatomic
import time

struct MemChunkReader {
	data      []u8
	max_chunk int
mut:
	pos int
}

fn (mut r MemChunkReader) read(mut dst []u8) !int {
	if r.pos >= r.data.len {
		return io.Eof{}
	}
	mut n := r.data.len - r.pos
	if dst.len < n {
		n = dst.len
	}
	if r.max_chunk > 0 && r.max_chunk < n {
		n = r.max_chunk
	}
	for i := 0; i < n; i++ {
		dst[i] = r.data[r.pos + i]
	}
	r.pos += n
	return n
}

struct MemChunkWriter {
	max_chunk int
	zero_prog bool
mut:
	out []u8
}

fn (mut w MemChunkWriter) write(src []u8) !int {
	if w.zero_prog {
		return 0
	}
	mut n := src.len
	if w.max_chunk > 0 && w.max_chunk < n {
		n = w.max_chunk
	}
	for i := 0; i < n; i++ {
		w.out << src[i]
	}
	return n
}

struct BadCountReader {
	ret_n int
}

fn (mut r BadCountReader) read(mut _ []u8) !int {
	return r.ret_n
}

fn ref_read_cb(user_data voidptr, mut buf []u8) !int {
	mut r := unsafe { &MemChunkReader(user_data) }
	return r.read(mut buf)
}

fn ref_write_cb(user_data voidptr, buf []u8) !int {
	mut w := unsafe { &MemChunkWriter(user_data) }
	return w.write(buf)
}

fn test_read_exact_and_write_all_partial_and_errors() {
	mut bg := bctx.background()
	src_bytes := 'abcdefghij'.bytes()
	defer {
		unsafe { src_bytes.free() }
	}
	mut r := MemChunkReader{
		data:      src_bytes
		max_chunk: 3
	}
	mut dst := []u8{len: 10}
	defer {
		unsafe { dst.free() }
	}
	mut prog := TransferProgress{}
	n := read_exact_ctx(mut bg, mut r, mut dst, mut &prog) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert n == 10
	assert prog.bytes_read == 10
	assert dst == src_bytes

	// Short stream -> err_unexpected_eof + partial progress recorded.
	short_bytes := 'abc'.bytes()
	defer {
		unsafe { short_bytes.free() }
	}
	mut sr := MemChunkReader{
		data:      short_bytes
		max_chunk: 2
	}
	mut sdst := []u8{len: 6}
	defer {
		unsafe { sdst.free() }
	}
	mut sprog := TransferProgress{}
	if _ := read_exact_ctx(mut bg, mut sr, mut sdst, mut &sprog) {
		assert false
	} else {
		assert errors.code_of(err) == err_unexpected_eof
		assert errors.category_of(err) == .corrupt
		errors.destroy_error(err)
	}
	assert sprog.bytes_read == 3

	// Zero-progress reader -> err_zero_progress.
	mut zr := BadCountReader{
		ret_n: 0
	}
	if _ := read_exact_ctx(mut bg, mut zr, mut sdst, mut &sprog) {
		assert false
	} else {
		assert errors.code_of(err) == err_zero_progress
		errors.destroy_error(err)
	}

	// Out-of-bounds count -> err_invalid_input.
	mut br := BadCountReader{
		ret_n: 99
	}
	if _ := read_exact_ctx(mut bg, mut br, mut sdst, mut &sprog) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}

	// write_all_ctx partial writes.
	w_src := 'hello-world'.bytes()
	defer {
		unsafe { w_src.free() }
	}
	mut w := MemChunkWriter{
		max_chunk: 2
		out:       []u8{cap: 16}
	}
	defer {
		unsafe { w.out.free() }
	}
	mut wprog := TransferProgress{}
	wn := write_all_ctx(mut bg, mut w, w_src, mut &wprog) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert wn == 11
	assert wprog.bytes_written == 11
	assert w.out == w_src

	// Zero-progress writer -> err_short_write.
	mut zw := MemChunkWriter{
		zero_prog: true
	}
	if _ := write_all_ctx(mut bg, mut zw, w_src, mut &wprog) {
		assert false
	} else {
		assert errors.code_of(err) == err_short_write
		errors.destroy_error(err)
	}
}

fn test_copy_bounded_ctx_and_bounded_reader() {
	mut bg := bctx.background()
	src_bytes := '0123456789'.bytes()
	defer {
		unsafe { src_bytes.free() }
	}
	mut r := MemChunkReader{
		data:      src_bytes
		max_chunk: 3
	}
	mut w := MemChunkWriter{
		max_chunk: 4
		out:       []u8{cap: 16}
	}
	defer {
		unsafe { w.out.free() }
	}
	mut prog := TransferProgress{}
	if _ := copy_bounded_ctx(mut bg, mut w, mut r, CopyOptions{
		buf_size:  4
		max_bytes: resources.finite_limit(5)
	}, mut &prog)
	{
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		assert errors.category_of(err) == .limit_exceeded
		errors.destroy_error(err)
	}
	assert prog.bytes_written == 5
	assert w.out.len == 5

	// Unset max_bytes fails closed with err_invalid_config.
	if _ := copy_bounded_ctx(mut bg, mut w, mut r, CopyOptions{
		buf_size: 4
	}, mut &prog)
	{
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// Exact fit succeeds with reached_eof: true.
	mut r2 := MemChunkReader{
		data:      src_bytes
		max_chunk: 3
	}
	mut w2 := MemChunkWriter{
		max_chunk: 5
		out:       []u8{cap: 16}
	}
	defer {
		unsafe { w2.out.free() }
	}
	res := copy_bounded_ctx(mut bg, mut w2, mut r2, CopyOptions{
		buf_size:  4
		max_bytes: resources.finite_limit(10)
	}, mut &prog) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert res.bytes_copied == 10
	assert res.reached_eof
	assert w2.out == src_bytes

	// ReaderRef / WriterRef / BoundedReader.
	mut r3 := MemChunkReader{
		data:      src_bytes
		max_chunk: 4
	}
	rr := new_reader_ref(ref_read_cb, voidptr(&r3)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut br := new_bounded_reader(rr, 4) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert br.remaining() == 4
	mut bbuf := []u8{len: 8}
	defer {
		unsafe { bbuf.free() }
	}
	bn := br.read(mut bbuf) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert bn == 4
	assert br.remaining() == 0
	if _ := br.read(mut bbuf) {
		assert false
	} else {
		assert is_eof(err)
		errors.destroy_error(err)
	}
}

fn test_line_reader_and_byte_writer() {
	mut bg := bctx.background()
	src_bytes := 'alpha\nbeta\ngamma'.bytes()
	defer {
		unsafe { src_bytes.free() }
	}
	mut r := MemChunkReader{
		data:      src_bytes
		max_chunk: 4
	}
	mut lr := new_line_reader(LineReaderConfig{
		buf_size:       8
		max_line_bytes: 16
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		lr.destroy()
	}
	assert lr.cap() == 17
	mut line_buf := []u8{len: 16}
	defer {
		unsafe { line_buf.free() }
	}
	r1 := lr.read_line_into(mut bg, mut r, mut line_buf) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert r1.has_newline && !r1.eof && r1.len == 6
	r2 := lr.read_line_into(mut bg, mut r, mut line_buf) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert r2.has_newline && !r2.eof && r2.len == 5
	r3 := lr.read_line_into(mut bg, mut r, mut line_buf) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert !r3.has_newline && r3.eof && r3.len == 5

	// Line too long.
	long_bytes := '0123456789\n'.bytes()
	defer {
		unsafe { long_bytes.free() }
	}
	mut r_long := MemChunkReader{
		data:      long_bytes
		max_chunk: 4
	}
	mut lr_short := new_line_reader(LineReaderConfig{
		buf_size:       8
		max_line_bytes: 6
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		lr_short.destroy()
	}
	if _ := lr_short.read_line_into(mut bg, mut r_long, mut line_buf) {
		assert false
	} else {
		assert errors.code_of(err) == err_line_too_long
		errors.destroy_error(err)
	}

	// ByteWriter.
	mut bw := new_byte_writer(ByteWriterConfig{ buf_size: 4 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bw.destroy()
	}
	mut w := MemChunkWriter{
		max_chunk: 2
		out:       []u8{cap: 16}
	}
	defer {
		unsafe { w.out.free() }
	}
	b1 := 'ab'.bytes()
	b2 := 'cdef'.bytes()
	defer {
		unsafe {
			b1.free()
			b2.free()
		}
	}
	_ = bw.write_to(mut bg, mut w, b1) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert bw.buffered() == 2
	_ = bw.write_to(mut bg, mut w, b2) or {
		errors.destroy_error(err)
		assert false
		return
	}
	bw.flush_to(mut bg, mut w) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert bw.buffered() == 0
	expected_w := 'abcdef'.bytes()
	defer {
		unsafe { expected_w.free() }
	}
	assert w.out == expected_w
}

struct PipeCancelData {
mut:
	pipe   BytePipe
	cancel bctx.Cancel
}

fn pipe_cancel_thread(d_in &PipeCancelData) {
	mut d := unsafe { &PipeCancelData(d_in) }
	time.sleep(15 * time.millisecond)
	d.cancel.cancel()
}

fn test_byte_pipe_lifecycle_half_close_and_mid_wait_cancel() {
	mut zero := BytePipe{}
	assert zero.is_closed()
	assert zero.len() == 0
	assert zero.cap() == 0
	mut tmp := []u8{len: 4}
	defer {
		unsafe { tmp.free() }
	}
	if _, _ := zero.try_read(mut tmp) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}

	mut p := new_byte_pipe(BytePipeConfig{ capacity: 16, zero_on_read: true }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p.destroy()
	}
	mut p2 := p.clone_handle() or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p2.destroy()
	}

	mut bg := bctx.background()
	msg := 'pipe-data'.bytes()
	defer {
		unsafe { msg.free() }
	}
	wn := p2.write_ctx(mut bg, msg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert wn == msg.len
	p2.close_write()

	mut rbuf := []u8{len: 16}
	defer {
		unsafe { rbuf.free() }
	}
	rn := p.read_ctx(mut bg, mut rbuf) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert rn == msg.len
	assert rbuf[..rn] == msg

	if _ := p.read_ctx(mut bg, mut rbuf) {
		assert false
	} else {
		assert is_eof(err)
		errors.destroy_error(err)
	}

	// Mid-wait cancel on empty open pipe.
	mut cp := new_byte_pipe(BytePipeConfig{ capacity: 8 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		cp.destroy()
	}
	mut c_ctx, mut c_cancel := bctx.with_cancel(mut bg, bctx.ContextOptions{
		max_callbacks: 4
		max_children:  4
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		c_cancel.close()
		c_ctx.destroy()
	}
	mut cdata := &PipeCancelData{
		pipe:   cp.clone_handle() or {
			errors.destroy_error(err)
			assert false
			return
		}
		cancel: c_cancel
	}
	defer {
		cdata.pipe.destroy()
		unsafe { free(cdata) }
	}
	th := spawn pipe_cancel_thread(cdata)
	if _ := cp.read_ctx(mut c_ctx, mut rbuf) {
		th.wait()
		assert false
	} else {
		assert errors.code_of(err) == err_canceled
		errors.destroy_error(err)
	}
	th.wait()
}

struct FailAfterNWriter {
	allow_bytes int
mut:
	written int
	out     []u8
}

fn (mut w FailAfterNWriter) write(src []u8) !int {
	if w.written >= w.allow_bytes {
		return errors.new_literal(94001, .unavailable, 'sink full')
	}
	rem := w.allow_bytes - w.written
	n := if src.len < rem { src.len } else { rem }
	for i := 0; i < n; i++ {
		w.out << src[i]
	}
	w.written += n
	return n
}

struct TwoReaderArg {
mut:
	pipe      BytePipe
	entered   &sync.Semaphore = unsafe { nil }
	done      &sync.Semaphore = unsafe { nil }
	out_byte  u8
	read_n    int
	succeeded i64
}

fn pipe_one_byte_reader(a_in &TwoReaderArg) {
	mut a := unsafe { &TwoReaderArg(a_in) }
	mut bg := bctx.background()
	mut buf := []u8{len: 1}
	defer {
		unsafe { buf.free() }
	}
	a.entered.post()
	n := a.pipe.read_ctx(mut bg, mut buf) or {
		errors.destroy_error(err)
		a.done.post()
		return
	}
	a.read_n = n
	if n > 0 {
		a.out_byte = buf[0]
		stdatomic.store_i64(&a.succeeded, 1)
	}
	a.done.post()
}

fn test_line_reader_retry_newline_bound_bounded_reader_and_pipe_two_readers() {
	mut bg := bctx.background()

	// LineReader multi-refill: dst of len 6 fails with err_buffer_too_small leaving dst untouched,
	// retrying with len 64 returns full "abcdefgh\n".
	multi_bytes := 'abcdefgh\n'.bytes()
	defer {
		unsafe { multi_bytes.free() }
	}
	mut r_multi := MemChunkReader{
		data:      multi_bytes
		max_chunk: 3
	}
	mut lr_multi := new_line_reader(LineReaderConfig{
		buf_size:       4
		max_line_bytes: 16
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		lr_multi.destroy()
	}
	mut small_dst := []u8{len: 6, init: u8(`Z`)}
	defer {
		unsafe { small_dst.free() }
	}
	if _ := lr_multi.read_line_into(mut bg, mut r_multi, mut small_dst) {
		assert false
	} else {
		assert errors.code_of(err) == err_buffer_too_small
		errors.destroy_error(err)
	}
	for b in small_dst {
		assert b == u8(`Z`)
	}
	mut big_dst := []u8{len: 64}
	defer {
		unsafe { big_dst.free() }
	}
	res_m := lr_multi.read_line_into(mut bg, mut r_multi, mut big_dst) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert res_m.has_newline && !res_m.eof && res_m.len == 9
	assert big_dst[..res_m.len] == multi_bytes

	// LineReader newline-branch err_line_too_long: max_line_bytes: 6, buf_size: 8.
	nl_long := 'abcdef\n'.bytes()
	nl_ok := 'abcde\n'.bytes()
	defer {
		unsafe {
			nl_long.free()
			nl_ok.free()
		}
	}
	mut r_nl_long := MemChunkReader{
		data:      nl_long
		max_chunk: 8
	}
	mut lr_nl := new_line_reader(LineReaderConfig{
		buf_size:       8
		max_line_bytes: 6
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		lr_nl.destroy()
	}
	if _ := lr_nl.read_line_into(mut bg, mut r_nl_long, mut big_dst) {
		assert false
	} else {
		assert errors.code_of(err) == err_line_too_long
		errors.destroy_error(err)
	}
	lr_nl.reset()
	mut r_nl_ok := MemChunkReader{
		data:      nl_ok
		max_chunk: 8
	}
	res_ok := lr_nl.read_line_into(mut bg, mut r_nl_ok, mut big_dst) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert res_ok.len == 6 && res_ok.has_newline

	// ByteWriter mid-flush writer error preserves remaining buffered count.
	mut bw_err := new_byte_writer(ByteWriterConfig{ buf_size: 8 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		bw_err.destroy()
	}
	mut fw := FailAfterNWriter{
		allow_bytes: 2
		out:         []u8{cap: 8}
	}
	defer {
		unsafe { fw.out.free() }
	}
	bw_in := 'abcdef'.bytes()
	defer {
		unsafe { bw_in.free() }
	}
	_ = bw_err.write_to(mut bg, mut fw, bw_in) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert bw_err.buffered() == 6
	if _ := bw_err.flush_to(mut bg, mut fw) {
		assert false
	} else {
		assert errors.code_of(err) == 94001
		errors.destroy_error(err)
	}
	assert bw_err.buffered() == 4
	expected_fw := 'ab'.bytes()
	defer {
		unsafe { expected_fw.free() }
	}
	assert fw.out == expected_fw

	// BoundedReader with max_chunk: 1, limit: 4 asserts remaining() == 3 after 1 read.
	br_data := '123456'.bytes()
	defer {
		unsafe { br_data.free() }
	}
	mut r_br := MemChunkReader{
		data:      br_data
		max_chunk: 1
	}
	rr_br := new_reader_ref(ref_read_cb, voidptr(&r_br)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut br2 := new_bounded_reader(rr_br, 4) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut br_buf := []u8{len: 8}
	defer {
		unsafe { br_buf.free() }
	}
	bn2 := br2.read(mut br_buf) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert bn2 == 1
	assert br2.remaining() == 3

	// BytePipe: 2 blocked 1-byte readers + 1 write of 2 bytes -> BOTH readers wake and complete.
	mut p_two := new_byte_pipe(BytePipeConfig{ capacity: 8 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p_two.destroy()
	}
	mut r_ent := sync.new_semaphore()
	mut r_done := sync.new_semaphore()
	defer {
		r_ent.destroy()
		r_done.destroy()
		unsafe {
			free(r_ent)
			free(r_done)
		}
	}
	mut a1 := &TwoReaderArg{
		pipe:    p_two.clone_handle() or {
			errors.destroy_error(err)
			assert false
			return
		}
		entered: r_ent
		done:    r_done
	}
	mut a2 := &TwoReaderArg{
		pipe:    p_two.clone_handle() or {
			errors.destroy_error(err)
			a1.pipe.destroy()
			unsafe { free(a1) }
			assert false
			return
		}
		entered: r_ent
		done:    r_done
	}
	defer {
		a1.pipe.destroy()
		a2.pipe.destroy()
		unsafe {
			free(a1)
			free(a2)
		}
	}
	th1 := spawn pipe_one_byte_reader(a1)
	th2 := spawn pipe_one_byte_reader(a2)
	r_ent.wait()
	r_ent.wait()
	time.sleep(10 * time.millisecond)

	two_bytes := 'XY'.bytes()
	defer {
		unsafe { two_bytes.free() }
	}
	wn2 := p_two.write_ctx(mut bg, two_bytes) or {
		p_two.close()
		th1.wait()
		th2.wait()
		errors.destroy_error(err)
		assert false
		return
	}
	assert wn2 == 2
	r_done.wait()
	r_done.wait()
	th1.wait()
	th2.wait()
	assert stdatomic.load_i64(&a1.succeeded) == 1
	assert stdatomic.load_i64(&a2.succeeded) == 1
	assert a1.read_n == 1 && a2.read_n == 1
	assert (a1.out_byte == u8(`X`) && a2.out_byte == u8(`Y`))
		|| (a1.out_byte == u8(`Y`) && a2.out_byte == u8(`X`))
}

fn test_writer_ref_line_reader_read_from_and_pipe_try_write() {
	mut bg := bctx.background()

	// WriterRef wraps concrete writer without interface boxing and validates bounds.
	mut mw := MemChunkWriter{
		max_chunk: 2
		out:       []u8{cap: 8}
	}
	defer {
		unsafe { mw.out.free() }
	}
	mut wr := new_writer_ref(ref_write_cb, voidptr(&mw)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	src := 'hello'.bytes()
	defer {
		unsafe { src.free() }
	}
	mut prog := TransferProgress{}
	written := write_all_ctx(mut bg, mut wr, src, mut &prog) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert written == 5 && prog.bytes_written == 5 && mw.out == src

	// LineReader.read_from reads across buffered + underlying chunks until io.Eof.
	mut mr := MemChunkReader{
		data:      src
		max_chunk: 2
	}
	mut lr := new_line_reader(LineReaderConfig{
		buf_size:       4
		max_line_bytes: 8
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		lr.destroy()
	}
	mut out := []u8{len: 3}
	defer {
		unsafe { out.free() }
	}
	n1 := lr.read_from(mut bg, mut mr, mut out) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert n1 > 0 && n1 <= 3

	// BytePipe.try_write non-blocking admission returns (0, false) when full.
	mut p := new_byte_pipe(BytePipeConfig{ capacity: 4 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p.destroy()
	}
	w1, ok1 := p.try_write(src[..4]) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert ok1 && w1 == 4
	w2, ok2 := p.try_write(src[..1]) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert !ok2 && w2 == 0
}
