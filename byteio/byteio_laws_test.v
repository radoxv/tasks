module byteio

import base.context as bctx
import base.errors
import base.resources
import io

struct Lcg {
mut:
	state u64
}

fn (mut r Lcg) next_u32() u32 {
	r.state = r.state * 6364136223846793005 + 1442695040888963407
	return u32(r.state >> 32)
}

fn (mut r Lcg) range(lo int, hi int) int {
	if hi <= lo {
		return lo
	}
	span := u32(hi - lo + 1)
	return lo + int(r.next_u32() % span)
}

struct AdvReader {
	data []u8
mut:
	pos int
	rng Lcg
}

fn (mut r AdvReader) read(mut dst []u8) !int {
	if r.pos >= r.data.len {
		return io.Eof{}
	}
	rem := r.data.len - r.pos
	chunk := r.rng.range(1, 17)
	mut n := if chunk < rem { chunk } else { rem }
	if dst.len < n {
		n = dst.len
	}
	for i := 0; i < n; i++ {
		dst[i] = r.data[r.pos + i]
	}
	r.pos += n
	return n
}

struct AdvWriter {
mut:
	out []u8
	rng Lcg
}

fn (mut w AdvWriter) write(src []u8) !int {
	chunk := w.rng.range(1, 17)
	n := if chunk < src.len { chunk } else { src.len }
	for i := 0; i < n; i++ {
		w.out << src[i]
	}
	return n
}

// Law 1 & 3: Chunk-splitting invariance & copy ceiling law against slice oracle.
fn test_law_chunk_splitting_and_copy_ceiling() {
	seed := u64(0x123456789abcdef1)
	mut rng := Lcg{
		state: seed
	}
	mut bg := bctx.background()

	for trial := 0; trial < 8; trial++ {
		n_bytes := rng.range(1, 256)
		mut payload := []u8{len: n_bytes}
		for i := 0; i < n_bytes; i++ {
			payload[i] = u8(rng.next_u32() & 0xff)
		}

		// read_exact_ctx differential check.
		mut ar := AdvReader{
			data: payload
			rng:  Lcg{
				state: seed + u64(trial) + 1
			}
		}
		mut dst := []u8{len: n_bytes}
		mut prog := TransferProgress{}
		rn := read_exact_ctx(mut bg, mut ar, mut dst, mut &prog) or {
			errors.destroy_error(err)
			unsafe {
				payload.free()
				dst.free()
			}
			assert false, 'seed=${seed} trial=${trial}'
			return
		}
		assert rn == n_bytes
		assert dst == payload

		// copy_bounded_ctx with unlimited vs finite ceiling.
		mut cr := AdvReader{
			data: payload
			rng:  Lcg{
				state: seed + u64(trial) + 2
			}
		}
		mut cw := AdvWriter{
			out: []u8{cap: n_bytes}
			rng: Lcg{
				state: seed + u64(trial) + 3
			}
		}
		res := copy_bounded_ctx(mut bg, mut cw, mut cr, CopyOptions{
			buf_size:  rng.range(1, 32)
			max_bytes: resources.unlimited_limit()
		}, mut &prog) or {
			errors.destroy_error(err)
			unsafe {
				payload.free()
				dst.free()
				cw.out.free()
			}
			assert false, 'seed=${seed} trial=${trial}'
			return
		}
		assert res.bytes_copied == u64(n_bytes)
		assert cw.out == payload

		if n_bytes > 1 {
			m := rng.range(1, n_bytes - 1)
			mut cr2 := AdvReader{
				data: payload
				rng:  Lcg{
					state: seed + u64(trial) + 4
				}
			}
			mut cw2 := AdvWriter{
				out: []u8{cap: m}
				rng: Lcg{
					state: seed + u64(trial) + 5
				}
			}
			mut cprog := TransferProgress{}
			if _ := copy_bounded_ctx(mut bg, mut cw2, mut cr2, CopyOptions{
				buf_size:  rng.range(1, 16)
				max_bytes: resources.finite_limit(u64(m))
			}, mut &cprog)
			{
				unsafe {
					payload.free()
					dst.free()
					cw.out.free()
					cw2.out.free()
				}
				assert false, 'seed=${seed} trial=${trial}'
				return
			} else {
				assert errors.code_of(err) == err_limit_exceeded
				errors.destroy_error(err)
			}
			assert cw2.out.len == m
			assert cw2.out == payload[..m]
			unsafe { cw2.out.free() }
		}

		unsafe {
			payload.free()
			dst.free()
			cw.out.free()
		}
	}
}

// Law 2: Line-framing & max_line_bytes bound law.
fn test_law_line_framing_and_bound() {
	seed := u64(0xdeadbeefcafebabe)
	mut rng := Lcg{
		state: seed
	}
	mut bg := bctx.background()

	for trial := 0; trial < 8; trial++ {
		n_lines := rng.range(1, 12)
		mut stream := []u8{cap: 512}
		mut max_seen := 0
		for i := 0; i < n_lines; i++ {
			llen := rng.range(0, 20)
			for _ in 0 .. llen {
				stream << u8(`a` + rng.range(0, 25))
			}
			mut extra := 0
			if i + 1 < n_lines || rng.range(0, 1) == 1 {
				if rng.range(0, 1) == 1 {
					stream << `\r`
					extra++
				}
				stream << `\n`
				extra++
			}
			if llen + extra > max_seen {
				max_seen = llen + extra
			}
		}

		mut lr := new_line_reader(LineReaderConfig{
			buf_size:       rng.range(1, 16)
			max_line_bytes: if max_seen > 0 { max_seen } else { 1 }
		}) or {
			errors.destroy_error(err)
			unsafe { stream.free() }
			assert false
			return
		}
		mut ar := AdvReader{
			data: stream
			rng:  Lcg{
				state: seed + u64(trial)
			}
		}
		mut reassembled := []u8{cap: stream.len}
		mut lbuf := []u8{len: if max_seen > 0 { max_seen } else { 1 }}
		mut line_count := 0
		for {
			res := lr.read_line_into(mut bg, mut ar, mut lbuf) or {
				errors.destroy_error(err)
				lr.destroy()
				unsafe {
					stream.free()
					reassembled.free()
					lbuf.free()
				}
				assert false, 'seed=${seed} trial=${trial}'
				return
			}
			assert !res.eof || !res.has_newline
			if res.len > 0 {
				assert res.has_newline == (lbuf[res.len - 1] == `\n`)
				for k := 0; k < res.len - 1; k++ {
					assert lbuf[k] != `\n`
				}
			} else {
				assert !res.has_newline
			}
			if res.len > 0 || !res.eof {
				line_count++
			}
			for j := 0; j < res.len; j++ {
				reassembled << lbuf[j]
			}
			if res.eof {
				break
			}
		}
		assert reassembled == stream
		assert line_count == n_lines
		lr.destroy()
		unsafe {
			stream.free()
			reassembled.free()
			lbuf.free()
		}
	}
}

struct PipeWriterArg {
mut:
	pipe BytePipe
	data []u8
	ok   bool
}

fn pipe_writer_worker(a_in &PipeWriterArg) {
	mut a := unsafe { &PipeWriterArg(a_in) }
	mut bg := bctx.background()
	mut off := 0
	for off < a.data.len {
		end := if off + 5 < a.data.len { off + 5 } else { a.data.len }
		n := a.pipe.write_ctx(mut bg, a.data[off..end]) or {
			errors.destroy_error(err)
			a.pipe.close_write()
			return
		}
		off += n
	}
	a.pipe.close_write()
	a.ok = true
}

// Law 4: BytePipe FIFO conservation across wrapping ring boundaries.
fn test_law_byte_pipe_fifo_conservation() {
	seed := u64(0x0f0e0d0c0b0a0908)
	mut rng := Lcg{
		state: seed
	}
	mut payload := []u8{len: 200}
	for i := 0; i < payload.len; i++ {
		payload[i] = u8(rng.next_u32() & 0xff)
	}
	defer {
		unsafe { payload.free() }
	}
	mut p := new_byte_pipe(BytePipeConfig{ capacity: 13 }) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		p.destroy()
	}
	mut warg := &PipeWriterArg{
		pipe: p.clone_handle() or {
			errors.destroy_error(err)
			assert false
			return
		}
		data: payload
	}
	defer {
		warg.pipe.destroy()
		unsafe { free(warg) }
	}
	th := spawn pipe_writer_worker(warg)

	mut bg := bctx.background()
	mut out := []u8{cap: payload.len}
	defer {
		unsafe { out.free() }
	}
	mut rbuf := []u8{len: 7}
	defer {
		unsafe { rbuf.free() }
	}
	for {
		n := p.read_ctx(mut bg, mut rbuf) or {
			if is_eof(err) {
				errors.destroy_error(err)
				break
			}
			errors.destroy_error(err)
			th.wait()
			assert false
			return
		}
		for i := 0; i < n; i++ {
			out << rbuf[i]
		}
	}
	th.wait()
	assert warg.ok
	assert out == payload
}
