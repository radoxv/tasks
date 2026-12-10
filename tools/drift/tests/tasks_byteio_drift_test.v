module main

import drift_v
import tasks.byteio
import base.context as bctx
import base.errors
import base.resources
import io
import x.json2

struct PartialMemReader {
	data       []u8
	chunk_size int
mut:
	pos int
}

fn (mut r PartialMemReader) read(mut buf []u8) !int {
	if r.pos >= r.data.len {
		return io.Eof{}
	}
	rem := r.data.len - r.pos
	mut n := buf.len
	if n > rem {
		n = rem
	}
	if r.chunk_size > 0 && n > r.chunk_size {
		n = r.chunk_size
	}
	for i := 0; i < n; i++ {
		buf[i] = r.data[r.pos + i]
	}
	r.pos += n
	return n
}

struct PartialMemWriter {
	max_chunk int
mut:
	out []u8
}

fn (mut w PartialMemWriter) write(buf []u8) !int {
	if buf.len == 0 {
		return 0
	}
	n := if w.max_chunk > 0 && buf.len > w.max_chunk { w.max_chunk } else { buf.len }
	for i := 0; i < n; i++ {
		w.out << buf[i]
	}
	return n
}

struct ZeroProgressWriter {}

fn (mut w ZeroProgressWriter) write(buf []u8) !int {
	_ = buf
	return 0
}

fn run_byteio_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut int_out := i64(0)
	mut bool_out := false
	mut bool_sec := false
	mut text_out := ''

	mut bg := bctx.background()

	match op {
		'read_exact_partial' {
			src_text := ctx.when_str(case_id, 'text_arg')!
			chunk := int(ctx.when_int(case_id, 'int_arg')!)
			src_bytes := src_text.bytes()
			defer {
				unsafe { src_bytes.free() }
			}
			mut r := PartialMemReader{
				data:       src_bytes
				chunk_size: chunk
			}
			mut dst := []u8{len: src_bytes.len}
			defer {
				unsafe { dst.free() }
			}
			mut prog := byteio.TransferProgress{}
			n := byteio.read_exact_ctx(mut bg, mut r, mut dst, mut &prog)!
			int_out = i64(n)
			text_out = dst.bytestr()
		}
		'read_exact_short' {
			src_text := ctx.when_str(case_id, 'text_arg')!
			target_len := int(ctx.when_int(case_id, 'int_limit')!)
			src_bytes := src_text.bytes()
			defer {
				unsafe { src_bytes.free() }
			}
			mut r := PartialMemReader{
				data:       src_bytes
				chunk_size: 2
			}
			mut dst := []u8{len: target_len}
			defer {
				unsafe { dst.free() }
			}
			mut prog := byteio.TransferProgress{}
			if _ := byteio.read_exact_ctx(mut bg, mut r, mut dst, mut &prog) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'write_all_partial' {
			src_text := ctx.when_str(case_id, 'text_arg')!
			chunk := int(ctx.when_int(case_id, 'int_arg')!)
			src_bytes := src_text.bytes()
			defer {
				unsafe { src_bytes.free() }
			}
			mut w := PartialMemWriter{
				max_chunk: chunk
				out:       []u8{cap: src_bytes.len}
			}
			defer {
				unsafe { w.out.free() }
			}
			mut prog := byteio.TransferProgress{}
			n := byteio.write_all_ctx(mut bg, mut w, src_bytes, mut &prog)!
			int_out = i64(n)
			text_out = w.out.bytestr()
		}
		'write_all_zero_progress' {
			src_text := ctx.when_str(case_id, 'text_arg')!
			src_bytes := src_text.bytes()
			defer {
				unsafe { src_bytes.free() }
			}
			mut w := ZeroProgressWriter{}
			mut prog := byteio.TransferProgress{}
			if _ := byteio.write_all_ctx(mut bg, mut w, src_bytes, mut &prog) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'copy_bounded_limit' {
			src_text := ctx.when_str(case_id, 'text_arg')!
			limit := u64(ctx.when_int(case_id, 'int_limit')!)
			chunk := int(ctx.when_int(case_id, 'int_arg')!)
			src_bytes := src_text.bytes()
			defer {
				unsafe { src_bytes.free() }
			}
			mut r := PartialMemReader{
				data:       src_bytes
				chunk_size: chunk
			}
			mut w := PartialMemWriter{
				max_chunk: chunk
				out:       []u8{cap: int(limit)}
			}
			defer {
				unsafe { w.out.free() }
			}
			mut prog := byteio.TransferProgress{}
			opts := byteio.CopyOptions{
				buf_size:  chunk
				max_bytes: resources.finite_limit(limit)
			}
			if _ := byteio.copy_bounded_ctx(mut bg, mut w, mut r, opts, mut &prog) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			int_out = i64(prog.bytes_written)
			text_out = w.out.bytestr()
		}
		'copy_unset_limit' {
			chunk := int(ctx.when_int(case_id, 'int_arg')!)
			mut r := PartialMemReader{
				data:       []u8{}
				chunk_size: chunk
			}
			mut w := PartialMemWriter{
				max_chunk: chunk
			}
			mut prog := byteio.TransferProgress{}
			opts := byteio.CopyOptions{
				buf_size:  chunk
				max_bytes: resources.Limit{}
			}
			if _ := byteio.copy_bounded_ctx(mut bg, mut w, mut r, opts, mut &prog) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'byte_pipe_uninitialized' {
			mut p := byteio.BytePipe{}
			mut buf := []u8{len: 4}
			defer {
				unsafe { buf.free() }
			}
			if _, _ := p.try_read(mut buf) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'buffered_read_lines' {
			src_text := ctx.when_str(case_id, 'text_arg')!
			max_line := int(ctx.when_int(case_id, 'int_limit')!)
			src_bytes := src_text.bytes()
			defer {
				unsafe { src_bytes.free() }
			}
			mut r := PartialMemReader{
				data:       src_bytes
				chunk_size: 4
			}
			mut lr := byteio.new_line_reader(byteio.LineReaderConfig{
				buf_size:       4
				max_line_bytes: max_line
			})!
			defer {
				lr.destroy()
			}
			mut line_buf := []u8{len: max_line}
			defer {
				unsafe { line_buf.free() }
			}
			mut lines := []string{cap: 4}
			defer {
				unsafe { lines.free() }
			}
			for {
				res := lr.read_line_into(mut bg, mut r, mut line_buf)!
				if res.len > 0 {
					end := if res.has_newline { res.len - 1 } else { res.len }
					lines << line_buf[..end].bytestr()
				}
				if res.eof {
					break
				}
			}
			int_out = i64(lines.len)
			text_out = lines.join('|')
		}
		'buffered_line_too_long' {
			src_text := ctx.when_str(case_id, 'text_arg')!
			max_line := int(ctx.when_int(case_id, 'int_limit')!)
			src_bytes := src_text.bytes()
			defer {
				unsafe { src_bytes.free() }
			}
			mut r := PartialMemReader{
				data:       src_bytes
				chunk_size: 4
			}
			mut lr := byteio.new_line_reader(byteio.LineReaderConfig{
				buf_size:       4
				max_line_bytes: max_line
			})!
			defer {
				lr.destroy()
			}
			mut line_buf := []u8{len: max_line + 16}
			defer {
				unsafe { line_buf.free() }
			}
			if _ := lr.read_line_into(mut bg, mut r, mut line_buf) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = errors.code_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'byte_pipe_lifecycle' {
			src_text := ctx.when_str(case_id, 'text_arg')!
			cap_val := int(ctx.when_int(case_id, 'int_limit')!)
			src_bytes := src_text.bytes()
			defer {
				unsafe { src_bytes.free() }
			}
			mut p := byteio.new_byte_pipe(byteio.BytePipeConfig{
				capacity: cap_val
			})!
			defer {
				p.destroy()
			}
			_, _ = p.try_write(src_bytes)!
			p.close_write()
			mut out := []u8{len: cap_val}
			defer {
				unsafe { out.free() }
			}
			mut total := 0
			for {
				n, got := p.try_read(mut out[total..]) or {
					bool_out = byteio.is_eof(err)
					errors.destroy_error(err)
					break
				}
				if !got {
					break
				}
				total += n
			}
			text_out = out[..total].bytestr()

			mut p2 := byteio.new_byte_pipe(byteio.BytePipeConfig{
				capacity: cap_val
			})!
			defer {
				p2.destroy()
			}
			mut cctx, mut cancel := bctx.with_cancel_bounded(mut bg, 4, 4)!
			defer {
				cancel.close()
				cctx.destroy()
			}
			cancel.cancel()
			if _ := p2.read_ctx(mut cctx, mut out) {
			} else {
				bool_sec = errors.code_of(err) == byteio.err_canceled
				errors.destroy_error(err)
			}
		}
		else {
			return error('unsupported operation: ${op}')
		}
	}

	mut obs_map := map[string]json2.Any{}
	obs_map['ok'] = json2.Any(ok)
	obs_map['error_code'] = json2.Any(err_code)
	obs_map['category'] = json2.Any(category)
	obs_map['int_output'] = json2.Any(int_out)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs_map['text_output'] = json2.Any(text_out)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			obs.free()
			if err_code != '' {
				err_code.free()
			}
			if text_out != '' {
				text_out.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_tasks_byteio_contract() ! {
	cases := [
		'read-exact-across-partial-chunks',
		'read-exact-short-stream-unexpected-eof',
		'write-all-across-partial-writes',
		'write-all-zero-progress-rejected',
		'copy-bounded-exact-and-limit-exceeded',
		'copy-bounded-unset-limit-rejected',
		'byte-pipe-zero-value-uninitialized-rejected',
		'buffered-reader-lines-and-eof',
		'buffered-reader-line-too-long-rejected',
		'byte-pipe-close-write-drain-eof-and-cancel',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'tasks-byteio'
		test:     'tools.drift.tests.tasks_byteio_drift_test#test_tasks_byteio_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_byteio_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
