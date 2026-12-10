# Module `tasks.byteio`

Import: `import tasks.byteio`
Source: `byteio/byteio.v`
Error codes: `30300..30399`
Runtime dependencies: `base.errors`, `base.context`, `base.resources`, `memory`, `io`, `sync`, `sync.stdatomic`, `time`.

## Responsibility

Native-first byte I/O utilities closing measured gaps in V 0.5.3 `vlib/io`
without colliding with `vlib/io` names or leaking boxed interfaces under
`-gc none`:

| `tasks.byteio` symbol | Measured V 0.5.3 `vlib/io` gap closed |
|---|---|
| `read_exact_ctx[R]` | `vlib/io.read_exact` / `read_all` swallow non-EOF errors via `or { break }`, box `io.Reader` (`memdup` leak under `-gc none`), lack `base.context.Context`, and do not validate `0 <= n <= buf.len` or zero progress |
| `write_all_ctx[W]` | `vlib/io` lacks a cancelable, zero-boxing partial-write loop with `0 < n <= src.len` validation |
| `copy_bounded_ctx[R, W]` | `vlib/io.cp` swallows all read errors via `or { break }`, allocates a plain `[]u8` buffer without `base.resources.Limit` ceiling, boxes interfaces, and ignores `base.context.Context` |
| `LineReader` (`read_line_into`) | `vlib/io.BufferedReader` boxes `io.Reader` and heap-allocates a new `string` per line; `LineReader` writes into caller-provided `[]u8` with hard `max_line_bytes` enforcement and 0 leaks |
| `ByteWriter` | `vlib/io.BufferedWriter` boxes `io.Writer`; `ByteWriter` dispatches statically with explicit `flush_to` and 0 leaks |
| `BytePipe` | Bounded, thread-safe, ref-counted ring pipe implementing native `io.Reader`/`io.Writer` PLUS mid-wait cancelable `read_ctx`/`write_ctx` and explicit `close_write()` half-close |
| `BoundedReader` / `ReaderRef` / `WriterRef` | Zero-boxing dynamic adapters and byte-limited reader safe under `-gc none` |

### Naming Rationale (`tasks.byteio` vs `tasks.io`)
V 0.5.3 rejects `import io` (even aliased) inside any `module io` with
`cannot import 'io' into a module with the same name`. Naming the submodule
`tasks.byteio` preserves direct reuse of `vlib/io.Reader`, `vlib/io.Writer`,
and `vlib/io.Eof` with zero shadowing.

## Error Codes

| Constant | Code | `base.errors.Code` | Trigger |
|---|---|---|---|
| `err_invalid_config` | `30301` | `.invalid_input` | Non-positive buffer/pipe/line limits or `.unset` `CopyOptions.max_bytes` |
| `err_uninitialized` | `30302` | `.invalid_input` | Operation on zero-value or destroyed stream/buffer |
| `err_closed` | `30303` | `.closed` | Write on closed `BytePipe` or read/write on fully closed stream |
| `err_canceled` | `30304` | `.canceled` | Operation canceled via `base.context.Context` |
| `err_deadline_exceeded` | `30305` | `.timeout` | Context deadline expired |
| `err_unexpected_eof` | `30306` | `.corrupt` | `io.Eof` encountered before `read_exact_ctx` filled `dst` |
| `err_short_write` | `30307` | `.internal` | Writer returned `0` bytes without error during `write_all_ctx`/`flush_to` |
| `err_limit_exceeded` | `30308` | `.limit_exceeded` | Source yielded bytes beyond finite `CopyOptions.max_bytes` |
| `err_line_too_long` | `30309` | `.limit_exceeded` | Line length exceeded `LineReaderConfig.max_line_bytes` |
| `err_buffer_too_small` | `30310` | `.invalid_input` | Caller `dst` slice too small to receive line in `read_line_into` |
| `err_invalid_context` | `30311` | `.invalid_input` | Uninitialized `base.context.Context{}` |
| `err_invalid_input` | `30312` | `.invalid_input` | Nil callback or stream returned `n < 0` or `n > buf.len` |
| `err_zero_progress` | `30313` | `.internal` | Reader returned `0` bytes without `io.Eof` or error |
| `err_context_callbacks_full` | `30314` | `.limit_exceeded` | Context callback table full during `BytePipe.read_ctx` / `write_ctx` |

## Public API

```v
pub type ReadFn = fn (voidptr, mut []u8) !int
pub type WriteFn = fn (voidptr, []u8) !int

pub struct TransferProgress {
pub mut:
	bytes_read    u64
	bytes_written u64
}

pub struct CopyOptions {
pub:
	buf_size  int             // >= 1
	max_bytes resources.Limit // .finite or .unlimited (.unset fails closed)
}

pub struct CopyResult {
pub:
	bytes_copied u64
	reached_eof  bool
}

pub struct LineReaderConfig {
pub:
	buf_size       int // >= 1
	max_line_bytes int // >= 1
}

pub struct LineResult {
pub:
	len         int
	has_newline bool
	eof         bool
}

pub struct ByteWriterConfig {
pub:
	buf_size int // >= 1
}

pub struct BytePipeConfig {
pub:
	capacity     int  // >= 1
	zero_on_read bool // opt-in best-effort scrubbing
}
```

- `is_eof(err IError) bool`
- `new_reader_ref(read_fn ReadFn, user_data voidptr) !ReaderRef` (`read(mut buf []u8) !int`)
- `new_writer_ref(write_fn WriteFn, user_data voidptr) !WriterRef` (`write(buf []u8) !int`)
- `read_exact_ctx[R](mut ctx bctx.Context, mut r R, mut dst []u8, mut progress &TransferProgress) !int` (if `progress != nil`, records exact bytes read even on error)
- `write_all_ctx[W](mut ctx bctx.Context, mut w W, src []u8, mut progress &TransferProgress) !int` (if `progress != nil`, records exact bytes written even on error)
- `copy_bounded_ctx[R, W](mut ctx bctx.Context, mut dst W, mut src R, opts CopyOptions, mut progress &TransferProgress) !CopyResult`
- `new_line_reader(cfg LineReaderConfig) !LineReader` (single owner; bind to one logical source between `reset()` calls)
  - `read_from[R](mut ctx bctx.Context, mut r R, mut dst []u8) !int`
  - `read_line_into[R](mut ctx bctx.Context, mut r R, mut dst []u8) !LineResult`
  - `buffered() int`, `cap() int`, `reset()`, `destroy()`
- `new_byte_writer(cfg ByteWriterConfig) !ByteWriter` (single owner; bind to one logical sink between `reset()` calls)
  - `write_to[W](mut ctx bctx.Context, mut w W, src []u8) !int`
  - `flush_to[W](mut ctx bctx.Context, mut w W) !`
  - `buffered() int`, `cap() int`, `reset()`, `destroy()`
- `new_bounded_reader(src ReaderRef, limit u64) !BoundedReader` (`read(mut buf []u8) !int`, `remaining() u64`)
- `new_byte_pipe(cfg BytePipeConfig) !BytePipe` (thread-safe ref-counted handle)
  - `clone_handle() !BytePipe`
  - `try_read(mut buf []u8) !(int, bool)` / `try_write(buf []u8) !(int, bool)` (non-blocking)
  - `read_ctx(mut ctx bctx.Context, mut buf []u8) !int` / `write_ctx(mut ctx bctx.Context, buf []u8) !int` (cooperatively cancelable mid-wait)
  - `read(mut buf []u8) !int` / `write(buf []u8) !int` (native `vlib/io` blocking methods; wait without context until `>= 1` byte or close/EOF)
  - `close_write()`, `close()`, `len() int`, `cap() int`, `is_closed() bool`, `destroy()`

## Key Invariants

1. **Honest cancellation boundary:** `read_exact_ctx`, `write_all_ctx`, and
   `copy_bounded_ctx` check `ctx` before every underlying `read`/`write` call
   (cancellation between native calls; mid-wait cancellation on pipes uses
   `BytePipe.read_ctx`/`write_ctx`).
2. **Count bounds & zero-progress guard:** Every returned count `n` is checked
   for `0 <= n <= buf.len` (`err_invalid_input` otherwise); `n == 0` without
   `io.Eof` fails with `err_zero_progress` (read) or `err_short_write` (write).
3. **Partial progress on error:** When `copy_bounded_ctx` hits finite
   `max_bytes`, it writes at most `max_bytes` bytes into `dst`, records the
   exact count in `progress` (when provided), and returns `err_limit_exceeded`
   only if `src` yields at least one byte beyond `max_bytes` (never writing
   byte `max_bytes + 1`).
4. **Bounded line reads:** `LineReader.read_line_into` never allocates an
   unbounded buffer and enforces `max_line_bytes` strictly (`err_line_too_long`).
