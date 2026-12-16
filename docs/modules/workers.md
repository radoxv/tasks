# Module `tasks.workers`

Import: `import tasks.workers`
Source: `workers/workers.v`
Error codes: `30100..30199`
Runtime dependencies: `tasks`, `collections.queue`, `memory`, `base.errors`, `base.context`, `sync`, `sync.stdatomic`, `time`.

## Responsibility

Fixed-size bounded worker pool (`Pool`) with explicit lifecycle separation
(`new_pool` -> `start` -> `stop` -> `destroy`), bounded queue backpressure,
nested-pool deadlock detection (including self-`stop`), disjoint
`compute_partitions_into`, `for_each`, order-preserving `map_into[I, O]` with
alias/overlap rejection, opt-in guided self-scheduling (`for_each_guided`,
`map_into_guided[I, O]`, `compute_guided_chunk_size`), and consistent
`WorkerStats`.

## Error Codes

| Constant | Code | `base.errors.Code` | Trigger |
|---|---|---|---|
| `err_invalid_config` | `30101` | `.invalid_input` | Non-positive `worker_count`, `queue_capacity`, `chunk_size`, `max_callbacks`, `max_children`, or `.unset` policy |
| `err_uninitialized` | `30102` | `.invalid_input` | Operation on zero-value or destroyed `Pool` |
| `err_not_started` | `30103` | `.conflict` | Submission or batch operation before `start()` |
| `err_already_started` | `30104` | `.conflict` | Calling `start()` more than once |
| `err_closed` | `30105` | `.closed` | Submission after `stop()` |
| `err_canceled` | `30106` | `.canceled` | Blocking operation canceled via `ctx` |
| `err_deadline_exceeded` | `30107` | `.timeout` | Blocking operation deadline expired |
| `err_nested_deadlock` | `30108` | `.conflict` | Blocking `submit`, `for_each`, `map_into`, or `stop` called from a worker of the same `Pool` |
| `err_invalid_input` | `30109` | `.invalid_input` | Nil callback, negative `total_len`, or overlapping `input`/`out` buffers in `map_into` |
| `err_length_mismatch` | `30110` | `.invalid_input` | `map_into` called with `input.len != out.len` |
| `err_batch_failed` | `30111` | `.internal` | One or more chunks failed under `.collect_all` in `for_each` or `map_into` |
| `err_context_callbacks_full` | `30112` | `.limit_exceeded` | Context callback table full during blocking wait |
| `err_buffer_too_small` | `30113` | `.invalid_input` | `compute_partitions_into` `out.len` smaller than required partition count |
| `err_invalid_context` | `30114` | `.invalid_input` | Uninitialized `base.context.Context{}` |

## Public API

```v
pub enum ShutdownMode {
	unset
	drain
	cancel_now
}

pub struct PoolConfig {
pub:
	worker_count   int  // >= 1
	queue_capacity int  // >= 1
	max_callbacks  int  // >= 1
	max_children   int  // >= 1
	zero_on_pop    bool // opt-in best-effort scrubbing
}

pub type WorkFn = fn (mut bctx.Context, voidptr) !

pub struct Partition {
pub:
	index int
	start int
	end   int
}

pub type ChunkFn = fn (mut bctx.Context, Partition, voidptr) !
pub type MapFn[I, O] = fn (mut bctx.Context, I, voidptr) !O

pub struct BatchOptions {
pub:
	chunk_size    int               // >= 1
	error_policy  tasks.ErrorPolicy // != .unset
	max_callbacks int               // >= 1
	max_children  int               // >= 1
}

pub struct GuidedOptions {
pub:
	min_chunk     int               // >= 1
	factor        int               // >= 1 (k in ceil(remaining / (k * worker_count)))
	error_policy  tasks.ErrorPolicy // != .unset
	max_callbacks int               // >= 1
	max_children  int               // >= 1
}

pub struct WorkerStats {
pub:
	worker_count   int
	queue_len      int
	queue_cap      int
	active_workers int
	submitted      u64
	completed      u64
	failed         u64
	discarded      u64
	rejected_full  u64
	running        bool
	closed         bool
}
```

Thread-safety: `Pool` is ref-counted (`clone_handle() !Pool` allows safe
cross-thread `try_submit`/`submit`/`stats`); `start()`/`stop()`/`destroy()` are
invoked by the owning controller outside pool workers.

- `new_pool(cfg PoolConfig) !Pool` (0 threads spawned)
- `(p &Pool) clone_handle() !Pool`
- `(mut p Pool) start() !` (publishes all worker TIDs via startup barrier before returning)
- `(mut p Pool) try_submit(work WorkFn, user_data voidptr) !bool` (non-blocking; safe from workers)
- `(mut p Pool) submit(mut ctx bctx.Context, work WorkFn, user_data voidptr) !`
- `(mut p Pool) for_each(mut ctx bctx.Context, opts BatchOptions, total_len int, work ChunkFn, user_data voidptr) !`
- `map_into[I, O](mut p Pool, mut ctx bctx.Context, opts BatchOptions, input []I, mut out []O, map_fn MapFn[I, O], user_data voidptr) !`
- `compute_guided_chunk_size(remaining int, worker_count int, min_chunk int, factor int) !int`
- `(mut p Pool) for_each_guided(mut ctx bctx.Context, opts GuidedOptions, total_len int, work ChunkFn, user_data voidptr) !`
- `map_into_guided[I, O](mut p Pool, mut ctx bctx.Context, opts GuidedOptions, input []I, mut out []O, map_fn MapFn[I, O], user_data voidptr) !`
- `(mut p Pool) stop(mode ShutdownMode) !`
- `(p &Pool) stats() WorkerStats`
- `(p &Pool) is_worker_thread() bool`
- `(mut p Pool) destroy()`
- `compute_partitions_into(total_len int, chunk_size int, mut out []Partition) !int`

## Key Invariants

1. **Bounded worker threads & queue:** Exactly `worker_count` OS threads run
   between `start()` and `stop()`; pending jobs are bounded by `queue_capacity`.
2. **Synchronized nested-deadlock guard:** `start()` synchronizes worker TID
   registration before returning. Calling `submit`, `for_each`, `map_into`, or
   `stop` from one of `p`'s own workers fails closed immediately with
   `err_nested_deadlock` BEFORE mutating admission or closed state.
3. **Disjoint chunking, alias rejection & uniform `ErrorPolicy`:** `map_into`
   rejects `input.len != out.len` (`err_length_mismatch`) and any overlapping
   backing byte ranges (`err_invalid_input`) upfront. Both `for_each` and
   `map_into` wait for every admitted chunk (including canceled/discarded)
   before returning; under `.fail_fast` the first chunk error cancels sibling
   chunks and propagates its code/category, while under `.collect_all` all
   chunks run and `err_batch_failed` is returned if any failed.
4. **Conservation across shutdown modes:** `stop(.drain)` completes every
   admitted job (`completed + failed == submitted`, `discarded == 0`);
   `stop(.cancel_now)` cancels worker context, discards unstarted queued jobs
   (`completed + failed + discarded == submitted`), and joins all workers.
5. **Opt-in guided self-scheduling:** `for_each_guided` and `map_into_guided`
   submit at most `min(worker_count, ceil(total_len / min_chunk))` worker
   drivers that dynamically claim disjoint ranges `[start, end)` from a
   lock-free atomic cursor using `min(remaining, max(min_chunk, ceil(remaining
   / (factor * worker_count))))`, preserving exact index-preserving outputs,
   overlap rejection, nested-deadlock checks, `ErrorPolicy`, and cancellation
   (never returning success while `cursor < total_len`). `Partition.index` is
   unique across claimed chunks (`0..K-1`), not guaranteed monotonic with
   `Partition.start`.
