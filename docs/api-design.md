# API Design Guidelines — `radoxv/tasks`

Concise design rules and review checklist for public APIs in `radoxv/tasks`
(Design Standard 0.2). Approved behavioural guarantees live in
`.drift/contracts/tasks-*.toml`; this document defines conventions for evolving
the library consistently.

## 1. Core Principles

1. **Native first.** Reuse V's native `[]T`, `string`, `?T`, `!T`, `IError`,
   `time.Duration`, and `vlib/io` (`io.Reader`, `io.Writer`, `io.Eof`) together
   with `radoxv/base` (`base.errors`, `base.context`, `base.clock`,
   `base.resources`), `radoxv/memory`, and `radoxv/collections`. Introduce new
   types only for measured concurrency, I/O, scheduling, or resilience gaps.
2. **Concrete types before interfaces.** Prefer concrete structs, static
   generic dispatch (`read_exact_ctx[R]`, `write_all_ctx[W]`), and zero-alloc
   function pointer + borrowed `voidptr` seams (`TaskFn[T]`, `WorkFn`,
   `ReaderRef`, `WriterRef`, `CompletionFn`, `base.context.MonotonicClockRef`)
   to avoid interface-boxing `memdup` leaks under V 0.5.3 `-gc none`.
3. **Mechanism over policy.** Never embed hidden defaults in library code.
   Capacities, worker counts, deque sizes, `max_stealers`, line limits,
   `ErrorPolicy`, `ShutdownMode`, `StopMode`, `HandlerErrorPolicy`,
   `RestartPolicy`, `SupervisionStrategy`, `OverrunPolicy`, `JobFailurePolicy`,
   `DstPolicy`, `BackoffKind`, `JitterKind`, `IdempotencyMode`, PRNG seeds,
   `probe_timeout_ns`, `poll_step`, and monotonic clocks are explicit caller
   inputs; unset or zero values fail closed unless explicitly documented as a
   valid non-negative bound (e.g., `BulkheadConfig.max_waiters >= 0`).
4. **Separate construction from activity.** `new_*` constructs locally with zero
   hidden background threads. Activity starts explicitly on `start()` (or
   `spawn_task` / `TaskGroup.spawn`), terminates on `stop()` / `close()`, and
   releases all owned resources (joining any running threads) idempotently on
   `destroy()`.
5. **Fail-closed zero values.** Struct zero values (`Struct{}`) and `.unset`
   enums fail closed on every `!`-returning operation (`err_uninitialized` or
   `err_invalid_config`). Non-fallible query methods (`len()`, `is_done()`,
   `is_closed()`, `stats()`) safely return zero/false values without nil
   dereferences; `close()` and `destroy()` are safe no-ops on zero values.
6. **Uniform `*_into` slice discipline.** `map_into`, `compute_partitions_into`,
   `read_line_into`, and `wait_into` write into caller-supplied slices without
   implicit growth or reallocation, rejecting undersized slices upfront with
   `err_buffer_too_small` / `err_length_mismatch`.
7. **Visible costs, lifetimes, and honest claims.** Document blocking vs
   non-blocking (`try_*`), thread counts, lock scopes, buffer pinning, partial
   I/O non-atomicity, and OS backend capabilities (`epoll` vs `portable`,
   `native_io_uring: false`, in-process actor isolation).
8. **Minimal acyclic dependencies.** Depend solely on `radoxv/base` (`v0.2.4`),
   `radoxv/memory` (`v0.2.0`), `radoxv/collections` (`v0.2.0`), and audited
   V 0.5.3 `vlib`/OS ABI, verified by `python3 tools/check_imports.py`.

## 2. Public Naming Conventions

Use English identifiers: `snake_case` for functions/fields and `PascalCase` for
types. Avoid filler suffixes (`Manager`, `Helper`, `Service`, `Base`, `Impl`).

| Verb / Name | Meaning | Avoid using for |
| --- | --- | --- |
| `new_*` | Construct bounded local controller/value | Spawning hidden background threads |
| `start` / `stop` | Begin/terminate worker/actor execution | Implicitly destroying handles |
| `close` | Monotonic idempotent admission closure | Freeing heap allocations without join |
| `destroy` | Stop if running, join all threads, release resources idempotently | Partial reset |
| `spawn` / `spawn_task` / `fork` | Admit structured child task under bounded scope | Fire-and-forget detached orphan thread |
| `try_submit` / `try_send` / `try_acquire` / `try_take` / `try_push_bottom` | Non-blocking attempt (`!bool`, `!(T, bool)`, or `!Handle`) | Blocking for availability |
| `submit` / `send` / `acquire` / `wait` | Cooperative blocking operation taking `mut ctx bctx.Context` | Unbounded wait ignoring cancellation |
| `read` / `write` | Partial byte I/O allowed; clean EOF via `io.Eof{}` | Guaranteed full transfer |
| `read_exact_ctx` / `write_all_ctx` / `copy_bounded_ctx` | Full transfer loop across partial I/O with cancellation checks between calls and explicit bounds | Claiming rollback on mid-stream I/O error |
| `after` / `every` / `tick` / `next_after` / `next_after_bounded` | Monotonic timing-wheel scheduling & deterministic pure calendar query (unbounded or `SearchBudget`-bounded) | Hidden OS wall-clock or local-TZ reads |
| `allow` / `record_success` / `record_failure` / `cancel_probe` | Explicit epoch/ID-tracked circuit breaker probe lifecycle | Unbounded concurrent half-open probes |

## 3. Absence, Errors, and Codes

- Use `?T` for ordinary absence (`pop_bottom`, `steal`, `next_due_ns`,
  `remaining`, `error_at`) and `!T` for failure conditions (`err_closed`,
  `err_canceled`, `err_deadline_exceeded`, `err_nested_deadlock`,
  `err_stale_handle`, `err_stale_ref`, `err_circuit_open`, `err_bulkhead_full`,
  `err_line_too_long`, `err_unexpected_eof`, etc.). Never invent `!?T`.
- Use disjoint local integer error codes (`30000..30799`) paired with canonical
  `base.errors.Code` categories via `errors.new_literal(...)`. Control flow,
  tests, and DRIFT contracts assert on stable numeric codes and categories,
  never diagnostic prose.

## 4. API Review Checklist

- [ ] Native V/`vlib` + `base`/`memory`/`collections` reused first; new type justifies its gap.
- [ ] Zero values, `.unset` enums, capacities, worker counts, clocks, seeds, and handles fail closed.
- [ ] `new_*` spawns zero background threads; `stop()` / `destroy()` guarantee zero orphan threads.
- [ ] Cooperative blocking operations respect `base.context.Context` cancellation and deadlines without lost wakeups.
- [ ] Ownership, buffer pinning, FFI confinement, and `-gc none` cleanup verified by `make lsan` (0 leaks), `make tsan` (0 data races), and `make lint`.
- [ ] Import DAG stays strictly acyclic (`make check-imports`) with `base`, `memory`, and `collections` as the sole external runtime dependencies.
- [ ] Unit tests, law suites with independent oracles, module docs, and DRIFT contracts stay aligned.
