# Architecture — `radoxv/tasks`

`radoxv/tasks` is a Phase-03 Core/Infra V concurrency, I/O, scheduling, and
resilience library depending **exclusively** on `radoxv/base` (`v0.2.0`),
`radoxv/memory` (`v0.1.0`), and `radoxv/collections` (`v0.1.0`) plus pinned
V 0.5.3 `vlib` and OS/C ABI, with a strictly acyclic import DAG.

## 1. Repository Layout

Root-level V module layout (`v.mod` with `name: 'tasks'` at repository root
alongside `tasks.v` and seven submodule trees) ensures identical import paths
(`import tasks`, `import tasks.workers`, `import tasks.workers.stealing`,
`import tasks.byteio`, `import tasks.reactor`, `import tasks.actors`,
`import tasks.schedule`, `import tasks.resilience`) inside the repository and
from external `VMODULES` consumers (verified by `make ext-probe`).

```text
tasks.v                           # Layer 0: root module `tasks` (Scope, Task[T], TaskGroup, ErrorPolicy)
workers/                          # Layer 1: `tasks.workers` (Pool, Partition, for_each, map_into, WorkerStats)
workers/stealing/                 # Layer 2: `tasks.workers.stealing` (WorkDeque[T], WorkStealer[T], WorkerLocal, Scheduler, JoinGroup)
byteio/                           # Layer 0: `tasks.byteio` (native vlib/io cancelable ops, BufferedReader/Writer, BytePipe, ReaderRef/WriterRef)
reactor/                          # Layer 1: `tasks.reactor` (Reactor, Registration, monotonic timers, CompletionOp; Linux epoll+eventfd + portable)
actors/                           # Layer 1: `tasks.actors` (Mailbox[M], ActorRef[M], single-writer Actor[S, M], Supervisor)
schedule/                         # Layer 1: `tasks.schedule` (timing-wheel Scheduler, JobId, OverrunPolicy, civil cron Schedule + TimezoneSpec/DstPolicy)
resilience/                       # Layer 0: `tasks.resilience` (RetryPolicy, Breaker, Limiter, Bulkhead)
docs/
  architecture.md                 # This document
  api-design.md                   # API design conventions and checklist
  ownership-lifetime.md           # GC default & -gc none ownership, thread join, Chase-Lev ordering, FFI/buffer lifetimes, error atomicity
  laws.md                         # Mathematical laws and independent oracles per module
  contract.md                     # DRIFT 0.3 assurance boundary
  testing.md                      # Verification strategy (unit, laws, LSan, TSan, vlint, DRIFT)
  governance.md                   # Owner-controlled DRIFT governance activation
  evidence.md                     # Evidence capture and reproducibility
  release.md                      # Release and packaging checklist
  modules/                        # Per-module public API & invariant specs (8 files)
.drift/
  config.toml                     # Area configuration (owner approval required)
  profiles/tasks-api@1.toml       # Typed domain profile
  contracts/tasks-*.toml          # 8 behavioural contracts (1 per surface)
vlint.toml                        # Fail-closed vlint policy (gc_none = true, v_version = "0.5.3", VL040-VL046 errors)
examples/basic/                   # Compilable runnable tour across all 8 surfaces
tools/                            # Dev-only scripts, tools/v-commit, and tools/drift/ (bridge, tests, runners)
```

## 2. Strictly Acyclic DAG (External & Internal)

Production runtime imports flow strictly downward and are audited by an
explicit per-module allow-list and forbidden-prefix list (`codec`, `kernels`,
`flow`, `storage`, `wire`, `ai`, `check`, `state`, `drift_v`, `cpu`, `data`,
`geometry`) in `python3 tools/check_imports.py`:

```text
radoxv/tasks (Phase 03 — Core / Infra, parallel to codec):
  Layer 2:  tasks.workers.stealing ──► tasks, tasks.workers, collections.queue, memory, base.{errors,context}, vlib:{sync,sync.stdatomic,time}
  Layer 1:  tasks.workers          ──► tasks, collections.queue, memory, base.{errors,context}, vlib:{sync,sync.stdatomic,time}
  Layer 0:  tasks                  ──► memory, base.{errors,context}, vlib:{sync,sync.stdatomic,time}
            tasks.byteio           ──► memory, base.{errors,context,resources}, vlib:{io,sync,sync.stdatomic,time}
            tasks.reactor          ──► collections.slots, memory, base.{errors,context}, vlib:{sync,sync.stdatomic,time}
            tasks.actors           ──► collections.{queue,slots}, memory, base.{errors,context}, vlib:{sync,sync.stdatomic,time}
            tasks.schedule         ──► collections.slots, memory, base.{errors,context,clock}, vlib:{sync,sync.stdatomic,time}
            tasks.resilience       ──► memory, base.{errors,context,clock,resources}, vlib:{sync,sync.stdatomic,time}

Sole external runtime dependencies:
  radoxv/collections (v0.1.0)      ──► radoxv/memory, radoxv/base
  radoxv/memory      (v0.1.0)      ──► radoxv/base
  radoxv/base        (v0.2.0)      ──► vlib only
```

### Runtime vs Dev Import Separation

| Relation kind | Modules / artifacts | Enters runtime DAG? |
|---|---|---|
| `runtime_import` | Edges shown above (`tasks.*`, `collections.*`, `memory`, `base.*`, `io`, `sync`, `sync.stdatomic`, `time`) | Yes |
| `test_import` | `*_test.v` files across repo root and all submodules (including POSIX test pipe helpers in `reactor_test.v`) | No (test build only) |
| `tool` | `tools/*.py`, `vlint`, `drift`, `tools/drift/bridges/drift_v` | No |
| `concept` | Design-level links (`tasks.actors` -> deferred `state`; `flow` -> `tasks`) | No |

## 3. Key Architectural Decisions

### A. Why `tasks.byteio` Instead of `tasks.io` (Empirical V 0.5.3 Finding)
In the V6 ecosystem plan, `radoxv/tasks` absorbs the `io` and `reactor`
surfaces so no top-level `io` repository shadows `vlib/io`. Compile-probing a
`tasks/io/` (`module io`) submodule on pinned V 0.5.3 (`c53fad0`) proved a hard
compiler error:

```text
error: cannot import `io` into a module with the same name
```

Even `import io as vio` is rejected inside any file declared `module io`. That
would prevent the submodule from reusing `vlib/io.Reader`, `vlib/io.Writer`,
and `vlib/io.Eof` directly, violating Design Standard 0.2 Rule 1 (Native first).
Naming the submodule `tasks.byteio` (`byteio/`, `module byteio`) eliminates all
shadowing for both library code and consumers (`import io` alongside
`import tasks.byteio` needs zero aliases).

### B. Native-First `vlib/io` Without Interface-Boxing Leaks Under `-gc none`
Compile-probing `io.Reader` under V 0.5.3 `-gc none` + LSan showed that passing
a struct value as an `io.Reader` interface parameter boxes the value via
`memdup` and leaks 16–72 bytes. Therefore:
1. Concrete streams (`BytePipe`, `BoundedReader`, `ReaderRef`, `WriterRef`)
   implement V's native `io.Reader` (`read(mut []u8) !int` returning `io.Eof{}`)
   and `io.Writer` (`write([]u8) !int`) methods so they interoperate directly
   with `vlib/io`.
2. Cancelable and buffered algorithms (`read_exact_ctx[R]`, `write_all_ctx[W]`,
   `copy_bounded_ctx[R, W]`, `LineReader.read_from[R]`,
   `LineReader.read_line_into[R]`, `ByteWriter.write_to[W]`,
   `ByteWriter.flush_to[W]`) dispatch statically over concrete `R`/`W`,
   achieving **0 leaks** under `-gc none` + LSan. Callers needing type-erased
   dispatch under `-gc none` use zero-alloc `ReaderRef` / `WriterRef`.

### C. Self-Contained `tasks.actors` (Zero Dependency on Deferred `state`)
The historical registry listed a conceptual relation from `actors` to `state`
(deferred to Phase 07). `tasks.actors` is strictly self-contained: bounded
mailboxes wrap `collections.queue.Queue[M]`, actor state `S` is caller-typed
and mutated exclusively inside the actor's single-writer loop, addresses use
incarnation-bound generational `ActorRef[M]`, and `Supervisor` is a synchronous
deterministic restart-budget controller over generational `ChildHandle`s with
zero dependency on any future `state` repository.

### D. Honest Cross-Platform `tasks.reactor` (Linux `epoll` + Portable Backend)
- On **Linux** (`reactor/reactor_linux.c.v`), `Reactor` uses native
  `epoll_create1(EPOLL_CLOEXEC)` and `eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)`
  for O(1) level-triggered readiness multiplexing and lock-free cross-thread
  wakeups. Each `epoll_event.data.u64` carries `(u64(slot) << 32) | u64(gen)`
  (with `0xffff_ffff << 32` reserved exclusively for the `eventfd` wake cookie)
  so stale events after `deregister()` are deterministically discarded.
- On **Windows / non-Linux** (`reactor/reactor_default.c.v`, using V's standard
  `_default.c.v` platform fallback), `Reactor` provides an honest portable
  wakeup, monotonic timer, and bounded completion loop, reporting
  `BackendKind.portable` and `native_fd_readiness: false`, and failing closed
  with `err_unsupported` if POSIX fd registration is requested.
- `BackendCapabilities.native_io_uring` is honestly reported as `false`; the
  bounded `CompletionOp` submission/completion seam executes on the
  single-waiter `wait_into()` thread and tags each delivered `Event` with its
  unique `completion_id` so callers know exactly which pinned buffer may be
  released.

### E. Lock-Free TSan-Clean Chase-Lev `WorkDeque[T]`
In C11 and ThreadSanitizer, a classic Chase-Lev deque storing arbitrary generic
multi-word `T` inline in a circular buffer has a data race when a slow thief
reads `buf[t & mask]` concurrently with an owner wrapping around and writing
`buf[b & mask]`. `tasks.workers.stealing.WorkDeque[T]` eliminates that race by
storing only **slot indices (`u64`)** in the Chase-Lev ring (all accesses via
`sync.stdatomic` `seq_cst` operations) backed by a single-popper multi-pusher
tagged atomic Treiber free-slot stack (`next_free` also atomic `u64`) with
explicit `max_stealers` slot headroom (`total_slots = capacity + max_stealers`).
A thief captures `s = ring[t & mask]` **before** CAS on `top` and reads
`slots[s]` **only after winning CAS**, guaranteeing exclusive access to
`slots[s]` until the thief copies `T` and returns `s` to the free stack.

### F. Scope Boundary with `radoxv/flow`
`flow`, `flow.window`, and `telemetry` belong to `radoxv/flow` and are not
implemented in `radoxv/tasks`.

### G. Stable Disjoint Error Code Ranges + `base.errors.Code` Categories
Every error across all 8 modules is returned via
`base.errors.new_literal(local_code, category, 'static literal')` (zero heap
string leaks under `-gc none`):

| Module | Local code range |
|---|---|
| `tasks` | `30000..30099` |
| `tasks.workers` | `30100..30199` |
| `tasks.workers.stealing` | `30200..30299` |
| `tasks.byteio` | `30300..30399` |
| `tasks.reactor` | `30400..30499` |
| `tasks.actors` | `30500..30599` |
| `tasks.schedule` | `30600..30699` |
| `tasks.resilience` | `30700..30799` |

## 4. Module Specifications

- [tasks](modules/tasks.md) · [workers](modules/workers.md) · [workers.stealing](modules/workers-stealing.md) · [byteio](modules/byteio.md)
- [reactor](modules/reactor.md) · [actors](modules/actors.md) · [schedule](modules/schedule.md) · [resilience](modules/resilience.md)
- [Ownership & Lifetime](ownership-lifetime.md) · [Mathematical Laws](laws.md) · [API Design Guidelines](api-design.md)
