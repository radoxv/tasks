# Verification Strategy — `radoxv/tasks`

Verification separates native unit and law suites, Linux `-gc none`
ASan/LSan/UBSan checks, GCC ThreadSanitizer concurrency checks, static policy
linting, documentation and import audits, external consumer probes, and
owner-controlled DRIFT contract gates.

## Verification Gates

| Command | Scope | Pass criterion |
|---|---|---|
| `make check-imports` (`python3 tools/check_imports.py`) | All production `.v` files across root, 7 submodules, and `examples/` | 0 import cycles, 0 forbidden dependencies (`codec`, `kernels`, `flow`, `storage`, `wire`, `ai`, `check`, `state`, `drift_v`, `cpu`, `data`, `geometry`), strictly allow-listed `base` + `memory` + `collections` + `vlib` |
| `make check-docs` | Version parity, Markdown links, DRIFT counts, all 8 module docs, and README Quick Start | Documentation checks pass and Quick Start compiles under `-W -gc none -check` |
| `make ext-probe` | External `VMODULES` consumer importing `tasks` and all 7 submodules | Compiles and **executes** cleanly under both default GC and `-gc none` + ASan/LSan/UBSan (`0` leaks) |
| `make fmt` | Root `*.v`, all submodule dirs, `examples/` | 0 formatting diffs (`v fmt -verify`) |
| `make vet` | Root `*.v`, all submodule dirs, `examples/` | 0 diagnostics (empty stdout/stderr) |
| `make test` (`python3 tools/test.py`) | Every `*_test.v` + `examples/**/main.v` (GC default) | All unit, boundary, negative, concurrency, model, and law suites pass; examples exit 0 |
| `make lsan` | Every `*_test.v` (depth `<= 3`) and `examples/*/main.v` compiled under `-gc none` + GCC ASan/LSan/UBSan | **0 leaks** (`LSAN_OPTIONS=exitcode=23`), 0 ASan/UBSan/UAF/OOB findings |
| `make tsan` | Concurrent unit & law suites across all 8 modules under `-gc none` + GCC ThreadSanitizer with `setarch -R` | **0 data races** reported |
| `make lint` | `vlint` schema v2 config and semantic rule checks (`gc_none = true`, `v_version = "0.5.3"`; shared CI resolves the latest compatible release) | 0 errors and **0 warnings** |
| `make drift-check` | `.drift/` config, profile, and 8 contracts | `drift check .drift` passes with 0 findings |
| `make drift-gate` | Local development DRIFT pilot (`bridge-provenance` + `tools/drift/tests/` + fresh contract mutants) | All 8 contracts `verified` and mutants `killed` (after owner approval; release uses `bash tools/drift/run-drift.sh release`) |
| `make bridge-provenance` | `tools/drift/bridges/drift_v/PROVENANCE.sha256` | All vendored bridge SHA-256 digests match |

## Required Test Categories per Module

Every module ships both focused unit/boundary/negative/concurrency tests
(`<mod>_test.v`) and mathematical law / deterministic model tests
(`<mod>_laws_test.v`):

1. **Boundary & negative inputs:** zero values (`Struct{}`), `.unset` policy
   enums, zero/negative capacities and worker counts, non-power-of-two
   `WorkDeque` capacity, nil callbacks, uninitialized `base.context.Context`,
   stale and cross-instance handles (`Registration`, `TimerHandle`, `ActorRef`,
   `JobId`, `BreakerProbe`), nested worker-pool deadlock, `u64` delay/duration
   overflow, invalid cron syntax/ranges, impossible calendar dates (e.g., Feb 30),
   `max_line_bytes` exceeded, zero-progress read/write loops, and non-idempotent
   retry rejection.
2. **Structured concurrency & teardown:** every test verifies zero orphan
   threads on normal exit, cancellation, error under `.fail_fast`, `.collect_all`,
   and early `destroy()` without calling `wait()` or `stop()`.
3. **Deterministic time & independent oracles (`base.clock.ManualClock`):**
   timing wheel firing order, periodic overrun coalescing/catch-up, cron/DST
   evaluation against brute-force minute-by-minute oracle, retry backoff/jitter
   bounds with pinned seeds, circuit-breaker state machine against reference
   automaton, token bucket integer-rate conservation, Chase-Lev deque
   single-threaded + multi-threaded conservation (every pushed item popped or
   stolen exactly once), and partial-I/O chunk-splitting equivalence against
   reference byte buffers.
4. **Concurrency & lost-wakeup stress under `make tsan`:** multi-threaded
   `TaskGroup` fail-fast cancellation, worker pool backpressure + drain/cancel
   shutdown, Chase-Lev owner vs multiple thieves stress, `BytePipe` concurrent
   reader/writer + mid-wait cancellation, `Reactor` cross-thread `wake()` +
   deregister stale-event filtering + Linux POSIX pipe readiness, `Actor`
   concurrent multi-sender FIFO + stale ref after stop, `Supervisor` restart
   budget window, and concurrent `Breaker`/`Limiter`/`Bulkhead` contention.
5. **Memory safety under `-gc none`:** every success and error path frees all
   owned handles and caught `IError` values (`errors.destroy_error(err)`),
   proven by `make lsan` with 0 leaked bytes.

## Claim Boundaries

- Fixed-seed model tests and TSan stress runs provide strong empirical
  falsification, not formal model-checking exhaustion across all OS thread
  interleavings.
- `tasks.reactor` does not claim native `io_uring`, `kqueue`, or `IOCP`;
  `capabilities()` reports `.epoll` on Linux and `.portable` elsewhere with
  `native_io_uring: false`.
- `tasks.actors` enforces in-process single-writer state isolation, not OS
  process sandboxing for untrusted code.
- `tasks.schedule` timing wheels and `tasks.resilience` limiters do not claim
  hard real-time WCET bounds.
- Ordinary CI is not the protected DRIFT release gate; see `docs/governance.md`.
