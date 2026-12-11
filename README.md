# tasks

[![CI](https://github.com/radoxv/tasks/actions/workflows/ci.yml/badge.svg)](https://github.com/radoxv/tasks/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![V 0.5.3](https://img.shields.io/badge/V-0.5.3-5d87bf.svg)
[![8 modules](https://img.shields.io/badge/modules-8-2ea44f.svg)](#modules)
[![GitHub Sponsors](https://img.shields.io/badge/Sponsor-rad--ox-ea4aaa?logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Explicit-lifetime concurrency, I/O, scheduling, and resilience library for **V**:
structured `TaskGroup`/`Task`/`Scope`, bounded worker pools, Chase-Lev
work-stealing scheduler, native-first cancelable byte I/O, `epoll`/portable
reactor, single-writer supervised actors, timing-wheel and calendar scheduling,
and retry/circuit-breaker/rate-limit/bulkhead primitives.

- **Structured lifetimes & zero orphan threads:** `new_*` constructs locally
  without hidden background threads; `start()` / `stop()` / `destroy()` manage
  lifecycles deterministically and join every spawned thread before freeing.
- **Strict mechanism vs policy separation:** capacities, worker counts,
  clocks, jitter seeds, overrun/DST/idempotency/error/shutdown policies are
  explicit. Zero values and `.unset` policies fail closed.
- **Dual memory mode (GC default & `-gc none`):** verified **0 leaks** under
  GCC ASan/LSan/UBSan (`make lsan`) and **0 data races** under ThreadSanitizer
  (`make tsan`).
- **Acyclic Phase-03 DAG:** [`radoxv/base`](https://github.com/radoxv/base)
  (`v0.2.2`), [`radoxv/memory`](https://github.com/radoxv/memory) (`v0.1.0`),
  and [`radoxv/collections`](https://github.com/radoxv/collections) (`v0.1.0`)
  are the **only** external runtime dependencies.

## Installation

Add `tasks` and its three pinned dependencies to your `v.mod`:

```v
Module {
	name: 'my_app'
	version: '0.1.0'
	dependencies: [
		'https://github.com/radoxv/tasks',
		'https://github.com/radoxv/collections',
		'https://github.com/radoxv/memory',
		'https://github.com/radoxv/base',
	]
}
```

Or install directly into `VMODULES`:

```sh
v install https://github.com/radoxv/base
v install https://github.com/radoxv/memory
v install https://github.com/radoxv/collections
v install https://github.com/radoxv/tasks
```

## Quick Start

Run structured concurrent work inside a bounded `TaskGroup` with cooperative
cancellation, guard execution with a circuit `Breaker`, and release every
resource cleanly under `-gc none`.

```v
module main

import base.context as bctx
import base.errors
import sync.stdatomic
import tasks
import tasks.resilience

fn add_work(mut ctx bctx.Context, ud voidptr) ! {
	ctx.check()!
	ptr := unsafe { &u64(ud) }
	stdatomic.fetch_add_u64(ptr, 1)
}

fn run() ! {
	mut br := resilience.new_breaker(resilience.BreakerConfig{
		failure_threshold:    2
		success_threshold:    1
		open_duration_ns:     10_000_000
		half_open_max_probes: 1
		probe_timeout_ns:     50_000_000
		clock:                bctx.system_monotonic_source()
	})!
	defer {
		br.destroy()
	}

	mut probe := br.allow()!
	defer {
		br.cancel_probe(mut probe)
	}

	mut root := bctx.background()
	mut group := tasks.new_group(mut root, tasks.GroupConfig{
		max_tasks:       4
		max_concurrency: 2
		max_errors:      4
		error_policy:    .fail_fast
		max_callbacks:   8
		max_children:    8
	})!
	defer {
		group.destroy()
	}

	mut done_count := u64(0)
	for _ in 0 .. 4 {
		group.spawn(add_work, voidptr(&done_count))!
	}
	report := group.wait(mut root) or {
		br.record_failure(mut probe) or { errors.destroy_error(err) }
		return err
	}
	br.record_success(mut probe)!
	assert report.succeeded == 4
	assert stdatomic.load_u64(&done_count) == 4
	assert br.state() == .closed
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('tasks quick start failed')
		exit(1)
	}
}
```

See the [runnable example](examples/basic/main.v) for a full tour covering
structured groups, worker pools, Chase-Lev work stealing, cancelable byte I/O,
reactor wakeups and timers, supervised actors, timing wheels, cron schedules,
and resilience primitives.

## Modules

Root module `tasks.v` (`import tasks`) exposes `tasks.version` alongside seven
submodules (eight ecosystem surfaces total; `tasks.byteio` replaces a top-level
`io` submodule to preserve native interoperability with `vlib/io` on V 0.5.3):

| Module | Import | Use it for |
|---|---|---|
| [Tasks](docs/modules/tasks.md) | `import tasks` | Structured `Scope`, single-value `Task[T]`, bounded `TaskGroup`, explicit `ErrorPolicy` (`.fail_fast` / `.collect_all`) |
| [Workers](docs/modules/workers.md) | `import tasks.workers` | Bounded `Pool` with backpressure, nested-pool deadlock detection, disjoint `Partition`, `for_each`, and order-preserving `map_into` |
| [Workers Stealing](docs/modules/workers-stealing.md) | `import tasks.workers.stealing` | Lock-free bounded Chase-Lev `WorkDeque[T]`, `WorkerLocal`, work-stealing `Scheduler`, and fork/join `JoinGroup` |
| [ByteIO](docs/modules/byteio.md) | `import tasks.byteio` | Native `vlib/io` cancelable `read_exact_ctx`/`write_all_ctx`/`copy_bounded_ctx`, bounded `LineReader`/`ByteWriter`, `BytePipe`, `BoundedReader`, zero-boxing `ReaderRef`/`WriterRef` |
| [Reactor](docs/modules/reactor.md) | `import tasks.reactor` | Generational `Registration`, Linux `epoll`+`eventfd` / portable wakeup reactor, monotonic timers, and bounded `CompletionOp` dispatch |
| [Actors](docs/modules/actors.md) | `import tasks.actors` | Self-contained bounded `Mailbox[M]`, generational `ActorRef[M]`, single-writer `Actor[S, M]`, and restart-budget `Supervisor` (0 `state` dependency) |
| [Schedule](docs/modules/schedule.md) | `import tasks.schedule` | Monotonic hashed timing-wheel `WheelScheduler`, generational `JobId` cancellation, periodic `OverrunPolicy`, and explicit-TZ/DST civil cron `Schedule` |
| [Resilience](docs/modules/resilience.md) | `import tasks.resilience` | Seeded `RetryPolicy` with idempotency attestation and retry budget, atomic `Breaker`, integer token-bucket `Limiter`, and `Bulkhead` concurrency gate |

`flow`, `flow.window`, and `telemetry` belong to the separate `radoxv/flow`
repository and are intentionally out of scope here.

## Documentation

- [Architecture and acyclic DAG](docs/architecture.md) · [API design](docs/api-design.md)
- [Ownership, lifetime (`-gc none`), threads, and error atomicity](docs/ownership-lifetime.md) · [Mathematical laws](docs/laws.md)
- [DRIFT contracts](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md)
- [Release checklist](docs/release.md)

## Verification & Development

Verified baseline: **V 0.5.3** (`.v-version`, `tools/v-commit`),
**`vlint` 0.3.2** (semantic rules, `vlint.toml` schema v2), and **DRIFT 0.15.0** (`tools/drift/revision`,
8 contracts / 80 cases). Install `radoxv/base` 0.2.2, `radoxv/memory` 0.1.0,
and `radoxv/collections` 0.1.0 in `~/.vmodules/` or check them out as siblings.

```sh
export V_C_ERROR_BUG_REPORT_DISABLED=1
make check   # full gate: imports, docs, ext-probe, fmt, vet, test, lsan, tsan, lint, drift, provenance
make package # reproducible source archive and SHA256SUMS in .build/dist
```

<details>
<summary>Individual verification targets</summary>

```sh
make check-imports     # enforce acyclic DAG and strict base+memory+collections+vlib allow-list
make check-docs        # verify version parity, Markdown links, DRIFT counts, and Quick Start snippet
make ext-probe         # verify external VMODULES consumer imports + execution (GC and -gc none + LSan)
make fmt               # verify V formatting
make vet               # reject any v vet diagnostic
make test              # run all unit/law suites + example (GC default)
make lsan              # run all test suites + example under -gc none + ASan/LSan/UBSan (0 leaks)
make tsan              # run all concurrent suites under -gc none + ThreadSanitizer (0 data races)
make lint              # run vlint policy check (gc_none = true, v_version = 0.5.3)
make drift-check       # validate .drift/ config, profile, and 8 contracts
make drift-gate        # execute tools/drift/tests/ bridge suite + contract mutants and run drift gate
make bridge-provenance # verify SHA-256 digests of vendored tools/drift/bridges/drift_v
```

</details>

[Organization CI](https://github.com/radoxv/.github) runs documentation checks,
native Linux and Windows tests, and Linux sanitizer and lint checks under a
single `ci-gate`. It selects the latest compatible `vlint` release for
`vlint.toml` and verifies the archive checksum. The local DRIFT gate is
separate from ordinary CI.

## Community & Support

- [Contributing](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md) · [Code of Conduct](https://github.com/radoxv/.github/blob/main/CODE_OF_CONDUCT.md)
- [Support](https://github.com/radoxv/.github/blob/main/SUPPORT.md) · [Security reporting](.github/SECURITY.md) · [Changelog](CHANGELOG.md)
- Sponsor development on GitHub Sponsors: [rad-ox](https://github.com/sponsors/rad-ox)

## License

MIT License ([`LICENSE`](LICENSE)).
