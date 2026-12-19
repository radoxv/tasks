# tasks

[![CI](https://img.shields.io/github/actions/workflow/status/radoxv/tasks/ci.yml?branch=main&label=CI&style=flat-square)](https://github.com/radoxv/tasks/actions/workflows/ci.yml)
![V 0.5.3](https://img.shields.io/badge/V-0.5.3-5D87BF?style=flat-square)
[![License: MIT](https://img.shields.io/badge/license-MIT-455A64?style=flat-square)](LICENSE)
[![Sponsor](https://img.shields.io/badge/sponsor-rad--ox-EA4AAA?style=flat-square&logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Structured concurrency, cancelable byte I/O, reactors, actors, schedulers, and
resilience primitives for V.

- **No orphan threads:** constructors never spawn hidden background workers; `stop()` and `destroy()` join every thread before freeing resources.
- **Explicit tuning:** worker counts, queue limits, clocks, jitter seeds, and error/overrun policies are configured up front; `.unset` values return errors.
- **GC and `-gc none`:** depends only on `base`, `memory`, and `collections`; Linux CI runs ASan/LSan/UBSan and TSan.

## Installation

Add `tasks` and its direct dependencies to your `v.mod` (exact tested refs live in [`.github/workflows/ci.yml`](.github/workflows/ci.yml)):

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

Or install into `VMODULES`:

```sh
v install https://github.com/radoxv/base
v install https://github.com/radoxv/memory
v install https://github.com/radoxv/collections
v install https://github.com/radoxv/tasks
```

For verified multi-module installation from pinned release tarballs, see the
[organization distribution guide](https://github.com/radoxv/.github/blob/main/README.md#ecosystem-bill-of-materials-bom-and-clean-room-smoke-test)
([`ecosystem/versions.json`](https://github.com/radoxv/.github/blob/main/ecosystem/versions.json)
and [`tools/bootstrap_vmodules.py`](https://github.com/radoxv/.github/blob/main/tools/bootstrap_vmodules.py)).

## Quick Start

Run concurrent jobs inside a bounded `TaskGroup` guarded by a circuit `Breaker`:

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
	assert report.succeeded == 4 && stdatomic.load_u64(&done_count) == 4 && br.state() == .closed
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('tasks quick start failed')
		exit(1)
	}
}
```

See [`examples/basic/main.v`](examples/basic/main.v) for worker pools,
work-stealing, cancelable byte I/O, reactor timers, supervised actors, timing
wheels, and cron schedules (verified leak-free with `make lsan`).

## Modules

`tasks.byteio` is named to avoid colliding with `vlib/io`.

| Module | Import | Summary |
| :--- | :--- | :--- |
| [Tasks](docs/modules/tasks.md) | `import tasks` | Structured `Scope`, `Task[T]`, bounded `TaskGroup`, `ErrorPolicy` (`.fail_fast` / `.collect_all`) |
| [Workers](docs/modules/workers.md) | `import tasks.workers` | Bounded `Pool` with backpressure, nested-pool deadlock checks, `Partition`, `for_each`, `map_into`, guided self-scheduling (`for_each_guided`, `map_into_guided`) |
| [Workers Stealing](docs/modules/workers-stealing.md) | `import tasks.workers.stealing` | Lock-free Chase-Lev `WorkDeque[T]` (`steal_batch_into`), `WorkerLocal`, small-batch work-stealing `Scheduler`, `JoinGroup` |
| [ByteIO](docs/modules/byteio.md) | `import tasks.byteio` | Cancelable `read_exact_ctx`/`write_all_ctx`/`copy_bounded_ctx`, `LineReader`, `ByteWriter`, `BytePipe`, `ReaderRef`/`WriterRef` |
| [Reactor](docs/modules/reactor.md) | `import tasks.reactor` | Generational `Registration`, coalesced-wakeup Linux `epoll`+`eventfd` / portable reactor, monotonic timers, `CompletionOp` |
| [Actors](docs/modules/actors.md) | `import tasks.actors` | Bounded `Mailbox[M]`, generational `ActorRef[M]`, single-writer `Actor[S, M]`, restart-budget `Supervisor`, Deficit Round Robin `DrrDispatcher[M]` |
| [Schedule](docs/modules/schedule.md) | `import tasks.schedule` | Hashed timing-wheel `WheelScheduler`, `JobId` cancellation, `OverrunPolicy`, timezone/DST cron `Schedule` |
| [Resilience](docs/modules/resilience.md) | `import tasks.resilience` | Seeded `RetryPolicy` with retry budget, atomic `Breaker`, token-bucket `Limiter`, `Bulkhead` |

Streaming pipelines and event-time windows live in `radoxv/flow`.

## Documentation

- [Architecture & Import DAG](docs/architecture.md) · [API Design](docs/api-design.md)
- [Ownership, Lifetime & Threads](docs/ownership-lifetime.md) · [Mathematical Laws](docs/laws.md)
- [Behaviour Contracts (DRIFT)](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md) · [Release Checklist](docs/release.md)

## Verification & Development

Pins live in [`.v-version`](.v-version), [`tools/v-commit`](tools/v-commit),
[`vlint.toml`](vlint.toml), [`tools/drift/cli-version`](tools/drift/cli-version),
and [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (8 contracts / 107
cases, including the reactor draft). Install `base`, `memory`, and `collections` in
`~/.vmodules` or as sibling checkouts.

```sh
V_C_ERROR_BUG_REPORT_DISABLED=1 make check   # full local verification gate
make package                                  # reproducible source archive and SHA256SUMS in .build/dist
```

<details>
<summary>Individual verification targets</summary>

```sh
make check-imports     # enforce acyclic DAG and base + memory + collections allow-list
make check-docs        # version parity, Markdown links, DRIFT counts, Quick Start check
make ext-probe         # external VMODULES consumer build (GC default and -gc none)
make fmt               # check V formatting
make vet               # reject any v vet diagnostic
make test              # run native unit/law suites + example (GC default)
make lsan              # run suites + example under -gc none + ASan/LSan/UBSan
make tsan              # run concurrent suites under -gc none + ThreadSanitizer
make lint              # run vlint against vlint.toml
make drift-check       # validate .drift/ config, profile, and 8 contracts
make drift-gate        # run bridge suite + contract mutants + drift gate
make bridge-provenance # verify SHA-256 digests of vendored tools/drift/bridges/drift_v
```

</details>

Shared CI in [`radoxv/.github`](https://github.com/radoxv/.github) runs docs
checks, native Linux/Windows tests, Linux ASan/LSan/UBSan and TSan checks,
`vlint`, and DRIFT schema validation. The mutation-backed DRIFT gate runs
locally and on protected releases.

## Community & Support

- [Contributing](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md) · [Code of Conduct](https://github.com/radoxv/.github/blob/main/CODE_OF_CONDUCT.md)
- [Support](https://github.com/radoxv/.github/blob/main/SUPPORT.md) · [Security reporting](.github/SECURITY.md) · [Changelog](CHANGELOG.md)
- Sponsor development on GitHub Sponsors: [rad-ox](https://github.com/sponsors/rad-ox)

## License

MIT — see [`LICENSE`](LICENSE).
