## Summary & linked issue

<!-- Explain what changed and why. Link related issues (e.g. Fixes #123) and call out any intentional behaviour changes. -->

## Affected surface

- [ ] `tasks` (root module: `Scope`, `Task[T]`, `TaskGroup`, `ErrorPolicy`)
- [ ] `tasks.workers` (`Pool`, `Partition`, `WorkerStats`, `map_into`, `for_each`)
- [ ] `tasks.workers.stealing` (`WorkDeque[T]`, `WorkerLocal`, `Scheduler`, `JoinGroup`)
- [ ] `tasks.byteio` (native-first `io.Reader`/`io.Writer` cancelable helpers, `BufferedReader`, `BufferedWriter`, `BytePipe`)
- [ ] `tasks.reactor` (`Reactor`, `Registration`, monotonic timers, bounded completions; Linux `epoll`/`eventfd` + portable backend)
- [ ] `tasks.actors` (`Mailbox[M]`, generational `ActorRef[M]`, single-writer `Actor[S, M]`, `Supervisor`)
- [ ] `tasks.schedule` (timing-wheel `Scheduler`, generational `JobId`, periodic overrun policies, civil cron `Schedule`)
- [ ] `tasks.resilience` (`RetryPolicy`, `Breaker`, `Limiter`, `Bulkhead`)
- [ ] Build, Tools & CI (`Makefile`, `tools/`, `.github/`)
- [ ] DRIFT Contracts (`.drift/`, `tools/drift/tests/`)
- [ ] Documentation (`*.md`, `docs/`)

## Engineering & Compatibility Checklist

- [ ] `radoxv/base`, `radoxv/memory`, and `radoxv/collections` remain the only external runtime dependencies of `radoxv/tasks` (`make check-imports`).
- [ ] Public verbs, errors, and ownership follow the [API design guidelines](https://github.com/radoxv/tasks/blob/main/docs/api-design.md).
- [ ] Fail-closed defaults (`.unset`, zero values), bounded queues/concurrency, cooperative cancellation, zero orphan threads, and error atomicity preserved.
- [ ] Manual-memory safety under `-gc none` verified (`make lsan` passes with 0 leaks on Linux).
- [ ] Concurrency safety verified across all threaded/atomic suites (`make tsan` passes with 0 data races).
- [ ] `v fmt -verify`, `v vet`, and `vlint` produce no diagnostics.
- [ ] Docs and DRIFT contracts updated where behaviour changed (no weakened tests or unapproved contract edits).
- [ ] *(Recommended on green PRs)* Test-adequacy review considered with [Countergreen](https://github.com/rad-ox/countergreen) before merge.

Report suspected vulnerabilities privately per the [security policy](https://github.com/radoxv/tasks/blob/main/.github/SECURITY.md).

## Local validation

```bash
make check-imports
make check-docs
make ext-probe
make fmt
make vet
make test
make lsan
make tsan
make bridge-provenance
# When DRIFT and vlint are available:
make check
```

## License

- [ ] I confirm that this contribution is submitted under the MIT License as set out in [`LICENSE`](https://github.com/radoxv/tasks/blob/main/LICENSE) and the [organization contribution guide](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md).
