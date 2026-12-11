# AGENTS.md — radoxv/tasks

V 0.5.3 explicit-lifetime concurrency, I/O, scheduling, and resilience library
(pin: `tools/v-commit`). Supports default GC and `-gc none`. `tasks.v` is the
root module; `workers`, `workers/stealing`, `byteio`, `reactor`, `actors`,
`schedule`, and `resilience` are submodules.

## Read by task

- **Orient:** start with `README.md`, the target module, and nearby tests. When
  DRIFT is active, use `drift recall query` to locate the relevant seam. Do not
  bulk-read `docs/` or all contracts.
- **Public API:** read `docs/api-design.md` and `docs/modules/<module>.md`.
- **Ownership, manual memory (`-gc none`), or threads:** read
  `docs/ownership-lifetime.md`.
- **Covered behaviour:** read only the affected `.drift/contracts/tasks-<id>.toml`
  (`tasks-core.toml` for root) and `docs/contract.md`.
- **V compiler or `vlib` bugs:** follow the
  [upstream V guide](https://github.com/radoxv/.github/blob/main/docs/upstream-v.md).

## Hard invariants

- **Strict acyclic DAG:** `radoxv/base` (`v0.2.2`), `radoxv/memory` (`v0.1.0`),
  and `radoxv/collections` (`v0.1.0`) are the **only** external runtime
  dependencies. `codec`, `kernels`, `flow`, `storage`, `wire`, `ai`, `check`,
  `state`, `drift_v`, `cpu`, `data`, and `geometry` are forbidden in production.
  Run `make check-imports`.
- **Fail closed & error atomicity:** reject `.unset` policies, zero values,
  non-positive capacities/worker counts, invalid/stale/cross-instance handles,
  nested worker-pool deadlocks, overflow, and invalid cron/timezone specs;
  failed operations must leave observable state unchanged (except documented
  partial byte I/O).
- **Zero orphan threads & `-gc none` safety:** `new_*` spawns zero background
  threads; `stop()`/`destroy()` join every spawned thread idempotently. Keep
  unsafe/FFI confined (Linux `epoll`/`eventfd` isolated in
  `reactor/reactor_linux.c.v`). Release `IError` via `errors.destroy_error(err)`,
  avoid interface boxing under `-gc none`, and isolate narrow-scalar Result
  unwraps (`vlang/v#33658`) when needed. Set `V_C_ERROR_BUG_REPORT_DISABLED=1`.
- **Evidence integrity:** never weaken checks or oracles, preserve negative
  cases and pinned seeds, never fabricate or replay proof, never edit trust
  roots or workflows without explicit owner approval, and never run
  `drift approve` on the owner's behalf.
- **Changelog & review:** update `CHANGELOG.md` under `## [Unreleased]` for
  code, build, and contract PRs (or apply `skip-changelog`). On green code PRs,
  consider [Countergreen](https://github.com/rad-ox/countergreen) before merge.
  Use [Assertide](https://github.com/rad-ox/assertide) to check scoped claims
  against their evidence.

## Verify

- Targeted: `make check-imports`, `make check-docs`, `make ext-probe`,
  `make fmt`, `make vet`, `make test`, `make lsan`, `make tsan`, `make lint`.
- Full: `make check` adds `drift-check`, `drift-gate` with fresh mutants, and
  `bridge-provenance`.
