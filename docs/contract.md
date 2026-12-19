# Behaviour Contracts (DRIFT) — `radoxv/tasks`

DRIFT schema 0.3 is the sole authoritative behaviour contract layer for
`radoxv/tasks`. Configuration lives in `.drift/config.toml`, the typed domain
profile in `.drift/profiles/tasks-api@1.toml`, and 8 per-surface contracts in
`.drift/contracts/tasks-*.toml`. README and `docs/` explain and specify design
intent; approved DRIFT contracts define verified behaviour.

## Contract Inventory

| Contract ID | Surface | `bind.code` scope | Cases |
|---|---|---|---|
| `tasks-core` | `tasks` | `tasks.v`, `tasks_test.v`, `tasks_laws_test.v` | 10 |
| `tasks-workers` | `tasks.workers` | `workers/workers.v`, `workers/workers_test.v`, `workers/workers_laws_test.v` | 10 |
| `tasks-workers-stealing` | `tasks.workers.stealing` | `workers/stealing/**` | 10 |
| `tasks-byteio` | `tasks.byteio` | `byteio/**` | 10 |
| `tasks-reactor` | `tasks.reactor` | `reactor/**` | 19 (12 existing + 7 draft) |
| `tasks-actors` | `tasks.actors` | `actors/**` | 10 |
| `tasks-schedule` | `tasks.schedule` | `schedule/**` | 14 |
| `tasks-resilience` | `tasks.resilience` | `resilience/**` | 10 |

Note that `tasks-core` and `tasks-workers` bind their explicit root/pool source
and test files (enforcing single-source-file layout at those layers) while
`tasks-workers-stealing` binds `workers/stealing/**`, keeping code ownership
globs strictly disjoint.

The reactor draft adds seven bridge cases, five of which require Linux.
Native Linux tests also exercise the two backend fault-injection cases.

## Assurance Rules

- **No self-approval:** only the repository owner runs `drift approve`.
  Editing a sealed contract leaves its existing `[approval]` intact; a
  digest mismatch marks the amended contract as pending owner approval.
- **Real SUT execution:** Every driver in `tools/drift/tests/tasks_*_drift_test.v`
  imports qualified production modules (`import tasks`, `import tasks.workers`,
  `import tasks.workers.stealing`, `import tasks.byteio`, `import tasks.reactor`,
  `import tasks.actors`, `import tasks.schedule`, `import tasks.resilience`),
  executes real production operations against fresh local instances, and records
  actual observed values, numeric error codes, and `base.errors.Code` category
  names.
- **Scoped claims:** `verified` proves observed expectations against the
  configured profile and driver; `killed` proves contract-mutant sensitivity,
  not full implementation mutation coverage.
- **No DRIFT in production:** `drift_v` is strictly forbidden from production
  modules by `python3 tools/check_imports.py`.
