# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

Do not disclose vulnerabilities in public issues, discussions, or pull requests.
Use one of these private channels:

1. [GitHub Private Vulnerability Reporting](https://github.com/radoxv/tasks/security/advisories/new).
2. Email `rad-ox@users.noreply.github.com` with `[SECURITY] tasks` in the subject.

Include the affected version, OS and architecture, V version (`v version`),
a minimal reproduction, and the impact and conditions needed to trigger it.

## Security Model and Verification

- **Minimal acyclic dependencies.** All 8 modules depend exclusively on
  `radoxv/base`, `radoxv/memory`, `radoxv/collections`, V 0.5.3 `vlib`, and
  platform OS/C ABI, enforced by `python3 tools/check_imports.py`.
- **Fail-closed defaults and policy separation.** Zero values (`Struct{}`,
  `.unset`), invalid capacities/worker counts/timeouts, stale/cross-instance
  handles (`Registration`, `ActorRef`, `JobId`), nested worker-pool deadlocks,
  unbounded line reads, and unguarded retry policies fail closed rather than
  falling back to hidden defaults.
- **Process isolation boundary.** `tasks.actors` isolates actor state via
  single-writer discipline in-process; OS process isolation for untrusted code
  is external and out of scope.
- **Manual-memory and concurrency safety.** `make lsan` compiles and runs every
  module test suite and example under `-gc none` with ASan, LSan, and UBSan
  (`0` leaks), `make tsan` checks concurrent suites across all modules under
  GCC ThreadSanitizer (`0` data races), and `vlint` enforces the semantic
  build, FFI, and memory rules in `vlint.toml`.
- **Offline verification.** The Makefile exports
  `V_C_ERROR_BUG_REPORT_DISABLED=1` so V compiler checks do not send compile
  snippets externally. `make bridge-provenance` checks the vendored MIT DRIFT V
  bridge against `tools/drift/bridges/drift_v/PROVENANCE.sha256`.
