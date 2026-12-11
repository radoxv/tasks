# Release Checklist — `radoxv/tasks`

1. Verify pinned V baseline (`.v-version` = `0.5.3`, `tools/v-commit`),
   pinned dependencies in `.github/workflows/ci.yml` (`radoxv/base@v0.2.2:base`,
   `radoxv/memory@v0.1.0:memory`, `radoxv/collections@v0.1.1:collections`),
   that shared CI resolves a compatible `vlint` release for schema v2 and
   verifies its archive checksum, and DRIFT revision (`tools/drift/revision`).
2. Obtain owner approval on `.drift/config.toml` and all 8 contracts in
   `.drift/contracts/tasks-*.toml` (`drift approve`). Run `make check` and
   confirm `make lsan` (0 leaks), `make tsan` (0 data races), `make lint`
   (0 errors/warnings), and `make drift-gate` (8/8 contracts verified, mutants
   killed) all pass locally.
3. For release-phase DRIFT qualification, run
   `bash tools/drift/run-drift.sh release` with an owner-authenticated
   `tools/drift/cli.sha256` and verified `tools/drift/bridges/drift_v/PROVENANCE.sha256`.
4. Confirm GitHub Actions CI (`ci / ci-gate`) is green on both Linux and
   Windows (`run_windows: true`).
5. Harden repository controls:
   `tools/harden-github-repo.sh --repo radoxv/tasks --ci-check "ci / ci-gate" --topics "vlang,library,gc-none,concurrency,tasks,workers,reactor,actors" --discussions`
6. Verify `v.mod` / `tasks.v` version parity and `CHANGELOG.md` release entry.
   Never claim hard real-time, functional safety, OS process isolation, or
   native `io_uring` guarantees beyond declared capabilities.
7. Run `make package` and verify both inner and outer `SHA256SUMS` manifests in
   `.build/dist` before creating the annotated tag `v<version>` and publishing the
   GitHub Release.
