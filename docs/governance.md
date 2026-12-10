# DRIFT Governance — Owner Activation

Pinned upstream: https://github.com/rad-ox/drift/tree/2d527eae15e500cf60a4269af2bfd74d0adc1a34.
Schema 0.3; verify CLI release compatibility (`tools/drift/cli-version` = `0.14.1`).
Bridge and verifier are MIT; CLI binary license is distinct. The mutation gate
requires the `mutation_attest` capability. The local gate uses the vendored
bridge (`tools/drift/bridges/drift_v/`), not an upstream checkout.

1. Start with `make drift-check` and owner approval (`drift approve`), then
   `make drift-gate`; verify `verified` (not merely `bound`) and `killed`
   contract mutants.
2. Read upstream `docs/ci-governance.md`. Use
   `python3 tools/drift_setup.py governance` to stage upstream MIT templates
   into `governance/` (inactive). Adapt test/build hooks and commit a pinned
   verifier directory and its license to the trusted base. Keep acceptance
   evidence outside the PR write perimeter.
3. Configure `core@1` and `require_signed_approval = true`, create
   `tools/drift/allowed_signers` from owner public keys outside `.drift/`, and
   owner-sign contracts (`drift approve ... --ssh-sign ... --sig-out .drift/signatures`).
   Never commit private signing keys.
4. Replace placeholder handles in `CODEOWNERS.drift` and install as
   `.github/CODEOWNERS`. Install `drift-protected-gate.yml` only after all
   prerequisites are in the protected base. `tools/drift/run-pr-tests.sh` is a
   candidate hook; validate environment and artifact paths first.
5. Enforce required checks, independent review, signed changes where
   applicable, no stale approvals, and no self-merge. Never run PR code under
   `pull_request_target` with secrets.
6. Run adversarial regressions: deleted test, weakened assertion, unapproved
   contract edit, missing/forged evidence, and attempted policy downgrade.

Protect `tools/drift/cli.sha256`, `tools/drift/cli-version`,
`tools/drift/revision`, `tools/v-commit`, `tools/verify_drift.py`,
`tools/test.py`, and all evidence generators in the owner-controlled workflow.
