# DRIFT Tooling (`radoxv/tasks`)

This directory stores the pinned DRIFT metadata (`cli-version`, `revision`),
the audited vendored MIT V bridge (`bridges/drift_v/` with `PROVENANCE.sha256`),
the DRIFT observation test drivers (`tests/tasks_*_drift_test.v`), and the
local/CI runner scripts (`run-drift.sh`, `run-pr-tests.sh`).

- Verify bridge integrity: `make bridge-provenance`
- Validate contracts and profile: `make drift-check`
- Execute observation suite + contract mutants + local gate: `make drift-gate`
- Run isolated pilot/release runner with owner-pinned `tools/drift/cli.sha256`:
  `bash tools/drift/run-drift.sh [pilot|release]`

Contract approval (`drift approve`) and signing belong strictly to the owner.
Never synthesize observations or copy approval seals from another repository.
