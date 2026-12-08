"""
CI test gate for the D365 F&O finance pipeline (job task: run_tests).

Runs the pipeline's pytest suites (src/lakeflow_pipeline_etl/tests) as a
TEST-ONLY update of the declarative pipeline via the Pipelines API. The
update executes the tests against mocked inputs in an isolated schema and
does NOT touch the pipeline's real datasets.

Verified semantics (2026-12-07, on this pipeline):
- POST /api/2.0/pipelines/{id}/updates with {"test_only": true} starts the
  test-only update; it runs every test in the pipeline's testing.sources.
- If any test fails, the update itself ends in state FAILED with error class
  PIPELINE_TEST_FAILED; when all tests pass it ends COMPLETED.
- Per-test outcomes stream as `test_case_progress` events whose messages
  look like: Test case '<test id>' is PENDING|RUNNING|PASSED|FAILED.

Exit code 0 (task SUCCESS, refresh may proceed) only when the update state
is COMPLETED and at least one test reported PASSED. Anything else fails the
task, which stops the job chain before the pipeline refresh runs.

NOTE: on success the script must return normally - do NOT sys.exit() even
with 0. The serverless task wrapper runs the file via IPython and treats an
uncaught SystemExit (including SystemExit(0)) as a task failure
("SystemExit: 0", observed 2026-12-07). On failure it raises RuntimeError
instead, so the task error is readable.

Usage:
    python run_pipeline_tests.py [pipeline_id]

The job passes the pipeline id as the first parameter; the default below is
the dev pipeline so the script also runs standalone.
"""

import sys
import time

from databricks.sdk import WorkspaceClient

DEFAULT_PIPELINE_ID = "12733134-3928-4486-8db8-e5cf82aa7bc7"  # [dev] d365_finance_etl
POLL_SECONDS = 20
TIMEOUT_SECONDS = 30 * 60  # generous cap; full suite observed at ~8 minutes
TERMINAL_STATES = {"COMPLETED", "FAILED", "CANCELED"}


def latest_update_state(w, pipeline_id):
    """State of the pipeline's most recent update ('IDLE' if none)."""
    resp = w.pipelines.list_updates(pipeline_id=pipeline_id, max_results=1)
    updates = resp.updates if hasattr(resp, "updates") else []
    if not updates:
        return "IDLE"
    state = getattr(updates[0], "state", None)
    return str(state).split(".")[-1] if state is not None else "IDLE"


def collect_test_outcomes(w, pipeline_id, update_id):
    """Return {test_id: final_status} from the update's test_case_progress events."""
    progress_rank = {"PENDING": 0, "RUNNING": 1}  # anything else is a final status
    outcomes = {}
    for ev in w.pipelines.list_pipeline_events(
        pipeline_id=pipeline_id, filter=f"update_id = '{update_id}'"
    ):
        if ev.event_type != "test_case_progress" or not ev.message:
            continue
        msg = ev.message
        if not (msg.startswith("Test case '") and "' is " in msg):
            continue
        test_id, rest = msg[len("Test case '"):].split("' is ", 1)
        status = rest.rstrip(".").strip()
        if test_id not in outcomes or progress_rank.get(status, 2) >= progress_rank.get(
            outcomes[test_id], 2
        ):
            outcomes[test_id] = status
    return outcomes


def main():
    pipeline_id = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_PIPELINE_ID
    w = WorkspaceClient()

    # A test-only update cannot start while another update is active on the
    # pipeline (ResourceConflict). Wait out any in-flight update first -
    # e.g. an orphaned test update from a canceled run, or a manual refresh.
    idle_waited = 0
    while True:
        st = latest_update_state(w, pipeline_id)
        if st in TERMINAL_STATES or st == "IDLE":
            break
        if idle_waited >= TIMEOUT_SECONDS:
            print(f"ERROR: pipeline still busy (latest update {st}) after {idle_waited}s; aborting")
            return 1
        print(f"Pipeline busy (latest update {st}) - waiting for it to finish")
        time.sleep(POLL_SECONDS)
        idle_waited += POLL_SECONDS

    # 1) Start the test-only update (all tests in testing.sources).
    resp = w.api_client.do(
        "POST", f"/api/2.0/pipelines/{pipeline_id}/updates", body={"test_only": True}
    )
    update_id = resp.get("update_id")
    if not update_id:
        print(f"ERROR: no update_id in start response: {resp}")
        return 1
    print(f"Started test-only update {update_id} on pipeline {pipeline_id}")

    # 2) Poll until the update reaches a terminal state.
    waited = 0
    state = "UNKNOWN"
    while True:
        r = w.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id)
        update = r.update if hasattr(r, "update") else r
        state = str(getattr(update, "state", "")).split(".")[-1]
        if state in TERMINAL_STATES:
            break
        if waited >= TIMEOUT_SECONDS:
            print(f"ERROR: test update {update_id} still {state} after {waited}s; aborting")
            return 1
        time.sleep(POLL_SECONDS)
        waited += POLL_SECONDS
    print(f"Test-only update {update_id} finished with state {state}")

    # 3) Summarize per-test outcomes for the job log.
    outcomes = collect_test_outcomes(w, pipeline_id, update_id)
    passed = sorted(t for t, s in outcomes.items() if s == "PASSED")
    skipped = sorted(t for t, s in outcomes.items() if s == "SKIPPED")
    failed = {t: s for t, s in outcomes.items() if s not in ("PASSED", "SKIPPED")}
    for test_id, status in sorted(failed.items()):
        print(f"FAILED [{status}] {test_id}")
    print(
        f"Test summary: {len(passed)} passed, {len(failed)} failed/errored, "
        f"{len(skipped)} skipped, {len(outcomes)} total"
    )

    # 4) Gate decision.
    if state != "COMPLETED":
        print(
            f"ERROR: test-only update {update_id} ended {state} "
            "(a test failed or the update errored); see the pipeline event log"
        )
        return 1
    if not passed:
        print(
            "ERROR: no passing tests reported - check that the pipeline's "
            "testing.sources still points at the tests folder"
        )
        return 1
    print("Pipeline tests PASSED - downstream refresh may proceed")
    return 0


if __name__ == "__main__":
    rc = main()
    if rc != 0:
        # No sys.exit(): the serverless task wrapper treats an uncaught
        # SystemExit (even SystemExit(0)) as a task failure. Fail loudly with
        # a readable error instead; a clean return ends the task SUCCESS.
        raise RuntimeError(
            "Pipeline test gate FAILED - see the task log above for the failed tests"
        )