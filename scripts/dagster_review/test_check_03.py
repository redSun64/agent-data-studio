"""Reject a successful ledger when the scheduler dispatched a different or duplicate Run."""
import json
from pathlib import Path
import tempfile
import unittest

from check_03 import verify_dispatch


class DispatchEvidenceTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        at = "2026-01-01T00:00:00Z"
        key = "sched:ws:t:h"
        self.row = dict(evidence="ledger.json", tick_ref="ticks.json", task_id="t", period="h",
                        run_id="r", release_id="rel", output_version="v", asset_id="a",
                        started_at=at, committed_at=at, attempt="1", planned_at=at, input_version="u")
        self.ledger = dict(workspaceId="ws", execKey=key, dagsterRunId="r", triggerKind="schedule",
                           status="success", taskId="t", logicalPeriod="h", releaseId="rel",
                           outputVersionId="v", outputAssetId="a", startedAt=at, finishedAt=at,
                           attempt=1, boundInputs={"upstream": "u"})
        self.tick = dict(status="SUCCESS", timestamp=1767225600, runIds=["r"])
        tags = {"ads/exec_key": key, "dagster/schedule_name": "sched", "ads/release_id": "rel"}
        self.runs = [dict(runId="r", status="SUCCESS", tags=[dict(key=k, value=v) for k,v in tags.items()])]

    def verify(self):
        schedule = dict(name="sched", scheduleState=dict(ticks=[self.tick]))
        files = {"ledger.json": self.ledger,
                 "ticks.json": dict(data=dict(schedulesOrError=dict(results=[schedule]))),
                 "allruns.json": dict(data=dict(runsOrError=dict(results=self.runs)))}
        for name, data in files.items():
            (self.dir / name).write_text(json.dumps(data))
        verify_dispatch(self.dir, self.row)

    def test_single_schedule(self):
        self.verify()

    def test_mismatched_tick(self):
        self.tick["runIds"] = ["other"]
        with self.assertRaisesRegex(ValueError, "tick"):
            self.verify()

    def test_duplicate_in_progress(self):
        self.runs.append(dict(self.runs[0], runId="second", status="STARTED"))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.verify()

    def test_ledger_overrides_claimed_binding(self):
        self.ledger["boundInputs"] = {"upstream": "newer"}
        with self.assertRaisesRegex(ValueError, "binding"):
            self.verify()
