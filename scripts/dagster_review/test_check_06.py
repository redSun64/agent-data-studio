"""Mutation tests for the scenario 06 reviewer. No Docker or network required."""
import json
from pathlib import Path
import tempfile
import unittest

from check_06 import check_engine, check_ui, check_model, check_execution, check_publish, read_json


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.ui = Path(tmp.name) / "ui.json"
        self.row = dict(case_id="candidate", before_release="old", target_release="new",
                        active_after="old", loaded_at_fault="old", ui_at_fault="failed")

    def test_empty_attachments_rejected(self):
        for case in ("candidate", "final"):
            for name in ("ui.json", "publish.json", "state.json"):
                with self.subTest(case=case, name=name):
                    p = self.ui.parent / case / name
                    p.parent.mkdir(exist_ok=True)
                    p.write_text("{}", encoding="utf-8")
                    with self.assertRaises(ValueError):
                        read_json(p)

    def test_pending_target_must_not_be_labeled_active(self):
        self.row.update(case_id="final", active_after="new", target_release="new", loaded_at_fault="old")
        ui = dict(case="final", state="pending", url="http://localhost",
                  text="生效版本 new 待同步 尚未完全生效", screenshot="ui.png")
        self.ui.write_text(json.dumps(ui))
        with self.assertRaisesRegex(ValueError, "pending version"):
            check_ui(self.ui, self.row)

    def test_engine_detects_unrecorded_run(self):
        tags = [{"key": "ads/exec_key", "value": "k"}, {"key": "ads/release_id", "value": "r"}]
        runs = [dict(runId="first", status="FAILURE", tags=tags),
                dict(runId="retry", status="SUCCESS", tags=tags)]
        check_engine(runs, "k", "r", "retry", ["first", "retry"])
        runs.append(dict(runId="duplicate", status="SUCCESS", tags=tags))
        with self.assertRaisesRegex(ValueError, "Runs mismatch"):
            check_engine(runs, "k", "r", "retry", ["first", "retry"])

    def test_api_state_cannot_replace_browser(self):
        self.ui.write_text(json.dumps(dict(state={"activeReleaseId": "old"})))
        with self.assertRaises((ValueError, KeyError)):
            check_ui(self.ui, self.row)

    def test_browser_requires_visible_release_and_pending_state(self):
        for case, text in [("candidate", "old new"), ("final", "new")]:
            self.row.update(case_id=case, active_after="old" if case == "candidate" else "new")
            ui = dict(case=case, state="unchanged" if case == "candidate" else "pending",
                      url="http://localhost", text=text, screenshot="ui.png")
            self.ui.write_text(json.dumps(ui))
            with self.assertRaises(ValueError):
                check_ui(self.ui, self.row)

    def test_candidate_failure_requires_old_scheduled_run(self):
        run = dict(triggerKind="schedule", status="success", releaseId="old",
                   dagsterRunId="id", outputAssetId="asset", outputVersionId="v")
        status = dict(state=dict(activeReleaseId="old", loadedReleaseId="old"))
        fault = dict(before="old", target="new", status=status, http=422,
                     response=dict(error=dict(code="candidate_load_failed")))
        evidence = dict(fault_ref=fault, state_ref=status, dagster_ref=dict(old_active_run=run),
                        api_ref=dict(status=status, releases=[dict(releaseId="new", status="failed")]),
                        ledger_ref=dict(executions=[run]),
                        data_ref=dict(table="fault_cand_base", query=dict(inputs=["asset"], rows=[dict(answer=41)])))
        check_publish(self.row, evidence)
        run["triggerKind"] = "manual"
        with self.assertRaises(ValueError):
            check_publish(self.row, evidence)

    def test_constant_select_rejected(self):
        data = dict(table="fault_same_task", query=dict(inputs=[], rows=[dict(answer=44)]))
        with self.assertRaises(ValueError):
            check_model("same", data, dict(outputAssetId="asset"))

    def test_real_counts_override_csv(self):
        run = dict(status="success", logicalPeriod="day", releaseId="old", dagsterRunId="id",
                   execKey="key", taskId="task", outputAssetId="asset", outputVersionId="v")
        row = dict(case_id="same", exec_key="key", task_id="task", success_run="id", period="day",
                   before_release="old", attempts="1", commits="1", ledger_successes="1",
                   output_version="v", actual_rows="1")
        ledger = dict(attempts=[run], executions=[run], versions=[dict(id="v", assetId="asset")])
        evidence = dict(ledger_ref=ledger, api_ref={}, dagster_ref=dict(run=run),
                        data_ref=dict(table="fault_same_task", query=dict(inputs=["asset"], rows=[dict(answer=44)])))
        check_execution(row, evidence, ["id"])
        for key in ("versions", "attempts", "executions"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                check_execution(row, dict(evidence, ledger_ref=dict(ledger, **{key: ledger[key]*2})), ["id"])


if __name__ == "__main__":
    unittest.main()
