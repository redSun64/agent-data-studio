"""Run with the Dagster image: python -m unittest discover -s scripts/dagster_review."""
from datetime import datetime, timezone
from pathlib import Path
import sys
import unittest
from types import SimpleNamespace as Obj
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "dagster"))
try:
    from factory import DEPENDENCY_WAIT, dependency_skips
except ModuleNotFoundError as exc:
    if exc.name != "dagster":
        raise
    raise unittest.SkipTest("needs the Dagster runtime") from exc


class HandoffTest(unittest.TestCase):
    def setUp(self):
        self.instance = Mock()
        self.now = datetime.now(timezone.utc)
        self.state = Obj(instigator_origin_id="origin", selector_id="schedule", is_running=True)

    def test_no_claim_until_terminal_dependency_skip(self):
        def tick(status, seconds, reason=DEPENDENCY_WAIT, runs=()):
            return Obj(status=Obj(value=status), timestamp=self.now.timestamp()-seconds,
                       skip_reason=reason, run_ids=runs)

        self.instance.get_ticks.return_value = [
            tick("STARTED", 0), tick("FAILURE", 60), tick("SUCCESS", 120),
            tick("SKIPPED", 180, reason="paused"), tick("SKIPPED", 240, runs=["r"]),
            tick("SKIPPED", 300, reason=DEPENDENCY_WAIT+"partition"),
        ]
        self.assertEqual(dependency_skips(self.instance, self.state, self.now),
                         {self.now.timestamp()-300})

    def test_stopped_or_missing_schedule_does_not_delegate(self):
        self.state.is_running = False
        for state in (None, self.state):
            self.assertEqual(dependency_skips(self.instance, state, self.now), set())
        self.instance.get_ticks.assert_not_called()

    def test_coalesced_ticks_and_inclusive_cutoff(self):
        from datetime import timedelta
        self.now = self.now.replace(minute=0, second=0, microsecond=0)
        ago = lambda n: (self.now - timedelta(hours=n)).timestamp()
        self.state.instigator_data = Obj(start_timestamp=ago(50))
        self.instance.get_ticks.return_value = [
            Obj(timestamp=ago(0), is_completed=True, status=Obj(value="SUCCESS")),
            Obj(timestamp=ago(1), is_completed=False, status=Obj(value="STARTED")),
        ]
        skipped = dependency_skips(self.instance, self.state, self.now,
                                   dict(cron="0 * * * *", timezone="UTC"))
        self.assertEqual(skipped, {ago(n) for n in range(2,25)})

    def test_real_materialization_history(self):
        import dagster as dg
        from factory import latest_materialization_for_partition as find
        key = dg.AssetKey("orders")
        with dg.DagsterInstance.ephemeral() as inst:
            def emit(part, kind, value):
                inst.report_runless_asset_event(dg.AssetMaterialization(
                    asset_key=key, partition=part, metadata={"ads_trigger_kind":kind, "version":value}))
            emit("p","schedule","V")
            for n in range(60):
                emit("p","manual","M"+str(n))
            emit("other","schedule","X")
            emit("missing","manual","Y")
            for mode in (None, "schedule"):
                result = find(inst, key, "p", required_trigger_kind=mode, page_size=20)
                self.assertEqual(result.asset_materialization.metadata["version"].value,"V")
            self.assertIsNone(find(inst,key,"missing",required_trigger_kind="schedule"))
