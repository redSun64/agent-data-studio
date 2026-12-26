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
