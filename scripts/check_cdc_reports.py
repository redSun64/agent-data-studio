"""Check CDC JSON evidence without accepting capacity claims based solely on reconciliation."""
import json
import sys
from pathlib import Path


def verify(path):
    report = json.loads(path.read_text(encoding="utf-8"))
    def require(condition, message):
        if not condition:
            raise ValueError(f"{path.name}: {message}")

    if "allVerified" in report:
        cases = report["cases"]
        require(report["allVerified"] and len(cases) >= 4, "incomplete recovery matrix")
        require(all(c["crashTriggered"] for c in cases), "crash point missed")
        return "recovered"

    require(report["consistencyOK"] and not report["drainTimedOut"], "reconciliation or drain failed")
    rows = report["phaseAccounting"]
    fields = ["scheduledEvents", "acceptedEvents", "rejectedEvents", "retryAttempts",
              "persistedEvents", "appliedEvents", "publishedEvents"]
    for key in fields:
        require(sum(row[key] for row in rows) == report[key], f"phase total mismatch: {key}")
    for row in rows:
        require(row["consistencyOK"], row["phase"])
        require(row["scheduledEvents"] == row["acceptedEvents"] + row["rejectedEvents"], "admission mismatch")
        require(len({row[k] for k in ("acceptedEvents","persistedEvents","appliedEvents","publishedEvents")}) == 1,
                "accepted event missing downstream")
    for k in ("persistedSeq","appliedSeq","publishedSeq"):
        require(report["positions"][k] == report["acceptedEvents"], k)
    if "targetEvents" in report:
        require(report["targetEvents"] == report["scheduledEvents"] + report["unscheduledEvents"], "demand mismatch")
        for key, phase in [("pureWrite", "pure_write"), ("concurrentWrite", "concurrent_write")]:
            if key in report:
                row = next(r for r in rows if r["phase"] == phase)
                for field in fields[:4]:
                    require(report[key][field] == row[field], f"{phase} mismatch: {field}")
    require(report["snapshotAggregate"] == report["stateAggregate"], "snapshot mismatch")
    if report["backpressureMode"] == "lossless":
        require(report["rejectedEvents"] == 0, "lossless run rejected input")
    if report["rejectedEvents"]:
        require(not report["loadTargetMet"], "load verdict ignores rejections")
    if report["config"]["dbtCommand"]:
        q = report["concurrentQueries"]["dbt_build"]
        require(q["count"] > 0 and not q["errors"], "real dbt did not complete")
    return f"accepted={report['acceptedEvents']} rejected={report['rejectedEvents']} loadMet={report['loadTargetMet']}"


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("usage: python scripts/check_cdc_reports.py report.json ...")
    for arg in sys.argv[1:]:
        print(Path(arg).name, verify(Path(arg)))
