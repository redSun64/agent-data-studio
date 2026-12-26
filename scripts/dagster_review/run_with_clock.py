"""Test-only isolated clock shim for Strict Scenario 03 (NEVER mounted in production!).

Reads `<base_unix_ts> <real_anchor_ts>` from ADS_CLOCK_FILE (default /clock/now.txt)
so controlled time advances naturally by 1s/s between steps and can jump between
consecutive logical hours while keeping real daemon heartbeats consistent across
dagster-code, dagster-webserver, and dagster-daemon.

Studio Go API and DuckLake ALWAYS run with unaltered real UTC wall clock.
"""
import datetime as _dt
import os
import sys
import time
from pathlib import Path

_CLOCK_PATH = Path(os.environ.get("ADS_CLOCK_FILE", "/clock/now.txt"))


def _controlled_ts() -> float:
    try:
        raw = _CLOCK_PATH.read_text(encoding="utf-8").strip()
        if raw:
            parts = raw.split()
            base_ts = float(parts[0])
            if len(parts) >= 2:
                anchor = float(parts[1])
                return base_ts + max(0.0, time.time() - anchor)
            return base_ts
    except Exception:
        pass
    return time.time()


def _controlled_dt() -> _dt.datetime:
    return _dt.datetime.fromtimestamp(_controlled_ts(), tz=_dt.timezone.utc)


def _install_patches(mode: str) -> None:
    import dagster._time as dg_time

    dg_time._mockable_get_current_timestamp = _controlled_ts
    dg_time._mockable_get_current_datetime = _controlled_dt

    if mode == "daemon":
        # Import daemon first to avoid dagster._scheduler circular import.
        import dagster._daemon.daemon  # noqa: F401
        import dagster._scheduler.scheduler as dg_sched

        dg_sched._get_next_scheduler_iteration_time = lambda start_time: start_time + 1.0
    elif mode == "code":
        sys.path.insert(0, "/app")
        import factory

        class _ClockDatetime(_dt.datetime):
            @classmethod
            def now(cls, tz=None):
                cur = _controlled_dt()
                return cur.astimezone(tz) if tz is not None else cur.replace(tzinfo=None)

        factory.datetime = _ClockDatetime


def main() -> int:
    if len(sys.argv) < 2:
        raise SystemExit("usage: run_with_clock.py <code|webserver|daemon> [args...]")
    mode = sys.argv[1]
    _install_patches(mode)
    rest = sys.argv[2:]
    if mode == "code":
        sys.argv = ["dagster"] + rest
        from dagster._cli import main as entry
    elif mode == "webserver":
        sys.argv = ["dagster-webserver"] + rest
        from dagster_webserver.cli import main as entry
    elif mode == "daemon":
        sys.argv = ["dagster-daemon"] + rest
        from dagster._daemon.cli import main as entry
    else:
        raise SystemExit(f"unknown mode: {mode}")
    return int(entry() or 0)


if __name__ == "__main__":
    raise SystemExit(main())
