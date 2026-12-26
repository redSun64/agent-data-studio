"""Declarative Dagster OSS asset, partition, schedule, and sensor factory for Agent Data Studio.

Reads immutable published release snapshots (JSON) served by Studio Go API.
Never executes arbitrary user-supplied Python code.
Supports multiple workspaces and separate hourly/daily/manual partition groups cleanly.
"""

import json
import os
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple, Union
from zoneinfo import ZoneInfo

import dagster as dg
import requests
from dagster import (
    AssetDep,
    AssetExecutionContext,
    AssetKey,
    AssetOut,
    AssetSelection,
    AssetsDefinition,
    DagsterEventType,
    DailyPartitionsDefinition,
    DefaultScheduleStatus,
    DefaultSensorStatus,
    Definitions,
    EventRecordsFilter,
    Failure,
    MaterializeResult,
    MetadataValue,
    Output,
    RetryPolicy,
    RunRequest,
    RunsFilter,
    ScheduleDefinition,
    ScheduleEvaluationContext,
    SensorEvaluationContext,
    SkipReason,
    TimeWindowPartitionsDefinition,
    asset,
    define_asset_job,
    multi_asset,
    sensor,
)


def sanitize_ident(raw: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9_]", "_", (raw or "").strip())
    cleaned = re.sub(r"_+", "_", cleaned).strip("_")
    if not cleaned:
        cleaned = "item"
    if cleaned[0].isdigit():
        cleaned = "n_" + cleaned
    return cleaned.lower()


def _parse_cron_field(field: str, min_v: int, max_v: int) -> set[int]:
    """Minimal safe 5-field cron field parser supporting *, */n, a, a-b, a,b."""
    values: set[int] = set()
    for part in field.split(","):
        part = part.strip()
        if not part:
            raise ValueError(f"Empty cron field segment in '{field}'")
        step = 1
        if "/" in part:
            base, step_s = part.split("/", 1)
            step = int(step_s)
            if step <= 0:
                raise ValueError(f"Invalid step '{step_s}' in '{field}'")
        else:
            base = part
        if base == "*":
            lo, hi = min_v, max_v
        elif "-" in base:
            lo_s, hi_s = base.split("-", 1)
            lo, hi = int(lo_s), int(hi_s)
        else:
            val = int(base)
            lo, hi = val, val
        if lo < min_v or hi > max_v or lo > hi:
            raise ValueError(f"Cron range {lo}-{hi} out of bounds [{min_v}, {max_v}]")
        values.update(range(lo, hi + 1, step))
    return values


def parse_cron(expr: str) -> Tuple[set[int], set[int], set[int], set[int], set[int]]:
    parts = (expr or "").strip().split()
    if len(parts) != 5:
        raise ValueError(f"Expected 5-field cron expression, got '{expr}'")
    mins = _parse_cron_field(parts[0], 0, 59)
    hours = _parse_cron_field(parts[1], 0, 23)
    doms = _parse_cron_field(parts[2], 1, 31)
    months = _parse_cron_field(parts[3], 1, 12)
    dows = _parse_cron_field(parts[4], 0, 7)
    if 7 in dows:
        dows.add(0)
        dows.discard(7)
    return mins, hours, doms, months, dows


def cron_matches(parsed: Tuple[set[int], set[int], set[int], set[int], set[int]], dt: datetime) -> bool:
    mins, hours, doms, months, dows = parsed
    cron_dow = (dt.weekday() + 1) % 7
    return (
        dt.minute in mins
        and dt.hour in hours
        and dt.day in doms
        and dt.month in months
        and cron_dow in dows
    )


DEPENDENCY_WAIT = "等待同周期正式上游成功产出（分区 "


def dependency_skips(instance, state, now_utc, task=None, windows=()):
    """A terminal dependency skip hands this firing from Schedule to Sensor.

    Run keys deduplicate within an instigator only. In particular an empty
    runs query cannot distinguish a pending Schedule tick from a skipped one.
    """
    if not state or not state.is_running:
        return set()
    ticks = instance.get_ticks(
        state.instigator_origin_id, state.selector_id,
        after=(now_utc - timedelta(hours=24)).timestamp() - 1,
    )
    delegated = {
        tick.timestamp for tick in ticks
        if tick.status.value == "SKIPPED" and not tick.run_ids
        and (tick.skip_reason or "").startswith(DEPENDENCY_WAIT)
    }
    if task is None:
        return delegated

    # Dagster can coalesce several missed instants into the newest tick.
    # A completed later tick is the high-water mark: never race an in-flight
    # or as-yet unevaluated schedule. On resume, Dagster resets its start
    # timestamp and will never revisit instants before that timestamp.
    start = getattr(state.instigator_data, "start_timestamp", None)
    if not start:
        return delegated
    lower = start
    for window in windows or ():
        if window.get("resumedAt"):
            lower = min(lower, datetime.fromisoformat(
                window["pausedAt"].replace("Z", "+00:00")).timestamp())
    cutoff = max([start] + [t.timestamp for t in ticks if t.is_completed])
    if cutoff <= lower:
        return delegated
    recorded = {t.timestamp for t in ticks}
    for fire in recent_cron_firings(
        task["cron"], task.get("timezone") or "Asia/Shanghai", now_utc,
        lookback_hours=24, first_planned_utc=datetime.fromtimestamp(lower, timezone.utc)
    ):
        instant = fire.timestamp()
        if lower <= instant < cutoff and instant not in recorded:
            delegated.add(instant)
    return delegated


def recent_cron_firings(
    expr: str,
    tz_name: str,
    now_utc: datetime,
    lookback_hours: int = 48,
    first_planned_utc: Optional[datetime] = None,
) -> List[datetime]:
    """Return scheduled firing instants (UTC, truncated to minute) <= now_utc within lookback window."""
    parsed = parse_cron(expr)
    tz = ZoneInfo(tz_name or "Asia/Shanghai")
    end_local = now_utc.astimezone(tz).replace(second=0, microsecond=0)
    start_utc = now_utc - timedelta(hours=lookback_hours)
    if first_planned_utc and first_planned_utc > start_utc:
        start_utc = first_planned_utc
    start_local = start_utc.astimezone(tz).replace(second=0, microsecond=0)
    cur = end_local
    out: List[datetime] = []
    while cur >= start_local:
        if cron_matches(parsed, cur):
            out.append(cur.astimezone(timezone.utc))
        cur -= timedelta(minutes=1)
    out.reverse()
    return out


def infer_frequency(task: Dict[str, Any]) -> str:
    mode = (task.get("scheduleMode") or "").lower()
    if mode == "manual":
        return "manual"
    cron_s = (task.get("cron") or "").strip()
    parts = cron_s.split()
    if len(parts) == 5:
        if parts[1] == "*" and parts[2] == "*" and parts[3] == "*" and parts[4] == "*":
            return "hourly"
        if parts[2] == "*" and parts[3] == "*" and parts[4] == "*":
            return "daily"
    return "daily"


def partition_group_key(task: Dict[str, Any]) -> str:
    freq = task.get("frequency") or infer_frequency(task)
    if freq == "manual":
        return "manual"
    tz = sanitize_ident(task.get("timezone") or "Asia/Shanghai")
    return f"{freq}_{tz}"


def logical_period_for_firing(task: Dict[str, Any], firing_utc: datetime) -> Tuple[str, str]:
    """Derive (partition_key, biz_date) strictly from scheduled firing instant & timezone."""
    tz_name = task.get("timezone") or "Asia/Shanghai"
    tz = ZoneInfo(tz_name)
    local_dt = firing_utc.astimezone(tz)
    freq = task.get("frequency") or infer_frequency(task)
    offset = int(task.get("bizDateOffsetDays", -1))
    if freq == "hourly":
        pk = local_dt.strftime("%Y-%m-%d-%H:00")
        biz = (local_dt.date() + timedelta(days=0 if offset == 0 else offset)).strftime("%Y-%m-%d")
        return pk, biz
    if freq == "daily":
        biz_dt = local_dt.date() + timedelta(days=offset)
        pk = biz_dt.strftime("%Y-%m-%d")
        return pk, pk
    biz = (local_dt.date() + timedelta(days=offset)).strftime("%Y-%m-%d")
    return "", biz


def make_partitions_def(freq: str, tz_name: str) -> Optional[dg.PartitionsDefinition]:
    if freq == "hourly":
        return TimeWindowPartitionsDefinition(
            cron_schedule="0 * * * *",
            timezone=tz_name,
            start="2020-01-01-00:00",
            fmt="%Y-%m-%d-%H:00",
            end_offset=1,
        )
    if freq == "daily":
        # D8: end_offset=1 allows BOTH T-1 (bizDateOffsetDays=-1) and same-day T+0 (bizDateOffsetDays=0)!
        return DailyPartitionsDefinition(
            timezone=tz_name,
            start_date="2020-01-01",
            fmt="%Y-%m-%d",
            end_offset=1,
        )
    return None


def make_asset_key(ws_slug: str, output_id: str) -> AssetKey:
    return AssetKey([sanitize_ident(ws_slug or "default"), sanitize_ident(output_id)])


def studio_base_url() -> str:
    return (os.environ.get("ADS_STUDIO_INTERNAL_URL") or "http://studio:8080").rstrip("/")


def studio_internal_token() -> str:
    return os.environ.get("ADS_DAGSTER_INTERNAL_TOKEN") or ""


def _read_metadata_value(meta: Dict[str, Any], key: str, default: Any = None) -> Any:
    if not meta or key not in meta:
        return default
    val = meta[key]
    if hasattr(val, "value"):
        return val.value
    if isinstance(val, dict) and "value" in val:
        return val["value"]
    return val


def fetch_live_state() -> Optional[Dict[str, Dict[str, Any]]]:
    """Fetch real-time task enabled state from Studio (D2 fail-closed check)."""
    tok = studio_internal_token()
    if not tok:
        return None
    try:
        resp = requests.get(
            f"{studio_base_url()}/internal/dagster/live-state",
            headers={"X-ADS-Internal-Token": tok},
            timeout=5,
        )
        if resp.status_code != 200:
            return None
        return (resp.json() or {}).get("workspaces") or {}
    except Exception:
        return None


def is_task_live_enabled(live_map: Optional[Dict[str, Dict[str, Any]]], ws_id: str, task_id: str) -> bool:
    """Fail closed: if live state cannot be confirmed or task is paused, return False."""
    if live_map is None:
        return False
    ws_tasks = live_map.get(ws_id) or {}
    info = ws_tasks.get(task_id)
    if not isinstance(info, dict):
        return False
    return bool(info.get("enabled", False))


def is_task_paused_at(live_map: Optional[Dict[str, Any]], ws_id: str, task_id: str, firing_utc: datetime) -> bool:
    """R09/N07: Return True when task is currently disabled OR firing_utc fell inside ANY recorded pause interval."""
    if live_map is None:
        return True
    ws_tasks = live_map.get(ws_id) or {}
    info = ws_tasks.get(task_id)
    if not isinstance(info, dict):
        return True
    if not bool(info.get("enabled", False)):
        return True
    # Check full pauseWindows history first (N07: supports multiple pause/resume cycles).
    windows = info.get("pauseWindows")
    if isinstance(windows, list) and windows:
        for w in windows:
            if not isinstance(w, dict):
                continue
            paused_raw = str(w.get("pausedAt") or "").strip()
            resumed_raw = str(w.get("resumedAt") or "").strip()
            if not paused_raw:
                continue
            try:
                paused_dt = datetime.fromisoformat(paused_raw.replace("Z", "+00:00")).astimezone(timezone.utc)
            except Exception:
                continue
            if not resumed_raw:
                if firing_utc >= paused_dt.replace(second=0, microsecond=0):
                    return True
                continue
            try:
                resumed_dt = datetime.fromisoformat(resumed_raw.replace("Z", "+00:00")).astimezone(timezone.utc)
                if paused_dt <= firing_utc < resumed_dt:
                    return True
            except Exception:
                continue
        return False
    # Backward-compatible single-window fallback.
    paused_raw = str(info.get("pausedAt") or "").strip()
    resumed_raw = str(info.get("resumedAt") or "").strip()
    if paused_raw and resumed_raw:
        try:
            paused_dt = datetime.fromisoformat(paused_raw.replace("Z", "+00:00")).astimezone(timezone.utc)
            resumed_dt = datetime.fromisoformat(resumed_raw.replace("Z", "+00:00")).astimezone(timezone.utc)
            if paused_dt <= firing_utc < resumed_dt:
                return True
        except Exception:
            pass
    return False


def latest_materialization_for_partition(
    instance: dg.DagsterInstance,
    asset_key: AssetKey,
    partition_key: Optional[str],
    prefer_run_id: Optional[str] = None,
    required_trigger_kind: Optional[str] = None,
    page_size: int = 100,
    max_pages: int = 200,
) -> Optional[dg.EventLogEntry]:
    """Return the latest matching AssetMaterialization for asset_key + partition_key.

    D3 + R08:
    - Paginates via before_cursor until matching or exhausted (never truncated by a fixed limit=50!).
    - When required_trigger_kind == 'schedule', ONLY formal scheduled materializations match —
      even if 51+ newer manual/trial/backfill materializations exist on the same partition!
    - When required_trigger_kind is None (manual run), prefers:
        1. Matching event from prefer_run_id (same-run chaining)
        2. Latest formal scheduled materialization across the full partition history
        3. Latest matching materialization (manual fallback when no formal run exists)
    """
    base_kwargs: Dict[str, Any] = {
        "event_type": DagsterEventType.ASSET_MATERIALIZATION,
        "asset_key": asset_key,
    }
    if partition_key:
        base_kwargs["asset_partitions"] = [partition_key]

    def _matches(rec: dg.EventLogRecord) -> bool:
        mat = rec.event_log_entry.asset_materialization
        if not mat:
            return False
        if partition_key and mat.partition != partition_key:
            return False
        if required_trigger_kind:
            tk = str(_read_metadata_value(mat.metadata or {}, "ads_trigger_kind", "") or "")
            if tk != required_trigger_kind:
                return False
        return True

    before_cursor: Optional[int] = None
    best_schedule: Optional[dg.EventLogEntry] = None
    best_any: Optional[dg.EventLogEntry] = None

    for _ in range(max_pages):
        filt_kwargs = dict(base_kwargs)
        if before_cursor is not None:
            filt_kwargs["before_cursor"] = before_cursor
        records = instance.get_event_records(
            EventRecordsFilter(**filt_kwargs),
            ascending=False,
            limit=page_size,
        )
        if not records:
            break
        for rec in records:
            entry = rec.event_log_entry
            mat = entry.asset_materialization
            if not mat:
                continue
            if partition_key and mat.partition != partition_key:
                continue
            if prefer_run_id and entry.run_id == prefer_run_id and _matches(rec):
                return entry
            tk = str(_read_metadata_value(mat.metadata or {}, "ads_trigger_kind", "") or "")
            if required_trigger_kind == "schedule":
                if tk == "schedule":
                    return entry
            else:
                if best_schedule is None and tk == "schedule":
                    best_schedule = entry
                    if not prefer_run_id:
                        return entry
                if best_any is None and _matches(rec):
                    best_any = entry
        if len(records) < page_size:
            break
        last_id = records[-1].storage_id
        if before_cursor is not None and last_id >= before_cursor:
            break
        before_cursor = last_id

    if required_trigger_kind == "schedule":
        return None
    return best_schedule if best_schedule is not None else best_any


def validate_release_snapshot(release: Dict[str, Any]) -> None:
    """Validate structural invariants of a single workspace release snapshot."""
    if release.get("testFailLoad"):
        raise RuntimeError(release.get("testFailLoadReason") or "Simulated candidate release load failure")
    tasks = release.get("tasks") or []
    task_by_id: Dict[str, Dict[str, Any]] = {}
    asset_owners: Dict[Tuple[str, ...], str] = {}
    ws_slug = release.get("workspaceSlug") or "default"

    for t in tasks:
        tid = (t.get("taskId") or "").strip()
        if not tid:
            raise ValueError("Published task missing stable taskId")
        if tid in task_by_id:
            raise ValueError(f"Duplicate taskId in release: {tid}")
        task_by_id[tid] = t
        outputs = t.get("outputs") or [{"outputId": t.get("outputId") or tid, "outputName": t.get("outputName") or tid}]
        for out in outputs:
            key = tuple(make_asset_key(ws_slug, out.get("outputId") or tid).path)
            if key in asset_owners:
                raise ValueError(f"Asset writer conflict: {key} claimed by both {asset_owners[key]} and {tid}")
            asset_owners[key] = tid
        if t.get("scheduleMode") == "cron" or t.get("frequency") in ("hourly", "daily"):
            if t.get("cron"):
                parse_cron(t["cron"])
            ZoneInfo(t.get("timezone") or "Asia/Shanghai")

    # D5: Reject same_cycle edges where upstream fires strictly later than downstream.
    for t in tasks:
        if (t.get("scheduleMode") or "") != "cron" or not t.get("cron"):
            continue
        dn_freq = t.get("frequency") or infer_frequency(t)
        dn_tz = t.get("timezone") or "Asia/Shanghai"
        dn_parts = t["cron"].strip().split()
        for dep in t.get("dependencies") or []:
            if dep.get("ignored") or dep.get("depType") != "same_cycle":
                continue
            up = task_by_id.get(dep.get("upstreamTaskId") or "")
            if not up or (up.get("scheduleMode") or "") != "cron" or not up.get("cron"):
                continue
            up_freq = up.get("frequency") or infer_frequency(up)
            up_tz = up.get("timezone") or "Asia/Shanghai"
            if up_freq != dn_freq or up_tz != dn_tz:
                raise ValueError(
                    f"同周期依赖频率/时区不兼容：上游「{up.get('name')}」({up_freq} {up_tz}) 与下游「{t.get('name')}」({dn_freq} {dn_tz})"
                )
            up_parts = up["cron"].strip().split()
            if len(up_parts) == 5 and len(dn_parts) == 5:
                if up_freq == "hourly" and up_parts[0].isdigit() and dn_parts[0].isdigit():
                    if int(up_parts[0]) > int(dn_parts[0]):
                        raise ValueError(
                            f"同周期依赖上游晚于下游：上游「{up.get('name')}」(:{int(up_parts[0]):02d}) 晚于下游「{t.get('name')}」(:{int(dn_parts[0]):02d})"
                        )
                elif up_freq == "daily" and up_parts[0].isdigit() and up_parts[1].isdigit() and dn_parts[0].isdigit() and dn_parts[1].isdigit():
                    if int(up_parts[1]) * 60 + int(up_parts[0]) > int(dn_parts[1]) * 60 + int(dn_parts[0]):
                        raise ValueError(
                            f"同周期依赖上游晚于下游：上游「{up.get('name')}」({int(up_parts[1]):02d}:{int(up_parts[0]):02d}) 晚于下游「{t.get('name')}」({int(dn_parts[1]):02d}:{int(dn_parts[0]):02d})"
                        )

    state: Dict[str, int] = {}

    def dfs(tid: str) -> None:
        state[tid] = 1
        tk = task_by_id[tid]
        for dep in tk.get("dependencies") or []:
            if dep.get("ignored") or dep.get("depType") != "same_cycle":
                continue
            up_id = dep.get("upstreamTaskId") or ""
            if not up_id:
                continue
            if up_id not in task_by_id:
                raise ValueError(f"Task '{tk.get('name')}' references unpublished/missing upstream taskId '{up_id}'")
            if state.get(up_id) == 1:
                raise ValueError(f"Cycle detected involving task '{tk.get('name')}' -> '{up_id}'")
            if state.get(up_id, 0) == 0:
                dfs(up_id)
        state[tid] = 2

    for tid in task_by_id:
        if state.get(tid, 0) == 0:
            dfs(tid)


def build_definitions(releases: Union[List[Dict[str, Any]], Dict[str, Any]]) -> Definitions:
    """Construct Dagster Definitions from one or more workspace immutable release snapshots."""
    if isinstance(releases, dict):
        rel_list = [releases]
    else:
        rel_list = list(releases or [])

    assets_defs: List[AssetsDefinition] = []
    schedules: List[ScheduleDefinition] = []
    sensors_list = []
    jobs_list = []
    release_ids_map: Dict[str, str] = {}
    total_tasks = 0

    for rel in rel_list:
        validate_release_snapshot(rel)
        ws_id = rel.get("workspaceId") or "default"
        ws_slug = rel.get("workspaceSlug") or "default"
        release_id = rel.get("releaseId") or "rel-empty"
        release_ids_map[ws_id] = release_id
        tasks: List[Dict[str, Any]] = rel.get("tasks") or []
        total_tasks += len(tasks)
        if not tasks:
            continue

        task_by_id: Dict[str, Dict[str, Any]] = {t["taskId"]: t for t in tasks}
        primary_key_by_task: Dict[str, AssetKey] = {}
        part_def_cache: Dict[str, Optional[dg.PartitionsDefinition]] = {}
        group_asset_keys: Dict[str, List[AssetKey]] = {}
        dep_gated_by_group: Dict[str, List[Dict[str, Any]]] = {}

        for t in tasks:
            outputs = t.get("outputs") or [{"outputId": t.get("outputId") or t["taskId"], "outputName": t.get("outputName") or t["name"]}]
            ak = make_asset_key(ws_slug, outputs[0]["outputId"])
            primary_key_by_task[t["taskId"]] = ak
            gkey = partition_group_key(t)
            group_asset_keys.setdefault(gkey, []).append(ak)
            if gkey not in part_def_cache:
                freq = t.get("frequency") or infer_frequency(t)
                tz_name = t.get("timezone") or "Asia/Shanghai"
                part_def_cache[gkey] = make_partitions_def(freq, tz_name)

        def make_exec_fn(
            ws_id_val: str,
            release_id_val: str,
            task: Dict[str, Any],
            outputs_meta: List[Dict[str, Any]],
            is_multi: bool,
            t_by_id: Dict[str, Dict[str, Any]],
            pk_by_task: Dict[str, AssetKey],
        ):
            tid = task["taskId"]
            tname = task.get("name") or tid
            trev = int(task.get("publishedRevision") or 1)
            freq = task.get("frequency") or infer_frequency(task)
            tz_name = task.get("timezone") or "Asia/Shanghai"
            empty_policy = task.get("emptyPolicy") or "block"
            deps = [d for d in (task.get("dependencies") or []) if not d.get("ignored")]

            def _execute(context: AssetExecutionContext):
                run_tags = context.run.tags or {}
                run_id = context.run_id
                run_release_id = run_tags.get("ads/release_id") or release_id_val
                run_task_rev = int(run_tags.get("ads/task_rev") or trev)
                trigger_kind = run_tags.get("ads/trigger_kind") or "manual"
                manual_mode = run_tags.get("ads/manual_mode") or "default"
                source_exec_key = run_tags.get("ads/source_exec_key") or ""
                partition_key = context.partition_key if context.has_partition_key else (run_tags.get("ads/logical_period") or "")
                biz_date = run_tags.get("ads/biz_date") or ""
                if not biz_date and partition_key:
                    if freq == "daily":
                        biz_date = partition_key
                    elif freq == "hourly" and len(partition_key) >= 10:
                        biz_date = partition_key[:10]
                # For single-node scheduled run, use the shared exec_key tag; for multi-node manual run, scope per taskId.
                base_exec_key = run_tags.get("ads/exec_key") or ""
                if base_exec_key and run_tags.get("ads/task_id") == tid:
                    exec_key = base_exec_key
                elif base_exec_key:
                    exec_key = f"{base_exec_key}:{tid}"
                else:
                    exec_key = f"run:{ws_id_val}:{run_id}:{tid}"
                attempt = (getattr(context, "retry_number", 0) or 0) + 1

                bound_inputs: Dict[str, str] = {}
                read_existing_assets: List[str] = []
                for d in deps:
                    dep_type = d.get("depType") or "same_cycle"
                    if dep_type == "read_existing":
                        aid = d.get("upstreamAssetId") or ""
                        if aid:
                            read_existing_assets.append(aid)
                        continue
                    if dep_type != "same_cycle":
                        continue
                    if manual_mode == "use_existing":
                        if d.get("upstreamAssetId"):
                            read_existing_assets.append(d["upstreamAssetId"])
                        continue
                    up_tid = d.get("upstreamTaskId") or ""
                    if not up_tid or up_tid not in pk_by_task:
                        continue
                    up_key = pk_by_task[up_tid]
                    up_name = d.get("upstreamOutputName") or t_by_id.get(up_tid, {}).get("name") or up_tid
                    up_entry = latest_materialization_for_partition(
                        context.instance,
                        up_key,
                        partition_key or None,
                        prefer_run_id=run_id,
                        required_trigger_kind="schedule" if trigger_kind == "schedule" else None,
                    )
                    if up_entry is None or up_entry.asset_materialization is None:
                        raise Failure(
                            description=f"等待上游「{up_name}」分区 {partition_key or 'manual'} 成功产出，禁止静默回退到最新版本。",
                            metadata={
                                "ads_blocking_task_id": MetadataValue.text(up_tid),
                                "ads_logical_period": MetadataValue.text(partition_key or ""),
                                "ads_reason": MetadataValue.text("missing_upstream_materialization"),
                            },
                        )
                    up_meta = up_entry.asset_materialization.metadata or {}
                    no_new = bool(_read_metadata_value(up_meta, "ads_no_new_version", False))
                    up_asset_id = str(_read_metadata_value(up_meta, "ads_asset_id", "") or "")
                    up_ver_id = str(_read_metadata_value(up_meta, "ads_ducklake_version_id", "") or "")
                    if no_new or not up_ver_id:
                        if empty_policy == "block":
                            raise Failure(
                                description=f"上游「{up_name}」分区 {partition_key} 未产生新版本（空批次），策略禁止继续消费。",
                                metadata={
                                    "ads_blocking_task_id": MetadataValue.text(up_tid),
                                    "ads_reason": MetadataValue.text("empty_upstream_batch"),
                                },
                            )
                        if empty_policy == "allow_existing" and up_asset_id:
                            read_existing_assets.append(up_asset_id)
                    elif up_asset_id and up_ver_id:
                        bound_inputs[up_asset_id] = up_ver_id

                payload = {
                    "releaseId": run_release_id,
                    "workspaceId": ws_id_val,
                    "taskId": tid,
                    "taskRevision": run_task_rev,
                    "dagsterRunId": run_id,
                    "logicalPeriod": partition_key,
                    "bizDate": biz_date,
                    "timezone": tz_name,
                    "triggerKind": trigger_kind,
                    "manualMode": manual_mode,
                    "sourceExecKey": source_exec_key,
                    "execKey": exec_key,
                    "attempt": attempt,
                    "boundInputs": bound_inputs,
                    "readExistingAssetIds": read_existing_assets,
                    "testFault": run_tags.get("ads/test_fault") or "",
                }
                headers = {"Content-Type": "application/json"}
                tok = studio_internal_token()
                if tok:
                    headers["X-ADS-Internal-Token"] = tok
                timeout_sec = max(int(task.get("timeoutSec") or 300), 30)
                url = f"{studio_base_url()}/internal/dagster/execute"
                context.log.info(
                    f"Executing Studio node task={tname} ({tid}) release={run_release_id} "
                    f"period={partition_key or 'manual'} execKey={exec_key} attempt={attempt} boundInputs={bound_inputs}"
                )
                resp = None
                last_exc: Optional[Exception] = None
                for net_try in range(10):
                    try:
                        resp = requests.post(url, json=payload, headers=headers, timeout=timeout_sec)
                        last_exc = None
                        break
                    except Exception as exc:
                        last_exc = exc
                        err_s = str(exc)
                        is_connect_only = (
                            isinstance(exc, requests.exceptions.ConnectTimeout)
                            or "Connection refused" in err_s
                            or "Failed to establish a new connection" in err_s
                            or "NameResolutionError" in err_s
                            or "Temporary failure in name resolution" in err_s
                        )
                        if not is_connect_only or net_try >= 9:
                            break
                        context.log.warning(f"Studio 连接尚未就绪（第 {net_try + 1} 次），1.5s 后重试建连: {exc}")
                        time.sleep(1.5)
                if last_exc is not None or resp is None:
                    raise Failure(description=f"调用 Studio 内部执行接口失败: {last_exc}") from last_exc

                data: Dict[str, Any] = {}
                try:
                    data = resp.json()
                except Exception:
                    pass
                if resp.status_code >= 400 or not data.get("ok"):
                    err_msg = data.get("error") or resp.text[:1000] or f"HTTP {resp.status_code}"
                    if data.get("logText"):
                        context.log.error(data["logText"])
                    raise Failure(
                        description=str(err_msg),
                        metadata={
                            "ads_task_id": MetadataValue.text(tid),
                            "ads_release_id": MetadataValue.text(run_release_id),
                            "ads_exec_key": MetadataValue.text(exec_key),
                            "ads_attempt": MetadataValue.int(attempt),
                        },
                    )

                if data.get("logText"):
                    context.log.info(data["logText"])
                out_list = data.get("outputs") or []
                out_by_id = {str(o.get("outputId") or ""): o for o in out_list if isinstance(o, dict)}
                common_meta = {
                    "ads_release_id": MetadataValue.text(run_release_id),
                    "ads_task_id": MetadataValue.text(tid),
                    "ads_task_name": MetadataValue.text(tname),
                    "ads_task_rev": MetadataValue.int(run_task_rev),
                    "ads_exec_key": MetadataValue.text(exec_key),
                    "ads_logical_period": MetadataValue.text(partition_key or ""),
                    "ads_biz_date": MetadataValue.text(str(data.get("bizDate") or biz_date)),
                    "ads_batch_id": MetadataValue.text(str(data.get("batchId") or "")),
                    "ads_reused": MetadataValue.bool(bool(data.get("reused", False))),
                    "ads_trigger_kind": MetadataValue.text(trigger_kind),
                    "ads_manual_mode": MetadataValue.text(manual_mode),
                    "ads_bound_inputs": MetadataValue.json(bound_inputs),
                }
                if is_multi:
                    for om in outputs_meta:
                        oid = om["outputId"]
                        res = out_by_id.get(oid) or {}
                        meta = {
                            **common_meta,
                            "ads_asset_id": MetadataValue.text(str(res.get("assetId") or data.get("outputAssetId") or "")),
                            "ads_ducklake_version_id": MetadataValue.text(str(res.get("versionId") or data.get("outputVersionId") or "")),
                            "ads_row_count": MetadataValue.int(int(res.get("rowCount") if res.get("rowCount") is not None else (data.get("rowCount") or 0))),
                            "ads_no_new_version": MetadataValue.bool(bool(res.get("noNewVersion", data.get("noNewVersion", False)))),
                        }
                        yield Output(value=res.get("versionId") or "", output_name=sanitize_ident(oid), metadata=meta)
                else:
                    meta = {
                        **common_meta,
                        "ads_asset_id": MetadataValue.text(str(data.get("outputAssetId") or "")),
                        "ads_ducklake_version_id": MetadataValue.text(str(data.get("outputVersionId") or "")),
                        "ads_row_count": MetadataValue.int(int(data.get("rowCount") or 0)),
                        "ads_no_new_version": MetadataValue.bool(bool(data.get("noNewVersion", False))),
                    }
                    yield MaterializeResult(metadata=meta)

            return _execute

        # Build one job per (workspace, partition_group) so Dagster never rejects mixed partition defs.
        job_by_group: Dict[str, dg.JobDefinition] = {}
        for gkey, aks in group_asset_keys.items():
            job_name = f"ads_job_{sanitize_ident(ws_slug)}_{sanitize_ident(gkey)}"
            jb = define_asset_job(
                name=job_name,
                selection=AssetSelection.assets(*aks),
                partitions_def=part_def_cache[gkey],
            )
            jobs_list.append(jb)
            job_by_group[gkey] = jb

        group_name = sanitize_ident(ws_slug or "default")
        for t in tasks:
            tid = t["taskId"]
            gkey = partition_group_key(t)
            part_def = part_def_cache[gkey]
            outputs_meta = t.get("outputs") or [{"outputId": t.get("outputId") or tid, "outputName": t.get("outputName") or t["name"]}]
            retry_policy = RetryPolicy(
                max_retries=max(int(t.get("maxRetries") or 0), 0),
                delay=max(int(t.get("retryIntervalSec") or 30), 1),
            )
            same_cycle_deps = [
                d for d in (t.get("dependencies") or [])
                if not d.get("ignored") and d.get("depType") == "same_cycle" and d.get("upstreamTaskId") in primary_key_by_task
            ]
            asset_deps = [AssetDep(asset=primary_key_by_task[d["upstreamTaskId"]]) for d in same_cycle_deps]
            base_meta = {
                "ads_task_id": tid,
                "ads_task_name": t.get("name") or tid,
                "ads_task_kind": t.get("kind") or "sync",
                "ads_output_name": t.get("outputName") or "",
                "ads_schedule_mode": t.get("scheduleMode") or "cron",
                "ads_cron": t.get("cron") or "",
                "ads_timezone": t.get("timezone") or "Asia/Shanghai",
                "ads_release_id": release_id,
                "ads_workspace_id": ws_id,
            }

            if len(outputs_meta) > 1:
                outs = {
                    sanitize_ident(o["outputId"]): AssetOut(
                        key=make_asset_key(ws_slug, o["outputId"]),
                        metadata={**base_meta, "ads_output_id": o["outputId"], "ads_output_name": o.get("outputName") or ""},
                    )
                    for o in outputs_meta
                }
                ma = multi_asset(
                    name=f"task_{sanitize_ident(tid)}",
                    outs=outs,
                    deps=asset_deps,
                    partitions_def=part_def,
                    retry_policy=retry_policy,
                    group_name=group_name,
                    description=f"{t.get('name') or tid} ({t.get('kind')})",
                    op_tags={"ads/task_id": tid, "ads/release_id": release_id, "ads/workspace_id": ws_id},
                )(make_exec_fn(ws_id, release_id, t, outputs_meta, True, task_by_id, primary_key_by_task))
                assets_defs.append(ma)
            else:
                o = outputs_meta[0]
                a_key = make_asset_key(ws_slug, o["outputId"])
                ad = asset(
                    key=a_key,
                    deps=asset_deps,
                    partitions_def=part_def,
                    retry_policy=retry_policy,
                    group_name=group_name,
                    description=f"{t.get('name') or tid} ({t.get('kind')})",
                    metadata={**base_meta, "ads_output_id": o["outputId"], "ads_output_name": o.get("outputName") or ""},
                    op_tags={"ads/task_id": tid, "ads/release_id": release_id, "ads/workspace_id": ws_id},
                    compute_kind=t.get("kind") or "studio",
                )(make_exec_fn(ws_id, release_id, t, outputs_meta, False, task_by_id, primary_key_by_task))
                assets_defs.append(ad)

            if (t.get("scheduleMode") == "cron" or t.get("frequency") in ("hourly", "daily")) and t.get("cron"):
                sched_name = f"sched_{sanitize_ident(ws_slug)}_{sanitize_ident(tid)}"
                # Always declare STOPPED (fail-closed) so Studio's explicit StartSchedule immediately persists
                # InstigatorStatus.RUNNING with start_timestamp = publish time, preventing Dagster 1.13 from
                # deferring start_timestamp to the next minute boundary (:00.001) and skipping the first firing.
                default_status = DefaultScheduleStatus.STOPPED
                up_keys = [(d["upstreamTaskId"], primary_key_by_task[d["upstreamTaskId"]], d.get("upstreamOutputName") or d["upstreamTaskId"]) for d in same_cycle_deps]
                dep_gated_by_group.setdefault(gkey, []).append(t)

                def _make_schedule(
                    ws_id_val: str,
                    rel_id_val: str,
                    task_obj: Dict[str, Any],
                    s_name: str,
                    target_job: dg.JobDefinition,
                    upstream_info: List[Tuple[str, AssetKey, str]],
                    a_key_primary: AssetKey,
                    def_status: DefaultScheduleStatus,
                ):
                    @dg.schedule(
                        name=s_name,
                        cron_schedule=task_obj["cron"],
                        execution_timezone=task_obj.get("timezone") or "Asia/Shanghai",
                        job=target_job,
                        default_status=def_status,
                    )
                    def _sched_fn(context: ScheduleEvaluationContext):
                        sched_dt = context.scheduled_execution_time
                        if sched_dt.tzinfo is None:
                            sched_dt = sched_dt.replace(tzinfo=timezone.utc)
                        firing_utc = sched_dt.astimezone(timezone.utc).replace(second=0, microsecond=0)
                        if datetime.now(timezone.utc).replace(second=0, microsecond=0) - firing_utc > timedelta(hours=24):
                            return SkipReason("Outside the 24-hour catch-up window; backfill manually")
                        fp = task_obj.get("firstPlannedAt") or ""
                        if fp:
                            try:
                                fp_dt = datetime.fromisoformat(fp.replace("Z", "+00:00"))
                                if firing_utc < fp_dt.astimezone(timezone.utc).replace(second=0, microsecond=0):
                                    return SkipReason(f"早于首次生效时间 {fp}")
                            except Exception:
                                pass
                        pk, biz = logical_period_for_firing(task_obj, firing_utc)
                        # D2: Re-check real-time enabled state in Studio (fail closed!)
                        live_map = fetch_live_state()
                        # P1-04: native Schedule and dependency Sensor share the
                        # exact same pause-window rule. This matters when a
                        # pause/resume straddles a firing boundary before the
                        # schedule tick is evaluated.
                        if is_task_paused_at(live_map, ws_id_val, task_obj["taskId"], firing_utc):
                            return SkipReason(f"任务「{task_obj.get('name')}」已暂停（实时状态）")
                        exec_key = f"sched:{ws_id_val}:{task_obj['taskId']}:{pk}"
                        if upstream_info:
                            missing = []
                            for up_tid, up_key, up_name in upstream_info:
                                # D3: Automatic schedule strictly requires formal scheduled upstream!
                                entry = latest_materialization_for_partition(
                                    context.instance, up_key, pk or None, required_trigger_kind="schedule"
                                )
                                if entry is None:
                                    missing.append(up_name)
                            if missing:
                                return SkipReason(f"{DEPENDENCY_WAIT}{pk}）：{', '.join(missing)}")
                        return RunRequest(
                            run_key=exec_key,
                            partition_key=pk or None,
                            asset_selection=[a_key_primary],
                            tags={
                                "ads/workspace_id": ws_id_val,
                                "ads/release_id": rel_id_val,
                                "ads/task_id": task_obj["taskId"],
                                "ads/task_rev": str(task_obj.get("publishedRevision") or 1),
                                "ads/logical_period": pk,
                                "ads/biz_date": biz,
                                "ads/trigger_kind": "schedule",
                                "ads/exec_key": exec_key,
                                "ads/planned_at_utc": firing_utc.isoformat().replace("+00:00", "Z"),
                            },
                        )

                    return _sched_fn

                schedules.append(
                    _make_schedule(ws_id, release_id, t, sched_name, job_by_group[gkey], up_keys, primary_key_by_task[tid], default_status)
                )

        # Build one dependency-ready sensor per (workspace, partition_group) for automatic recovery & stagger gating.
        for gkey, gated_tasks in dep_gated_by_group.items():
            target_job = job_by_group[gkey]
            sensor_name = f"ads_dep_ready_{sanitize_ident(ws_slug)}_{sanitize_ident(gkey)}"

            def _make_sensor(
                ws_id_val: str,
                rel_id_val: str,
                s_name: str,
                t_job: dg.JobDefinition,
                g_tasks: List[Dict[str, Any]],
                pk_by_task: Dict[str, AssetKey],
                schedule_prefix: str = f"sched_{sanitize_ident(ws_slug)}_",
            ):
                @sensor(
                    name=s_name,
                    minimum_interval_seconds=5,
                    default_status=DefaultSensorStatus.RUNNING,
                    job=t_job,
                )
                def _dep_ready_sensor(context: SensorEvaluationContext):
                    # D2 + D12: Fetch real-time enabled state ONCE per sensor tick (fail closed if unreachable!).
                    live_map = fetch_live_state()
                    if live_map is None:
                        return SkipReason("无法获取 Studio 实时启停状态，安全跳过本轮自动派发")
                    now_utc = datetime.now(timezone.utc).replace(second=0, microsecond=0)
                    states = {st.name: st for st in context.instance.all_instigator_state()}
                    emitted = 0
                    for t in g_tasks:
                        tid = t["taskId"]
                        if not is_task_live_enabled(live_map, ws_id_val, tid):
                            continue
                        a_key = pk_by_task[tid]
                        up_deps = [
                            d for d in (t.get("dependencies") or [])
                            if not d.get("ignored") and d.get("depType") == "same_cycle" and d.get("upstreamTaskId") in pk_by_task
                        ]
                        skipped = dependency_skips(
                            context.instance, states.get(schedule_prefix + sanitize_ident(tid)), now_utc,
                            t, live_map[ws_id_val][tid].get("pauseWindows"),
                        )
                        if not skipped:
                            continue
                        fp_dt = None
                        fp = t.get("firstPlannedAt") or ""
                        if fp:
                            try:
                                fp_dt = datetime.fromisoformat(fp.replace("Z", "+00:00")).astimezone(timezone.utc)
                            except Exception:
                                fp_dt = None
                        try:
                            firings = recent_cron_firings(
                                t["cron"],
                                t.get("timezone") or "Asia/Shanghai",
                                now_utc,
                                lookback_hours=24,
                                first_planned_utc=fp_dt,
                            )
                        except Exception:
                            continue
                        for firing_utc in firings:
                            if firing_utc.timestamp() not in skipped:
                                continue
                            # R09: Never auto-catchup firing points that fell inside a pause interval!
                            if is_task_paused_at(live_map, ws_id_val, tid, firing_utc):
                                continue
                            pk, biz = logical_period_for_firing(t, firing_utc)
                            exec_key = f"sched:{ws_id_val}:{tid}:{pk}"
                            # R10: Skip if any run with this exec_key exists (do NOT silently revive FAILED/CANCELED!).
                            existing = context.instance.get_runs(RunsFilter(tags={"ads/exec_key": exec_key}), limit=1)
                            if existing:
                                continue
                            # D3: Automatic sensor strictly requires formal scheduled upstream materializations!
                            ready = True
                            for d in up_deps:
                                up_key = pk_by_task[d["upstreamTaskId"]]
                                if latest_materialization_for_partition(
                                    context.instance, up_key, pk or None, required_trigger_kind="schedule"
                                ) is None:
                                    ready = False
                                    break
                            if not ready:
                                continue
                            emitted += 1
                            yield RunRequest(
                                run_key=exec_key,
                                partition_key=pk or None,
                                asset_selection=[a_key],
                                tags={
                                    "ads/workspace_id": ws_id_val,
                                    "ads/release_id": rel_id_val,
                                    "ads/task_id": tid,
                                    "ads/task_rev": str(t.get("publishedRevision") or 1),
                                    "ads/logical_period": pk,
                                    "ads/biz_date": biz,
                                    "ads/trigger_kind": "schedule",
                                    "ads/exec_key": exec_key,
                                    "ads/planned_at_utc": firing_utc.isoformat().replace("+00:00", "Z"),
                                    "ads/dispatched_by": "dependency_ready_sensor",
                                },
                            )
                    if emitted == 0:
                        return SkipReason("无待补触发的已就绪同周期下游任务")

                return _dep_ready_sensor

            sensors_list.append(_make_sensor(ws_id, release_id, sensor_name, target_job, gated_tasks, primary_key_by_task))

    return Definitions(
        assets=assets_defs,
        jobs=jobs_list,
        schedules=schedules,
        sensors=sensors_list,
        metadata={
            "ads_release_ids": json.dumps(release_ids_map, sort_keys=True),
            "ads_release_id": next(iter(release_ids_map.values()), "rel-empty"),
            "ads_task_count": total_tasks,
        },
    )
