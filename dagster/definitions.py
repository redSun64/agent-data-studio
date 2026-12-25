"""Dagster gRPC code-location entrypoint for Agent Data Studio.

Implements Rule 3 two-phase candidate validation:
1. Fetches activeReleases (all workspaces) and optional candidateRelease from Studio internal API.
2. If candidateRelease exists, validates build_definitions(candidateRelease) in isolation
   and reports probe ok/error back to Studio WITHOUT exposing candidate schedules.
3. ALWAYS returns build_definitions(activeReleases) so uncommitted candidates can never
   trigger or write production, and load failures keep the previous active releases alive.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests
from dagster import Definitions

from factory import build_definitions, studio_base_url, studio_internal_token

logger = logging.getLogger("ads.dagster")
CACHE_PATH = Path(os.environ.get("ADS_RELEASE_CACHE_PATH", "/var/lib/ads-dagster-cache/active_releases.json"))


def _headers() -> Dict[str, str]:
    h = {"Content-Type": "application/json"}
    tok = studio_internal_token()
    if tok:
        h["X-ADS-Internal-Token"] = tok
    return h


def _load_cached_releases() -> Optional[List[Dict[str, Any]]]:
    try:
        if CACHE_PATH.exists():
            data = json.loads(CACHE_PATH.read_text(encoding="utf-8"))
            if isinstance(data, list):
                return data
            if isinstance(data, dict):
                return [data]
    except Exception as exc:
        logger.warning("Failed to read cached active releases: %s", exc)
    return None


def _save_cached_releases(releases: List[Dict[str, Any]]) -> None:
    try:
        CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp = CACHE_PATH.with_suffix(".tmp")
        tmp.write_text(json.dumps(releases, ensure_ascii=False), encoding="utf-8")
        tmp.replace(CACHE_PATH)
    except Exception as exc:
        logger.warning("Failed to cache active releases: %s", exc)


def _report_probe(release_id: str, ok: bool, error: str = "") -> None:
    try:
        url = f"{studio_base_url()}/internal/dagster/releases/{release_id}/probe"
        requests.post(url, json={"ok": ok, "error": error}, headers=_headers(), timeout=15)
    except Exception as exc:
        logger.error("Failed to report candidate probe for %s: %s", release_id, exc)


def _empty_releases() -> List[Dict[str, Any]]:
    return [
        {
            "releaseId": "rel-empty",
            "workspaceId": "default",
            "workspaceSlug": "default",
            "seq": 0,
            "tasks": [],
        }
    ]


def load_definitions() -> Definitions:
    active_releases: Optional[List[Dict[str, Any]]] = None
    candidate_releases: List[Dict[str, Any]] = []

    try:
        resp = requests.get(f"{studio_base_url()}/internal/dagster/bootstrap", headers=_headers(), timeout=15)
        resp.raise_for_status()
        payload = resp.json()
        if payload.get("activeReleases"):
            active_releases = payload["activeReleases"]
        elif payload.get("activeRelease"):
            active_releases = [payload["activeRelease"]]
        if payload.get("candidateReleases"):
            candidate_releases = payload["candidateReleases"]
        elif payload.get("candidateRelease"):
            candidate_releases = [payload["candidateRelease"]]
    except Exception as exc:
        logger.warning("Studio bootstrap unavailable, falling back to cached releases: %s", exc)
        active_releases = _load_cached_releases() or _empty_releases()

    for cand in candidate_releases:
        cid = str(cand.get("releaseId") or "")
        if not cid:
            continue
        try:
            _ = build_definitions([cand])
            logger.info("Candidate release %s validated successfully", cid)
            _report_probe(cid, True, "")
        except Exception as exc:
            logger.error("Candidate release %s failed validation: %s", cid, exc)
            _report_probe(cid, False, str(exc))

    if not active_releases:
        active_releases = _empty_releases()
    else:
        _save_cached_releases(active_releases)

    try:
        return build_definitions(active_releases)
    except Exception as exc:
        logger.error("Active releases failed to build; trying cache: %s", exc)
        cached = _load_cached_releases()
        if cached:
            try:
                return build_definitions(cached)
            except Exception:
                pass
        return build_definitions(_empty_releases())


defs = load_definitions()
