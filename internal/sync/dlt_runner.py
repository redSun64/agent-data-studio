#!/usr/bin/env python3
"""dlt runner for Agent Data Studio (full + watermark incremental, Parquet).

Configuration is passed as a JSON file; secrets are only read from environment.
Source families reuse SQLAlchemy drivers:
  - postgresql -> postgresql+psycopg2
  - mysql      -> mysql+pymysql      (MySQL / MariaDB / OceanBase MySQL mode)
  - sqlserver  -> mssql+pymssql      (SQL Server; read_only=True session)
"""
import hashlib
import json
import os
import re
import ssl as ssl_mod
import sys
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

import dlt
import sqlalchemy
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError, SQLAlchemyError

IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")
SOURCE_IDENT_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_$-]*$")


def safe_ident(value: str, label: str, *, allow_hyphen: bool = False) -> str:
    value = str(value or "").strip()
    pattern = SOURCE_IDENT_RE if allow_hyphen else IDENT_RE
    if not value or len(value) > 128 or not pattern.match(value):
        raise ValueError(f"{label} 不是合法标识符: {value!r}")
    return value


def build_engine(cfg: dict, family: str, password: str):
    ssl_mode = str(cfg.get("ssl_mode") or "").strip().lower()
    timeout = int(cfg.get("query_timeout") or 15)
    timeout = max(1, min(timeout, 120))
    common = dict(
        username=cfg["username"],
        password=password,
        host=cfg["host"],
        port=int(cfg["port"]),
        database=cfg.get("database") or None,
    )
    if family == "postgresql":
        if not cfg.get("database"):
            raise ValueError("PostgreSQL 同步需要数据库名")
        ssl_mode = ssl_mode or "prefer"
        url = sqlalchemy.engine.URL.create("postgresql+psycopg2", **common)
        return create_engine(
            url,
            pool_pre_ping=True,
            connect_args={
                "connect_timeout": 5,
                "sslmode": ssl_mode,
                "options": f"-c statement_timeout={timeout * 1000}",
            },
        )
    if family == "mysql":
        url = sqlalchemy.engine.URL.create("mysql+pymysql", **common)
        connect_args = {
            "connect_timeout": 5,
            "read_timeout": timeout,
            "write_timeout": timeout,
            "charset": "utf8mb4",
        }
        ssl_mode = ssl_mode or "prefer"
        if ssl_mode == "disable":
            connect_args["ssl_disabled"] = True
        elif ssl_mode == "require":
            connect_args["ssl"] = ssl_mod._create_unverified_context()
        elif ssl_mode == "verify-full":
            ctx = ssl_mod.create_default_context()
            ctx.check_hostname = True
            ctx.verify_mode = ssl_mod.CERT_REQUIRED
            connect_args["ssl"] = ctx
        elif ssl_mode == "prefer":
            # Try TLS without verification first; caller performs a plaintext
            # fallback only if the TLS handshake/login cannot be established.
            connect_args["ssl"] = ssl_mod._create_unverified_context()
        else:
            raise ValueError(f"不支持的 MySQL TLS 模式: {ssl_mode}")
        return create_engine(url, pool_pre_ping=True, connect_args=connect_args)
    if family == "sqlserver":
        if not cfg.get("database"):
            raise ValueError("SQL Server 同步需要数据库名")
        ssl_mode = ssl_mode or "require"
        mapping = {"disable": "off", "prefer": "request", "require": "require"}
        if ssl_mode not in mapping:
            raise ValueError(
                f"SQL Server dlt 同步暂不支持 TLS 模式 {ssl_mode}（可选 disable/prefer/require）"
            )
        url = sqlalchemy.engine.URL.create("mssql+pymssql", **common)
        return create_engine(
            url,
            pool_pre_ping=True,
            connect_args={
                "login_timeout": 5,
                "timeout": timeout,
                "encryption": mapping[ssl_mode],
                "read_only": True,
                "appname": "agent-data-studio",
            },
        )
    raise ValueError(f"不支持的源家族: {family}")


def open_engine(cfg: dict, family: str, password: str):
    engine = build_engine(cfg, family, password)
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return engine
    except (OperationalError, SQLAlchemyError):
        ssl_mode = str(cfg.get("ssl_mode") or "").strip().lower()
        if family == "mysql" and (ssl_mode in ("", "prefer")):
            # MySQL/MariaDB "prefer": retry without TLS only if the first attempt
            # failed before any data query ran.
            plain_cfg = dict(cfg)
            plain_cfg["ssl_mode"] = "disable"
            plain = build_engine(plain_cfg, family, password)
            with plain.connect() as conn:
                conn.execute(text("SELECT 1"))
            engine.dispose()
            return plain
        raise


def sqlserver_watermark(conn, schema: str, table: str, column: str, watermark: str) -> str:
    # DuckDB serializes staged timestamps in UTC with a zone suffix. SQL
    # Server datetime/datetime2 columns expect a zone-free ISO value.
    storage_type = conn.execute(
        text(
            "SELECT DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA=:schema AND TABLE_NAME=:table AND COLUMN_NAME=:column"
        ),
        {"schema": schema, "table": table, "column": column},
    ).scalar_one()
    if storage_type not in {"date", "datetime", "datetime2", "smalldatetime", "datetimeoffset"}:
        return watermark
    parsed = datetime.fromisoformat(watermark)
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc)
    if storage_type == "date":
        return parsed.date().isoformat()
    if storage_type == "datetimeoffset":
        return parsed.isoformat()
    return parsed.replace(tzinfo=None).isoformat()


def apply_transform(val, transform: str):
    if val is None or not transform or transform == "passthrough":
        return val
    if transform == "mask_phone":
        s = str(val)
        if len(s) >= 7:
            return s[:3] + "****" + s[-4:]
        return "****"
    if transform == "mask_email":
        s = str(val)
        if "@" in s:
            local, domain = s.split("@", 1)
            return (local[:1] if local else "") + "***@" + domain
        return "***"
    if transform == "sha256":
        return hashlib.sha256(str(val).encode("utf-8")).hexdigest()[:16]
    return val


def cast_target_type(val, target_type: str):
    if val is None or not target_type:
        return val
    t = target_type.strip().upper()
    try:
        if t in ("BIGINT", "INT", "INTEGER"):
            return int(Decimal(str(val)))
        if t == "DOUBLE":
            return float(val)
        if t.startswith("DECIMAL"):
            return Decimal(str(val))
        if t in ("VARCHAR", "TEXT"):
            return str(val)
        if t == "BOOLEAN":
            if isinstance(val, bool):
                return val
            return str(val).strip().lower() in ("1", "true", "yes", "y", "t")
    except (ValueError, TypeError, InvalidOperation):
        return val
    return val


def coerce_filter_param(conn, family: str, schema: str, table: str, value, col_type: str):
    if value is None or not isinstance(value, str):
        return value
    t = (col_type or "").lower()
    if family == "sqlserver" and any(k in t for k in ("date", "time")):
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return value
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(timezone.utc)
        if t.strip() == "date":
            return parsed.date().isoformat()
        if "datetimeoffset" in t:
            return parsed.isoformat()
        return parsed.replace(tzinfo=None).isoformat()
    return value


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: dlt_runner.py <config.json>", file=sys.stderr)
        return 2
    with open(sys.argv[1], "r", encoding="utf-8") as fh:
        cfg = json.load(fh)

    password = os.environ.get("ADS_SOURCE_PASSWORD") or os.environ.get("ADS_PG_PASSWORD", "")
    family = (cfg.get("family") or "postgresql").strip().lower()
    engine = open_engine(cfg, family, password)

    default_schema = {
        "postgresql": "public",
        "mysql": cfg.get("database") or "",
        "sqlserver": "dbo",
    }.get(family, "public")
    schema = safe_ident(cfg.get("source_schema") or default_schema, "source_schema", allow_hyphen=True)
    table = safe_ident(cfg.get("source_table"), "source_table", allow_hyphen=True)
    pk = safe_ident(cfg.get("primary_key"), "primary_key")
    cursor = str(cfg.get("cursor_field") or "").strip()
    if cursor:
        cursor = safe_ident(cursor, "cursor_field")
    mode = cfg.get("mode") or "incremental"
    watermark = cfg.get("watermark") or ""

    raw_mappings = cfg.get("column_mappings") or []
    active_mappings = []
    effective_pk = pk
    for m in raw_mappings:
        if not isinstance(m, dict):
            continue
        if not m.get("enabled", True) or m.get("transform") == "drop":
            continue
        src = safe_ident(m.get("sourceColumn"), "sourceColumn")
        dst = safe_ident(m.get("targetColumn") or src, "targetColumn")
        if src == pk:
            effective_pk = dst
        active_mappings.append({
            "src": src,
            "dst": dst,
            "transform": str(m.get("transform") or "passthrough"),
            "target_type": str(m.get("targetType") or ""),
        })

    preparer = engine.dialect.identifier_preparer
    q_schema = preparer.quote(schema)
    q_table = preparer.quote(table)
    q_cursor = preparer.quote(cursor) if cursor else ""

    # Only fetch columns we actually need (avoid SELECT * waste on wide tables).
    if active_mappings:
        select_cols = []
        seen_src = set()
        for m in active_mappings:
            if m["src"] not in seen_src:
                select_cols.append(preparer.quote(m["src"]))
                seen_src.add(m["src"])
        # Ensure primary key / cursor columns exist if needed for merge/watermark checks.
        if pk not in seen_src:
            select_cols.append(preparer.quote(pk))
            seen_src.add(pk)
        if cursor and cursor not in seen_src:
            select_cols.append(preparer.quote(cursor))
            seen_src.add(cursor)
        select_expr = ", ".join(select_cols)
    else:
        select_expr = "*"

    state = {"rows_yielded": 0}

    @dlt.resource(name=cfg.get("resource_name") or table, primary_key=effective_pk, write_disposition="merge")
    def rows():
        params = {}
        where_parts = []
        filter_sql = str(cfg.get("filter_sql") or "").strip()
        filter_params = cfg.get("filter_params") or {}
        filter_types = cfg.get("filter_param_types") or {}
        if filter_sql:
            if not isinstance(filter_params, dict):
                raise ValueError("filter_params 必须是对象")
            # Always parenthesize the user filter so OR clauses can never bypass watermark!
            where_parts.append(f"({filter_sql})")
            for k, v in filter_params.items():
                if not re.match(r"^ads_f_\d+$", str(k)):
                    raise ValueError(f"非法过滤参数名: {k!r}")
                params[k] = v
        # Avoid forcing ORDER BY on source DB for full extracts (prevents expensive filesort).
        if mode == "incremental" and cursor and watermark:
            where_parts.append(f"({q_cursor} >= :ads_watermark)")
            params["ads_watermark"] = watermark
        stmt_text = f"SELECT {select_expr} FROM {q_schema}.{q_table}"
        if where_parts:
            stmt_text += " WHERE " + " AND ".join(where_parts)
        with engine.connect() as conn:
            trans = conn.begin()
            result = None
            try:
                if family == "postgresql":
                    conn.execute(text("SET TRANSACTION READ ONLY"))
                elif family == "mysql":
                    conn.execute(text("START TRANSACTION READ ONLY"))
                if family == "sqlserver" and "ads_watermark" in params:
                    params["ads_watermark"] = sqlserver_watermark(conn, schema, table, cursor, watermark)
                if filter_sql and family == "sqlserver":
                    for k in list(filter_params.keys()):
                        params[k] = coerce_filter_param(conn, family, schema, table, params[k], str(filter_types.get(k) or ""))
                result = conn.execution_options(stream_results=True).execute(
                    text(stmt_text), params
                )
                while True:
                    chunk = result.fetchmany(1000)
                    if not chunk:
                        break
                    for row in chunk:
                        raw = dict(row._mapping)
                        if active_mappings:
                            mapped = {}
                            for m in active_mappings:
                                v = raw.get(m["src"])
                                v = apply_transform(v, m["transform"])
                                v = cast_target_type(v, m["target_type"])
                                mapped[m["dst"]] = v
                            raw = mapped
                        state["rows_yielded"] += 1
                        yield raw
                    print(
                        "ADS_DLT_PROGRESS " + json.dumps({"rows": state["rows_yielded"]}, ensure_ascii=False),
                        flush=True,
                    )
            finally:
                if result is not None:
                    try:
                        result.close()
                    except Exception:
                        pass
                trans.rollback()

    bucket_url = cfg["bucket_url"]
    dataset_name = cfg.get("dataset_name") or "data"
    pipeline = dlt.pipeline(
        pipeline_name=cfg["pipeline_name"],
        destination=dlt.destinations.filesystem(bucket_url=bucket_url),
        dataset_name=dataset_name,
        pipelines_dir=cfg["pipelines_dir"],
        dev_mode=False,
        full_refresh=False,
    )
    info = pipeline.run(rows(), loader_file_format="parquet")
    packages = []
    for pkg in (info.load_packages or []):
        packages.append({"load_id": getattr(pkg, "load_id", ""), "state": str(getattr(pkg, "state", ""))})
    result = {
        "load_packages": packages,
        "rows_yielded": state["rows_yielded"],
        "dataset_name": dataset_name,
        "pipeline_name": cfg["pipeline_name"],
        "state_path": os.path.join(cfg["pipelines_dir"], cfg["pipeline_name"], "state.json"),
    }
    print("ADS_DLT_RESULT " + json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"DLT_RUNNER_ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
