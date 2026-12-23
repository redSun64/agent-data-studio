#!/usr/bin/env python3
"""HTTP-only acceptance walkthrough for Agent Data Studio phase 1.

Uses only the Python standard library. Run against a fresh workspace on a
running server; `--phase after-restart` verifies persistence after a restart.
"""
import argparse
import json
import os
import sys
import urllib.error
import urllib.request
import uuid


def request(base, method, path, body=None, token=None, content_type=None, raw=False):
    url = base.rstrip("/") + path
    headers = {}
    data = None
    if body is not None:
        if isinstance(body, (bytes, bytearray)):
            data = body
        else:
            data = json.dumps(body).encode()
            content_type = content_type or "application/json"
    if content_type:
        headers["Content-Type"] = content_type
    if token:
        headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            payload = resp.read()
            if raw:
                return resp.status, payload
            return resp.status, json.loads(payload) if payload else None
    except urllib.error.HTTPError as e:
        payload = e.read()
        try:
            parsed = json.loads(payload)
        except Exception:
            parsed = payload.decode(errors="replace")
        return e.code, parsed


def upload(base, path, file_path, fields, token=None):
    boundary = "----ads" + uuid.uuid4().hex
    parts = []
    for k, v in fields.items():
        parts.append(
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n".encode()
        )
    fname = os.path.basename(file_path)
    with open(file_path, "rb") as f:
        content = f.read()
    parts.append(
        (
            f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{fname}\"\r\n"
            "Content-Type: application/octet-stream\r\n\r\n"
        ).encode()
        + content
        + b"\r\n"
    )
    parts.append(f"--{boundary}--\r\n".encode())
    body = b"".join(parts)
    return request(
        base, "POST", path, body=body, token=token,
        content_type=f"multipart/form-data; boundary={boundary}",
    )


def mcp(base, token, method, params=None):
    url = base.rstrip("/") + "/mcp/default/orders-mcp"
    headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    if token:
        headers["Authorization"] = "Bearer " + token
    body = {"jsonrpc": "2.0", "id": 1, "method": method}
    if params is not None:
        body["params"] = params
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")


def call_tool(base, token, name, arguments):
    code, text = mcp(base, token, "tools/call", {"name": name, "arguments": arguments})
    if code != 200:
        raise AssertionError(f"MCP call HTTP {code}: {text}")
    try:
        obj = json.loads(text)
    except Exception:
        # Handle SSE framing if a server ever returns it.
        data_lines = [ln[5:].strip() for ln in text.splitlines() if ln.startswith("data:")]
        obj = json.loads(data_lines[-1])
    if "error" in obj:
        raise AssertionError(f"MCP JSON-RPC error: {obj}")
    result = obj.get("result", {})
    content = result.get("content") or []
    if result.get("isError"):
        raise AssertionError(f"MCP tool error: {content}")
    return json.loads(content[0]["text"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:18080")
    ap.add_argument("--fixtures", default="/root/agent-data-studio/fixtures")
    ap.add_argument("--phase", choices=["all", "after-restart", "before-restart"], default="all")
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    base = args.base
    ws = "/api/workspaces/default"
    result = {}

    if args.phase == "after-restart":
        code, state = request(base, "GET", ws)
        assert code == 200, (code, state)
        assert any(a["name"] == "orders" and a["rowCount"] == 4 for a in state["assets"]), "asset not persisted"
        assert any(t["name"] == "query_store_gmv" for t in state["tools"]), "tool not persisted"
        assert any(e["slug"] == "orders-mcp" for e in state["endpoints"]), "endpoint not persisted"
        assert len(state["releases"]) >= 2, "releases not persisted"
        code, tok = request(base, "POST", ws + "/endpoints/ep-orders/tokens", {"label": "after-restart"})
        assert code == 201, (code, tok)
        token = tok["token"]
        out = call_tool(base, token, "query_store_gmv", {"store": "A"})
        assert out["rows"][0]["gmv"] == 175, out
        # Cross-workspace API key checks.
        code, other = request(base, "POST", "/api/workspaces", {"slug": "other", "name": "Other"})
        if code == 409:
            code, workspaces = request(base, "GET", "/api/workspaces")
            pass
        code, key = request(base, "POST", ws + "/api-keys", {"label": "e2e-scoped"})
        assert code == 201, (code, key)
        ktoken = key["token"]
        code, _ = request(base, "GET", "/api/workspaces/other", token=ktoken)
        assert code == 403, f"cross-workspace key expected 403 got {code}"
        code, _ = request(base, "GET", ws, token=ktoken)
        assert code == 200, f"same-workspace key expected 200 got {code}"
        code, _ = request(base, "GET", ws, token="ads_ctl_invalid")
        assert code == 401, f"invalid key expected 401 got {code}"
        result = {"after_restart": True, "mcp_gmv": out["rows"][0]["gmv"], "cross_workspace_403": True}
        print(json.dumps({"ok": True, "phase": "after-restart", **result}, ensure_ascii=False))
        return

    if args.phase == "before-restart":
        code, state = request(base, "GET", ws)
        assert code == 200, (code, state)
        # issue a temporary new token if all revoked
        code, tok = request(base, "POST", ws + "/endpoints/ep-orders/tokens", {"label": "pre-restart"})
        assert code == 201, (code, tok)
        out = call_tool(base, tok["token"], "query_store_gmv", {"store": "A"})
        # rollback to first release -> pinned 150
        current = next(r for r in state["releases"] if r["isCurrent"])
        first = next(r for r in state["releases"] if r["version"] == "v1.1.0")
        code, _ = request(base, "POST", ws + "/releases/" + first["id"] + "/rollback")
        assert code == 200
        out_old = call_tool(base, tok["token"], "query_store_gmv", {"store": "A"})
        assert out_old["rows"][0]["gmv"] == 150, out_old
        code, _ = request(base, "POST", ws + "/releases/" + current["id"] + "/rollback")
        assert code == 200
        out_new = call_tool(base, tok["token"], "query_store_gmv", {"store": "A"})
        assert out_new["rows"][0]["gmv"] == 175, out_new
        result = {"rollback_gmv": out_old["rows"][0]["gmv"], "rollforward_gmv": out_new["rows"][0]["gmv"]}
        print(json.dumps({"ok": True, **result}, ensure_ascii=False))
        return

    # phase == all: start from fresh workspace.
    code, health = request(base, "GET", "/api/health")
    assert code == 200 and health["mode"] == "production", (code, health)
    code, state = request(base, "GET", ws)
    assert code == 200, (code, state)

    code, prev = upload(base, ws + "/import/preview", os.path.join(args.fixtures, "orders.csv"), {})
    assert code == 200, (code, prev)
    sheet = prev["sheets"][0]
    types = {c["name"]: c["type"] for c in sheet["columns"]}
    assert types == {"order_id": "BIGINT", "order_date": "DATE", "store": "VARCHAR", "amount": "BIGINT", "status": "VARCHAR", "updated_at": "TIMESTAMP"}, types

    # Bad conversion must not create any table.
    code, bad = upload(
        base, ws + "/import", os.path.join(args.fixtures, "orders.csv"),
        {"sheet": "orders", "table": "bad_orders", "mode": "new",
         "columns": json.dumps([
             {"name": "order_id", "type": "VARCHAR"}, {"name": "order_date", "type": "DATE"},
             {"name": "store", "type": "VARCHAR"}, {"name": "amount", "type": "DATE"},
             {"name": "status", "type": "VARCHAR"}, {"name": "updated_at", "type": "TIMESTAMP"},
         ])},
    )
    assert code == 422, (code, bad)
    code, assets = request(base, "GET", ws + "/assets")
    assert all(a["name"] != "bad_orders" for a in assets["assets"]), "partial table created"

    code, imp = upload(
        base, ws + "/import", os.path.join(args.fixtures, "orders.csv"),
        {"sheet": "orders", "table": "orders", "mode": "new"},
    )
    assert code == 201, (code, imp)
    asset_id = imp["asset"]["id"]
    assert imp["asset"]["rowCount"] == 3 and imp["asset"]["currentVersion"] == 1

    code, q = request(base, "POST", ws + "/query", {
        "sql": "SELECT store, SUM(amount) AS gmv FROM main.orders WHERE status = 'paid' GROUP BY store ORDER BY store",
    })
    assert code == 200, (code, q)
    assert q["rows"][0]["gmv"] == 150, q
    assert q["inputs"] == [asset_id], q

    for bad_sql in [
        "DROP TABLE main.orders",
        "SELECT * FROM read_parquet('/etc/passwd')",
        "SELECT * FROM '/etc/passwd'",
        "SELECT 1; DELETE FROM main.orders",
        "COPY (SELECT 1) TO '/tmp/escape.csv'",
        "ATTACH '/tmp/x.db' AS x",
    ]:
        code, body = request(base, "POST", ws + "/query", {"sql": bad_sql})
        assert code != 200, f"unsafe SQL allowed: {bad_sql} -> {body}"

    tool = {
        "id": "tool-store-gmv", "name": "query_store_gmv", "description": "按门店汇总已支付金额",
        "sourceMode": "warehouse", "connectionId": "local-duckdb", "dialect": "duckdb", "kind": "sql",
        "content": "SELECT store, SUM(amount) AS gmv\nFROM main.orders\nWHERE status = 'paid'\n{{if .store}} AND store = :store {{end}}\nGROUP BY store\nORDER BY store\nLIMIT :limit",
        "params": [
            {"name": "store", "type": "string", "required": False, "defaultValue": "A", "description": "门店"},
            {"name": "limit", "type": "number", "required": False, "defaultValue": "20", "description": "返回行数"},
        ],
        "outputConfig": {"maxRows": 50, "includeStructured": True},
        "readOnlyGuard": True, "status": "draft", "revision": 1, "createdBy": "human",
    }
    code, created = request(base, "POST", ws + "/tools", tool)
    assert code == 201, (code, created)

    code, dbg = request(base, "POST", ws + "/tools/debug", {"tool": tool, "input": {}})
    assert code == 200 and dbg["rows"][0]["gmv"] == 150, (code, dbg)
    assert "store = 'A'" in dbg["renderedSql"], dbg
    code, dbg_blank = request(base, "POST", ws + "/tools/debug", {"tool": tool, "input": {"store": " "}})
    assert code == 200 and "store =" not in dbg_blank["renderedSql"], (code, dbg_blank)

    code, ep = request(base, "POST", ws + "/endpoints", {
        "id": "ep-orders", "slug": "orders-mcp", "name": "Orders MCP", "description": "orders",
        "authMode": "token", "toolIds": ["tool-store-gmv"],
    })
    assert code == 201, (code, ep)
    code, tok = request(base, "POST", ws + "/endpoints/ep-orders/tokens", {"label": "e2e"})
    assert code == 201, (code, tok)
    token = tok["token"]
    token_id = tok["endpointToken"]["id"]
    code, rel = request(base, "POST", ws + "/releases", {"summary": "first release"})
    assert code == 201 and rel["version"] == "v1.1.0", (code, rel)

    code, text = mcp(base, "", "tools/call", {"name": "query_store_gmv", "arguments": {"store": "A"}})
    assert code == 401, (code, text)

    out = call_tool(base, token, "query_store_gmv", {"store": "A"})
    assert out["rows"][0]["gmv"] == 150, out

    code, app = upload(
        base, ws + "/import", os.path.join(args.fixtures, "orders_batch2.csv"),
        {"sheet": "orders_batch2", "table": "orders", "mode": "append"},
    )
    assert code == 201 and app["asset"]["rowCount"] == 4 and app["asset"]["currentVersion"] == 2, (code, app)
    code, q2 = request(base, "POST", ws + "/query", {"sql": "SELECT SUM(amount) AS gmv FROM main.orders WHERE status='paid' AND store='A'"})
    assert code == 200 and q2["rows"][0]["gmv"] == 175, (code, q2)
    out = call_tool(base, token, "query_store_gmv", {"store": "A"})
    assert out["rows"][0]["gmv"] == 150, "published tool must remain pinned to v1"
    code, rel2 = request(base, "POST", ws + "/releases", {"summary": "second release"})
    assert code == 201 and rel2["version"] == "v1.2.0", (code, rel2)
    out = call_tool(base, token, "query_store_gmv", {"store": "A"})
    assert out["rows"][0]["gmv"] == 175, out
    # rollback / rollforward
    code, _ = request(base, "POST", ws + "/releases/" + rel["id"] + "/rollback")
    assert code == 200
    out = call_tool(base, token, "query_store_gmv", {"store": "A"})
    assert out["rows"][0]["gmv"] == 150, out
    code, _ = request(base, "POST", ws + "/releases/" + rel2["id"] + "/rollback")
    assert code == 200
    out = call_tool(base, token, "query_store_gmv", {"store": "A"})
    assert out["rows"][0]["gmv"] == 175, out
    # token revocation
    code, _ = request(base, "DELETE", ws + "/endpoints/ep-orders/tokens/" + token_id)
    assert code == 200
    code, text = mcp(base, token, "tools/list")
    assert code == 401, (code, text)

    result = {
        "importRows": imp["asset"]["rowCount"], "appendRows": app["asset"]["rowCount"],
        "firstReleaseGmv": 150, "secondReleaseGmv": 175, "rollbackVerified": True,
        "revokedToken401": True, "unsafeSQLBlocked": True, "badConversionAtomic": True,
    }
    print(json.dumps({"ok": True, "phase": "all", **result}, ensure_ascii=False))


if __name__ == "__main__":
    main()
