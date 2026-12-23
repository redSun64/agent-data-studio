package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/redSun64/agent-data-studio/internal/api"
	"github.com/redSun64/agent-data-studio/internal/config"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/store"
)

type testEnv struct {
	t      *testing.T
	dir    string
	cfg    config.Config
	st     *store.Store
	srv    *httptest.Server
	client *http.Client
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	dir := t.TempDir()
	cfg := config.Config{
		Addr: ":0", DataDir: dir, DBPath: filepath.Join(dir, "ads.db"), DuckDBPath: filepath.Join(dir, "warehouse.duckdb"),
		MaxUploadMB: 20, Version: "test", BuildCommit: "test",
	}
	st, err := store.Open(cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(dir)
	s := api.NewServer(cfg, st, eng, nil)
	srv := httptest.NewServer(s.Handler())
	env := &testEnv{t: t, dir: dir, cfg: cfg, st: st, srv: srv, client: srv.Client()}
	t.Cleanup(func() { srv.Close(); st.Close() })
	return env
}

func (e *testEnv) do(method, path string, body any, token string) (int, []byte) {
	e.t.Helper()
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, e.srv.URL+path, rd)
	if err != nil {
		e.t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, data
}

func (e *testEnv) upload(path, filePath string, fields map[string]string, token string) (int, []byte) {
	e.t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	data, err := os.ReadFile(filePath)
	if err != nil {
		e.t.Fatal(err)
	}
	fw, err := mw.CreateFormFile("file", filepath.Base(filePath))
	if err != nil {
		e.t.Fatal(err)
	}
	_, _ = fw.Write(data)
	for k, v := range fields {
		_ = mw.WriteField(k, v)
	}
	_ = mw.Close()
	req, _ := http.NewRequest(http.MethodPost, e.srv.URL+path, &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, out
}

func decodeMap(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		t.Fatalf("decode %s: %v", string(data), err)
	}
	return m
}

func TestPhase1EndToEnd(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	wsPath := "/api/workspaces/default"
	_ = ctx

	if code, data := env.do("GET", "/api/health", nil, ""); code != 200 || !strings.Contains(string(data), `"production"`) {
		t.Fatalf("health: %d %s", code, data)
	}
	// Empty production workspace starts with no mock assets/tools/endpoints.
	code, data := env.do("GET", wsPath, nil, "")
	if code != 200 {
		t.Fatalf("state: %d %s", code, data)
	}
	state := decodeMap(t, data)
	for _, k := range []string{"assets", "tools", "endpoints", "releases"} {
		if arr, ok := state[k].([]any); !ok || len(arr) != 0 {
			t.Fatalf("expected empty %s, got %#v", k, state[k])
		}
	}

	fixture := func(name string) string { return filepath.Join("..", "..", "fixtures", name) }

	// Preview CSV; inferred types and sample rows come from Go backend.
	code, data = env.upload(wsPath+"/import/preview", fixture("orders.csv"), nil, "")
	if code != 200 {
		t.Fatalf("preview: %d %s", code, data)
	}
	prev := decodeMap(t, data)
	sheets := prev["sheets"].([]any)
	sh := sheets[0].(map[string]any)
	if sh["rowCount"].(float64) != 3 || sh["columnCount"].(float64) != 6 {
		t.Fatalf("preview shape: %#v", sh)
	}
	cols := sh["columns"].([]any)
	wantTypes := map[string]string{"order_id": "BIGINT", "order_date": "DATE", "store": "VARCHAR", "amount": "BIGINT", "status": "VARCHAR", "updated_at": "TIMESTAMP"}
	for _, c := range cols {
		cm := c.(map[string]any)
		if wantTypes[cm["name"].(string)] != cm["type"].(string) {
			t.Fatalf("column type %v = %v, want %v", cm["name"], cm["type"], wantTypes[cm["name"].(string)])
		}
	}

	// Bad type correction must fail atomically and not create a table.
	code, data = env.upload(wsPath+"/import", fixture("orders.csv"), map[string]string{"sheet": "orders", "table": "bad_orders", "mode": "new", "columns": `[{"name":"order_id","type":"VARCHAR"},{"name":"order_date","type":"DATE"},{"name":"store","type":"VARCHAR"},{"name":"amount","type":"DATE"},{"name":"status","type":"VARCHAR"},{"name":"updated_at","type":"TIMESTAMP"}]`}, "")
	if code != 422 {
		t.Fatalf("bad conversion expected 422, got %d %s", code, data)
	}
	code, data = env.do("GET", wsPath+"/assets", nil, "")
	if code != 200 || strings.Contains(string(data), "bad_orders") {
		t.Fatalf("bad conversion created partial asset: %s", data)
	}

	// Valid import (new).
	code, data = env.upload(wsPath+"/import", fixture("orders.csv"), map[string]string{"sheet": "orders", "table": "orders", "mode": "new"}, "")
	if code != 201 {
		t.Fatalf("import: %d %s", code, data)
	}
	imp := decodeMap(t, data)
	assetID := imp["asset"].(map[string]any)["id"].(string)
	if imp["asset"].(map[string]any)["rowCount"].(float64) != 3 {
		t.Fatalf("import rowCount: %#v", imp)
	}
	if imp["asset"].(map[string]any)["currentVersion"].(float64) != 1 {
		t.Fatalf("import version: %#v", imp)
	}
	// Same name new -> conflict; append with matching schema works.
	code, data = env.upload(wsPath+"/import", fixture("orders.csv"), map[string]string{"sheet": "orders", "table": "orders", "mode": "new"}, "")
	if code != 409 {
		t.Fatalf("duplicate table expected 409 got %d %s", code, data)
	}

	// Run the acceptance SQL with :store binding.
	code, data = env.do("POST", wsPath+"/query", map[string]any{
		"sql":      "SELECT SUM(amount) AS gmv FROM main.orders WHERE status = 'paid' AND store = :store",
		"bindings": map[string]any{"store": "A"},
	}, "")
	if code != 200 {
		t.Fatalf("query: %d %s", code, data)
	}
	qres := decodeMap(t, data)
	rows := qres["rows"].([]any)
	if len(rows) != 1 || rows[0].(map[string]any)["gmv"].(float64) != 150 {
		t.Fatalf("query result: %#v", qres)
	}
	if inputs := qres["inputs"].([]any); len(inputs) != 1 || inputs[0].(string) != assetID {
		t.Fatalf("query inputs: %#v", qres["inputs"])
	}

	// Security: writes, file reads, multi-statement and external table functions are rejected.
	for _, badSQL := range []string{
		"DROP TABLE main.orders",
		"SELECT * FROM read_parquet('/etc/passwd')",
		"SELECT * FROM '/etc/passwd'",
		"SELECT * FROM read_csv_auto('/etc/passwd')",
		"SELECT 1; DELETE FROM main.orders",
		"COPY (SELECT 1) TO '/tmp/ads_escape.csv'",
		"ATTACH '/tmp/ads_extra.db' AS extra",
		"SELECT * FROM glob('/etc/*')",
		"SELECT getenv('PATH')",
	} {
		code, body := env.do("POST", wsPath+"/query", map[string]any{"sql": badSQL}, "")
		if code == 200 {
			t.Fatalf("unsafe SQL allowed: %q -> %s", badSQL, body)
		}
	}

	// Create tool draft using conditional template + bind (same as prototype).
	toolName := "query_store_gmv"
	toolPayload := map[string]any{
		"id": "tool-store-gmv", "name": toolName, "description": "按门店汇总已支付金额",
		"sourceMode": "warehouse", "connectionId": "local-duckdb", "dialect": "duckdb", "kind": "sql",
		"content": "SELECT store, SUM(amount) AS gmv\nFROM main.orders\nWHERE status = 'paid'\n{{if .store}} AND store = :store {{end}}\nGROUP BY store\nORDER BY store\nLIMIT :limit",
		"params": []map[string]any{
			{"name": "store", "type": "string", "required": false, "defaultValue": "A", "description": "门店"},
			{"name": "limit", "type": "number", "required": false, "defaultValue": "20", "description": "返回行数"},
		},
		"outputConfig": map[string]any{"maxRows": 50, "includeStructured": true},
		"readOnlyGuard": true, "status": "draft", "revision": 1, "createdBy": "human",
	}
	code, data = env.do("POST", wsPath+"/tools", toolPayload, "")
	if code != 201 {
		t.Fatalf("create tool: %d %s", code, data)
	}
	// Debug with default region (A) => gmv 150.
	code, data = env.do("POST", wsPath+"/tools/debug", map[string]any{"tool": toolPayload, "input": map[string]any{}}, "")
	if code != 200 {
		t.Fatalf("debug default: %d %s", code, data)
	}
	dbg := decodeMap(t, data)
	if dbg["rows"].([]any)[0].(map[string]any)["gmv"].(float64) != 150 {
		t.Fatalf("debug rows: %#v", dbg)
	}
	if !strings.Contains(dbg["renderedSql"].(string), "store = 'A'") {
		t.Fatalf("debug renderedSql: %#v", dbg)
	}
	// Explicit blank store omits the conditional fragment.
	code, data = env.do("POST", wsPath+"/tools/debug", map[string]any{"tool": toolPayload, "input": map[string]any{"store": " "}}, "")
	if code != 200 {
		t.Fatalf("debug blank: %d %s", code, data)
	}
	dbg = decodeMap(t, data)
	if strings.Contains(dbg["renderedSql"].(string), "store =") {
		t.Fatalf("blank should skip condition: %#v", dbg)
	}
	// Template with unresolved bind/param is rejected.
	badTool := map[string]any{"name": "bad_tool", "kind": "sql", "connectionId": "local-duckdb", "content": "SELECT :missing", "params": []any{}}
	code, data = env.do("POST", wsPath+"/tools", badTool, "")
	if code != 422 {
		t.Fatalf("bad tool expected 422 got %d %s", code, data)
	}
	// Revision conflict detection.
	updatedTool := map[string]any{}
	for k, v := range toolPayload {
		updatedTool[k] = v
	}
	updatedTool["description"] = "updated v2"
	updatedTool["revision"] = 2
	code, data = env.do("PATCH", wsPath+"/tools/tool-store-gmv", updatedTool, "")
	if code != 200 {
		t.Fatalf("update tool: %d %s", code, data)
	}
	stale := map[string]any{}
	for k, v := range updatedTool {
		stale[k] = v
	}
	stale["revision"] = 2
	code, data = env.do("PATCH", wsPath+"/tools/tool-store-gmv", stale, "")
	if code != 409 {
		t.Fatalf("stale revision expected 409 got %d %s", code, data)
	}

	// Endpoint + token + publish.
	code, data = env.do("POST", wsPath+"/endpoints", map[string]any{
		"id": "ep-orders", "slug": "orders-mcp", "name": "Orders MCP", "description": "orders endpoint", "authMode": "token", "toolIds": []string{"tool-store-gmv"},
	}, "")
	if code != 201 {
		t.Fatalf("create endpoint: %d %s", code, data)
	}
	code, data = env.do("POST", wsPath+"/endpoints/ep-orders/tokens", map[string]any{"label": "acceptance"}, "")
	if code != 201 {
		t.Fatalf("issue token: %d %s", code, data)
	}
	tokRes := decodeMap(t, data)
	endpointToken := tokRes["token"].(string)
	tokenID := tokRes["endpointToken"].(map[string]any)["id"].(string)
	code, data = env.do("POST", wsPath+"/releases", map[string]any{"summary": "first release"}, "")
	if code != 201 {
		t.Fatalf("publish: %d %s", code, data)
	}
	rel1 := decodeMap(t, data)
	rel1ID := rel1["id"].(string)
	if rel1["version"].(string) != "v1.1.0" {
		t.Fatalf("release version: %#v", rel1)
	}

	mcpURL := env.srv.URL + "/mcp/default/orders-mcp"
	// Unauthenticated and wrong-token requests are rejected before MCP.
	for _, tok := range []string{"", "ads_live_wrong"} {
		code, body := mcpCall(t, mcpURL, tok, toolName, map[string]any{"store": "A"})
		if code != 401 {
			t.Fatalf("mcp auth token=%q expected 401 got %d %s", tok, code, body)
		}
	}
	// Real MCP SDK client call => 150.
	res := callMCPTool(t, mcpURL, endpointToken, toolName, map[string]any{"store": "A"})
	if !strings.Contains(res, `"gmv":150`) {
		t.Fatalf("mcp result missing 150: %s", res)
	}
	// Also default params via MCP.
	res = callMCPTool(t, mcpURL, endpointToken, toolName, map[string]any{})
	if !strings.Contains(res, `"gmv":150`) {
		t.Fatalf("mcp default result: %s", res)
	}

	// Append batch 2 -> asset v2; published tool remains pinned to v1 (150).
	code, data = env.upload(wsPath+"/import", fixture("orders_batch2.csv"), map[string]string{"sheet": "orders_batch2", "table": "orders", "mode": "append"}, "")
	if code != 201 {
		t.Fatalf("append: %d %s", code, data)
	}
	app := decodeMap(t, data)
	if app["asset"].(map[string]any)["rowCount"].(float64) != 4 || app["asset"].(map[string]any)["currentVersion"].(float64) != 2 {
		t.Fatalf("append result: %#v", app)
	}
	// Current workspace query sees 175.
	code, data = env.do("POST", wsPath+"/query", map[string]any{"sql": "SELECT SUM(amount) AS gmv FROM main.orders WHERE status='paid' AND store='A'"}, "")
	if code != 200 || !strings.Contains(string(data), `"gmv":175`) {
		t.Fatalf("query after append: %d %s", code, data)
	}
	res = callMCPTool(t, mcpURL, endpointToken, toolName, map[string]any{"store": "A"})
	if !strings.Contains(res, `"gmv":150`) {
		t.Fatalf("published tool should stay pinned to v1 150, got %s", res)
	}
	// New release sees current v2 -> 175.
	code, data = env.do("POST", wsPath+"/releases", map[string]any{"summary": "second release"}, "")
	if code != 201 {
		t.Fatalf("publish 2: %d %s", code, data)
	}
	rel2 := decodeMap(t, data)
	rel2ID := rel2["id"].(string)
	if rel2["version"].(string) != "v1.2.0" {
		t.Fatalf("rel2 version: %#v", rel2)
	}
	res = callMCPTool(t, mcpURL, endpointToken, toolName, map[string]any{"store": "A"})
	if !strings.Contains(res, `"gmv":175`) {
		t.Fatalf("new release should see 175, got %s", res)
	}
	// Rollback to rel1 -> old snapshot still readable and returns 150.
	code, data = env.do("POST", wsPath+"/releases/"+rel1ID+"/rollback", nil, "")
	if code != 200 {
		t.Fatalf("rollback: %d %s", code, data)
	}
	res = callMCPTool(t, mcpURL, endpointToken, toolName, map[string]any{"store": "A"})
	if !strings.Contains(res, `"gmv":150`) {
		t.Fatalf("rollback should return 150, got %s", res)
	}
	// Roll forward again for token revocation test.
	code, _ = env.do("POST", wsPath+"/releases/"+rel2ID+"/rollback", nil, "")
	if code != 200 {
		t.Fatalf("roll forward failed %d", code)
	}
	// Revoke token -> immediate 401.
	code, data = env.do("DELETE", wsPath+"/endpoints/ep-orders/tokens/"+tokenID, nil, "")
	if code != 200 {
		env.t.Fatalf("revoke: %d %s", code, data)
	}
	if code, _ := mcpCall(t, mcpURL, endpointToken, toolName, map[string]any{"store": "A"}); code != 401 {
		t.Fatalf("revoked token should be 401, got %d", code)
	}

	// Workspace API key isolation: key for default cannot read another workspace.
	code, data = env.do("POST", "/api/workspaces", map[string]any{"slug": "other", "name": "Other"}, "")
	if code != 201 {
		t.Fatalf("create ws: %d %s", code, data)
	}
	code, data = env.do("POST", wsPath+"/api-keys", map[string]any{"label": "scoped"}, "")
	if code != 201 {
		t.Fatalf("api key: %d %s", code, data)
	}
	keyToken := decodeMap(t, data)["token"].(string)
	if code, _ := env.do("GET", "/api/workspaces/other", nil, keyToken); code != 403 {
		t.Fatalf("cross-workspace key expected 403 got %d", code)
	}
	if code, _ := env.do("GET", wsPath, nil, keyToken); code != 200 {
		t.Fatalf("same-workspace key expected 200 got %d", code)
	}
	if code, _ := env.do("GET", wsPath, nil, "ads_ctl_invalid"); code != 401 {
		t.Fatalf("invalid key expected 401 got %d", code)
	}

	// Restart persistence: reopen SQLite from disk and issue a new endpoint token,
	// MCP call still returns 150 without any browser storage.
	env.srv.Close()
	env.st.Close()
	st2, err := store.Open(env.cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	eng2 := engine.New(env.dir)
	s2 := api.NewServer(env.cfg, st2, eng2, nil)
	srv2 := httptest.NewServer(s2.Handler())
	defer srv2.Close()
	env.srv = srv2
	env.client = srv2.Client()
	code, data = env.do("GET", wsPath, nil, "")
	if code != 200 || !strings.Contains(string(data), toolName) {
		t.Fatalf("state after restart: %d %s", code, data)
	}
	// Existing endpoint token survived; create fresh token and call MCP after restart.
	code, data = env.do("POST", wsPath+"/endpoints/ep-orders/tokens", map[string]any{"label": "after-restart"}, "")
	if code != 201 {
		t.Fatalf("token after restart: %d %s", code, data)
	}
	newToken := decodeMap(t, data)["token"].(string)
	mcpURL2 := srv2.URL + "/mcp/default/orders-mcp"
	res = callMCPTool(t, mcpURL2, newToken, toolName, map[string]any{"store": "A"})
	if !strings.Contains(res, `"gmv":175`) {
		t.Fatalf("mcp after restart: %s", res)
	}
}

func mcpCall(t *testing.T, url, token, tool string, args map[string]any) (int, string) {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/list",
	})
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(data)
}

type bearerHTTP struct {
	token string
	base  http.RoundTripper
}

func (b *bearerHTTP) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	if b.token != "" {
		r.Header.Set("Authorization", "Bearer "+b.token)
	}
	base := b.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(r)
}

func callMCPTool(t *testing.T, url, token, tool string, args map[string]any) string {
	t.Helper()
	ctx := context.Background()
	client := mcp.NewClient(&mcp.Implementation{Name: "ads-test-client", Version: "1.0.0"}, nil)
	transport := &mcp.StreamableClientTransport{Endpoint: url, HTTPClient: &http.Client{Transport: &bearerHTTP{token: token}}}
	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		t.Fatalf("mcp connect: %v", err)
	}
	defer session.Close()
	toolsRes, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("mcp list tools: %v", err)
	}
	found := false
	for _, tl := range toolsRes.Tools {
		if tl.Name == tool {
			found = true
		}
	}
	if !found {
		t.Fatalf("tool %s not exposed; tools=%v", tool, fmt.Sprint(toolsRes.Tools))
	}
	res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("mcp call tool: %v", err)
	}
	var texts []string
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			texts = append(texts, tc.Text)
		}
	}
	if res.IsError {
		t.Fatalf("mcp tool error: %v", texts)
	}
	return strings.Join(texts, "\n")
}
