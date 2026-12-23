package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func waitRunStatus(t *testing.T, env *testEnv, runID string, want ...string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	last := map[string]any{}
	for time.Now().Before(deadline) {
		code, data := env.do("GET", "/api/workspaces/default/runs/"+runID, nil, "")
		if code == 200 {
			last = decodeMap(t, data)
			status := fmt.Sprint(last["run"].(map[string]any)["status"])
			for _, w := range want {
				if status == w {
					return last
				}
			}
		}
		time.Sleep(80 * time.Millisecond)
	}
	t.Fatalf("run %s did not reach %v; last=%#v", runID, want, last)
	return nil
}

func toolText(res *mcp.CallToolResult) string {
	parts := []string{}
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			parts = append(parts, tc.Text)
		}
	}
	return strings.Join(parts, "\n")
}

func TestPhase3WorkflowControlAndYAML(t *testing.T) {
	env := newTestEnv(t)
	wsPath := "/api/workspaces/default"

	// Create a workflow with a read-only query step.
	wfPayload := map[string]any{
		"name": "phase3_probe", "description": "phase3", "time": "03:15", "timezone": "Asia/Shanghai",
		"steps": []map[string]any{
			{"id": "q1", "kind": "query", "ref": "query", "label": "probe", "parents": []string{}, "sql": "SELECT 1 AS ok"},
		},
		"enabled": false,
	}
	code, data := env.do("POST", wsPath+"/workflows", wfPayload, "")
	if code != 201 {
		t.Fatalf("create workflow: %d %s", code, data)
	}
	wf := decodeMap(t, data)
	wfID := wf["id"].(string)
	if wf["revision"].(float64) != 1 || wf["cron"].(string) != "15 3 * * *" {
		t.Fatalf("workflow normalized fields: %#v", wf)
	}
	// Stale revision must be rejected with conflict.
	stale := map[string]any{}
	for k, v := range wfPayload {
		stale[k] = v
	}
	stale["revision"] = 99
	if code, _ := env.do("PATCH", wsPath+"/workflows/"+wfID, stale, ""); code != 409 {
		t.Fatalf("stale workflow revision expected 409 got %d", code)
	}
	// Update current revision succeeds.
	upd := map[string]any{}
	for k, v := range wfPayload {
		upd[k] = v
	}
	upd["revision"] = 1
	upd["description"] = "updated"
	code, data = env.do("PATCH", wsPath+"/workflows/"+wfID, upd, "")
	if code != 200 {
		t.Fatalf("update workflow: %d %s", code, data)
	}
	updWf := decodeMap(t, data)
	if updWf["revision"].(float64) != 2 || updWf["description"].(string) != "updated" {
		t.Fatalf("updated workflow: %#v", updWf)
	}

	// Run the workflow for a business date.
	code, data = env.do("POST", wsPath+"/workflows/"+wfID+"/run", map[string]any{"bizDate": "2026-01-01", "trigger": "manual"}, "")
	if code != 201 {
		t.Fatalf("run workflow: %d %s", code, data)
	}
	runRes := decodeMap(t, data)
	runID := runRes["run"].(map[string]any)["id"].(string)
	if runRes["created"] != true {
		t.Fatalf("expected created run: %#v", runRes)
	}
	done := waitRunStatus(t, env, runID, "success", "failed")
	runObj := done["run"].(map[string]any)
	if runObj["status"] != "success" {
		t.Fatalf("run failed: %#v", runObj)
	}
	if results, ok := runObj["results"].([]any); !ok || len(results) != 1 {
		t.Fatalf("run results missing: %#v", runObj)
	}
	// Run logs are persisted.
	code, data = env.do("GET", wsPath+"/runs/"+runID+"/logs", nil, "")
	if code != 200 || !strings.Contains(string(data), "运行结束") {
		t.Fatalf("run logs: %d %s", code, data)
	}
	// Same idempotency key / business date must not create a second run.
	code, data = env.do("POST", wsPath+"/workflows/"+wfID+"/run", map[string]any{"bizDate": "2026-01-01", "trigger": "manual"}, "")
	if code != 200 {
		t.Fatalf("duplicate run expected 200 reused got %d %s", code, data)
	}
	dup := decodeMap(t, data)
	if dup["reused"] != true || dup["run"].(map[string]any)["id"].(string) != runID {
		t.Fatalf("duplicate run not deduped: %#v", dup)
	}
	// Backfill yesterday is distinct and does not overwrite today's run.
	code, data = env.do("POST", wsPath+"/workflows/"+wfID+"/run", map[string]any{"bizDate": "2025-12-31", "trigger": "backfill"}, "")
	if code != 201 {
		t.Fatalf("backfill run: %d %s", code, data)
	}
	backfillID := decodeMap(t, data)["run"].(map[string]any)["id"].(string)
	if backfillID == runID {
		t.Fatal("backfill should create a distinct run")
	}
	waitRunStatus(t, env, backfillID, "success", "failed")

	// YAML validate & apply share ads.io/v1 validation and create a workflow.
	yamlText := `apiVersion: ads.io/v1
kind: Workflow
metadata:
  name: yaml_query_flow
spec:
  name: yaml_query_flow
  steps:
    - id: q1
      kind: query
      ref: query
      label: yaml probe
      parents: []
      sql: SELECT 2 AS ok
  cron: "5 4 * * *"
  timezone: Asia/Shanghai
  enabled: false
`
	code, data = env.do("POST", wsPath+"/yaml/validate", map[string]any{"yaml": yamlText}, "")
	if code != 200 || !strings.Contains(string(data), `"valid":true`) {
		t.Fatalf("yaml validate: %d %s", code, data)
	}
	code, data = env.do("POST", wsPath+"/yaml/apply", map[string]any{"yaml": yamlText}, "")
	if code != 200 {
		t.Fatalf("yaml apply: %d %s", code, data)
	}
	code, data = env.do("GET", wsPath+"/yaml", nil, "")
	if code != 200 || !strings.Contains(string(data), "yaml_query_flow") || strings.Contains(string(data), "password") {
		t.Fatalf("workspace yaml bundle unexpected: %d %s", code, data)
	}

	// Control MCP: issue workspace API key (separate from endpoint tokens).
	code, data = env.do("POST", wsPath+"/api-keys", map[string]any{"label": "control", "scopes": []string{"catalog:read", "workflow:draft", "dry_run"}}, "")
	if code != 201 {
		t.Fatalf("issue api key: %d %s", code, data)
	}
	apiToken := decodeMap(t, data)["token"].(string)
	// Token consumption token isolation: an endpoint token is rejected on control-mcp.
	code, data = env.do("POST", wsPath+"/endpoints", map[string]any{"slug": "c-test", "name": "c-test", "authMode": "token", "toolIds": []string{}}, "")
	if code == 201 {
		code, data = env.do("POST", wsPath+"/endpoints/"+decodeMap(t, data)["id"].(string)+"/tokens", map[string]any{"label": "ep"}, "")
		if code == 201 {
			epToken := decodeMap(t, data)["token"].(string)
			if code, _ := mcpCall(t, env.srv.URL+"/control-mcp/default", epToken, "get_workspace_context", map[string]any{}); code != 401 {
				t.Fatalf("endpoint token should not access control MCP, got %d", code)
			}
		}
	}
	controlURL := env.srv.URL + "/control-mcp/default"
	client := mcp.NewClient(&mcp.Implementation{Name: "ads-control-test", Version: "1.0.0"}, nil)
	session, err := client.Connect(context.Background(), &mcp.StreamableClientTransport{Endpoint: controlURL, HTTPClient: &http.Client{Transport: &bearerHTTP{token: apiToken}}}, nil)
	if err != nil {
		t.Fatalf("control connect: %v", err)
	}
	defer session.Close()
	toolsRes, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatalf("control list tools: %v", err)
	}
	hasDraft := false
	for _, tl := range toolsRes.Tools {
		if strings.Contains(tl.Name, "approve") || strings.Contains(tl.Name, "publish") {
			t.Fatalf("control MCP must not expose publish/approve tool: %s", tl.Name)
		}
		if tl.Name == "upsert_workflow_draft" {
			hasDraft = true
		}
	}
	if !hasDraft {
		t.Fatalf("upsert_workflow_draft missing; tools=%v", toolsRes.Tools)
	}
	proposedWorkflow := map[string]any{
		"name": "agent_review_flow", "description": "draft", "cron": "0 5 * * *", "time": "05:00", "timezone": "Asia/Shanghai",
		"steps": []map[string]any{{"id": "q1", "kind": "query", "ref": "query", "label": "probe", "parents": []string{}, "sql": "SELECT 3 AS ok"}},
	}
	res, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: "upsert_workflow_draft", Arguments: map[string]any{"workflow": proposedWorkflow, "title": "agent draft"}})
	if err != nil || res.IsError {
		t.Fatalf("control upsert_workflow_draft: %v %v", err, toolText(res))
	}
	crOut := map[string]any{}
	if err := json.Unmarshal([]byte(toolText(res)), &crOut); err != nil {
		t.Fatalf("decode cr tool result: %v %s", err, toolText(res))
	}
	crID := fmt.Sprint(crOut["changeRequestId"])
	if crID == "" || crOut["status"] != "pending" {
		t.Fatalf("unexpected CR result: %#v", crOut)
	}
	// Agent draft is not live until human approval.
	code, data = env.do("GET", wsPath+"/workflows", nil, "")
	if code != 200 || strings.Contains(string(data), `"name":"agent_review_flow"`) {
		t.Fatalf("agent draft should not exist before approval: %s", data)
	}
	if code, _ = env.do("POST", wsPath+"/change-requests/"+crID+"/approve", nil, apiToken); code != 403 {
		t.Fatalf("draft token must not approve, got %d", code)
	}
	code, data = env.do("POST", wsPath+"/change-requests/"+crID+"/approve", nil, "")
	if code != 200 {
		t.Fatalf("approve change request: %d %s", code, data)
	}
	code, data = env.do("GET", wsPath+"/workflows", nil, "")
	if code != 200 || !strings.Contains(string(data), "agent_review_flow") {
		t.Fatalf("approved workflow missing: %s", data)
	}
	// Audit log must contain control MCP and approval events.
	code, data = env.do("GET", wsPath+"/audit", nil, "")
	if code != 200 || !strings.Contains(string(data), "control_mcp_upsert_workflow_draft") || !strings.Contains(string(data), "approve_change_request") {
		t.Fatalf("audit missing control events: %s", data)
	}
}
