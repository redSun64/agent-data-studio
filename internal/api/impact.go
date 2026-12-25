package api

import (
	"net/http"
	"regexp"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

type impactItem struct {
	Kind     string     `json:"kind"`     // asset | model | workflow | tool
	ID       string     `json:"id"`
	Name     string     `json:"name"`
	Depth    int        `json:"depth"`    // 1 = direct, >=2 = indirect
	Relation string     `json:"relation"` // upstream | step | sql_ref
	Paths    [][]string `json:"paths,omitempty"`
}

var sqlTableRefRE = regexp.MustCompile(`(?i)\b(?:FROM|JOIN)\s+(?:["` + "`" + `\[]?[A-Za-z0-9_$-]+["` + "`" + `\]]?\.)?["` + "`" + `\[]?([A-Za-z_][A-Za-z0-9_$-]*)["` + "`" + `\]]?`)

func extractSQLTableNames(sql string) map[string]bool {
	cleaned := regexp.MustCompile(`--[^\n]*`).ReplaceAllString(sql, "")
	cleaned = regexp.MustCompile(`/\*[\s\S]*?\*/`).ReplaceAllString(cleaned, "")
	out := map[string]bool{}
	for _, m := range sqlTableRefRE.FindAllStringSubmatch(cleaned, -1) {
		if len(m) >= 2 && m[1] != "" {
			out[strings.ToLower(m[1])] = true
		}
	}
	return out
}

// handleImpactAnalysis computes a lightweight direct + indirect downstream
// impact graph reusing existing asset lineage, model upstreamAssetIds,
// workflow steps, and MCP tool SQL table identifier references.
func (s *Server) handleImpactAnalysis(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	targetKind := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("kind")))
	targetID := strings.TrimSpace(r.URL.Query().Get("id"))
	if targetKind == "" || targetID == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "需要提供 kind（sync/model/asset）与 id")
		return
	}

	warnings := []string{}
	complete := true
	truncated := false

	assets, err := s.store.ListAssets(r.Context(), ws.ID)
	if err != nil {
		complete = false
		warnings = append(warnings, "读取资产列表失败: "+err.Error())
	}
	modelsList, err := s.store.ListModels(r.Context(), ws.ID)
	if err != nil {
		complete = false
		warnings = append(warnings, "读取模型列表失败: "+err.Error())
	}
	workflows, err := s.store.ListWorkflows(r.Context(), ws.ID)
	if err != nil {
		complete = false
		warnings = append(warnings, "读取工作流列表失败: "+err.Error())
	}
	toolsList, err := s.store.ListTools(r.Context(), ws.ID)
	if err != nil {
		complete = false
		warnings = append(warnings, "读取 MCP 工具列表失败: "+err.Error())
	}

	assetByID := map[string]model.Asset{}
	for _, a := range assets {
		assetByID[a.ID] = a
	}
	modelByID := map[string]model.SqlModel{}
	for _, m := range modelsList {
		modelByID[m.ID] = m
	}

	type nodeKey struct {
		kind string
		id   string
	}
	rootLabel := targetID
	if targetKind == "sync" {
		if j, jerr := s.store.GetSyncJob(r.Context(), ws.ID, targetID); jerr == nil {
			rootLabel = j.Name
		}
	} else if targetKind == "model" {
		if m, ok := modelByID[targetID]; ok {
			rootLabel = m.Name
		}
	} else if targetKind == "asset" {
		if a, ok := assetByID[targetID]; ok {
			rootLabel = a.Name
		}
	}

	depthOf := map[nodeKey]int{}
	pathOf := map[nodeKey][]string{}
	queue := []struct {
		key   nodeKey
		depth int
		path  []string
	}{}

	enqueue := func(k nodeKey, d int, p []string) {
		if d > 8 {
			truncated = true
			complete = false
			return
		}
		if prev, ok := depthOf[k]; ok && prev <= d {
			return
		}
		depthOf[k] = d
		pathOf[k] = p
		queue = append(queue, struct {
			key   nodeKey
			depth int
			path  []string
		}{k, d, p})
	}

	switch targetKind {
	case "sync":
		for _, a := range assets {
			if a.SourceJobID == targetID {
				enqueue(nodeKey{"asset", a.ID}, 1, []string{rootLabel, a.Name})
			}
		}
	case "model":
		enqueue(nodeKey{"model", targetID}, 0, []string{rootLabel})
		for _, a := range assets {
			if a.ModelID == targetID {
				enqueue(nodeKey{"asset", a.ID}, 1, []string{rootLabel, a.Name})
			}
		}
	case "asset":
		enqueue(nodeKey{"asset", targetID}, 0, []string{rootLabel})
	default:
		writeError(w, http.StatusBadRequest, "bad_request", "kind 仅支持 sync、model 或 asset")
		return
	}

	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if cur.key.kind == "asset" {
			curAssetName := ""
			if ca, ok := assetByID[cur.key.id]; ok {
				curAssetName = strings.ToLower(ca.Name)
			}
			for _, m := range modelsList {
				uses := false
				for _, uid := range m.UpstreamAssetIDs {
					if uid == cur.key.id {
						uses = true
						break
					}
				}
				if !uses && curAssetName != "" {
					if refs := extractSQLTableNames(m.SQL); refs[curAssetName] {
						uses = true
					}
				}
				if !uses {
					continue
				}
				np := append(append([]string{}, cur.path...), m.Name)
				enqueue(nodeKey{"model", m.ID}, cur.depth+1, np)
			}
		} else if cur.key.kind == "model" {
			for _, a := range assets {
				if a.ModelID != cur.key.id {
					continue
				}
				np := append(append([]string{}, cur.path...), a.Name)
				enqueue(nodeKey{"asset", a.ID}, cur.depth+1, np)
			}
		}
	}

	if truncated {
		warnings = append(warnings, "依赖链路超过 8 层深度上限，结果可能不完整")
	}

	items := []impactItem{}
	affectedAssetNames := map[string]nodeKey{}
	byKind := map[string]int{"asset": 0, "model": 0, "workflow": 0, "tool": 0}

	for k, d := range depthOf {
		if d == 0 {
			if k.kind == "asset" {
				if a, ok := assetByID[k.id]; ok {
					affectedAssetNames[strings.ToLower(a.Name)] = k
				}
			}
			continue
		}
		if k.kind == "asset" {
			if a, ok := assetByID[k.id]; ok {
				items = append(items, impactItem{Kind: "asset", ID: a.ID, Name: a.Name, Depth: d, Relation: "upstream", Paths: [][]string{pathOf[k]}})
				byKind["asset"]++
				affectedAssetNames[strings.ToLower(a.Name)] = k
			}
		} else if k.kind == "model" {
			if m, ok := modelByID[k.id]; ok {
				items = append(items, impactItem{Kind: "model", ID: m.ID, Name: m.Name, Depth: d, Relation: "upstream", Paths: [][]string{pathOf[k]}})
				byKind["model"]++
			}
		}
	}

	// Workflows referencing affected sync/model/asset (deduplicated by workflow ID).
	wfItems := map[string]*impactItem{}
	for _, wf := range workflows {
		for _, st := range wf.Steps {
			var hitKey *nodeKey
			hitDepth := 0
			var hitPath []string
			if targetKind == "sync" && st.Kind == "sync" && st.Ref == targetID {
				hitDepth = 1
				hitPath = []string{rootLabel, wf.Name}
			} else if st.Kind == "model" {
				mk := nodeKey{"model", st.Ref}
				if d, ok := depthOf[mk]; ok {
					hitKey = &mk
					hitDepth = d
					if hitDepth == 0 {
						hitDepth = 1
					}
					hitPath = append(append([]string{}, pathOf[mk]...), wf.Name)
				}
			} else if st.Kind == "ready" || st.Kind == "check" {
				ak := nodeKey{"asset", st.Ref}
				if d, ok := depthOf[ak]; ok {
					hitKey = &ak
					hitDepth = d
					if hitDepth == 0 {
						hitDepth = 1
					}
					hitPath = append(append([]string{}, pathOf[ak]...), wf.Name)
				}
			}
			_ = hitKey
			if len(hitPath) == 0 {
				continue
			}
			if existing, ok := wfItems[wf.ID]; ok {
				if hitDepth < existing.Depth {
					existing.Depth = hitDepth
				}
				existing.Paths = append(existing.Paths, hitPath)
			} else {
				wfItems[wf.ID] = &impactItem{
					Kind: "workflow", ID: wf.ID, Name: wf.Name, Depth: hitDepth, Relation: "step", Paths: [][]string{hitPath},
				}
			}
		}
	}
	for _, it := range wfItems {
		items = append(items, *it)
		byKind["workflow"]++
	}

	// T16: Match MCP warehouse tools strictly by parsed SQL table identifiers (never substring!).
	toolItems := map[string]*impactItem{}
	for _, t := range toolsList {
		if t.SourceMode == "direct" {
			continue
		}
		refs := extractSQLTableNames(t.Content)
		for name, ak := range affectedAssetNames {
			if !refs[name] {
				continue
			}
			d := depthOf[ak] + 1
			tp := append(append([]string{}, pathOf[ak]...), t.Name)
			if existing, ok := toolItems[t.ID]; ok {
				if d < existing.Depth {
					existing.Depth = d
				}
				existing.Paths = append(existing.Paths, tp)
			} else {
				toolItems[t.ID] = &impactItem{
					Kind: "tool", ID: t.ID, Name: t.Name, Depth: d, Relation: "sql_ref", Paths: [][]string{tp},
				}
			}
		}
	}
	for _, it := range toolItems {
		items = append(items, *it)
		byKind["tool"]++
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"kind":      targetKind,
		"id":        targetID,
		"items":     items,
		"byKind":    byKind,
		"counts":    map[string]int{"total": len(items)},
		"complete":  complete,
		"truncated": truncated,
		"warnings":  warnings,
		"note":      "基于资产血缘、模型输入、工作流节点与 SQL 表标识符匹配（不含字段级血缘解析）",
	})
}
