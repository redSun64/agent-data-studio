package models

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/marcboeker/go-duckdb/v2"

	"github.com/redSun64/agent-data-studio/internal/ducklake"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/policy"
	"github.com/redSun64/agent-data-studio/internal/runner"
	"github.com/redSun64/agent-data-studio/internal/store"
)

type Runner struct {
	InputVersions    map[string]string
	BizDate          string
	LogicalPeriod    string
	Timezone         string
	PeriodStart      string
	PeriodEnd        string
	BeforeCommitHook func(stage string)
	Store            *store.Store
	Engine           *engine.Engine
	DataDir          string
	DuckLake         *ducklake.Manager
	TestCrashPoint   string
}

// dbtVars returns the immutable scheduling variables passed to the real dbt
// child process. logical_period/period_start/period_end make hourly partitions
// executable, not merely a label added to an API response.
func (r *Runner) dbtVars() string {
	vars := map[string]string{}
	if r.BizDate != "" {
		vars["bizdate"] = r.BizDate
	}
	if r.LogicalPeriod != "" {
		vars["logical_period"] = r.LogicalPeriod
	}
	if r.PeriodStart != "" {
		vars["period_start"] = r.PeriodStart
	}
	if r.PeriodEnd != "" {
		vars["period_end"] = r.PeriodEnd
	}
	if len(vars) == 0 {
		return ""
	}
	b, _ := json.Marshal(vars)
	return string(b)
}

var dbtNodeStartRE = regexp.MustCompile(`(?i)\b\d+\s+of\s+\d+\s+START\b`)

// runDBT streams dbt's real stdout. The test-only dbt_executing hold fires on
// the NodeStart event while the dbt child is actually running, never after the
// candidate artifacts have already been built.
func (r *Runner) runDBT(ctx context.Context, runDir, dbtBin string, args []string) runner.Result {
	var once sync.Once
	var onLine func(string)
	if r.BeforeCommitHook != nil {
		onLine = func(line string) {
			if dbtNodeStartRE.MatchString(line) {
				once.Do(func() { r.BeforeCommitHook("dbt_executing") })
			}
		}
	}
	return runner.RunStream(ctx, 5*time.Minute, runDir, runner.SafeEnv(map[string]string{"DBT_PROFILES_DIR": runDir, "DBT_NO_PARTIAL_PARSE": "1"}), onLine, dbtBin, args...)
}

var activeBuilds sync.Map

type PreviewRequest struct {
	ModelID  string             `json:"modelId"`
	SQL      string             `json:"sql"`
	Params   []model.ModelParam `json:"params"`
	Bindings map[string]any     `json:"bindings"`
	MaxRows  int                `json:"maxRows"`
}

type BuildRequest struct {
	RunKey         string `json:"runKey"`
	TestCrashPoint string `json:"testCrashPoint,omitempty"`
}

type Diagnostic struct {
	UniqueID string `json:"uniqueId,omitempty"`
	Resource string `json:"resource,omitempty"`
	Kind     string `json:"kind,omitempty"`
	Status   string `json:"status,omitempty"`
	Message  string `json:"message,omitempty"`
	File     string `json:"file,omitempty"`
	Line     int    `json:"line,omitempty"`
}

var (
	refRE           = regexp.MustCompile(`\{\{\s*ref\(\s*['"]([A-Za-z_][A-Za-z0-9_]*)['"]\s*\)\s*\}\}`)
	sourceRE        = regexp.MustCompile(`\{\{\s*source\(\s*['"]([^'"]+)['"]\s*,\s*['"]([^'"]+)['"]\s*\)\s*\}\}`)
	varRE           = regexp.MustCompile(`\{\{\s*var\(\s*['"]([A-Za-z_][A-Za-z0-9_]*)['"](?:\s*,\s*[^)]+)?\)\s*\}\}`)
	configRE        = regexp.MustCompile(`\{\{\s*config\([\s\S]*?\)\s*\}\}`)
	incrementalIfRE = regexp.MustCompile(`(?s)\{%\s*if\s+is_incremental\(\)\s*%\}(.*?)(?:\{%\s*else\s*%\}(.*?))?\{%\s*endif\s*%\}`)
	jinjaTagRE      = regexp.MustCompile(`\{\{[\s\S]*?\}\}|\{%[\s\S]*?%\}`)
)

var dangerousJinja = []string{
	"run_query", "modules", "env_var", "log(", "exceptions", "flags.", "graph.", "request.", "adapter.",
	"{% include", "{% import", "{% from", "{% macro", "{% call", "read_file", "write_file", "requests.", "urllib",
}

func validateJinjaSafety(sqlText string) error {
	low := strings.ToLower(sqlText)
	for _, bad := range dangerousJinja {
		if strings.Contains(low, bad) {
			return fmt.Errorf("模型 SQL 使用了受限 Jinja 能力: %s", bad)
		}
	}
	return nil
}

// compileForPreview converts ref/source/var Jinja to DuckDB identifiers and
// positional bind names. It intentionally supports only the safe subset used
// by platform-managed models.
func (r *Runner) compileForPreview(ctx context.Context, wsID, modelID, sqlText string, params []model.ModelParam) (string, map[string]any, error) {
	if err := validateJinjaSafety(sqlText); err != nil {
		return "", nil, err
	}
	// Preview always reads the current immutable snapshot, so is_incremental()
	// evaluates false; strip that isolated branch before compilation.
	sqlText = incrementalIfRE.ReplaceAllStringFunc(sqlText, func(tag string) string {
		m := incrementalIfRE.FindStringSubmatch(tag)
		if m != nil && len(m) > 2 {
			return m[2]
		}
		return ""
	})
	if strings.Contains(sqlText, "{%") {
		return "", nil, fmt.Errorf("预览仅支持 is_incremental() 分支与 ref/source/var 宏；其他 Jinja 控制块请在 dbt 构建路径使用")
	}
	paramMap := map[string]string{}
	for _, p := range params {
		paramMap[p.Name] = p.Value
	}
	out := configRE.ReplaceAllString(sqlText, "")
	var convErr error
	out = refRE.ReplaceAllStringFunc(out, func(tag string) string {
		m := refRE.FindStringSubmatch(tag)
		if m == nil {
			return tag
		}
		name := m[1]
		mModel, err := r.Store.GetModelByName(ctx, wsID, name)
		if err == nil {
			if mModel.ID == modelID {
				convErr = fmt.Errorf("模型不能直接 ref 自身")
				return tag
			}
			asset, err := r.Store.FindAssetByModelID(ctx, wsID, mModel.ID)
			if err != nil {
				convErr = fmt.Errorf("ref('%s') 尚未物化，请先构建上游模型", name)
				return tag
			}
			return `"main"."` + strings.ReplaceAll(asset.Name, `"`, `""`) + `"`
		}
		if a, err := r.Store.FindAssetByName(ctx, wsID, "main", name); err == nil {
			return `"main"."` + strings.ReplaceAll(a.Name, `"`, `""`) + `"`
		}
		convErr = fmt.Errorf("无法解析 ref('%s')：模型或资产不存在", name)
		return tag
	})
	if convErr != nil {
		return "", nil, convErr
	}
	out = sourceRE.ReplaceAllStringFunc(out, func(tag string) string {
		m := sourceRE.FindStringSubmatch(tag)
		if m == nil {
			return tag
		}
		table := m[2]
		if a, err := r.Store.FindAssetByName(ctx, wsID, "main", table); err == nil {
			return `"main"."` + strings.ReplaceAll(a.Name, `"`, `""`) + `"`
		}
		convErr = fmt.Errorf("无法解析 source('%s','%s')：平台资产不存在", m[1], table)
		return tag
	})
	if convErr != nil {
		return "", nil, convErr
	}
	bindings := map[string]any{}
	out = varRE.ReplaceAllStringFunc(out, func(tag string) string {
		m := varRE.FindStringSubmatch(tag)
		if m == nil {
			return tag
		}
		name := m[1]
		val, ok := paramMap[name]
		if !ok {
			convErr = fmt.Errorf("缺少模型参数 %s 的值", name)
			return tag
		}
		bindings[name] = val
		return ":" + name
	})
	if convErr != nil {
		return "", nil, convErr
	}
	if strings.Contains(out, "{{") || strings.Contains(out, "{%") {
		return "", nil, fmt.Errorf("预览包含未支持或未闭合的 Jinja 表达式")
	}
	return out, bindings, nil
}

// Preview executes a model draft against the current immutable input snapshot.
func (r *Runner) Preview(ctx context.Context, wsID string, req PreviewRequest) (engine.QueryResult, string, error) {
	sqlText := req.SQL
	params := req.Params
	if req.ModelID != "" && strings.TrimSpace(sqlText) == "" {
		m, err := r.Store.GetModel(ctx, wsID, req.ModelID)
		if err != nil {
			return engine.QueryResult{}, "", err
		}
		sqlText, params = m.SQL, m.Params
	}
	if strings.TrimSpace(sqlText) == "" {
		return engine.QueryResult{}, "", fmt.Errorf("SQL 不能为空")
	}
	compiled, varBindings, err := r.compileForPreview(ctx, wsID, req.ModelID, sqlText, params)
	if err != nil {
		return engine.QueryResult{}, "", err
	}
	if err := engine.ValidateSQL(compiled); err != nil {
		return engine.QueryResult{}, compiled, err
	}
	bindings := map[string]any{}
	for k, v := range varBindings {
		bindings[k] = v
	}
	for k, v := range req.Bindings {
		bindings[k] = v
	}
	compiledSQL, args, err := engine.CompileParams(compiled, bindings)
	if err != nil {
		return engine.QueryResult{}, compiled, err
	}
	pins, _, err := r.Store.CurrentAssetPins(ctx, wsID)
	if err != nil {
		return engine.QueryResult{}, compiled, err
	}
	maxRows := req.MaxRows
	if maxRows <= 0 || maxRows > 1000 {
		maxRows = 200
	}
	res, err := r.Engine.ExecutePrepared(ctx, pins, compiledSQL, args, compiled, engine.QueryOptions{MaxRows: maxRows, Truncate: true, Timeout: 10 * time.Second})
	return res, compiled, err
}

var (
	refNameRE    = regexp.MustCompile(`ref\(\s*['"]([A-Za-z_][A-Za-z0-9_]*)['"]\s*\)`)
	sourceNameRE = regexp.MustCompile(`source\(\s*['"][^'"]+['"]\s*,\s*['"]([^'"]+)['"]\s*\)`)
)

func referencedNames(sqlText string) (refs []string, sources []string) {
	for _, m := range refNameRE.FindAllStringSubmatch(sqlText, -1) {
		refs = append(refs, m[1])
	}
	for _, m := range sourceNameRE.FindAllStringSubmatch(sqlText, -1) {
		sources = append(sources, m[1])
	}
	return
}

func (r *Runner) resolveClosure(ctx context.Context, wsID string, target model.SqlModel) ([]model.SqlModel, [][2]string, error) {
	return r.resolveClosureWithModels(ctx, wsID, target, nil)
}

func (r *Runner) resolveClosureWithModels(ctx context.Context, wsID string, target model.SqlModel, snapshot []model.SqlModel) ([]model.SqlModel, [][2]string, error) {
	var allModels []model.SqlModel
	var err error
	if len(snapshot) > 0 {
		allModels = snapshot
	} else {
		allModels, err = r.Store.ListModels(ctx, wsID)
		if err != nil {
			return nil, nil, err
		}
	}
	modelByName := map[string]model.SqlModel{}
	for _, m := range allModels {
		modelByName[strings.ToLower(m.Name)] = m
	}
	allAssets, err := r.Store.ListAssets(ctx, wsID)
	if err != nil {
		return nil, nil, err
	}
	assetByName := map[string]model.Asset{}
	for _, a := range allAssets {
		assetByName[strings.ToLower(a.Name)] = a
	}
	closure := map[string]model.SqlModel{target.ID: target}
	inputs := [][2]string{} // assetID, versionID
	seenInputs := map[string]bool{}
	var visit func(m model.SqlModel, path []string) error
	visit = func(m model.SqlModel, path []string) error {
		for _, p := range path {
			if p == m.ID {
				return fmt.Errorf("模型依赖成环: %s → %s", strings.Join(path, " → "), m.Name)
			}
		}
		refs, sources := referencedNames(m.SQL)
		for _, ref := range refs {
			up, ok := modelByName[strings.ToLower(ref)]
			if !ok {
				if a, ok := assetByName[strings.ToLower(ref)]; ok {
					vid := a.CurrentVersionID
					if r.InputVersions != nil && r.InputVersions[a.ID] != "" {
						vid = r.InputVersions[a.ID]
					}
					if vid != "" && !seenInputs[a.ID] {
						seenInputs[a.ID] = true
						inputs = append(inputs, [2]string{a.ID, vid})
					}
					continue
				}
				return fmt.Errorf("模型 %s 引用了不存在的 ref('%s')", m.Name, ref)
			}
			// When orchestrator (Dagster) pins an upstream model's exact snapshot version,
			// consume that pinned asset directly instead of rebuilding upstream or pulling its ancestors!
			if r.InputVersions != nil {
				if a, ok := assetByName[strings.ToLower(up.Name)]; ok && r.InputVersions[a.ID] != "" {
					if !seenInputs[a.ID] {
						seenInputs[a.ID] = true
						inputs = append(inputs, [2]string{a.ID, r.InputVersions[a.ID]})
					}
					continue
				}
			}
			closure[up.ID] = up
			if err := visit(up, append(append([]string{}, path...), m.ID)); err != nil {
				return err
			}
		}
		for _, src := range sources {
			a, ok := assetByName[strings.ToLower(src)]
			if !ok {
				return fmt.Errorf("模型 %s 引用了不存在的 source 资产 %s", m.Name, src)
			}
			if a.CurrentVersionID != "" && !seenInputs[a.ID] {
				seenInputs[a.ID] = true
				inputs = append(inputs, [2]string{a.ID, a.CurrentVersionID})
			}
		}
		// Explicit upstream asset IDs are also pinned.
		for _, aid := range m.UpstreamAssetIDs {
			if a, err := r.Store.GetAsset(ctx, wsID, aid); err == nil && a.CurrentVersionID != "" && !seenInputs[a.ID] {
				seenInputs[a.ID] = true
				inputs = append(inputs, [2]string{a.ID, a.CurrentVersionID})
			}
		}
		return nil
	}
	if err := visit(target, nil); err != nil {
		return nil, nil, err
	}
	out := make([]model.SqlModel, 0, len(closure))
	for _, m := range closure {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, inputs, nil
}

func sqlLiteralSafe(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func dbtProjectYAML(target model.SqlModel) string {
	var b strings.Builder
	b.WriteString("name: ads_models\nversion: \"1.0.0\"\nconfig-version: 2\nprofile: ads_models\n")
	b.WriteString("model-paths: [\"models\"]\nseed-paths: [\"seeds\"]\ntest-paths: [\"tests\"]\n")
	b.WriteString("clean-targets: [\"target\", \"dbt_packages\"]\n")
	if len(target.Params) > 0 {
		b.WriteString("vars:\n")
		for _, p := range target.Params {
			b.WriteString("  " + p.Name + ": " + sqlLiteralSafe(p.Value) + "\n")
		}
	}
	return b.String()
}

func profilesYAML(dbPath string) string {
	return "ads_models:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n      path: " + yamlQuote(dbPath) + "\n      threads: 1\n"
}

func yamlQuote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func modelFileSQL(m model.SqlModel) string {
	sqlText := m.SQL
	if !strings.Contains(sqlText, "config(") {
		sqlText = "{{ config(materialized='" + m.Materialization + "') }}\n" + sqlText
	}
	return sqlText
}

// modelFileSQLWithPinnedRefs rewrites {{ ref('name') }} to "main"."name" for upstream models
// that are preloaded from pinned immutable snapshot versions rather than built inside this dbt closure.
func modelFileSQLWithPinnedRefs(m model.SqlModel, pinnedNames map[string]bool) string {
	sqlText := modelFileSQL(m)
	if len(pinnedNames) == 0 {
		return sqlText
	}
	return refRE.ReplaceAllStringFunc(sqlText, func(tag string) string {
		sm := refRE.FindStringSubmatch(tag)
		if sm == nil {
			return tag
		}
		if pinnedNames[strings.ToLower(sm[1])] {
			return `"main"."` + strings.ReplaceAll(sm[1], `"`, `""`) + `"`
		}
		return tag
	})
}

func schemaYAML(models []model.SqlModel) string {
	var b strings.Builder
	b.WriteString("version: 2\nmodels:\n")
	for _, m := range models {
		b.WriteString("  - name: " + yamlQuote(m.Name) + "\n")
		byCol := map[string][]string{}
		cols := []string{}
		for _, t := range m.Tests {
			if t.Column == "" || (t.Type != "unique" && t.Type != "not_null") {
				continue
			}
			if _, ok := byCol[t.Column]; !ok {
				cols = append(cols, t.Column)
			}
			byCol[t.Column] = append(byCol[t.Column], t.Type)
		}
		sort.Strings(cols)
		if len(cols) > 0 {
			b.WriteString("    columns:\n")
			for _, c := range cols {
				b.WriteString("      - name: " + yamlQuote(c) + "\n        tests:\n")
				for _, t := range byCol[c] {
					b.WriteString("          - " + t + "\n")
				}
			}
		}
	}
	// dbt resolves logical sources against the snapshots preloaded in main.
	sources := map[string]map[string]bool{}
	for _, m := range models {
		for _, match := range sourceRE.FindAllStringSubmatch(m.SQL, -1) {
			if sources[match[1]] == nil {
				sources[match[1]] = map[string]bool{}
			}
			sources[match[1]][match[2]] = true
		}
	}
	if len(sources) > 0 {
		b.WriteString("sources:\n")
	}
	var names []string
	for name := range sources {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		b.WriteString("  - name: " + yamlQuote(name) + "\n    schema: main\n    tables:\n")
		var tables []string
		for table := range sources[name] {
			tables = append(tables, table)
		}
		sort.Strings(tables)
		for _, table := range tables {
			b.WriteString("      - name: " + yamlQuote(table) + "\n")
		}
	}
	return b.String()
}

func parquetExpr(files []string) string {
	if len(files) == 1 {
		return "read_parquet(" + sqlLiteralSafe(files[0]) + ")"
	}
	q := make([]string, len(files))
	for i, f := range files {
		q[i] = sqlLiteralSafe(f)
	}
	return "read_parquet([" + strings.Join(q, ",") + "], union_by_name=true)"
}

// preloadInputs creates the isolated DuckDB target database with immutable
// input snapshots loaded as main.<asset>.
func (r *Runner) preloadInputs(ctx context.Context, dbPath string, pins []model.AssetPin, closure []model.SqlModel, previous map[string]model.AssetPin) error {
	resolvedPins, err := r.Engine.ResolvePins(ctx, pins)
	if err != nil {
		return err
	}
	pins = resolvedPins
	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	closureNames := map[string]bool{}
	for _, m := range closure {
		closureNames[strings.ToLower(m.Name)] = true
	}
	for _, p := range pins {
		if closureNames[strings.ToLower(p.Name)] {
			continue
		}
		if p.Path == "" && len(p.Files) == 0 {
			continue
		}
		files := p.Files
		if len(files) == 0 && p.Path != "" {
			files = []string{p.Path}
		}
		q := `CREATE OR REPLACE TABLE "main".` + `"` + strings.ReplaceAll(p.Name, `"`, `""`) + `" AS SELECT * FROM ` + parquetExpr(files)
		if _, err := db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("加载输入资产 %s 失败: %w", p.Name, err)
		}
	}
	for _, m := range closure {
		if m.Materialization != "incremental" {
			continue
		}
		prev, ok := previous[m.ID]
		if !ok {
			continue
		}
		if prev.DuckLake != nil {
			resolved, rerr := r.Engine.ResolvePins(ctx, []model.AssetPin{prev})
			if rerr != nil {
				return rerr
			}
			prev = resolved[0]
		}
		if prev.Path == "" && len(prev.Files) == 0 {
			continue
		}
		files := prev.Files
		if len(files) == 0 && prev.Path != "" {
			files = []string{prev.Path}
		}
		q := `CREATE OR REPLACE TABLE "main".` + `"` + strings.ReplaceAll(m.Name, `"`, `""`) + `" AS SELECT * FROM ` + parquetExpr(files)
		if _, err := db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("恢复增量模型 %s 上一版本状态失败: %w", m.Name, err)
		}
	}
	return nil
}

func exportRelation(ctx context.Context, dbPath, tableName, targetPath string) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		return 0, err
	}
	tmp := targetPath + ".tmp"
	_ = os.Remove(tmp)
	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		return 0, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	q := `COPY (SELECT * FROM "main".` + `"` + strings.ReplaceAll(tableName, `"`, `""`) + `"` + `) TO ` + sqlLiteralSafe(tmp) + ` (FORMAT PARQUET, COMPRESSION ZSTD)`
	if _, err := db.ExecContext(ctx, q); err != nil {
		_ = os.Remove(tmp)
		return 0, err
	}
	if err := os.Rename(tmp, targetPath); err != nil {
		_ = os.Remove(tmp)
		return 0, err
	}
	st, err := os.Stat(targetPath)
	if err != nil {
		return 0, err
	}
	return st.Size(), nil
}

func parseDiagnostics(manifestRaw, runResultsRaw []byte) []Diagnostic {
	out := []Diagnostic{}
	if len(runResultsRaw) == 0 {
		return out
	}
	var rr struct {
		Results []struct {
			UniqueID string `json:"unique_id"`
			Status   string `json:"status"`
			Message  string `json:"message"`
			Failures int    `json:"failures"`
			Relation string `json:"relation_name"`
		} `json:"results"`
	}
	if json.Unmarshal(runResultsRaw, &rr) != nil {
		return out
	}
	nodeInfo := map[string]struct {
		Name     string `json:"name"`
		Resource string `json:"resource_type"`
		Path     string `json:"original_file_path"`
		Desc     string `json:"description"`
	}{}
	if len(manifestRaw) > 0 {
		var mf struct {
			Nodes map[string]struct {
				Name     string `json:"name"`
				Resource string `json:"resource_type"`
				Path     string `json:"original_file_path"`
				Desc     string `json:"description"`
			} `json:"nodes"`
		}
		if json.Unmarshal(manifestRaw, &mf) == nil {
			nodeInfo = mf.Nodes
		}
	}
	for _, res := range rr.Results {
		st := strings.ToLower(res.Status)
		if st == "success" || st == "pass" || st == "skipped" || st == "warn" {
			continue
		}
		info := nodeInfo[res.UniqueID]
		resType := info.Resource
		if strings.Contains(res.UniqueID, "test.") {
			resType = "test"
		}
		out = append(out, Diagnostic{
			UniqueID: res.UniqueID, Resource: info.Name, Kind: resType, Status: res.Status,
			Message: res.Message, File: info.Path,
		})
	}
	return out
}

// ParseBuildResponse expands stored diagnostics for API/UI display.
func ParseBuildResponse(b model.ModelBuild) ([]Diagnostic, string) {
	diags := parseDiagnostics(b.Manifest, b.RunResults)
	compiled := b.CompiledSQL
	return diags, compiled
}

// Build runs dbt build for the model and its upstream model closure in an
// isolated directory, verifies tests, then atomically publishes immutable asset
// versions and pointers.
func (r *Runner) Build(ctx context.Context, wsID, modelID, runKey string) (model.ModelBuild, error) {
	target, err := r.Store.GetModel(ctx, wsID, modelID)
	if err != nil {
		return model.ModelBuild{}, err
	}
	return r.buildTarget(ctx, wsID, target, nil, runKey)
}

// BuildWithModels executes a model using a captured definition snapshot so an
// in-flight workflow is unaffected by concurrent edits to model definitions.
func (r *Runner) BuildWithModels(ctx context.Context, wsID string, target model.SqlModel, snapshot []model.SqlModel, runKey string) (model.ModelBuild, error) {
	return r.buildTarget(ctx, wsID, target, snapshot, runKey)
}

func (r *Runner) buildTarget(ctx context.Context, wsID string, target model.SqlModel, snapshot []model.SqlModel, runKey string) (model.ModelBuild, error) {
	ws, werr := r.Store.GetWorkspace(ctx, wsID)
	if werr != nil {
		return model.ModelBuild{}, werr
	}
	if ws.DuckLakeEnabled {
		return r.buildTargetDuckLake(ctx, ws, target, snapshot, runKey)
	}
	modelID := target.ID
	if strings.TrimSpace(target.SQL) == "" {
		return model.ModelBuild{}, fmt.Errorf("模型 SQL 不能为空")
	}
	if err := validateJinjaSafety(target.SQL); err != nil {
		return model.ModelBuild{}, err
	}
	if !modelValidName(target.Name) {
		return model.ModelBuild{}, fmt.Errorf("模型名需以字母或下划线开头，仅包含字母、数字、下划线")
	}
	if strings.TrimSpace(runKey) == "" {
		runKey = fmt.Sprintf("build-%s-%d", time.Now().UTC().Format("20060102T150405"), time.Now().UnixNano()%1000000)
	}
	// Reuse completed build artifacts for the same run key. A process crash can
	// leave a running record; the idempotent publication path resumes it.
	if existing, err := r.Store.GetModelBuildByRunKey(ctx, modelID, runKey); err == nil {
		if existing.Status == "published" && len(existing.PublishedVersionIDs) > 0 {
			return existing, nil
		}
	}
	if _, loaded := activeBuilds.LoadOrStore(runKey, struct{}{}); loaded {
		return model.ModelBuild{}, fmt.Errorf("相同 runKey 的构建正在进行中")
	}
	defer activeBuilds.Delete(runKey)
	closure, inputPairs, err := r.resolveClosureWithModels(ctx, wsID, target, snapshot)
	if err != nil {
		return model.ModelBuild{}, err
	}
	inputVersions := map[string]string{}
	for _, pair := range inputPairs {
		if r.InputVersions != nil {
			pair[1] = r.InputVersions[pair[0]]
		}
		inputVersions[pair[0]] = pair[1]
	}
	// Capture previous published model asset pins for incremental restore and
	// breaking-change validation.
	previous := map[string]model.AssetPin{}
	prevAssets := map[string]model.Asset{}
	allAssets, err := r.Store.ListAssets(ctx, wsID)
	if err != nil {
		return model.ModelBuild{}, err
	}
	for _, m := range closure {
		for _, a := range allAssets {
			if a.ModelID == m.ID {
				prevAssets[m.ID] = a
				if r.InputVersions != nil {
					a.CurrentVersionID = r.InputVersions[a.ID]
				}
				if a.CurrentVersionID != "" {
					if v, err := r.Store.GetAssetVersion(ctx, a.CurrentVersionID); err == nil {
						previous[m.ID] = model.AssetPin{AssetID: a.ID, Name: a.Name, Schema: a.Schema, Version: v.Version, VersionID: v.ID, Path: v.StoragePath, Files: v.Files, Columns: v.Columns, DuckLake: v.DuckLake}
						inputVersions[a.ID] = a.CurrentVersionID
					}
				}
				break
			}
		}
	}
	start := time.Now()
	build := model.ModelBuild{
		WorkspaceID: wsID, ModelID: modelID, RunKey: runKey, Status: "running",
		StartedAt: model.NowISO(), InputVersions: inputVersions,
	}
	if existing, err := r.Store.GetModelBuildByRunKey(ctx, modelID, runKey); err == nil {
		build.ID = existing.ID
		build.CreatedAt = existing.CreatedAt
	} else {
		build.PublishedVersionIDs = map[string]string{}
		build.OutputFiles = []string{}
		build, err = r.Store.CreateModelBuild(ctx, build)
		if err != nil {
			return model.ModelBuild{}, err
		}
	}
	if build.PublishedVersionIDs == nil {
		build.PublishedVersionIDs = map[string]string{}
	}
	if build.InputVersions == nil {
		build.InputVersions = map[string]string{}
	}
	finishFailure := func(status, msg, logText, runDir string) (model.ModelBuild, error) {
		build.Status = status
		build.Error = msg
		build.LogText = logText
		build.FinishedAt = model.NowISO()
		build.DurationMs = time.Since(start).Milliseconds()
		build.ExitCode = 1
		_ = r.Store.UpdateModelBuild(ctx, build)
		_ = r.Store.UpdateModelRuntime(ctx, wsID, modelID, target.Status, build.ID, "", build.DurationMs, target.RowCount, msg, "")
		return build, fmt.Errorf("%s", msg)
	}

	runDir := filepath.Join(r.DataDir, "workspaces", wsID, "model_runs", build.ID)
	_ = os.RemoveAll(runDir)
	if err := os.MkdirAll(filepath.Join(runDir, "models"), 0o755); err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	if err := os.MkdirAll(filepath.Join(runDir, "target"), 0o755); err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	if err := os.WriteFile(filepath.Join(runDir, "dbt_project.yml"), []byte(dbtProjectYAML(target)), 0o644); err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	dbPath := filepath.Join(runDir, "target", "build.duckdb")
	if err := os.WriteFile(filepath.Join(runDir, "profiles.yml"), []byte(profilesYAML(dbPath)), 0o644); err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	for _, m := range closure {
		if err := os.WriteFile(filepath.Join(runDir, "models", m.Name+".sql"), []byte(modelFileSQL(m)), 0o644); err != nil {
			return finishFailure("failed", err.Error(), "", runDir)
		}
	}
	if err := os.WriteFile(filepath.Join(runDir, "models", "schema.yml"), []byte(schemaYAML(closure)), 0o644); err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	// Load immutable input snapshots into isolated target database.
	pins, err := r.Store.PinnedInputs(ctx, wsID, r.InputVersions)
	if err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	if err := r.preloadInputs(ctx, dbPath, pins, closure, previous); err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	dbtBin := os.Getenv("ADS_DBT_BIN")
	if dbtBin == "" {
		dbtBin = "dbt"
	}
	selection := "+" + target.Name
	args := []string{"build", "--project-dir", runDir, "--profiles-dir", runDir, "--select", selection}
	if vars := r.dbtVars(); vars != "" {
		args = append(args, "--vars", vars)
	}
	res := r.runDBT(ctx, runDir, dbtBin, args)
	logText := strings.TrimSpace(res.Stdout + "\n" + res.Stderr)
	manifestPath := filepath.Join(runDir, "target", "manifest.json")
	resultsPath := filepath.Join(runDir, "target", "run_results.json")
	manifestBytes, _ := os.ReadFile(manifestPath)
	resultsBytes, _ := os.ReadFile(resultsPath)
	build.Manifest = manifestBytes
	build.RunResults = resultsBytes
	build.LogText = logText
	build.ExitCode = res.ExitCode
	build.CandidateDir = runDir
	// Locate compiled SQL for the target model.
	_ = filepath.WalkDir(filepath.Join(runDir, "target", "compiled"), func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.HasSuffix(strings.ToLower(path), string(os.PathSeparator)+target.Name+".sql") {
			if b, err := os.ReadFile(path); err == nil {
				build.CompiledSQL = string(b)
			}
		}
		return nil
	})
	if build.CompiledSQL == "" && len(manifestBytes) > 0 {
		var mf struct {
			Nodes map[string]struct {
				Name string `json:"name"`
				Raw  string `json:"raw_code"`
			} `json:"nodes"`
		}
		if json.Unmarshal(manifestBytes, &mf) == nil {
			for _, n := range mf.Nodes {
				if strings.EqualFold(n.Name, target.Name) && build.CompiledSQL == "" {
					build.CompiledSQL = n.Raw
				}
			}
		}
	}
	diags := parseDiagnostics(manifestBytes, resultsBytes)
	if res.ExitCode != 0 || len(diags) > 0 {
		msg := fmt.Sprintf("dbt build 失败（退出码 %d）", res.ExitCode)
		if res.ExitCode < 0 && res.Err != nil {
			msg = fmt.Sprintf("无法启动 dbt（%v）；请安装 dbt-duckdb 或设置 ADS_DBT_BIN", res.Err)
		} else if len(diags) > 0 {
			parts := make([]string, 0, len(diags))
			for _, d := range diags {
				kind := d.Kind
				if kind == "test" {
					kind = "测试"
				}
				parts = append(parts, fmt.Sprintf("%s %s: %s", kind, d.Resource, d.Message))
			}
			msg += "；" + strings.Join(parts, " | ")
		} else {
			msg += ": " + lastSegment(logText, 1500)
			if logText == "" && res.Err != nil {
				msg += res.Err.Error()
			}
		}
		build.Status = "failed"
		build.Error = msg
		build.FinishedAt = model.NowISO()
		build.DurationMs = time.Since(start).Milliseconds()
		_ = r.Store.UpdateModelBuild(ctx, build)
		_ = r.Store.UpdateModelRuntime(ctx, wsID, modelID, target.Status, build.ID, "", build.DurationMs, target.RowCount, msg, "")
		return build, fmt.Errorf("%s", msg)
	}

	// Export every model in the closure into candidate Parquet files.
	outputsDir := filepath.Join(runDir, "outputs")
	if err := os.MkdirAll(outputsDir, 0o755); err != nil {
		return finishFailure("failed", err.Error(), logText, runDir)
	}
	type candidate struct {
		model            model.SqlModel
		output           string
		cols             []model.Column
		samples          []model.Row
		rowCount         int64
		asset            model.Asset
		exists           bool
		versionNo        int
		version          model.AssetVersion
		alreadyPublished bool
	}
	candidates := []candidate{}
	for _, m := range closure {
		outPath := filepath.Join(outputsDir, m.Name+".parquet")
		sizeBytes, err := exportRelation(ctx, dbPath, m.Name, outPath)
		if err != nil {
			return finishFailure("failed", fmt.Sprintf("导出模型 %s 输出失败: %v", m.Name, err), logText, runDir)
		}
		cols, samples, totalRows, err := r.Engine.InspectParquetFiles(ctx, []string{outPath}, 100)
		if err != nil {
			return finishFailure("failed", fmt.Sprintf("检查模型 %s 输出失败: %v", m.Name, err), logText, runDir)
		}
		build.OutputFiles = append(build.OutputFiles, outPath)
		prev, exists := prevAssets[m.ID]
		desc := m.Description
		folder := m.Folder
		if exists {
			if desc == "" {
				desc = prev.Description
			}
			if folder == "" {
				folder = prev.Folder
			}
		}
		// Breaking change guard.
		if exists {
			if issues := policy.BreakingColumns(prev.Columns, cols); len(issues) > 0 {
				tools, _ := r.Store.ListTools(ctx, wsID)
				affected := policy.AffectedTools(tools, prev.Name)
				msg := fmt.Sprintf("模型 %s 发布被阻断：破坏性字段变更（%s）", m.Name, strings.Join(issues, "；"))
				if len(affected) > 0 {
					msg += "；受影响工具: " + strings.Join(affected, ", ")
				}
				build.Status = "publish_blocked"
				build.Error = msg
				build.FinishedAt = model.NowISO()
				build.DurationMs = time.Since(start).Milliseconds()
				_ = r.Store.UpdateModelBuild(ctx, build)
				_ = r.Store.UpdateModelRuntime(ctx, wsID, modelID, target.Status, build.ID, "", build.DurationMs, target.RowCount, msg, "")
				return build, fmt.Errorf("%s", msg)
			}
		}
		assetID := ""
		versionNo := 1
		if exists {
			assetID = prev.ID
			versionNo = prev.CurrentVersion + 1
		} else {
			assetID = store.NewID("asset")
		}
		// Crash recovery: reuse a version already published under this runKey
		// instead of creating a duplicate immutable version.
		if exists && runKey != "" {
			if existingVer, verr := r.Store.FindAssetVersionByRunKey(ctx, wsID, assetID, runKey); verr == nil {
				build.PublishedVersionIDs[m.ID] = existingVer.ID
				if m.ID == target.ID {
					build.PublishedVersionIDs["asset:"+assetID] = existingVer.ID
				}
				candidates = append(candidates, candidate{
					model: m, output: existingVer.StoragePath, cols: existingVer.Columns, samples: existingVer.SampleRows, rowCount: existingVer.RowCount,
					asset: model.Asset{ID: assetID, WorkspaceID: wsID, Name: m.Name, Schema: "main", ConnectionID: model.LocalConnectionID,
						StorageEngine: "duckdb", Dialect: "duckdb", Origin: "sql_model", ModelID: m.ID, Description: desc, Folder: folder},
					exists: true, versionNo: existingVer.Version, version: existingVer, alreadyPublished: true,
				})
				_ = r.Store.UpdateModelBuild(ctx, build)
				continue
			}
		}
		versionDir := filepath.Join(r.DataDir, "workspaces", wsID, "assets", assetID, fmt.Sprintf("v%d", versionNo))
		if err := os.MkdirAll(versionDir, 0o755); err != nil {
			return finishFailure("failed", err.Error(), logText, runDir)
		}
		immutable := filepath.Join(versionDir, "data.parquet")
		if err := copyFile(outPath, immutable); err != nil {
			return finishFailure("failed", err.Error(), logText, runDir)
		}
		defBytes, _ := json.Marshal(map[string]any{
			"sql": m.SQL, "compiledSql": build.CompiledSQL, "materialization": m.Materialization,
			"params": m.Params, "tests": m.Tests, "inputVersions": inputVersions, "buildId": build.ID,
		})
		manifestBytes2, _ := json.Marshal(map[string]any{"buildId": build.ID, "runKey": runKey, "file": immutable, "sizeBytes": sizeBytes, "rowCount": totalRows, "createdAt": model.NowISO()})
		version := model.AssetVersion{
			WorkspaceID: wsID, StoragePath: immutable, Files: []string{immutable}, Manifest: manifestBytes2,
			ModelID: m.ID, InputVersions: inputVersions, StorageKind: "local", Definition: defBytes,
			RowCount: totalRows, SizeBytes: sizeBytes, Columns: cols, SampleRows: samples,
		}
		candidates = append(candidates, candidate{
			model: m, output: immutable, cols: cols, samples: samples, rowCount: totalRows,
			asset: model.Asset{ID: assetID, WorkspaceID: wsID, Name: m.Name, Schema: "main", ConnectionID: model.LocalConnectionID,
				StorageEngine: "duckdb", Dialect: "duckdb", Origin: "sql_model", ModelID: m.ID, Description: desc, Folder: folder},
			exists: exists, versionNo: versionNo, version: version,
		})
	}
	// Publish all candidates; retain old versions and switch pointers only now.
	var targetRowCount int64 = target.RowCount
	for i := range candidates {
		c := &candidates[i]
		var savedAsset model.Asset
		var savedVersion model.AssetVersion
		var pubErr error
		if c.alreadyPublished {
			savedVersion = c.version
			if a, aerr := r.Store.GetAsset(ctx, wsID, c.asset.ID); aerr == nil {
				savedAsset = a
			} else {
				savedAsset = c.asset
			}
		} else if c.exists {
			savedVersion, pubErr = r.Store.AddAssetVersion(ctx, c.asset.ID, c.version, &c.asset.Description, &c.asset.Folder)
			if pubErr == nil {
				savedAsset, pubErr = r.Store.GetAsset(ctx, wsID, c.asset.ID)
			}
		} else {
			savedAsset, pubErr = r.Store.CreateAssetWithVersion(ctx, c.asset, c.version)
			if pubErr == nil {
				savedVersion, _ = r.Store.GetAssetVersion(ctx, savedAsset.CurrentVersionID)
			}
		}
		if pubErr != nil {
			return finishFailure("failed", "发布模型资产失败: "+pubErr.Error(), logText, runDir)
		}
		build.PublishedVersionIDs[c.model.ID] = savedVersion.ID
		if c.model.ID == modelID {
			targetRowCount = c.rowCount
			build.PublishedVersionIDs["asset:"+savedAsset.ID] = savedVersion.ID
		}
		// Checkpoint immediately after every version pointer switch so a crash
		// cannot cause a duplicate publication on recovery.
		if uerr := r.Store.UpdateModelBuild(ctx, build); uerr != nil {
			return finishFailure("failed", "记录模型发布检查点失败: "+uerr.Error(), logText, runDir)
		}
		_ = r.Store.UpdateModelRuntime(ctx, wsID, c.model.ID, "published", build.ID, model.NowISO(), time.Since(start).Milliseconds(), c.rowCount, "", savedAsset.ID)
	}
	build.Status = "published"
	build.PublishedAt = model.NowISO()
	build.FinishedAt = model.NowISO()
	build.DurationMs = time.Since(start).Milliseconds()
	build.Error = ""
	if err := r.Store.UpdateModelBuild(ctx, build); err != nil {
		return build, err
	}
	// Refresh target runtime row count.
	_ = r.Store.UpdateModelRuntime(ctx, wsID, modelID, "published", build.ID, model.NowISO(), build.DurationMs, targetRowCount, "", build.PublishedVersionIDs["asset:"])
	return build, nil
}

func modelValidName(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		if i == 0 {
			if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || r == '_') {
				return false
			}
		} else if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_') {
			return false
		}
	}
	return true
}

func lastSegment(text string, max int) string {
	text = strings.TrimSpace(text)
	if len(text) <= max {
		return text
	}
	return text[len(text)-max:]
}

func copyFile(src, dst string) error {
	b, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

var _ = errors.Is
var _ = strconv.Itoa
