package models

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/policy"
	"github.com/redSun64/agent-data-studio/internal/runner"
	"github.com/redSun64/agent-data-studio/internal/store"
)

func hashFileHex(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func hashAnyJSON(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func hashText(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func (r *Runner) resolveLakePinsForRun(ctx context.Context, pins []model.AssetPin, dir string) ([]model.AssetPin, error) {
	out := make([]model.AssetPin, 0, len(pins))
	for _, p := range pins {
		cp := p
		if cp.DuckLake != nil {
			if r.DuckLake == nil {
				return nil, fmt.Errorf("DuckLake 输入 %s 需要受控执行器", cp.Name)
			}
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, err
			}
			target := filepath.Join(dir, safeName(cp.AssetID)+".parquet")
			if err := r.DuckLake.ExportPin(ctx, cp, target); err != nil {
				return nil, fmt.Errorf("导出模型输入 %s 快照失败: %w", cp.Name, err)
			}
			cp.Path = target
			cp.Files = []string{target}
			cp.DuckLake = nil
		}
		out = append(out, cp)
	}
	return out, nil
}

func safeName(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "x"
	}
	return b.String()
}

func (r *Runner) resumeLakeBuild(ctx context.Context, ws model.Workspace, target model.SqlModel, pub model.DuckLakePublication) (model.ModelBuild, error) {
	if r.DuckLake == nil {
		return model.ModelBuild{}, fmt.Errorf("DuckLake 执行器未配置")
	}
	if pub.Status == "conflict" {
		return model.ModelBuild{}, fmt.Errorf("DuckLake 发布已冲突并停止: %s", pub.Error)
	}
	if pub.Status == "confirmed" {
		if b, err := r.Store.GetModelBuild(ctx, ws.ID, pub.BuildID); err == nil {
			if b.Status == "published" {
				return b, nil
			}
		}
		return model.ModelBuild{}, fmt.Errorf("发布已确认但构建记录不可用")
	}
	if pub.Status == "pending" {
		if rerr := r.DuckLake.RecoverWorkspace(ctx, ws.ID); rerr != nil {
			return model.ModelBuild{}, rerr
		}
		reloaded, gerr := r.Store.GetPublication(ctx, pub.ID)
		if gerr != nil {
			return model.ModelBuild{}, gerr
		}
		if reloaded.Status == "confirmed" {
			if b, berr := r.Store.GetModelBuild(ctx, ws.ID, reloaded.BuildID); berr == nil && b.Status == "published" {
				return b, nil
			}
			return model.ModelBuild{}, fmt.Errorf("发布已确认但构建记录不可用")
		}
		if reloaded.Status == "conflict" {
			return model.ModelBuild{}, fmt.Errorf("DuckLake 发布已冲突并停止: %s", reloaded.Error)
		}
		pub = reloaded
	}
	for _, e := range pub.Entries {
		if e.CandidatePath == "" {
			err := fmt.Errorf("待确认发布缺少候选产物路径: %s", e.Table)
			_ = r.DuckLake.RecordConflict(ctx, ws.ID, pub, err)
			return model.ModelBuild{}, err
		}
		sum, err := hashFileHex(e.CandidatePath)
		if err != nil {
			cerr := fmt.Errorf("候选产物不存在或被清理: %s", e.CandidatePath)
			_ = r.DuckLake.RecordConflict(ctx, ws.ID, pub, cerr)
			return model.ModelBuild{}, cerr
		}
		if e.CandidateHash != "" && sum != e.CandidateHash {
			cerr := fmt.Errorf("候选产物校验和不一致，拒绝复用: %s", e.CandidatePath)
			_ = r.DuckLake.RecordConflict(ctx, ws.ID, pub, cerr)
			return model.ModelBuild{}, cerr
		}
	}
	if r.BeforeCommitHook != nil {
		r.BeforeCommitHook("dbt_executing")
	}
	confirmed, err := r.DuckLake.PublishModelPublication(ctx, ws, pub, r.TestCrashPoint)
	build, berr := r.Store.GetModelBuild(ctx, ws.ID, pub.BuildID)
	if err != nil {
		if berr == nil {
			return build, err
		}
		return model.ModelBuild{}, err
	}
	if confirmed.Status != "confirmed" {
		return model.ModelBuild{}, fmt.Errorf("模型发布未确认: %s", confirmed.Status)
	}
	if berr != nil {
		return model.ModelBuild{}, berr
	}
	return build, nil
}

func (r *Runner) buildTargetDuckLake(ctx context.Context, ws model.Workspace, target model.SqlModel, snapshot []model.SqlModel, runKey string) (model.ModelBuild, error) {
	wsID := ws.ID
	modelID := target.ID
	if r.DuckLake == nil {
		return model.ModelBuild{}, fmt.Errorf("当前工作空间已启用 DuckLake，但未配置受控执行器")
	}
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
	var existingBuild model.ModelBuild
	hasExistingBuild := false
	if b, err := r.Store.GetModelBuildByRunKey(ctx, modelID, runKey); err == nil {
		existingBuild, hasExistingBuild = b, true
		if b.Status == "published" && len(b.PublishedVersionIDs) > 0 {
			return b, nil
		}
	}
	if pub, err := r.Store.FindPublication(ctx, wsID, "model", modelID, runKey); err == nil {
		if pub.Status == "pending" {
			return r.resumeLakeBuild(ctx, ws, target, pub)
		}
		if pub.Status == "conflict" {
			return model.ModelBuild{}, fmt.Errorf("该 runKey 的 DuckLake 发布已冲突并停止: %s", pub.Error)
		}
		if pub.Status == "confirmed" {
			if b, berr := r.Store.GetModelBuild(ctx, wsID, pub.BuildID); berr == nil && b.Status == "published" {
				return b, nil
			}
			return model.ModelBuild{}, fmt.Errorf("发布已确认但构建记录不可用")
		}
	} else if err != nil && err != store.ErrNotFound {
		return model.ModelBuild{}, err
	}
	if err := r.DuckLake.RecoverWorkspace(ctx, ws.ID); err != nil {
		return model.ModelBuild{}, err
	}
	state, err := r.Store.GetCatalogState(ctx, ws.ID)
	if err != nil {
		return model.ModelBuild{}, err
	}
	if state.Blocked {
		return model.ModelBuild{}, fmt.Errorf("DuckLake catalog 已停止推进: %s", state.Reason)
	}
	pendingPubs, err := r.Store.ListPendingPublications(ctx, ws.ID)
	if err != nil {
		return model.ModelBuild{}, err
	}
	if len(pendingPubs) > 0 {
		return model.ModelBuild{}, fmt.Errorf("存在待确认发布 %s（runKey=%s），请先恢复该批次", pendingPubs[0].ID, pendingPubs[0].RunKey)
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
					if v, verr := r.Store.GetAssetVersion(ctx, a.CurrentVersionID); verr == nil {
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
		PublishedVersionIDs: map[string]string{}, OutputFiles: []string{},
	}
	if hasExistingBuild {
		build.ID = existingBuild.ID
		build.CreatedAt = existingBuild.CreatedAt
		if build.StartedAt == "" {
			build.StartedAt = model.NowISO()
		}
	} else {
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
	pins, err := r.Store.PinnedInputs(ctx, wsID, r.InputVersions)
	if err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	pinnedRefNames := map[string]bool{}
	closureNames := map[string]bool{}
	for _, m := range closure {
		closureNames[strings.ToLower(m.Name)] = true
	}
	for _, p := range pins {
		if !closureNames[strings.ToLower(p.Name)] {
			pinnedRefNames[strings.ToLower(p.Name)] = true
		}
	}
	for _, m := range closure {
		if err := os.WriteFile(filepath.Join(runDir, "models", m.Name+".sql"), []byte(modelFileSQLWithPinnedRefs(m, pinnedRefNames)), 0o644); err != nil {
			return finishFailure("failed", err.Error(), "", runDir)
		}
	}
	if err := os.WriteFile(filepath.Join(runDir, "models", "schema.yml"), []byte(schemaYAML(closure)), 0o644); err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	resolvedPins, err := r.resolveLakePinsForRun(ctx, pins, filepath.Join(runDir, "inputs"))
	if err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	prevResolved := map[string]model.AssetPin{}
	for mid, p := range previous {
		cp := p
		if cp.DuckLake != nil {
			if err := os.MkdirAll(filepath.Join(runDir, "previous"), 0o755); err != nil {
				return finishFailure("failed", err.Error(), "", runDir)
			}
			targetPath := filepath.Join(runDir, "previous", safeName(mid)+".parquet")
			if err := r.DuckLake.ExportPin(ctx, cp, targetPath); err != nil {
				return finishFailure("failed", "恢复增量模型上一版本失败: "+err.Error(), "", runDir)
			}
			cp.Path = targetPath
			cp.Files = []string{targetPath}
			cp.DuckLake = nil
		}
		prevResolved[mid] = cp
	}
	if err := r.preloadInputs(ctx, dbPath, resolvedPins, closure, prevResolved); err != nil {
		return finishFailure("failed", err.Error(), "", runDir)
	}
	dbtBin := os.Getenv("ADS_DBT_BIN")
	if dbtBin == "" {
		dbtBin = "dbt"
	}
	selection := "+" + target.Name
	args := []string{"build", "--project-dir", runDir, "--profiles-dir", runDir, "--select", selection}
	if r.BizDate != "" {
		v, _ := json.Marshal(map[string]string{"bizdate": r.BizDate})
		args = append(args, "--vars", string(v))
	}
	res := runner.Run(ctx, 5*time.Minute, runDir, runner.SafeEnv(map[string]string{"DBT_PROFILES_DIR": runDir, "DBT_NO_PARTIAL_PARSE": "1"}), dbtBin, args...)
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
	_ = filepath.WalkDir(filepath.Join(runDir, "target", "compiled"), func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if strings.HasSuffix(strings.ToLower(path), string(os.PathSeparator)+target.Name+".sql") {
			if b, rerr := os.ReadFile(path); rerr == nil {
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

	outputsDir := filepath.Join(runDir, "outputs")
	if err := os.MkdirAll(outputsDir, 0o755); err != nil {
		return finishFailure("failed", err.Error(), logText, runDir)
	}
	pubID := store.NewID("pub")
	entries := make([]model.DuckLakePublicationEntry, 0, len(closure))
	publishedVersionIDs := map[string]string{}
	targetAssetID := ""
	var targetRowCount int64 = target.RowCount
	now := model.NowISO()
	compiledGlobal := build.CompiledSQL
	// Stable global input hash over pinned input versions.
	inputKeys := make([]string, 0, len(inputVersions))
	for k := range inputVersions {
		inputKeys = append(inputKeys, k)
	}
	sort.Strings(inputKeys)
	inputParts := make([]string, 0, len(inputKeys))
	for _, k := range inputKeys {
		inputParts = append(inputParts, k+"="+inputVersions[k])
	}
	inputHashGlobal := hashText(strings.Join(inputParts, "|"))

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
		assetID := store.NewID("asset")
		versionNo := 1
		expectedParent := ""
		if exists {
			assetID = prev.ID
			versionNo = prev.CurrentVersion + 1
			expectedParent = prev.CurrentVersionID
		}
		versionID := store.NewID("ver")
		compiled := m.SQL
		if m.ID == target.ID && compiledGlobal != "" {
			compiled = compiledGlobal
		}
		defMap := map[string]any{
			"sql": m.SQL, "compiledSql": compiled, "materialization": m.Materialization,
			"params": m.Params, "tests": m.Tests, "inputVersions": inputVersions, "buildId": build.ID,
		}
		defBytes, _ := json.Marshal(defMap)
		defHash := hashAnyJSON(defMap)
		candidateHash, err := hashFileHex(outPath)
		if err != nil {
			return finishFailure("failed", "计算候选产物校验和失败: "+err.Error(), logText, runDir)
		}
		entryKey := pubID + ":" + m.Name
		entry := model.DuckLakePublicationEntry{
			EntryKey: entryKey, Kind: "model", Schema: "main", Table: m.Name,
			AssetID: assetID, AssetVersionID: versionID, AssetVersionNumber: versionNo,
			AssetName: m.Name, ModelID: m.ID, ModelName: m.Name, Origin: "sql_model",
			Description: desc, Folder: folder, IsNewAsset: !exists, ExpectedParentVersion: expectedParent,
			CandidatePath: outPath, CandidateFiles: []string{outPath}, CandidateHash: candidateHash,
			DefinitionHash: defHash, InputHash: inputHashGlobal, Columns: cols, SampleRows: samples,
			RowCount: totalRows, ModelRowCount: totalRows, SizeBytes: sizeBytes, Definition: defBytes, InputVersions: inputVersions,
			PublishedAt: now,
		}
		entries = append(entries, entry)
		publishedVersionIDs[m.ID] = versionID
		if m.ID == target.ID {
			publishedVersionIDs["asset:"+assetID] = versionID
			targetAssetID = assetID
			targetRowCount = totalRows
		}
	}
	// Final stable hashes and per-entry payload hashes.
	defParts := make([]string, 0, len(entries))
	candParts := make([]string, 0, len(entries))
	for _, e := range entries {
		defParts = append(defParts, e.EntryKey+"="+e.DefinitionHash)
		candParts = append(candParts, e.EntryKey+"="+e.CandidateHash)
	}
	defHashGlobal := hashText(strings.Join(defParts, "|"))
	candHashGlobal := hashText(strings.Join(candParts, "|"))
	for i := range entries {
		e := &entries[i]
		e.PayloadHash = hashText(strings.Join([]string{
			e.EntryKey, "model", e.Schema, e.Table, e.AssetID, e.AssetVersionID, e.CandidateHash,
			e.DefinitionHash, e.InputHash, e.ModelID, e.AssetName,
		}, "|"))
	}
	targetExpectedParent := ""
	if prev, exists := prevAssets[target.ID]; exists {
		targetExpectedParent = prev.CurrentVersionID
	}
	pub := model.DuckLakePublication{
		ID: pubID, WorkspaceID: wsID, CatalogID: r.DuckLake.CatalogID(ws), Kind: "model",
		OwnerID: modelID, RunKey: runKey, BuildID: build.ID, ModelID: modelID, TargetAssetID: targetAssetID,
		Schema: "main", Table: target.Name, DefinitionHash: defHashGlobal, InputHash: inputHashGlobal,
		CandidateHash: candHashGlobal, ExpectedParentVersionID: targetExpectedParent,
		ExpectedParentAssetID: targetAssetID, BuildDurationMs: time.Since(start).Milliseconds(),
		Mode: "build", PrimaryKey: "", LogicalPeriod: r.LogicalPeriod, Entries: entries, PublishedVersionIDs: publishedVersionIDs,
		Status: "pending",
	}
	if _, err := r.Store.CreatePublication(ctx, pub); err != nil {
		if err == store.ErrConflict {
			return finishFailure("failed", "同 runKey 的发布记录已存在，请重试以复用或核对", logText, runDir)
		}
		return finishFailure("failed", "持久化发布记录失败: "+err.Error(), logText, runDir)
	}
	build.PublicationID = pubID
	build.Status = "built"
	build.Error = ""
	build.DurationMs = time.Since(start).Milliseconds()
	if err := r.Store.UpdateModelBuild(ctx, build); err != nil {
		return finishFailure("failed", "持久化构建产物失败: "+err.Error(), logText, runDir)
	}
	if r.BeforeCommitHook != nil {
		r.BeforeCommitHook("dbt_executing")
	}
	confirmed, err := r.DuckLake.PublishModelPublication(ctx, ws, pub, r.TestCrashPoint)
	if err != nil {
		if b, berr := r.Store.GetModelBuild(ctx, wsID, build.ID); berr == nil {
			return b, err
		}
		return build, err
	}
	if confirmed.Status != "confirmed" {
		return build, fmt.Errorf("模型发布未确认: %s", confirmed.Status)
	}
	_ = targetRowCount
	if b, berr := r.Store.GetModelBuild(ctx, wsID, build.ID); berr == nil {
		return b, nil
	}
	return build, nil
}
