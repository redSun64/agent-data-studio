package api

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/redSun64/agent-data-studio/internal/importer"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/store"
)

func (s *Server) uploadFileFromRequest(w http.ResponseWriter, r *http.Request) (string, []byte, error) {
	maxBytes := s.cfg.MaxUploadMB << 20
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes+2<<20)
	if err := r.ParseMultipartForm(maxBytes + 1<<20); err != nil {
		return "", nil, fmt.Errorf("读取上传内容失败: %w", err)
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		return "", nil, fmt.Errorf("缺少上传文件字段 file")
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return "", nil, fmt.Errorf("读取上传文件失败: %w", err)
	}
	if int64(len(data)) > maxBytes {
		return "", nil, fmt.Errorf("文件超过 %d MB 上限", s.cfg.MaxUploadMB)
	}
	if len(data) == 0 {
		return "", nil, fmt.Errorf("文件为空")
	}
	return header.Filename, data, nil
}

func (s *Server) handleImportPreview(w http.ResponseWriter, r *http.Request) {
	fileName, data, err := s.uploadFileFromRequest(w, r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_upload", err.Error())
		return
	}
	sheets, err := importer.ParseFile(fileName, data)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "parse_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"fileName": fileName,
		"sheets":   importer.Preview(sheets),
	})
}

type importResponse struct {
	Asset   model.Asset        `json:"asset"`
	Version model.AssetVersion `json:"version"`
}

func (s *Server) handleImport(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	fileName, data, err := s.uploadFileFromRequest(w, r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_upload", err.Error())
		return
	}
	sheetName := strings.TrimSpace(r.FormValue("sheet"))
	tableName := strings.TrimSpace(r.FormValue("table"))
	mode := strings.ToLower(strings.TrimSpace(r.FormValue("mode")))
	if mode == "" {
		mode = "new"
	}
	description := strings.TrimSpace(r.FormValue("description"))
	columnsJSON := r.FormValue("columns")

	if !importer.ValidIdent(tableName) {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "表名需以字母或下划线开头，仅包含字母、数字、下划线")
		return
	}
	if mode != "new" && mode != "append" && mode != "replace" {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "写入方式必须是 new、append 或 replace")
		return
	}
	sheets, err := importer.ParseFile(fileName, data)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "parse_error", err.Error())
		return
	}
	sheet, err := importer.FindSheet(sheets, sheetName)
	if err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	if len(sheet.Rows) == 0 {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", "工作表没有数据行")
		return
	}
	columns, err := importer.ColumnsFromJSON(columnsJSON)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_columns", err.Error())
		return
	}
	if columns == nil {
		columns = make([]model.Column, len(sheet.Header))
		for i, h := range sheet.Header {
			columns[i] = importer.InferColumn(h, sheet.Rows, i)
		}
	}
	if err := importer.ValidateColumns(sheet.Header, columns, sheet.Rows); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "validation_error", err.Error())
		return
	}
	rows, err := importer.ConvertRows(sheet.Rows, columns)
	if err != nil {
		status := http.StatusUnprocessableEntity
		writeError(w, status, "conversion_error", err.Error())
		return
	}

	s.importMu.Lock()
	defer s.importMu.Unlock()

	ctx := r.Context()
	start := time.Now()
	startedAt := model.NowISO()
	run, _ := s.store.CreateRun(ctx, model.Run{
		WorkspaceID: ws.ID, TargetType: "import", TargetID: tableName, TargetName: tableName, Trigger: "manual",
		BizDate: time.Now().UTC().Format("2006-01-02"), Status: "running", StartedAt: startedAt,
	})
	finishRun := func(status string, rowsRead, rowsWritten int64, errMsg, logExcerpt string) {
		if run.ID == "" {
			return
		}
		run.Status, run.RowsRead, run.RowsWritten, run.Error = status, rowsRead, rowsWritten, errMsg
		run.DurationMs = time.Since(start).Milliseconds()
		run.LogExcerpt = logExcerpt
		_ = s.store.FinishRun(ctx, run)
		if status == "failed" {
			s.audit(ws.ID, "admin", "error", principalFrom(r).Actor, "import_failed", tableName, time.Since(start).Milliseconds(), errMsg)
		}
	}

	existing, findErr := s.store.FindAssetByName(ctx, ws.ID, "main", tableName)
	exists := findErr == nil
	if findErr != nil && !errors.Is(findErr, store.ErrNotFound) {
		finishRun("failed", 0, 0, findErr.Error(), "lookup asset failed")
		writeError(w, http.StatusInternalServerError, "internal_error", findErr.Error())
		return
	}
	if mode == "new" && exists {
		msg := "表名已占用，请更换表名或选择 append/replace"
		finishRun("failed", int64(len(rows)), 0, msg, msg)
		writeError(w, http.StatusConflict, "conflict", msg)
		return
	}
	if mode != "new" && !exists {
		msg := "目标表不存在，无法追加或覆盖"
		finishRun("failed", int64(len(rows)), 0, msg, msg)
		writeError(w, http.StatusNotFound, "asset_not_found", msg)
		return
	}
	if exists && existing.Origin != "file" {
		msg := "仅可对文件导入表执行追加或覆盖"
		finishRun("failed", int64(len(rows)), 0, msg, msg)
		writeError(w, http.StatusConflict, "conflict", msg)
		return
	}
	if mode == "append" && exists {
		if len(existing.Columns) != len(columns) {
			msg := "追加时字段数量需要与已有表一致"
			finishRun("failed", int64(len(rows)), 0, msg, msg)
			writeError(w, http.StatusUnprocessableEntity, "schema_mismatch", msg)
			return
		}
		for i := range columns {
			a := existing.Columns[i]
			b := columns[i]
			if a.Name != b.Name || strings.ToUpper(a.Type) != strings.ToUpper(b.Type) {
				msg := fmt.Sprintf("追加时字段 %s(%s) 与已有字段 %s(%s) 不一致", b.Name, b.Type, a.Name, a.Type)
				finishRun("failed", int64(len(rows)), 0, msg, msg)
				writeError(w, http.StatusUnprocessableEntity, "schema_mismatch", msg)
				return
			}
		}
		columns = existing.Columns
	}

	assetID := ""
	versionNum := 1
	if exists {
		assetID = existing.ID
		versionNum = existing.CurrentVersion + 1
	} else {
		assetID = store.NewID("asset")
	}
	versionDir := filepath.Join(s.cfg.DataDir, "workspaces", ws.ID, "assets", assetID, fmt.Sprintf("v%d", versionNum))
	targetPath := filepath.Join(versionDir, "data.parquet")
	if err := os.MkdirAll(versionDir, 0o755); err != nil {
		finishRun("failed", 0, 0, err.Error(), "create version dir failed")
		writeError(w, http.StatusInternalServerError, "storage_error", err.Error())
		return
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.RemoveAll(versionDir)
		}
	}()

	var sizeBytes int64
	var totalRows int64
	var version model.AssetVersion
	if mode == "append" {
		newPart := filepath.Join(versionDir, "incoming.parquet")
		if _, err := s.engine.WriteParquet(ctx, newPart, tableName, columns, rows); err != nil {
			finishRun("failed", 0, 0, err.Error(), "write incoming parquet failed")
			writeError(w, http.StatusInternalServerError, "storage_error", "写入 Parquet 失败: "+err.Error())
			return
		}
		oldVer, err := s.store.GetAssetVersion(ctx, existing.CurrentVersionID)
		if err != nil {
			finishRun("failed", 0, 0, err.Error(), "read current version failed")
			writeError(w, http.StatusInternalServerError, "storage_error", err.Error())
			return
		}
		sizeBytes, err = s.engine.CombineParquet(ctx, oldVer.StoragePath, newPart, targetPath)
		_ = os.Remove(newPart)
		if err != nil {
			finishRun("failed", 0, 0, err.Error(), "merge parquet failed")
			writeError(w, http.StatusInternalServerError, "storage_error", "合并 Parquet 失败: "+err.Error())
			return
		}
		totalRows = existing.RowCount + int64(len(rows))
		version = model.AssetVersion{WorkspaceID: ws.ID, Version: versionNum, StoragePath: targetPath, RowCount: totalRows, SizeBytes: sizeBytes, Columns: columns}
	} else {
		sizeBytes, err = s.engine.WriteParquet(ctx, targetPath, tableName, columns, rows)
		if err != nil {
			finishRun("failed", 0, 0, err.Error(), "write parquet failed")
			writeError(w, http.StatusInternalServerError, "storage_error", "写入 Parquet 失败: "+err.Error())
			return
		}
		totalRows = int64(len(rows))
		version = model.AssetVersion{WorkspaceID: ws.ID, Version: versionNum, StoragePath: targetPath, RowCount: totalRows, SizeBytes: sizeBytes, Columns: columns}
	}
	_, sample, err := s.engine.ReadSample(ctx, targetPath, 100)
	if err != nil {
		finishRun("failed", 0, 0, err.Error(), "read sample failed")
		writeError(w, http.StatusInternalServerError, "storage_error", "读取样本失败: "+err.Error())
		return
	}
	version.SampleRows = sample

	var savedAsset model.Asset
	if mode == "new" {
		assetDesc := description
		if assetDesc == "" {
			assetDesc = fmt.Sprintf("文件 %s 导入（工作表 %s）", fileName, sheet.Name)
		}
		savedAsset, err = s.store.CreateAssetWithVersion(ctx, model.Asset{
			ID: assetID, WorkspaceID: ws.ID, Name: tableName, Schema: "main", ConnectionID: model.LocalConnectionID,
			StorageEngine: "duckdb", Dialect: "duckdb", Origin: "file", Description: assetDesc,
		}, version)
		if err != nil {
			msg := err.Error()
			if errors.Is(err, store.ErrConflict) {
				msg = "表名已占用"
				finishRun("failed", int64(len(rows)), 0, msg, msg)
				writeError(w, http.StatusConflict, "conflict", msg)
			} else {
				finishRun("failed", int64(len(rows)), 0, msg, msg)
				writeError(w, http.StatusInternalServerError, "storage_error", msg)
			}
			return
		}
	} else {
		var descPtr, folderPtr *string
		if description != "" && description != existing.Description {
			descPtr = &description
		}
		savedVersion, err := s.store.AddAssetVersion(ctx, assetID, version, descPtr, folderPtr)
		if err != nil {
			finishRun("failed", int64(len(rows)), 0, err.Error(), "commit asset version failed")
			writeError(w, http.StatusInternalServerError, "storage_error", err.Error())
			return
		}
		version = savedVersion
		savedAsset, err = s.store.GetAsset(ctx, ws.ID, assetID)
		if err != nil {
			finishRun("failed", int64(len(rows)), int64(len(rows)), err.Error(), "reload asset failed")
			writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
			return
		}
	}
	version.StoragePath = targetPath
	cleanup = false
	logExcerpt := fmt.Sprintf("[INFO] import file=%s sheet=%s table=%s mode=%s rows=%d version=v%d\n[INFO] parquet=%s size=%d bytes\n[INFO] committed and published current pointer",
		fileName, sheet.Name, tableName, mode, len(rows), version.Version, targetPath, sizeBytes)
	finishRun("success", int64(len(rows)), int64(len(rows)), "", logExcerpt)
	s.audit(ws.ID, "admin", "info", principalFrom(r).Actor, "import_file", tableName, time.Since(start).Milliseconds(),
		fmt.Sprintf("导入 %d 行到 %s（%s，v%d）", len(rows), tableName, mode, version.Version))
	s.hub.Publish(ws.ID, "import", map[string]any{"assetId": savedAsset.ID, "name": savedAsset.Name, "version": version.Version, "rows": len(rows)})
	writeJSON(w, http.StatusCreated, importResponse{Asset: savedAsset, Version: version})
}

// ---------- asset handlers ----------

func (s *Server) handleListAssets(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	assets, err := s.store.ListAssets(r.Context(), ws.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"assets": assets})
}

func (s *Server) handleGetAsset(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	asset, err := s.store.GetAsset(r.Context(), ws.ID, chi.URLParam(r, "assetId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "资产不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, asset)
}

func (s *Server) handlePatchAsset(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	asset, err := s.store.GetAsset(r.Context(), ws.ID, chi.URLParam(r, "assetId"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "资产不存在")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	var req struct {
		Description *string `json:"description"`
		Folder      *string `json:"folder"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", "请求 JSON 非法: "+err.Error())
		return
	}
	desc, folder := asset.Description, asset.Folder
	if req.Description != nil {
		desc = *req.Description
	}
	if req.Folder != nil {
		folder = *req.Folder
	}
	if err := s.store.UpdateAssetMeta(r.Context(), ws.ID, asset.ID, desc, folder); err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	asset.Description, asset.Folder = desc, folder
	writeJSON(w, http.StatusOK, asset)
}

func (s *Server) handleListAssetVersions(w http.ResponseWriter, r *http.Request) {
	ws := workspaceFrom(r)
	assetID := chi.URLParam(r, "assetId")
	versions, err := s.store.ListAssetVersions(r.Context(), ws.ID, assetID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "internal_error", err.Error())
		return
	}
	for i := range versions {
		versions[i].StoragePath = ""
	}
	writeJSON(w, http.StatusOK, map[string]any{"versions": versions})
}
