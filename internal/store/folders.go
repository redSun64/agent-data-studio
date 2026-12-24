package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func (s *Store) loadWorkspaceTx(ctx context.Context, tx *sql.Tx, wsID string) (model.Workspace, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+workspaceCols+` FROM workspaces WHERE id=?`, wsID)
	w, err := scanWorkspace(row)
	if errors.Is(err, sql.ErrNoRows) {
		return w, ErrNotFound
	}
	return w, err
}

func (s *Store) folderExistsTx(ctx context.Context, tx *sql.Tx, wsID, folder string) (bool, error) {
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM assets WHERE workspace_id=? AND folder=?) + (SELECT COUNT(*) FROM models WHERE workspace_id=? AND folder=?)`,
		wsID, folder, wsID, folder).Scan(&n); err != nil {
		return false, err
	}
	return n > 0, nil
}

// RenameAssetFolder renames a workspace folder across the workspace folder
// catalog as well as all assets and SQL models inside it. It deliberately does
// not touch model revision/status because moving a model between folders is a
// metadata-only change.
func (s *Store) RenameAssetFolder(ctx context.Context, wsID, from, to string) (model.Workspace, error) {
	if from == "" || to == "" {
		return model.Workspace{}, fmt.Errorf("目录名称不能为空")
	}
	if from == to {
		return s.GetWorkspace(ctx, wsID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Workspace{}, err
	}
	defer tx.Rollback()
	w, err := s.loadWorkspaceTx(ctx, tx, wsID)
	if err != nil {
		return w, err
	}
	for _, f := range w.AssetFolders {
		if f == to {
			return w, ErrConflict
		}
	}
	hasTarget, err := s.folderExistsTx(ctx, tx, wsID, to)
	if err != nil {
		return w, err
	}
	if hasTarget {
		return w, ErrConflict
	}
	sourceFound := false
	for _, f := range w.AssetFolders {
		if f == from {
			sourceFound = true
			break
		}
	}
	if !sourceFound {
		sourceFound, err = s.folderExistsTx(ctx, tx, wsID, from)
		if err != nil {
			return w, err
		}
	}
	if !sourceFound {
		return w, ErrNotFound
	}
	nextFolders := make([]string, 0, len(w.AssetFolders)+1)
	replaced := false
	for _, f := range w.AssetFolders {
		if f == from {
			nextFolders = append(nextFolders, to)
			replaced = true
			continue
		}
		if f != to {
			nextFolders = append(nextFolders, f)
		}
	}
	if !replaced {
		nextFolders = append(nextFolders, to)
	}
	now := model.NowISO()
	foldersJSON, _ := json.Marshal(nextFolders)
	if _, err := tx.ExecContext(ctx, `UPDATE workspaces SET asset_folders_json=?, updated_at=? WHERE id=?`, string(foldersJSON), now, wsID); err != nil {
		return w, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE assets SET folder=?, updated_at=? WHERE workspace_id=? AND folder=?`, to, now, wsID, from); err != nil {
		return w, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE models SET folder=?, updated_at=? WHERE workspace_id=? AND folder=?`, to, now, wsID, from); err != nil {
		return w, err
	}
	if err := tx.Commit(); err != nil {
		return w, err
	}
	w.AssetFolders = nextFolders
	w.UpdatedAt = now
	return w, nil
}

// DeleteAssetFolder removes a workspace folder and moves its assets/models back
// to the built-in ungrouped bucket.
func (s *Store) DeleteAssetFolder(ctx context.Context, wsID, name string) (model.Workspace, error) {
	if name == "" {
		return model.Workspace{}, fmt.Errorf("目录名称不能为空")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.Workspace{}, err
	}
	defer tx.Rollback()
	w, err := s.loadWorkspaceTx(ctx, tx, wsID)
	if err != nil {
		return w, err
	}
	nextFolders := make([]string, 0, len(w.AssetFolders))
	for _, f := range w.AssetFolders {
		if f != name {
			nextFolders = append(nextFolders, f)
		}
	}
	now := model.NowISO()
	foldersJSON, _ := json.Marshal(nextFolders)
	if _, err := tx.ExecContext(ctx, `UPDATE workspaces SET asset_folders_json=?, updated_at=? WHERE id=?`, string(foldersJSON), now, wsID); err != nil {
		return w, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE assets SET folder='', updated_at=? WHERE workspace_id=? AND folder=?`, now, wsID, name); err != nil {
		return w, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE models SET folder='', updated_at=? WHERE workspace_id=? AND folder=?`, now, wsID, name); err != nil {
		return w, err
	}
	if err := tx.Commit(); err != nil {
		return w, err
	}
	w.AssetFolders = nextFolders
	w.UpdatedAt = now
	return w, nil
}
