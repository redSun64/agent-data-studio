package direct

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/model"
	"github.com/redSun64/agent-data-studio/internal/syncfilter"
)

func quoteSourceIdent(family, ident string) string {
	switch family {
	case model.FamilyMySQL:
		return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
	case model.FamilySQLServer:
		return "[" + strings.ReplaceAll(ident, "]", "]]") + "]"
	default:
		return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
	}
}

type PreviewFilterResult struct {
	Columns   []model.Column `json:"columns"`
	Rows      []model.Row    `json:"rows"`
	MaskedSQL string         `json:"maskedSql"`
	RowCount  int            `json:"rowCount"`
	Limit     int            `json:"limit"`
	ElapsedMs int64          `json:"elapsedMs"`
}

// PreviewFilteredTable executes a bounded read-only parameterized preview query
// against an external source table using the compiled sync filter AST.
func PreviewFilteredTable(
	ctx context.Context,
	c model.Connection,
	dataDir string,
	schema, table string,
	cols []model.Column,
	rule *model.SyncFilterRule,
	rc model.RunContext,
	limit int,
) (PreviewFilterResult, error) {
	return PreviewFilteredTableWithWatermark(ctx, c, dataDir, schema, table, cols, rule, rc, "", "", limit)
}

// PreviewFilteredTableWithWatermark executes a bounded read-only parameterized
// preview query matching exact runtime predicate semantics:
//   (user filter) AND (cursor >= watermark)
func PreviewFilteredTableWithWatermark(
	ctx context.Context,
	c model.Connection,
	dataDir string,
	schema, table string,
	cols []model.Column,
	rule *model.SyncFilterRule,
	rc model.RunContext,
	cursorField, watermark string,
	limit int,
) (PreviewFilterResult, error) {
	if limit <= 0 || limit > 50 {
		limit = 20
	}
	password, err := ResolveConnectionPassword(c, dataDir, "")
	if err != nil {
		return PreviewFilterResult{}, err
	}
	db, family, err := openDB(ctx, c, password)
	if err != nil {
		return PreviewFilterResult{}, err
	}
	defer db.Close()

	var compiled *model.CompiledSyncFilter
	if rule != nil {
		compiled, err = syncfilter.CompileNative(rule, cols, family, rc)
		if err != nil {
			return PreviewFilterResult{}, err
		}
	}

	qTable := quoteSourceIdent(family, schema) + "." + quoteSourceIdent(family, table)
	var whereParts []string
	var maskedParts []string
	var args []any
	if compiled != nil && compiled.SQL != "" {
		whereParts = append(whereParts, "("+compiled.SQL+")")
		maskedParts = append(maskedParts, "("+compiled.MaskedSQL+")")
		args = append(args, compiled.Args...)
	}
	if strings.TrimSpace(cursorField) != "" && strings.TrimSpace(watermark) != "" {
		qCur := quoteSourceIdent(family, strings.TrimSpace(cursorField))
		idx := len(args) + 1
		ph := fmt.Sprintf("$%d", idx)
		if family == model.FamilyMySQL {
			ph = "?"
		} else if family == model.FamilySQLServer {
			ph = fmt.Sprintf("@p%d", idx)
		}
		whereParts = append(whereParts, "("+qCur+" >= "+ph+")")
		maskedParts = append(maskedParts, "("+qCur+" >= :ads_watermark)")
		args = append(args, strings.TrimSpace(watermark))
	}
	whereSQL := ""
	maskedWhere := ""
	if len(whereParts) > 0 {
		whereSQL = " WHERE " + strings.Join(whereParts, " AND ")
		maskedWhere = " WHERE " + strings.Join(maskedParts, " AND ")
	}
	var sqlText, maskedSQL string
	if family == model.FamilySQLServer {
		sqlText = fmt.Sprintf("SELECT TOP %d * FROM %s%s", limit, qTable, whereSQL)
		maskedSQL = fmt.Sprintf("SELECT TOP %d * FROM %s%s", limit, qTable, maskedWhere)
	} else {
		sqlText = fmt.Sprintf("SELECT * FROM %s%s LIMIT %d", qTable, whereSQL, limit)
		maskedSQL = fmt.Sprintf("SELECT * FROM %s%s LIMIT %d", qTable, maskedWhere, limit)
	}

	start := time.Now()
	qCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	var res engine.QueryResult
	switch family {
	case model.FamilyPostgreSQL, model.FamilyMySQL:
		tx, terr := db.BeginTx(qCtx, nil)
		if terr != nil {
			return PreviewFilterResult{}, terr
		}
		defer tx.Rollback()
		if family == model.FamilyPostgreSQL {
			if _, terr := tx.ExecContext(qCtx, "SET TRANSACTION READ ONLY"); terr != nil {
				return PreviewFilterResult{}, terr
			}
		} else {
			if _, terr := tx.ExecContext(qCtx, "SET TRANSACTION READ ONLY"); terr != nil {
				// Older MySQL/MariaDB setups may already be inside a tx; fall back gracefully after checking.
			}
		}
		res, err = queryRows(qCtx, tx, sqlText, args, limit)
	default:
		res, err = queryRows(qCtx, db, sqlText, args, limit)
	}
	if err != nil {
		return PreviewFilterResult{}, fmt.Errorf("预览查询失败: %w", err)
	}
	return PreviewFilterResult{
		Columns:   res.Columns,
		Rows:      res.Rows,
		MaskedSQL: maskedSQL,
		RowCount:  len(res.Rows),
		Limit:     limit,
		ElapsedMs: time.Since(start).Milliseconds(),
	}, nil
}
