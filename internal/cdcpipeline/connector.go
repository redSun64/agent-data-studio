package cdcpipeline

import (
	"context"
	"fmt"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/direct"
	"github.com/redSun64/agent-data-studio/internal/model"
)

// Connector is a source-side CDC adapter. LoadSchema returns the current table
// schema and primary key columns. Snapshot emits the initial consistent rows
// and returns the source position from which incremental streaming resumes.
// Stream blocks until the context is cancelled or a source error occurs,
// emitting complete transactions with their ending source position.
type Connector interface {
	LoadSchema(ctx context.Context) ([]model.Column, []string, error)
	Snapshot(ctx context.Context, columns []model.Column, emit func(rows []model.Row) error) (string, error)
	Stream(ctx context.Context, fromPosition string, emit func(events []Event, endPosition string) error) error
	Close() error
}

func NewConnector(dataDir string, conn model.Connection, job model.CDCJob) (Connector, error) {
	password, err := direct.ResolveConnectionPassword(conn, dataDir, "")
	if err != nil {
		return nil, err
	}
	family := model.FamilyOfConnection(conn)
	switch family {
	case model.FamilyMySQL:
		return newMySQLConnector(conn, job, password)
	case model.FamilyPostgreSQL:
		return newPostgresConnector(conn, job, password)
	default:
		return nil, fmt.Errorf("CDC 当前仅支持 MySQL/MariaDB 与 PostgreSQL/Kingbase 兼容模式，收到 %s", conn.Kind)
	}
}

func validateSyncConnection(conn model.Connection) error {
	if conn.Purpose != "sync" || !conn.AllowSync || conn.AllowDirectQuery {
		return fmt.Errorf("连接 %s 不是同步入仓用途，不能用于 CDC 采集", conn.Name)
	}
	if strings.TrimSpace(conn.Host) == "" || conn.Port <= 0 {
		return fmt.Errorf("连接 %s 缺少主机或端口", conn.Name)
	}
	return nil
}
