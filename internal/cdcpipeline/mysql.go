package cdcpipeline

import (
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"net"
	"strconv"
	"strings"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	driver "github.com/go-sql-driver/mysql"

	"github.com/redSun64/agent-data-studio/internal/model"
)

type mysqlPosition struct {
	Type string `json:"type"`
	File string `json:"file"`
	Pos  uint32 `json:"pos"`
}

func encodeMySQLPos(file string, pos uint32) string {
	b, _ := json.Marshal(mysqlPosition{Type: "mysql", File: file, Pos: pos})
	return string(b)
}

func decodeMySQLPos(s string) (mysqlPosition, error) {
	var p mysqlPosition
	if strings.TrimSpace(s) == "" {
		return p, fmt.Errorf("MySQL CDC 起始位点为空")
	}
	if err := json.Unmarshal([]byte(s), &p); err != nil || p.File == "" {
		return p, fmt.Errorf("无法解析 MySQL CDC 位点: %s", s)
	}
	return p, nil
}

type mysqlConnector struct {
	conn     model.Connection
	job      model.CDCJob
	password string
	db       *sql.DB
}

func mysqlConnConfig(c model.Connection, password string) *driver.Config {
	cfg := driver.NewConfig()
	cfg.User = c.Username
	cfg.Passwd = password
	cfg.Net = "tcp"
	cfg.Addr = net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
	cfg.DBName = c.Database
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	cfg.Timeout = 10 * time.Second
	cfg.ReadTimeout = 0
	cfg.WriteTimeout = 0
	cfg.AllowNativePasswords = true
	cfg.Params = map[string]string{"charset": "utf8mb4"}
	return cfg
}

func (c *mysqlConnector) mysqlDSN() string {
	cfg := mysqlConnConfig(c.conn, c.password)
	return cfg.FormatDSN()
}

func newMySQLConnector(conn model.Connection, job model.CDCJob, password string) (Connector, error) {
	if err := validateSyncConnection(conn); err != nil {
		return nil, err
	}
	c := &mysqlConnector{conn: conn, job: job, password: password}
	db, err := sql.Open("mysql", c.mysqlDSN())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	c.db = db
	return c, nil
}

func (c *mysqlConnector) Close() error {
	if c.db != nil {
		return c.db.Close()
	}
	return nil
}

func (c *mysqlConnector) schemaName() string {
	if strings.TrimSpace(c.job.SourceSchema) != "" {
		return c.job.SourceSchema
	}
	return c.conn.Database
}

func (c *mysqlConnector) LoadSchema(ctx context.Context) ([]model.Column, []string, error) {
	schema := c.schemaName()
	rows, err := c.db.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE FROM information_schema.columns
		WHERE TABLE_SCHEMA=? AND TABLE_NAME=? ORDER BY ORDINAL_POSITION`, schema, c.job.SourceTable)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	cols := []model.Column{}
	for rows.Next() {
		var name, dataType, nullable string
		if err := rows.Scan(&name, &dataType, &nullable); err != nil {
			return nil, nil, err
		}
		cols = append(cols, model.Column{Name: name, Type: mysqlTypeToDuck(dataType), Nullable: strings.EqualFold(nullable, "YES")})
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if len(cols) == 0 {
		return nil, nil, fmt.Errorf("源表 %s.%s 不存在或没有可读列", schema, c.job.SourceTable)
	}
	pkRows, err := c.db.QueryContext(ctx, `SELECT COLUMN_NAME FROM information_schema.key_column_usage
		WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND CONSTRAINT_NAME='PRIMARY' ORDER BY ORDINAL_POSITION`, schema, c.job.SourceTable)
	if err != nil {
		return nil, nil, err
	}
	defer pkRows.Close()
	pks := []string{}
	for pkRows.Next() {
		var name string
		if err := pkRows.Scan(&name); err != nil {
			return nil, nil, err
		}
		pks = append(pks, name)
	}
	return cols, pks, pkRows.Err()
}

func mysqlTypeToDuck(dataType string) string {
	switch strings.ToLower(strings.TrimSpace(dataType)) {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint", "year":
		return "BIGINT"
	case "decimal", "numeric", "float", "double", "real":
		return "DOUBLE"
	case "bit":
		return "BIGINT"
	case "bool", "boolean":
		return "BOOLEAN"
	case "date":
		return "DATE"
	case "datetime", "timestamp":
		return "TIMESTAMP"
	default:
		return "VARCHAR"
	}
}

func quoteMySQLIdent(s string) string {
	return "`" + strings.ReplaceAll(s, "`", "``") + "`"
}

func (c *mysqlConnector) checkBinlogSettings(ctx context.Context) error {
	var format, rowImage string
	if err := c.db.QueryRowContext(ctx, `SELECT @@binlog_format`).Scan(&format); err != nil {
		return fmt.Errorf("无法读取 MySQL binlog_format: %w", err)
	}
	if !strings.EqualFold(format, "ROW") {
		return fmt.Errorf("MySQL CDC 需要 binlog_format=ROW，当前为 %s", format)
	}
	if err := c.db.QueryRowContext(ctx, `SELECT @@binlog_row_image`).Scan(&rowImage); err != nil {
		return fmt.Errorf("无法读取 MySQL binlog_row_image: %w", err)
	}
	if !strings.EqualFold(rowImage, "FULL") {
		return fmt.Errorf("MySQL CDC 当前要求 binlog_row_image=FULL，当前为 %s", rowImage)
	}
	return nil
}

func (c *mysqlConnector) Snapshot(ctx context.Context, columns []model.Column, emit func(rows []model.Row) error) (string, error) {
	if err := c.checkBinlogSettings(ctx); err != nil {
		return "", err
	}
	schema := c.schemaName()
	lockConn, err := c.db.Conn(ctx)
	if err != nil {
		return "", err
	}
	defer lockConn.Close()
	if _, err := lockConn.ExecContext(ctx, `FLUSH TABLES WITH READ LOCK`); err != nil {
		return "", fmt.Errorf("建立一致性快照失败（需要 RELOAD/REPLICATION 权限执行 FLUSH TABLES WITH READ LOCK）: %w", err)
	}
	locked := true
	defer func() {
		if locked {
			_, _ = lockConn.ExecContext(context.Background(), `UNLOCK TABLES`)
		}
	}()
	file, pos, err := queryMasterStatus(ctx, lockConn)
	if err != nil {
		return "", fmt.Errorf("读取 MySQL binlog 位点失败: %w", err)
	}
	snapConn, err := c.db.Conn(ctx)
	if err != nil {
		return "", err
	}
	defer snapConn.Close()
	if _, err := snapConn.ExecContext(ctx, `SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ`); err != nil {
		return "", err
	}
	if _, err := snapConn.ExecContext(ctx, `START TRANSACTION WITH CONSISTENT SNAPSHOT`); err != nil {
		return "", err
	}
	if _, err := lockConn.ExecContext(ctx, `UNLOCK TABLES`); err != nil {
		return "", err
	}
	locked = false
	defer snapConn.ExecContext(context.Background(), `ROLLBACK`)

	colNames := make([]string, len(columns))
	for i, col := range columns {
		colNames[i] = quoteMySQLIdent(col.Name)
	}
	query := fmt.Sprintf("SELECT %s FROM %s.%s", strings.Join(colNames, ", "), quoteMySQLIdent(schema), quoteMySQLIdent(c.job.SourceTable))
	rows, err := snapConn.QueryContext(ctx, query)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	const chunkSize = 2000
	chunk := make([]model.Row, 0, chunkSize)
	for rows.Next() {
		vals := make([]any, len(columns))
		ptrs := make([]any, len(columns))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return "", err
		}
		row := make(model.Row, len(columns))
		for i, col := range columns {
			row[col.Name] = normalizeMySQLValue(vals[i])
		}
		chunk = append(chunk, row)
		if len(chunk) >= chunkSize {
			if err := emit(chunk); err != nil {
				return "", err
			}
			chunk = make([]model.Row, 0, chunkSize)
		}
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if len(chunk) > 0 {
		if err := emit(chunk); err != nil {
			return "", err
		}
	}
	return encodeMySQLPos(file, pos), nil
}

func queryMasterStatus(ctx context.Context, conn *sql.Conn) (string, uint32, error) {
	var file string
	var pos uint64
	queries := []string{`SHOW MASTER STATUS`, `SHOW BINARY LOG STATUS`}
	var lastErr error
	for _, q := range queries {
		rows, err := conn.QueryContext(ctx, q)
		if err != nil {
			lastErr = err
			continue
		}
		cols, _ := rows.Columns()
		if rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			_ = rows.Scan(ptrs...)
			for i, name := range cols {
				switch strings.ToLower(name) {
				case "file":
					if b, ok := vals[i].([]byte); ok {
						file = string(b)
					} else if s, ok := vals[i].(string); ok {
						file = s
					}
				case "position":
					switch v := vals[i].(type) {
					case []byte:
						pos, _ = strconv.ParseUint(string(v), 10, 32)
					case string:
						pos, _ = strconv.ParseUint(v, 10, 32)
					case int64:
						pos = uint64(v)
					case uint64:
						pos = v
					case int:
						pos = uint64(v)
					default:
						pos, _ = strconv.ParseUint(fmt.Sprint(v), 10, 32)
					}
				}
			}
		}
		rows.Close()
		if file != "" {
			return file, uint32(pos), nil
		}
		lastErr = fmt.Errorf("SHOW MASTER STATUS 未返回 File/Position（需要开启 binlog）")
	}
	if lastErr != nil {
		return "", 0, lastErr
	}
	return "", 0, fmt.Errorf("无法读取 MySQL binlog 位点")
}

func normalizeMySQLValue(v any) any {
	switch x := v.(type) {
	case []byte:
		return string(x)
	default:
		return x
	}
}

func (c *mysqlConnector) Stream(ctx context.Context, fromPosition string, emit func(events []Event, endPosition string) error) error {
	if err := c.checkBinlogSettings(ctx); err != nil {
		return err
	}
	pos, err := decodeMySQLPos(fromPosition)
	if err != nil {
		return err
	}
	cfg := replication.BinlogSyncerConfig{
		ServerID:                mysqlServerID(c.job.ID),
		Flavor:                  "mysql",
		Host:                    c.conn.Host,
		Port:                    uint16(c.conn.Port),
		User:                    c.conn.Username,
		Password:                c.password,
		ParseTime:               true,
		TimestampStringLocation: time.UTC,
	}
	var version string
	_ = c.db.QueryRowContext(ctx, `SELECT VERSION()`).Scan(&version)
	if strings.Contains(strings.ToLower(version), "mariadb") {
		cfg.Flavor = "mariadb"
	}
	ssl := strings.ToLower(strings.TrimSpace(c.conn.SSLMode))
	if ssl == "require" || ssl == "verify-full" {
		cfg.TLSConfig = &tls.Config{ServerName: c.conn.Host, InsecureSkipVerify: ssl != "verify-full"}
	}
	syncer := replication.NewBinlogSyncer(cfg)
	defer syncer.Close()
	streamer, err := syncer.StartSync(gomysql.Position{Name: pos.File, Pos: pos.Pos})
	if err != nil {
		return fmt.Errorf("启动 MySQL binlog 同步失败: %w", err)
	}
	tableMaps := map[uint64]*replication.TableMapEvent{}
	currentFile := pos.File
	var txEvents []Event
	expectedCols := c.job.Columns
	schemaName := strings.ToLower(c.schemaName())
	tableName := strings.ToLower(c.job.SourceTable)

	emitTx := func(endPos uint32) error {
		if len(txEvents) == 0 {
			return nil
		}
		end := encodeMySQLPos(currentFile, endPos)
		batch := txEvents
		txEvents = nil
		return emit(batch, end)
	}

	for {
		ev, err := streamer.GetEvent(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if errors.Is(err, context.Canceled) {
				return ctx.Err()
			}
			return fmt.Errorf("读取 MySQL binlog 失败: %w", err)
		}
		if ev == nil || ev.Header == nil {
			continue
		}
		logPos := ev.Header.LogPos
		switch ev.Header.EventType {
		case replication.ROTATE_EVENT:
			if re, ok := ev.Event.(*replication.RotateEvent); ok {
				currentFile = string(re.NextLogName)
				logPos = uint32(re.Position)
			}
		case replication.TABLE_MAP_EVENT:
			if tm, ok := ev.Event.(*replication.TableMapEvent); ok {
				tableMaps[tm.TableID] = tm
			}
		case replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2, replication.MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1:
			if err := c.handleRowsEvent(ev, tableMaps, &txEvents, expectedCols, schemaName, tableName, false); err != nil {
				return err
			}
		case replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2, replication.MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1:
			if err := c.handleRowsEvent(ev, tableMaps, &txEvents, expectedCols, schemaName, tableName, true); err != nil {
				return err
			}
		case replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2, replication.MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1:
			if err := c.handleRowsEvent(ev, tableMaps, &txEvents, expectedCols, schemaName, tableName, false); err != nil {
				return err
			}
		case replication.XID_EVENT:
			if err := emitTx(logPos); err != nil {
				return err
			}
		case replication.QUERY_EVENT:
			qe, ok := ev.Event.(*replication.QueryEvent)
			if !ok {
				continue
			}
			q := strings.TrimSpace(strings.ToUpper(string(qe.Query)))
			switch {
			case q == "BEGIN":
			case q == "COMMIT":
				if err := emitTx(logPos); err != nil {
					return err
				}
			case q == "ROLLBACK" || strings.HasPrefix(q, "SAVEPOINT") || q == "RELEASE SAVEPOINT":
				txEvents = nil
			default:
				if isDDLQuery(q) {
					return fmt.Errorf("检测到源端 DDL/Schema 变更（%s），CDC 流已暂停，请重新加载表结构后恢复", firstLine(string(qe.Query)))
				}
			}
		}
	}
}

func isDDLQuery(upper string) bool {
	for _, kw := range []string{"CREATE ", "ALTER ", "DROP ", "RENAME ", "TRUNCATE "} {
		if strings.HasPrefix(upper, kw) || strings.Contains(upper, " "+kw) {
			return true
		}
	}
	return false
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexAny(s, "\r\n"); i >= 0 {
		s = s[:i]
	}
	if len(s) > 80 {
		s = s[:80]
	}
	return s
}

func (c *mysqlConnector) handleRowsEvent(ev *replication.BinlogEvent, tableMaps map[uint64]*replication.TableMapEvent, out *[]Event, expectedCols []model.Column, schemaName, tableName string, isUpdate bool) error {
	re, ok := ev.Event.(*replication.RowsEvent)
	if !ok {
		return nil
	}
	tm, ok := tableMaps[re.TableID]
	if !ok {
		return nil
	}
	if strings.ToLower(string(tm.Schema)) != schemaName || strings.ToLower(string(tm.Table)) != tableName {
		return nil
	}
	var colNames []string
	if len(tm.ColumnName) == 0 {
		colNames = make([]string, len(expectedCols))
		for i, col := range expectedCols {
			colNames[i] = col.Name
		}
	} else {
		colNames = make([]string, len(tm.ColumnName))
		for i, n := range tm.ColumnName {
			colNames[i] = string(n)
		}
		if len(expectedCols) > 0 && !sameColumnSet(colNames, expectedCols) {
			return fmt.Errorf("检测到源表 %s.%s 列变化，CDC 流已暂停，请重新加载表结构后恢复", schemaName, tableName)
		}
	}
	makeRow := func(vals []any) model.Row {
		row := make(model.Row, len(colNames))
		for i, name := range colNames {
			if i < len(vals) {
				row[name] = normalizeMySQLValue(vals[i])
			} else {
				row[name] = nil
			}
		}
		return row
	}
	extractPK := func(row model.Row) (map[string]any, error) {
		pk := make(map[string]any, len(c.job.PrimaryKeys))
		for _, key := range c.job.PrimaryKeys {
			v, ok := lookupFold(row, key)
			if !ok || v == nil {
				return nil, fmt.Errorf("CDC 事件缺少主键列 %s", key)
			}
			pk[key] = v
		}
		return pk, nil
	}
	if isUpdate {
		for i := 0; i+1 < len(re.Rows); i += 2 {
			before := makeRow(re.Rows[i])
			after := makeRow(re.Rows[i+1])
			pk, err := extractPK(before)
			if err != nil {
				pk, err = extractPK(after)
			}
			if err != nil {
				return err
			}
			*out = append(*out, Event{Op: OpUpdate, PK: pk, Row: after})
		}
		return nil
	}
	for _, vals := range re.Rows {
		row := makeRow(vals)
		pk, err := extractPK(row)
		if err != nil {
			return err
		}
		op := OpInsert
		switch ev.Header.EventType {
		case replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2, replication.MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1:
			op = OpDelete
		}
		*out = append(*out, Event{Op: op, PK: pk, Row: row})
	}
	return nil
}

func sameColumnSet(names []string, cols []model.Column) bool {
	if len(names) != len(cols) {
		return false
	}
	for i := range names {
		if !strings.EqualFold(names[i], cols[i].Name) {
			return false
		}
	}
	return true
}

func mysqlServerID(jobID string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(jobID))
	return 1000000 + (h.Sum32() % 1000000000)
}
