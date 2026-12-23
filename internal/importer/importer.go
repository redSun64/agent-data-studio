package importer

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/xuri/excelize/v2"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const (
	MaxRows    = 100000
	MaxColumns = 200
	PreviewRows = 100
)

type Sheet struct {
	Name   string
	Header []string
	Rows   [][]string // data rows (header excluded)
}

type PreviewSheet struct {
	Name        string       `json:"name"`
	Headers     []string     `json:"headers"`
	Columns     []model.Column `json:"columns"`
	Rows        []model.Row  `json:"rows"`
	RowCount    int          `json:"rowCount"`
	ColumnCount int          `json:"columnCount"`
}

func ParseFile(fileName string, data []byte) ([]Sheet, error) {
	ext := strings.ToLower(filepath.Ext(fileName))
	switch ext {
	case ".csv":
		sh, err := parseCSV(fileName, data)
		if err != nil {
			return nil, err
		}
		return []Sheet{sh}, nil
	case ".xlsx":
		return parseXLSX(data)
	default:
		return nil, fmt.Errorf("仅支持 CSV 或 XLSX 文件")
	}
}

func parseCSV(name string, data []byte) (Sheet, error) {
	data = bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF})
	r := csv.NewReader(bytes.NewReader(data))
	r.FieldsPerRecord = -1
	r.LazyQuotes = false
	r.TrimLeadingSpace = false
	var records [][]string
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return Sheet{}, fmt.Errorf("CSV 解析失败: %w", err)
		}
		if blankRow(rec) {
			continue
		}
		records = append(records, rec)
	}
	if len(records) == 0 {
		return Sheet{}, fmt.Errorf("文件为空")
	}
	header := normalizeHeader(records[0])
	rows := records[1:]
	if len(rows) > MaxRows {
		return Sheet{}, fmt.Errorf("最多导入 %d 行数据", MaxRows)
	}
	if len(header) > MaxColumns {
		return Sheet{}, fmt.Errorf("最多支持 %d 列", MaxColumns)
	}
	return Sheet{Name: strings.TrimSuffix(name, filepath.Ext(name)), Header: header, Rows: rows}, nil
}

func parseXLSX(data []byte) ([]Sheet, error) {
	f, err := excelize.OpenReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("XLSX 解析失败: %w", err)
	}
	defer f.Close()
	names := f.GetSheetList()
	if len(names) == 0 {
		return nil, fmt.Errorf("工作簿没有工作表")
	}
	sheets := make([]Sheet, 0, len(names))
	for _, name := range names {
		all, err := f.GetRows(name)
		if err != nil {
			return nil, fmt.Errorf("读取工作表 %s 失败: %w", name, err)
		}
		var records [][]string
		for _, rec := range all {
			if blankRow(rec) {
				continue
			}
			records = append(records, rec)
		}
		if len(records) == 0 {
			sheets = append(sheets, Sheet{Name: name, Header: []string{}})
			continue
		}
		header := normalizeHeader(records[0])
		rows := records[1:]
		if len(rows) > MaxRows {
			return nil, fmt.Errorf("工作表 %s 超过 %d 行限制", name, MaxRows)
		}
		if len(header) > MaxColumns {
			return nil, fmt.Errorf("工作表 %s 超过 %d 列限制", name, MaxColumns)
		}
		sheets = append(sheets, Sheet{Name: name, Header: header, Rows: rows})
	}
	return sheets, nil
}

func blankRow(rec []string) bool {
	for _, c := range rec {
		if strings.TrimSpace(c) != "" {
			return false
		}
	}
	return true
}

func normalizeHeader(rec []string) []string {
	// Trim trailing completely empty header cells, then fill internal blanks.
	end := len(rec)
	for end > 0 && strings.TrimSpace(rec[end-1]) == "" {
		end--
	}
	out := make([]string, end)
	for i := 0; i < end; i++ {
		h := strings.TrimSpace(rec[i])
		if h == "" {
			h = fmt.Sprintf("col_%d", i+1)
		}
		out[i] = h
	}
	return out
}

func FindSheet(sheets []Sheet, name string) (Sheet, error) {
	if name != "" {
		for _, s := range sheets {
			if s.Name == name {
				return s, nil
			}
		}
		return Sheet{}, fmt.Errorf("找不到工作表 %s", name)
	}
	if len(sheets) == 0 {
		return Sheet{}, fmt.Errorf("工作簿没有工作表")
	}
	return sheets[0], nil
}

var (
	intRE       = regexp.MustCompile(`^-?(0|[1-9]\d*)$`)
	numRE       = regexp.MustCompile(`^-?(0|[1-9]\d*)(\.\d+)?$`)
	dateRE      = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)
	identRE     = regexp.MustCompile(`^[\p{L}_][\p{L}\p{N}_]*$`)
	boolRE      = regexp.MustCompile(`^(?i)(true|false|0|1)$`)
)

var timestampLayouts = []string{
	time.RFC3339Nano,
	"2006-01-02 15:04:05.999999999",
	"2006-01-02 15:04:05",
	"2006-01-02T15:04:05",
	"2006-01-02T15:04:05.999999999",
	"2006-01-02 15:04",
}

func ValidIdent(s string) bool {
	if s == "" || len([]rune(s)) > 64 {
		return false
	}
	if !identRE.MatchString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func InferColumn(name string, rows [][]string, idx int) model.Column {
	var values []string
	for _, row := range rows {
		if idx >= len(row) {
			continue
		}
		v := strings.TrimSpace(row[idx])
		if v != "" {
			values = append(values, v)
		}
		if len(values) >= 2000 {
			break
		}
	}
	colType := "VARCHAR"
	if len(values) > 0 {
		allInt, allNum, allBool, allDate, allTS := true, true, true, true, true
		for _, v := range values {
			if !intRE.MatchString(v) {
				allInt = false
			}
			if !numRE.MatchString(v) {
				allNum = false
			}
			if !boolRE.MatchString(v) {
				allBool = false
			}
			if !dateRE.MatchString(v) {
				allDate = false
			} else if _, err := time.Parse("2006-01-02", v); err != nil {
				allDate = false
			}
			if !looksTimestamp(v) {
				allTS = false
			}
		}
		switch {
		case allInt:
			colType = "BIGINT"
		case allNum:
			colType = "DOUBLE"
		case allBool:
			colType = "BOOLEAN"
		case allDate:
			colType = "DATE"
		case allTS:
			colType = "TIMESTAMP"
		}
	}
	return model.Column{Name: name, Type: colType, Nullable: true}
}

func looksTimestamp(v string) bool {
	if strings.ContainsAny(v, "T:") {
		for _, layout := range timestampLayouts {
			if _, err := time.Parse(layout, v); err == nil {
				return true
			}
		}
	}
	return false
}

func Preview(sheets []Sheet) []PreviewSheet {
	out := make([]PreviewSheet, 0, len(sheets))
	for _, sh := range sheets {
		cols := make([]model.Column, len(sh.Header))
		for i, h := range sh.Header {
			cols[i] = InferColumn(h, sh.Rows, i)
		}
		rows, err := ConvertRows(sh.Rows, cols)
		if err != nil {
			// Preview should still render malformed cells as text; import
			// validation will report the precise error.
			rows = rawRows(sh.Rows, sh.Header, PreviewRows)
		}
		if len(rows) > PreviewRows {
			rows = rows[:PreviewRows]
		}
		out = append(out, PreviewSheet{
			Name: sh.Name, Headers: sh.Header, Columns: cols, Rows: rows,
			RowCount: len(sh.Rows), ColumnCount: len(cols),
		})
	}
	return out
}

func rawRows(rows [][]string, headers []string, limit int) []model.Row {
	out := []model.Row{}
	for i, row := range rows {
		if i >= limit {
			break
		}
		m := model.Row{}
		for c, h := range headers {
			if c < len(row) && row[c] != "" {
				m[h] = row[c]
			}
		}
		out = append(out, m)
	}
	return out
}

func ValidateColumns(headers []string, columns []model.Column, rows [][]string) error {
	if len(columns) == 0 {
		return fmt.Errorf("缺少列定义")
	}
	if len(columns) > MaxColumns {
		return fmt.Errorf("最多支持 %d 列", MaxColumns)
	}
	seen := map[string]bool{}
	for i := range columns {
		if !ValidIdent(columns[i].Name) {
			return fmt.Errorf("列名 %q 不合法（需以字母或下划线开头）", columns[i].Name)
		}
		key := strings.ToLower(columns[i].Name)
		if seen[key] {
			return fmt.Errorf("列名重复: %s", columns[i].Name)
		}
		seen[key] = true
		columns[i].Type = normalizeType(columns[i].Type)
		columns[i].Nullable = true
	}
	if len(columns) != len(headers) {
		return fmt.Errorf("列数量与表头不一致")
	}
	for r, row := range rows {
		if len(row) > len(columns) {
			for _, extra := range row[len(columns):] {
				if strings.TrimSpace(extra) != "" {
					return fmt.Errorf("第 %d 行存在超出表头范围的列", r+2)
				}
			}
		}
	}
	return nil
}

func normalizeType(t string) string {
	switch strings.ToUpper(strings.TrimSpace(t)) {
	case "BIGINT", "INTEGER", "INT", "NUMBER":
		return "BIGINT"
	case "DOUBLE", "FLOAT", "REAL", "NUMERIC", "DECIMAL":
		return "DOUBLE"
	case "BOOLEAN", "BOOL":
		return "BOOLEAN"
	case "DATE":
		return "DATE"
	case "TIMESTAMP", "DATETIME":
		return "TIMESTAMP"
	default:
		return "VARCHAR"
	}
}

type ConversionError struct {
	Row    int
	Column string
	Value  string
	Type   string
	Reason string
}

func (e *ConversionError) Error() string {
	return fmt.Sprintf("第 %d 行 %s 列的值 %q 无法转换为 %s", e.Row, e.Column, e.Value, e.Type)
}

// ConvertRows converts raw string cells into typed row maps. Any conversion
// error aborts the entire import without touching existing assets.
func ConvertRows(rows [][]string, columns []model.Column) ([]model.Row, error) {
	out := make([]model.Row, 0, len(rows))
	for i, row := range rows {
		m := make(model.Row, len(columns))
		for c, col := range columns {
			var raw string
			if c < len(row) {
				raw = row[c]
			}
			v, err := ConvertValue(raw, col.Type)
			if err != nil {
				return nil, &ConversionError{Row: i + 2, Column: col.Name, Value: raw, Type: col.Type, Reason: err.Error()}
			}
			m[col.Name] = v
		}
		out = append(out, m)
	}
	return out, nil
}

func ConvertValue(raw, typ string) (any, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	switch normalizeType(typ) {
	case "BIGINT":
		n, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("不是整数")
		}
		return n, nil
	case "DOUBLE":
		n, err := strconv.ParseFloat(trimmed, 64)
		if err != nil {
			return nil, fmt.Errorf("不是数字")
		}
		return n, nil
	case "BOOLEAN":
		switch strings.ToLower(trimmed) {
		case "true", "1":
			return true, nil
		case "false", "0":
			return false, nil
		default:
			return nil, fmt.Errorf("不是布尔值")
		}
	case "DATE":
		if !dateRE.MatchString(trimmed) {
			return nil, fmt.Errorf("日期格式应为 YYYY-MM-DD")
		}
		t, err := time.Parse("2006-01-02", trimmed)
		if err != nil {
			return nil, fmt.Errorf("不是有效日期")
		}
		return t.UTC(), nil
	case "TIMESTAMP":
		for _, layout := range timestampLayouts {
			if t, err := time.Parse(layout, trimmed); err == nil {
				return t.UTC(), nil
			}
		}
		return nil, fmt.Errorf("不是有效时间戳")
	default:
		return raw, nil
	}
}

// ColumnsFromJSON decodes the import request's corrected type list.
func ColumnsFromJSON(raw string) ([]model.Column, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var cols []model.Column
	if err := json.Unmarshal([]byte(raw), &cols); err != nil {
		return nil, fmt.Errorf("列定义 JSON 非法: %w", err)
	}
	return cols, nil
}
