package wfspec

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
	"gopkg.in/yaml.v3"

	"github.com/redSun64/agent-data-studio/internal/model"
)

var (
	sqlIdentRE  = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
	paramNameRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	timeRE      = regexp.MustCompile(`^([01]\d|2[0-3]):([0-5]\d)$`)
)

var cronParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

// ParseCron validates a standard 5-field cron expression.
func ParseCron(expr string) (cron.Schedule, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return nil, fmt.Errorf("cron 表达式不能为空")
	}
	if _, err := cronParser.Parse(expr); err != nil {
		return nil, fmt.Errorf("cron 表达式非法（需 5 段标准表达式）: %v", err)
	}
	return cronParser.Parse(expr)
}

func CronFromTime(t string) (string, error) {
	m := timeRE.FindStringSubmatch(strings.TrimSpace(t))
	if m == nil {
		return "", fmt.Errorf("调度时间格式必须为 HH:MM")
	}
	var h, min int
	fmt.Sscanf(m[1], "%d", &h)
	fmt.Sscanf(m[2], "%d", &min)
	return fmt.Sprintf("%d %d * * *", min, h), nil
}

func TimeFromCron(expr string) string {
	fields := strings.Fields(strings.TrimSpace(expr))
	if len(fields) < 2 {
		return "03:00"
	}
	var m, h int
	if _, err := fmt.Sscanf(fields[0], "%d", &m); err != nil {
		return "03:00"
	}
	if _, err := fmt.Sscanf(fields[1], "%d", &h); err != nil {
		return "03:00"
	}
	if h < 0 || h > 23 || m < 0 || m > 59 {
		return "03:00"
	}
	return fmt.Sprintf("%02d:%02d", h, m)
}

// NormalizeWorkflow canonicalizes the schedule, timezone, defaults and returns
// an error including actionable detail for any invalid resource.
func NormalizeWorkflow(w *model.Workflow) error {
	w.Name = strings.TrimSpace(w.Name)
	if w.Name == "" || len(w.Name) > 96 {
		return fmt.Errorf("工作流名称必填且不超过 96 个字符")
	}
	if w.Timezone == "" {
		w.Timezone = "Asia/Shanghai"
	}
	if _, err := time.LoadLocation(w.Timezone); err != nil {
		return fmt.Errorf("时区 %q 非法: %v", w.Timezone, err)
	}
	w.Cron = strings.TrimSpace(w.Cron)
	if w.Cron == "" {
		if strings.TrimSpace(w.Time) == "" {
			w.Time = "03:00"
		}
		c, err := CronFromTime(w.Time)
		if err != nil {
			return err
		}
		w.Cron = c
	}
	if _, err := ParseCron(w.Cron); err != nil {
		return err
	}
	if strings.TrimSpace(w.Time) == "" || timeRE.FindStringSubmatch(strings.TrimSpace(w.Time)) == nil {
		w.Time = TimeFromCron(w.Cron)
	}
	if len(w.Steps) == 0 {
		return fmt.Errorf("工作流至少需要一个节点")
	}
	if len(w.Steps) > 100 {
		return fmt.Errorf("工作流节点数量超过上限 100")
	}
	seen := map[string]bool{}
	for i := range w.Steps {
		s := &w.Steps[i]
		s.ID = strings.TrimSpace(s.ID)
		if s.ID == "" {
			s.ID = fmt.Sprintf("step-%d", i+1)
		}
		if seen[s.ID] {
			return fmt.Errorf("节点 ID 重复: %s", s.ID)
		}
		seen[s.ID] = true
		s.Kind = strings.ToLower(strings.TrimSpace(s.Kind))
		switch s.Kind {
		case "sync", "ready", "model", "check":
			if strings.TrimSpace(s.Ref) == "" {
				return fmt.Errorf("节点 %s 缺少资源引用 ref", s.ID)
			}
		case "query":
			if strings.TrimSpace(s.SQL) == "" {
				return fmt.Errorf("节点 %s 的 SQL 不能为空", s.ID)
			}
		default:
			return fmt.Errorf("节点 %s 类型 %q 不受支持（sync/ready/model/check/query）", s.ID, s.Kind)
		}
		if s.Label == "" {
			s.Label = s.ID
		}
		if s.Min < 0 {
			return fmt.Errorf("节点 %s 行数阈值不能为负", s.ID)
		}
		if s.Retries < 0 || s.Retries > 5 {
			return fmt.Errorf("节点 %s 重试次数需在 0..5", s.ID)
		}
		if s.TimeoutSec < 0 || s.TimeoutSec > 1800 {
			return fmt.Errorf("节点 %s 超时时间需在 0..1800 秒", s.ID)
		}
		if s.Parents == nil {
			s.Parents = []string{}
		}
	}
	if w.BizDateOffsetDays < -31 || w.BizDateOffsetDays > 7 {
		return fmt.Errorf("业务日偏移需在 -31..7 天之间")
	}
	if _, err := TopoSort(*w); err != nil {
		return err
	}
	if w.Status == "" {
		if w.Enabled {
			w.Status = "published"
		} else {
			w.Status = "draft"
		}
	}
	if w.CreatedBy == "" {
		w.CreatedBy = "human"
	}
	return nil
}

// TopoSort returns execution order. Ties preserve canvas array order.
func TopoSort(w model.Workflow) ([]model.WorkflowStep, error) {
	byID := map[string]model.WorkflowStep{}
	index := map[string]int{}
	inDeg := map[string]int{}
	children := map[string][]string{}
	for i, s := range w.Steps {
		if _, ok := byID[s.ID]; ok {
			return nil, fmt.Errorf("节点 ID 重复: %s", s.ID)
		}
		byID[s.ID] = s
		index[s.ID] = i
		inDeg[s.ID] = 0
	}
	for _, s := range w.Steps {
		seen := map[string]bool{}
		for _, p := range s.Parents {
			if p == s.ID {
				return nil, fmt.Errorf("节点 %s 不能依赖自身", s.ID)
			}
			if _, ok := byID[p]; !ok {
				return nil, fmt.Errorf("节点 %s 引用了不存在的上游 %s", s.ID, p)
			}
			if seen[p] {
				continue
			}
			seen[p] = true
			inDeg[s.ID]++
			children[p] = append(children[p], s.ID)
		}
	}
	ready := []string{}
	for id, d := range inDeg {
		if d == 0 {
			ready = append(ready, id)
		}
	}
	sort.Slice(ready, func(i, j int) bool { return index[ready[i]] < index[ready[j]] })
	out := []model.WorkflowStep{}
	for len(ready) > 0 {
		id := ready[0]
		ready = ready[1:]
		out = append(out, byID[id])
		next := append([]string{}, children[id]...)
		for _, cid := range next {
			inDeg[cid]--
			if inDeg[cid] == 0 {
				ready = append(ready, cid)
			}
		}
		sort.Slice(ready, func(i, j int) bool { return index[ready[i]] < index[ready[j]] })
	}
	if len(out) != len(w.Steps) {
		return nil, fmt.Errorf("工作流存在循环依赖")
	}
	return out, nil
}

// NormalizeModel applies shared ads.io/v1 validation rules for model resources.
func NormalizeModel(m *model.SqlModel) error {
	m.Name = strings.TrimSpace(m.Name)
	if !sqlIdentRE.MatchString(m.Name) || len(m.Name) > 96 {
		return fmt.Errorf("模型名需以字母或下划线开头，仅包含字母、数字、下划线，最长 96 字符")
	}
	if strings.TrimSpace(m.SQL) == "" {
		return fmt.Errorf("模型 SQL 不能为空")
	}
	if m.Materialization == "" {
		m.Materialization = "table"
	}
	if m.Materialization != "table" && m.Materialization != "view" && m.Materialization != "incremental" {
		return fmt.Errorf("物化方式必须是 table、view 或 incremental")
	}
	if m.DestinationID == "" {
		m.DestinationID = model.LocalConnectionID
	}
	if m.DestinationID != model.LocalConnectionID {
		return fmt.Errorf("模型只能写入平台内置存储")
	}
	m.Dialect = "duckdb"
	if m.TriggerMode == "" {
		m.TriggerMode = "on_upstream"
	}
	switch m.TriggerMode {
	case "on_upstream", "manual":
	case "cron":
		if strings.TrimSpace(m.Cron) == "" {
			return fmt.Errorf("模型周期触发必须提供 cron")
		}
		if _, err := ParseCron(m.Cron); err != nil {
			return err
		}
	default:
		return fmt.Errorf("模型触发方式必须为 on_upstream、cron 或 manual")
	}
	if m.Timezone == "" {
		m.Timezone = "Asia/Shanghai"
	}
	if _, err := time.LoadLocation(m.Timezone); err != nil {
		return fmt.Errorf("模型时区 %q 非法", m.Timezone)
	}
	if m.Params == nil {
		m.Params = []model.ModelParam{}
	}
	for _, p := range m.Params {
		if !paramNameRE.MatchString(p.Name) {
			return fmt.Errorf("模型参数名 %q 非法", p.Name)
		}
	}
	if m.Tests == nil {
		m.Tests = []model.ModelTest{}
	}
	for _, t := range m.Tests {
		if t.Column == "" {
			return fmt.Errorf("测试必须指定字段名")
		}
		if t.Type != "unique" && t.Type != "not_null" {
			return fmt.Errorf("不支持的测试类型 %s（支持 unique / not_null）", t.Type)
		}
	}
	if m.UpstreamAssetIDs == nil {
		m.UpstreamAssetIDs = []string{}
	}
	if m.Status == "" {
		m.Status = "draft"
	}
	return nil
}

// ResourceDoc is a parsed ads.io/v1 document.
type ResourceDoc struct {
	APIVersion string            `json:"apiVersion"`
	Kind       string            `json:"kind"`
	Workflows  []model.Workflow  `json:"workflows"`
	Models     []model.SqlModel  `json:"models"`
	BaseRevs   map[string]int    `json:"baseRevisions,omitempty"`
	Raw        map[string]any    `json:"-"`
}

// ParseYAML parses a single resource or WorkspaceBundle YAML document.
func ParseYAML(text string) (ResourceDoc, error) {
	var raw map[string]any
	if err := yaml.Unmarshal([]byte(text), &raw); err != nil {
		return ResourceDoc{}, fmt.Errorf("YAML 解析失败: %v", err)
	}
	if raw == nil {
		return ResourceDoc{}, fmt.Errorf("YAML 文档为空")
	}
	b, _ := json.Marshal(raw)
	var doc ResourceDoc
	_ = json.Unmarshal(b, &doc)
	doc.Raw = raw
	if doc.APIVersion != "ads.io/v1" {
		return ResourceDoc{}, fmt.Errorf("apiVersion 必须为 ads.io/v1，收到 %q", doc.APIVersion)
	}
	switch doc.Kind {
	case "WorkspaceBundle", "WorkflowBundle", "WorkflowList", "":
		// bundle with workflows/models sections
	case "Workflow":
		var w model.Workflow
		if spec, ok := raw["spec"].(map[string]any); ok {
			sb, _ := json.Marshal(spec)
			_ = json.Unmarshal(sb, &w)
		} else {
			_ = json.Unmarshal(b, &w)
		}
		if w.Name == "" {
			if md, ok := raw["metadata"].(map[string]any); ok {
				w.Name, _ = md["name"].(string)
			}
		}
		doc.Workflows = []model.Workflow{w}
	case "Model", "SqlModel":
		var m model.SqlModel
		if spec, ok := raw["spec"].(map[string]any); ok {
			sb, _ := json.Marshal(spec)
			_ = json.Unmarshal(sb, &m)
		} else {
			_ = json.Unmarshal(b, &m)
		}
		if m.Name == "" {
			if md, ok := raw["metadata"].(map[string]any); ok {
				m.Name, _ = md["name"].(string)
			}
		}
		doc.Models = []model.SqlModel{m}
	default:
		return ResourceDoc{}, fmt.Errorf("不支持的 kind %q（支持 WorkspaceBundle / Workflow / Model）", doc.Kind)
	}
	if doc.Kind == "" {
		doc.Kind = "WorkspaceBundle"
	}
	return doc, nil
}
