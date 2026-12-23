package tools

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/redSun64/agent-data-studio/internal/model"
)

// tokenRE mirrors web/src/lib/tool-sql.ts. SQL literals, identifiers and
// comments remain opaque; only template tags and named binds are interpreted.
var tokenRE = regexp.MustCompile("(?i)'(?:''|[^'])*'|\"(?:\"\"|[^\"])*\"|`(?:``|[^`])*`|--[^\\n]*|/\\*[\\s\\S]*?\\*/|::|:([a-z_]\\w*)|\\{\\{([\\s\\S]*?)\\}\\}|\\{\\{|\\}\\}")

var condRE = regexp.MustCompile(`^if\s+(?:(eq|ne|gt|ge|lt|le)\s+)?\.([A-Za-z_]\w*)(?:\s+("(?:\\.|[^"\\])*"|true|false|-?\d+(?:\.\d+)?))?$`)

type value struct {
	kind string // string | number | bool
	s    string
	n    float64
	b    bool
}

type cond struct {
	name string
	op   string
	rhs  *value
}

const (
	partText = iota
	partBind
	partCond
	partElse
	partEnd
)

type part struct {
	kind int
	text string
	name string
	c    *cond
}

type Template struct {
	Parts    []part
	Names    []string
	Controls []string
	Missing  []string
	Defined  map[string]model.ToolParam
}

type Rendered struct {
	SQL         string         `json:"sql"`
	RenderedSQL string         `json:"renderedSql"`
	Bindings    map[string]any `json:"bindings"`
	Hits        int            `json:"hits"`
	Total       int            `json:"total"`
	// ExecSQL uses positional placeholders so user values are always passed as
	// bound parameters and can never become SQL syntax.
	ExecSQL  string `json:"-"`
	ExecArgs []any  `json:"-"`
}

func ParseSQL(text string, params []model.ToolParam) (*Template, error) {
	t := &Template{Defined: map[string]model.ToolParam{}}
	for _, p := range params {
		if _, exists := t.Defined[p.Name]; exists {
			return nil, fmt.Errorf("参数名重复")
		}
		t.Defined[p.Name] = p
	}
	names := map[string]bool{}
	controls := map[string]bool{}
	var stack []bool
	start := 0
	matches := tokenRE.FindAllStringSubmatchIndex(text, -1)
	for _, m := range matches {
		token := text[m[0]:m[1]]
		bindIdx := m[2]
		rawIdx := m[4]
		if token == "{{" || token == "}}" {
			return nil, fmt.Errorf("模板括号未配对")
		}
		if bindIdx < 0 && rawIdx < 0 {
			continue // literal, quoted identifier, comment or ::
		}
		t.Parts = append(t.Parts, part{kind: partText, text: text[start:m[0]]})
		start = m[1]
		if bindIdx >= 0 {
			name := text[bindIdx:m[3]]
			names[name] = true
			t.Parts = append(t.Parts, part{kind: partBind, name: name})
			continue
		}
		tag := strings.TrimSpace(text[rawIdx:m[5]])
		if tag == "else" || tag == "end" {
			if len(stack) == 0 {
				return nil, fmt.Errorf("%s 缺少对应的 if", tag)
			}
			if tag == "end" {
				stack = stack[:len(stack)-1]
				t.Parts = append(t.Parts, part{kind: partEnd})
			} else {
				if stack[len(stack)-1] {
					return nil, fmt.Errorf("同一条件只能有一个 else")
				}
				stack[len(stack)-1] = true
				t.Parts = append(t.Parts, part{kind: partElse})
			}
			continue
		}
		c, err := parseCond(tag)
		if err != nil {
			return nil, err
		}
		controls[c.name] = true
		names[c.name] = true
		t.Parts = append(t.Parts, part{kind: partCond, c: c})
		stack = append(stack, false)
	}
	if len(stack) > 0 {
		return nil, fmt.Errorf("条件缺少 {{end}}")
	}
	t.Parts = append(t.Parts, part{kind: partText, text: text[start:]})
	for name := range names {
		if _, ok := t.Defined[name]; !ok {
			t.Missing = append(t.Missing, name)
		}
	}
	sortStrings(t.Missing)
	for name := range controls {
		t.Controls = append(t.Controls, name)
	}
	sortStrings(t.Controls)
	return t, nil
}

func sortStrings(v []string) {
	for i := 1; i < len(v); i++ {
		for j := i; j > 0 && v[j] < v[j-1]; j-- {
			v[j], v[j-1] = v[j-1], v[j]
		}
	}
}

func parseCond(tag string) (*cond, error) {
	m := condRE.FindStringSubmatch(tag)
	if m == nil || (m[1] == "") != (m[3] == "") {
		return nil, fmt.Errorf(`条件格式应为 {{if .参数名}} 或 {{if eq .参数名 "值"}}`)
	}
	c := &cond{name: m[2], op: m[1]}
	if m[3] != "" {
		v, err := parseLiteral(m[3])
		if err != nil {
			return nil, err
		}
		c.rhs = v
	}
	return c, nil
}

func parseLiteral(s string) (*value, error) {
	switch {
	case s == "true":
		return &value{kind: "bool", b: true}, nil
	case s == "false":
		return &value{kind: "bool", b: false}, nil
	case strings.HasPrefix(s, `"`):
		var str string
		if err := json.Unmarshal([]byte(s), &str); err != nil {
			return nil, err
		}
		return &value{kind: "string", s: str}, nil
	default:
		n, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, err
		}
		return &value{kind: "number", n: n}, nil
	}
}

func stringifyRaw(raw any) (string, error) {
	switch v := raw.(type) {
	case nil:
		return "", nil
	case string:
		return v, nil
	case bool:
		if v {
			return "true", nil
		}
		return "false", nil
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), nil
	case float32:
		return strconv.FormatFloat(float64(v), 'f', -1, 64), nil
	case int:
		return strconv.Itoa(v), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case json.Number:
		return v.String(), nil
	default:
		return "", fmt.Errorf("需要单个值")
	}
}

func matches(c *cond, v value) (bool, error) {
	if c.op == "" || c.rhs == nil {
		switch v.kind {
		case "string":
			return v.s != "", nil
		case "number":
			return v.n != 0, nil
		case "bool":
			return v.b, nil
		}
		return false, nil
	}
	rhs := c.rhs
	if v.kind == "string" && v.s == "" && rhs.kind != "string" {
		return false, nil
	}
	if v.kind != rhs.kind {
		return false, fmt.Errorf("%s 的比较值类型不匹配", c.name)
	}
	if v.kind == "string" {
		switch c.op {
		case "eq":
			return v.s == rhs.s, nil
		case "ne":
			return v.s != rhs.s, nil
		case "gt":
			return v.s > rhs.s, nil
		case "ge":
			return v.s >= rhs.s, nil
		case "lt":
			return v.s < rhs.s, nil
		case "le":
			return v.s <= rhs.s, nil
		}
	}
	if v.kind == "number" {
		switch c.op {
		case "eq":
			return v.n == rhs.n, nil
		case "ne":
			return v.n != rhs.n, nil
		case "gt":
			return v.n > rhs.n, nil
		case "ge":
			return v.n >= rhs.n, nil
		case "lt":
			return v.n < rhs.n, nil
		case "le":
			return v.n <= rhs.n, nil
		}
	}
	if v.kind == "bool" {
		if c.op == "eq" {
			return v.b == rhs.b, nil
		}
		if c.op == "ne" {
			return v.b != rhs.b, nil
		}
		a, b := 0.0, 0.0
		if v.b {
			a = 1
		}
		if rhs.b {
			b = 1
		}
		switch c.op {
		case "gt":
			return a > b, nil
		case "ge":
			return a >= b, nil
		case "lt":
			return a < b, nil
		case "le":
			return a <= b, nil
		}
	}
	return false, fmt.Errorf("未知比较条件")
}

func resolveValues(params []model.ToolParam, input map[string]any) (map[string]value, error) {
	values := make(map[string]value, len(params))
	for _, p := range params {
		raw, ok := input[p.Name]
		if !ok {
			raw = p.DefaultValue
		}
		if raw == nil {
			raw = ""
		}
		switch raw.(type) {
		case map[string]any, []any:
			return nil, fmt.Errorf("%s 需要单个值", p.Name)
		}
		str, err := stringifyRaw(raw)
		if err != nil {
			return nil, fmt.Errorf("%s %s", p.Name, err.Error())
		}
		blank := strings.TrimSpace(str) == ""
		if p.Required && blank {
			return nil, fmt.Errorf("请填写 %s", p.Name)
		}
		v := value{kind: "string", s: ""}
		if !blank {
			v.s = str
			switch p.Type {
			case "number":
				n, err := strconv.ParseFloat(str, 64)
				if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
					return nil, fmt.Errorf("请填写数字 %s", p.Name)
				}
				v = value{kind: "number", n: n}
			case "boolean":
				low := strings.ToLower(str)
				if low != "true" && low != "false" && low != "1" && low != "0" {
					return nil, fmt.Errorf("%s 请填写 true 或 false", p.Name)
				}
				v = value{kind: "bool", b: low == "true" || low == "1"}
			default:
				v = value{kind: "string", s: str}
			}
		} else if p.Type == "boolean" {
			// Explicit blank stays a string per the prototype contract: it is
			// falsy in conditions and omitted when bound.
			v = value{kind: "string", s: ""}
		} else if p.Type == "number" {
			v = value{kind: "string", s: ""}
		}
		values[p.Name] = v
	}
	return values, nil
}

func RenderSQL(text string, params []model.ToolParam, input map[string]any) (*Rendered, error) {
	if input == nil {
		input = map[string]any{}
	}
	tmpl, err := ParseSQL(text, params)
	if err != nil {
		return nil, err
	}
	if len(tmpl.Missing) > 0 {
		return nil, fmt.Errorf("缺少参数定义 %s", strings.Join(tmpl.Missing, ", "))
	}
	values, err := resolveValues(params, input)
	if err != nil {
		return nil, err
	}
	out := &Rendered{Bindings: map[string]any{}}
	active := true
	var parents []bool
	for _, p := range tmpl.Parts {
		switch p.kind {
		case partText:
			if active {
				out.SQL += p.text
				out.RenderedSQL += p.text
				out.ExecSQL += p.text
			}
		case partElse:
			if len(parents) == 0 {
				return nil, fmt.Errorf("else 缺少对应的 if")
			}
			active = parents[len(parents)-1] && !active
		case partEnd:
			if len(parents) == 0 {
				return nil, fmt.Errorf("end 缺少对应的 if")
			}
			active = parents[len(parents)-1]
			parents = parents[:len(parents)-1]
		case partBind:
			if !active {
				continue
			}
			v := values[p.name]
			arg := any(v.s)
			if v.kind == "number" {
				arg = v.n
			} else if v.kind == "bool" {
				if v.b {
					arg = 1
				} else {
					arg = 0
				}
			}
			out.Bindings[p.name] = arg
			out.SQL += ":" + p.name
			out.ExecSQL += "?"
			out.ExecArgs = append(out.ExecArgs, arg)
			out.RenderedSQL += sqlLiteral(v)
		case partCond:
			parents = append(parents, active)
			if active {
				out.Total++
			}
			v := values[p.c.name]
			ok, err := matches(p.c, v)
			if err != nil {
				return nil, err
			}
			active = active && ok
			if active {
				out.Hits++
			}
		}
	}
	return out, nil
}

func sqlLiteral(v value) string {
	switch v.kind {
	case "string":
		return "'" + strings.ReplaceAll(v.s, "'", "''") + "'"
	case "number":
		return strconv.FormatFloat(v.n, 'f', -1, 64)
	case "bool":
		if v.b {
			return "1"
		}
		return "0"
	}
	return "NULL"
}
