package tools

import (
	"reflect"
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

// Mirrors web/tests/tool-sql.test.mjs to guarantee preview and real execution
// share identical conditional/blank/binding semantics.
func testParams() []model.ToolParam {
	return []model.ToolParam{
		{Name: "region", Type: "string", DefaultValue: "华东"},
		{Name: "n", Type: "number"},
		{Name: "enabled", Type: "boolean"},
	}
}

func TestDefaultsExplicitBlankAndBindings(t *testing.T) {
	params := testParams()
	sql := "select 1 where true {{if .region}} AND region=:region{{end}}"
	r, err := RenderSQL(sql, params, map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	if r.Bindings["region"] != "华东" {
		t.Fatalf("default binding = %#v", r.Bindings["region"])
	}
	r, err = RenderSQL(sql, params, map[string]any{"region": " "})
	if err != nil {
		t.Fatal(err)
	}
	if got := trim(r.SQL); got != "select 1 where true" {
		t.Fatalf("blank region sql = %q", got)
	}
	v := "O'Reilly {{end}}"
	r, err = RenderSQL(sql, params, map[string]any{"region": v})
	if err != nil {
		t.Fatal(err)
	}
	if !hasSuffix(r.SQL, "region=:region") {
		t.Fatalf("sql = %q", r.SQL)
	}
	if r.Bindings["region"] != v {
		t.Fatalf("binding = %#v", r.Bindings["region"])
	}
	if !contains(r.RenderedSQL, "O''Reilly") {
		t.Fatalf("renderedSql = %q", r.RenderedSQL)
	}
	if r.ExecSQL != "select 1 where true  AND region=?" || len(r.ExecArgs) != 1 || r.ExecArgs[0] != v {
		t.Fatalf("exec = %q args=%#v", r.ExecSQL, r.ExecArgs)
	}
}

func TestFalseZeroNestedComparisons(t *testing.T) {
	params := testParams()
	q := "{{if .enabled}}{{if ge .n 2}}high{{else}}low{{end}}{{else}}off{{end}}"
	cases := []struct {
		input map[string]any
		want  string
	}{
		{map[string]any{"enabled": "false", "n": 4}, "off"},
		{map[string]any{"enabled": true, "n": 0}, "low"},
		{map[string]any{"enabled": "1", "n": 2}, "high"},
	}
	for _, tc := range cases {
		r, err := RenderSQL(q, params, tc.input)
		if err != nil {
			t.Fatal(err)
		}
		if r.SQL != tc.want {
			t.Fatalf("input=%v got %q want %q", tc.input, r.SQL, tc.want)
		}
	}
	r, err := RenderSQL(`{{if eq .region "华东"}}yes{{end}}`, params, map[string]any{})
	if err != nil || r.SQL != "yes" {
		t.Fatalf("eq literal: %q err=%v", r.SQL, err)
	}
}

func TestIgnoreCommentsCastsLiterals(t *testing.T) {
	params := testParams()
	q := "select ':skip {{if .a}}', :n::int /* :ignore */ -- {{end}}"
	r, err := RenderSQL(q, params, map[string]any{"n": 2})
	if err != nil {
		t.Fatal(err)
	}
	want := "select ':skip {{if .a}}', 2::int /* :ignore */ -- {{end}}"
	if r.RenderedSQL != want {
		t.Fatalf("rendered = %q want %q", r.RenderedSQL, want)
	}
	if r.Bindings["n"] != 2.0 && r.Bindings["n"] != 2 {
		t.Fatalf("bindings = %#v", r.Bindings)
	}
}

func TestValidateAllBranchesAndRejectRawSubstitution(t *testing.T) {
	params := testParams()
	tmpl, err := ParseSQL("{{if .enabled}}:absent{{end}}", params)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(tmpl.Missing, []string{"absent"}) {
		t.Fatalf("missing = %#v", tmpl.Missing)
	}
	for _, q := range []string{
		"{{if .region}}",
		"{{else}}",
		"{{.region}}",
		"{{end}}",
		"{{if .n}}{{else}}{{else}}{{end}}",
	} {
		if _, err := RenderSQL(q, params, map[string]any{}); err == nil {
			t.Fatalf("expected error for %q", q)
		}
	}
	// Strings that look like template syntax inside SQL literals stay opaque.
	r, err := RenderSQL("SELECT '{{if .region}}' AS s", params, map[string]any{})
	if err != nil || r.SQL != "SELECT '{{if .region}}' AS s" {
		t.Fatalf("literal template text: %q %v", r.SQL, err)
	}
	// Type mismatch in comparison is rejected rather than silently coerced.
	bad := []model.ToolParam{{Name: "n", Type: "number"}}
	if _, err := RenderSQL("{{if eq .n \"2\"}}x{{end}}", bad, map[string]any{"n": 2}); err == nil {
		t.Fatal("expected type mismatch error")
	}
}

func trim(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\n' || s[0] == '\t') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\n' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
}
func hasSuffix(s, suf string) bool { return len(s) >= len(suf) && s[len(s)-len(suf):] == suf }
func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
