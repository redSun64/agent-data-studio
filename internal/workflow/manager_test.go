package workflow

import (
	"strings"
	"testing"
)

func TestRedactLogAndRunKey(t *testing.T) {
	in := "password=supersecret token: abc123 Bearer eyJabc.def postgres://user:pw123@host/db"
	out := RedactLog(in)
	for _, leaked := range []string{"supersecret", "abc123", "eyJabc.def", "pw123"} {
		if strings.Contains(out, leaked) {
			t.Fatalf("secret leaked in redacted log: %q", out)
		}
	}
	k1 := stepRunKey("run-1", "step-1", "model")
	k2 := stepRunKey("run-1", "step-1", "model")
	k3 := stepRunKey("run-1", "step-2", "model")
	if k1 != k2 || k1 == k3 || len(k1) > 96 || !strings.HasPrefix(k1, "wf-model-") {
		t.Fatalf("unexpected run keys: %q %q", k1, k3)
	}
}
