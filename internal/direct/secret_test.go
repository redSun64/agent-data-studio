package direct

import (
	"testing"

	"github.com/redSun64/agent-data-studio/internal/model"
)

func TestEncryptDecryptAndResolveConnectionPassword(t *testing.T) {
	dir := t.TempDir()
	enc, err := EncryptPassword("s3cr3t!#pass", dir)
	if err != nil {
		t.Fatalf("encrypt failed: %v", err)
	}
	if enc == "s3cr3t!#pass" || enc == "" {
		t.Fatalf("expected encrypted payload, got %q", enc)
	}
	got, err := DecryptPassword(enc, dir)
	if err != nil || got != "s3cr3t!#pass" {
		t.Fatalf("decrypt mismatch: got=%q err=%v", got, err)
	}

	c := model.Connection{EncryptedPassword: enc}
	if p, err := ResolveConnectionPassword(c, dir, ""); err != nil || p != "s3cr3t!#pass" {
		t.Fatalf("resolve saved password failed: got=%q err=%v", p, err)
	}
	if p, err := ResolveConnectionPassword(c, dir, "transient-pw"); err != nil || p != "transient-pw" {
		t.Fatalf("transient password should take precedence: got=%q err=%v", p, err)
	}

	t.Setenv("ADS_TEST_CONN_PW", "from-env")
	cWithRef := model.Connection{EncryptedPassword: enc, SecretRef: "env:ADS_TEST_CONN_PW"}
	if p, err := ResolveConnectionPassword(cWithRef, dir, ""); err != nil || p != "from-env" {
		t.Fatalf("explicit secretRef should take precedence over saved password: got=%q err=%v", p, err)
	}
}
