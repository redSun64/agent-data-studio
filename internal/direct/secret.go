package direct

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/redSun64/agent-data-studio/internal/model"
)

const encPrefix = "enc:v1:"

var masterKeyMu sync.Mutex

// loadMasterKey returns a 32-byte key for encrypting saved connection passwords.
// Precedence: ADS_MASTER_KEY env var -> <dataDir>/.master.key (auto-generated
// with 0600 permissions on first write).
func loadMasterKey(dataDir string) ([]byte, error) {
	if raw := strings.TrimSpace(os.Getenv("ADS_MASTER_KEY")); raw != "" {
		if b, err := base64.StdEncoding.DecodeString(raw); err == nil && len(b) == 32 {
			return b, nil
		}
		if b, err := hex.DecodeString(raw); err == nil && len(b) == 32 {
			return b, nil
		}
		sum := sha256.Sum256([]byte(raw))
		return sum[:], nil
	}
	if strings.TrimSpace(dataDir) == "" {
		return nil, fmt.Errorf("未配置数据目录或 ADS_MASTER_KEY，无法加解密连接密码")
	}
	masterKeyMu.Lock()
	defer masterKeyMu.Unlock()

	keyPath := filepath.Join(dataDir, ".master.key")
	if b, err := os.ReadFile(keyPath); err == nil {
		trimmed := strings.TrimSpace(string(b))
		if decoded, derr := base64.StdEncoding.DecodeString(trimmed); derr == nil && len(decoded) == 32 {
			return decoded, nil
		}
		if len(b) == 32 {
			return b, nil
		}
		return nil, fmt.Errorf("主密钥文件 %s 格式非法", keyPath)
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("读取主密钥失败: %w", err)
	}

	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	key := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		return nil, err
	}
	encoded := base64.StdEncoding.EncodeToString(key) + "\n"
	tmp := keyPath + ".tmp"
	if err := os.WriteFile(tmp, []byte(encoded), 0o600); err != nil {
		return nil, err
	}
	if err := os.Rename(tmp, keyPath); err != nil {
		_ = os.Remove(tmp)
		return nil, err
	}
	return key, nil
}

// EncryptPassword encrypts a connection password using AES-256-GCM.
func EncryptPassword(plain, dataDir string) (string, error) {
	if plain == "" {
		return "", nil
	}
	key, err := loadMasterKey(dataDir)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	sealed := gcm.Seal(nonce, nonce, []byte(plain), nil)
	return encPrefix + base64.StdEncoding.EncodeToString(sealed), nil
}

// DecryptPassword decrypts a value produced by EncryptPassword.
func DecryptPassword(ciphertext, dataDir string) (string, error) {
	if ciphertext == "" {
		return "", nil
	}
	if !strings.HasPrefix(ciphertext, encPrefix) {
		return "", fmt.Errorf("连接密码密文格式不支持")
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(ciphertext, encPrefix))
	if err != nil {
		return "", fmt.Errorf("连接密码密文解码失败: %w", err)
	}
	key, err := loadMasterKey(dataDir)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	if len(raw) < gcm.NonceSize() {
		return "", fmt.Errorf("连接密码密文损坏")
	}
	nonce, data := raw[:gcm.NonceSize()], raw[gcm.NonceSize():]
	plain, err := gcm.Open(nil, nonce, data, nil)
	if err != nil {
		return "", fmt.Errorf("连接密码解密失败（主密钥可能已变更）: %w", err)
	}
	return string(plain), nil
}

// ResolveConnectionPassword resolves a connection's password in standard order:
// 1. transient password from the current test request
// 2. explicit secretRef (env: / secret://) for external secret injection
// 3. AES-256-GCM encrypted password saved in the control plane
func ResolveConnectionPassword(c model.Connection, dataDir, transient string) (string, error) {
	if strings.TrimSpace(transient) != "" {
		return transient, nil
	}
	if strings.TrimSpace(c.SecretRef) != "" {
		return ResolveSecret(c.SecretRef, dataDir, "")
	}
	if c.EncryptedPassword != "" {
		return DecryptPassword(c.EncryptedPassword, dataDir)
	}
	return "", nil
}
