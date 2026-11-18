package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestV8ConfigLoadsErrorLogsOmitPayloads(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	data := "config-version: 8\nobservability:\n  logs:\n    error-logs-omit-payloads: true\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	if !cfg.ErrorLogsOmitPayloads {
		t.Fatal("observability.logs.error-logs-omit-payloads was not loaded")
	}
}
