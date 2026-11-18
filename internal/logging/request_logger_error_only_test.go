package logging

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// With error-logs-omit-payloads on, error-only logging must not write prompts to disk.
func TestErrorOnlyLogOmitsRequestPayloads(t *testing.T) {
	dir := t.TempDir()
	logger := NewFileRequestLogger(false, dir, dir, 3)
	logger.SetErrorLogsOmitPayloads(true)

	const prompt = "SECRET-PROMPT-CONTENT"
	const upstreamError = "upstream said no"
	err := logger.LogRequestWithOptionsAndAllSources(
		"/v1/responses", "POST",
		map[string][]string{"Content-Type": {"application/json"}},
		[]byte(`{"input":"`+prompt+`"}`),
		500,
		map[string][]string{"Content-Type": {"application/json"}},
		[]byte(`{"error":"`+upstreamError+`"}`),
		[]byte("ws "+prompt), nil,
		[]byte("=== API REQUEST 1 ===\nBody: "+prompt+"\n"), nil,
		nil, nil,
		[]byte("api ws "+prompt), nil,
		nil, true, "abc123", time.Now(), time.Now(),
	)
	if err != nil {
		t.Fatalf("log request: %v", err)
	}

	files, _ := filepath.Glob(filepath.Join(dir, "error-*.log"))
	if len(files) != 1 {
		t.Fatalf("want 1 error log, got %d", len(files))
	}
	data, _ := os.ReadFile(files[0])
	got := string(data)
	if strings.Contains(got, prompt) {
		t.Fatalf("error-only log contains request payload:\n%s", got)
	}
	if !strings.Contains(got, "[omitted ") {
		t.Fatalf("error-only log lacks omission note:\n%s", got)
	}
	if !strings.Contains(got, upstreamError) {
		t.Fatalf("error-only log lost the response needed for diagnosis:\n%s", got)
	}
}

// With request-log on, full payloads are still captured on purpose, even when
// error-logs-omit-payloads is set.
func TestEnabledRequestLogKeepsPayloads(t *testing.T) {
	dir := t.TempDir()
	logger := NewFileRequestLogger(true, dir, dir, 3)
	logger.SetErrorLogsOmitPayloads(true)
	const prompt = "VISIBLE-PROMPT"
	if err := logger.LogRequestWithOptionsAndAllSources(
		"/v1/responses", "POST", nil, []byte(prompt), 500, nil, []byte("err"),
		nil, nil, nil, nil, nil, nil, nil, nil, nil, false, "def456", time.Now(), time.Now(),
	); err != nil {
		t.Fatalf("log request: %v", err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "error-*.log"))
	if len(files) != 1 {
		t.Fatalf("want 1 error log, got %d", len(files))
	}
	data, _ := os.ReadFile(files[0])
	if !strings.Contains(string(data), prompt) {
		t.Fatalf("enabled request log dropped payload")
	}
}
