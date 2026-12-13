package logging

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
)

// With omission enabled the final error log excludes the request payloads.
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

func TestErrorOnlyLogCleansFileSources(t *testing.T) {
	dir := t.TempDir()
	logger := NewFileRequestLogger(false, dir, dir, 3)
	logger.SetErrorLogsOmitPayloads(true)
	const marker = "synthetic-file-prompt"
	var parts []string
	source := func() *FileBodySource {
		s, err := NewFileBodySourceInDir(dir, "sample")
		if err != nil {
			t.Fatal(err)
		}
		if err := s.AppendPart([]byte(marker)); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, s.Paths()...)
		return s
	}
	err := logger.LogRequestWithOptionsAndAllSources("/v1/responses", "POST", nil, []byte(marker), 502, nil, []byte("synthetic error"),
		nil, source(), nil, source(), nil, nil, nil, source(), nil, true, "sample", time.Now(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) != 3 {
		t.Fatal("missing test sources")
	}
	for _, part := range parts {
		if _, err := os.Stat(part); !os.IsNotExist(err) {
			t.Fatalf("temp part still present or inaccessible: %v", err)
		}
	}
	files, err := filepath.Glob(filepath.Join(dir, "error-*.log"))
	if err != nil || len(files) != 1 {
		t.Fatalf("expected one error log, got %d (%v)", len(files), err)
	}
	data, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), marker) || !strings.Contains(string(data), "synthetic error") {
		t.Fatal("unexpected file-backed payload or missing diagnostic")
	}
}

type pausedLogError struct {
	started chan struct{}
	resume  chan struct{}
}

func (e pausedLogError) Error() string {
	close(e.started)
	<-e.resume
	return "synthetic failure"
}

func TestOverlappingErrorLogUsesCurrentRetention(t *testing.T) {
	for _, tc := range []struct {
		name  string
		full  bool
		limit int
	}{
		{"disable cleanup", false, 0},
		{"enable full logging", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			logger := NewFileRequestLogger(false, dir, dir, 1)
			logger.SetErrorLogsOmitPayloads(true)
			write := func(id string, diagnostics []*interfaces.ErrorMessage) error {
				return logger.LogRequestWithOptions("/v1/responses", "POST", nil, []byte("sample"), 502, nil, []byte("error"), nil, nil, nil, nil, diagnostics, true, id, time.Now(), time.Now())
			}
			// Pause the first log during formatting, after it has read the payload policy.
			pause := pausedLogError{make(chan struct{}), make(chan struct{})}
			done := make(chan error, 1)
			go func() { done <- write("older", []*interfaces.ErrorMessage{{StatusCode: 502, Error: pause}}) }()
			select {
			case err := <-done:
				t.Fatalf("first write returned before formatting: %v", err)
			case <-pause.started:
			}
			logger.ApplyRequestLogPolicy(
				RequestLogPolicy{OmitPayloads: true, MaxFiles: 1},
				RequestLogPolicy{Enabled: tc.full, OmitPayloads: true, MaxFiles: tc.limit},
			)
			for _, id := range []string{"newer1", "newer2"} {
				if err := write(id, nil); err != nil {
					t.Errorf("write %s: %v", id, err)
				}
			}
			close(pause.resume)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			files, err := filepath.Glob(filepath.Join(dir, "error-*.log"))
			if err != nil {
				t.Fatal(err)
			}
			if len(files) != 3 {
				t.Fatalf("policy changed during first write: expected all 3 logs, got %d", len(files))
			}
		})
	}
}
