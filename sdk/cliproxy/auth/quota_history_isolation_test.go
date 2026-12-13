package auth

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestQuotaHistorySiblingConfigs(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	old := filepath.Join(dir, "quota-history.json")
	if err := os.WriteFile(old, []byte("legacy"), 0600); err != nil {
		t.Fatal(err)
	}
	first := QuotaHistoryPathForConfig(filepath.Join(dir, "one.yaml"))
	second := QuotaHistoryPathForConfig(filepath.Join(dir, "two.yaml"))
	if first == second || first == old || second == old {
		t.Fatal("shared quota history path")
	}
	write := func(t *testing.T, path, id string) {
		r := NewQuotaHistoryRecorder(path)
		r.Observe(quotaHistoryAuth(id, "claude", now, map[string]string{"Anthropic-Ratelimit-Unified-7d-Utilization": "0.3"}))
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	}
	t.Run("write", func(t *testing.T) {
		t.Run("A", func(t *testing.T) { t.Parallel(); write(t, first, "a") })
		t.Run("B", func(t *testing.T) { t.Parallel(); write(t, second, "b") })
	})
	for path, id := range map[string]string{first: "a", second: "b"} {
		got := readPersistedQuotaHistory(t, path)
		if len(got.Accounts) != 1 || got.Accounts[id] == nil {
			t.Fatalf("unexpected history for %s", id)
		}
	}
	if b, err := os.ReadFile(old); err != nil || string(b) != "legacy" {
		t.Fatal("unscoped legacy data changed")
	}
}

func TestQuotaHistoryCredentialReplacement(t *testing.T) {
	for _, mode := range []string{"provider", "email", "account ID", "organization", "grant", "synthetic UUID", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now()
			path := filepath.Join(t.TempDir(), "history")
			a := quotaHistoryAuth("same.json", "claude", now, map[string]string{"Anthropic-Ratelimit-Unified-7d-Utilization": "0.4"})
			b := quotaHistoryAuth("same.json", "claude", now.Add(time.Minute), map[string]string{"Anthropic-Ratelimit-Unified-7d-Utilization": "0.1"})
			switch mode {
			case "provider":
				b.Provider = "codex"
				b.Quota.Signals = map[string]string{"X-Codex-Primary-Used-Percent": "10", "X-Codex-Primary-Window-Minutes": "10080"}
			case "email":
				b.Metadata["email"] = "other@example.org"
			case "account ID":
				a.Metadata["account_id"] = "first"
				b.Metadata["account_id"] = "second"
			case "organization":
				a.Metadata["organization_uuid"] = "org-a"
				b.Metadata["organization_uuid"] = "org-b"
			case "grant":
				a.Metadata = map[string]any{"access_token": "synthetic-a"}
				b.Metadata = map[string]any{"access_token": "synthetic-b"}
			case "synthetic UUID":
				a.Metadata = map[string]any{"account_uuid": "filename-derived", "access_token": "synthetic-a"}
				b.Metadata = map[string]any{"account_uuid": "filename-derived", "access_token": "synthetic-b"}
			case "unknown":
				b.Metadata = nil
			}
			r := NewQuotaHistoryRecorder(path)
			r.Observe(a)
			if err := r.Flush(); err != nil {
				t.Fatal(err)
			}
			if len(r.History(time.Time{})[a.ID].Samples) != 1 {
				t.Fatal("original sample missing")
			}
			// Observe a replacement before loading the previous file, as during read recovery.
			pending := NewQuotaHistoryRecorder(path)
			pending.Observe(b)
			if err := pending.Flush(); err != nil {
				t.Fatal(err)
			}
			r.Observe(b)
			r.Drain()
			for _, rec := range []*QuotaHistoryRecorder{r, pending, NewQuotaHistoryRecorder(path)} {
				if rec != r && rec != pending {
					if err := rec.Load(); err != nil {
						t.Fatal(err)
					}
				}
				samples := rec.History(time.Time{})[b.ID].Samples
				if mode == "unknown" {
					if len(samples) != 1 || samples[0].RemainingPercent != 60 || rec.History(time.Time{})[b.ID].MatchesAuth(b) {
						t.Error("unverified samples joined")
					}
					continue
				}
				if len(samples) != 1 || samples[0].RemainingPercent != 90 {
					t.Errorf("mixed replacement series: %+v", samples)
				}
			}
		})
	}
}

func TestQuotaHistoryUnsupportedFilesStayIntact(t *testing.T) {
	for _, data := range []string{`{"version":2,"accounts":{}}`, `{"version":1}`, `{"accounts":{}}`, `{"version":1,"accounts":null}`} {
		path := filepath.Join(t.TempDir(), "history")
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		r := NewQuotaHistoryRecorder(path)
		if err := r.Load(); err == nil {
			t.Errorf("accepted %s", data)
		}
		r.Observe(quotaHistoryAuth("new", "claude", time.Now(), map[string]string{"Anthropic-Ratelimit-Unified-7d-Utilization": "0.3"}))
		if err := r.Flush(); !errors.Is(err, errQuotaHistoryWriteBlocked) {
			t.Errorf("expected blocked write for %s", data)
		}
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, []byte(data)) {
			t.Errorf("replaced %s", data)
		}
	}
}

func TestQuotaHistoryShutdownDeadline(t *testing.T) {
	r := NewQuotaHistoryRecorder(filepath.Join(t.TempDir(), "history"))
	r.Observe(quotaHistoryAuth("a", "claude", time.Now(), map[string]string{"Anthropic-Ratelimit-Unified-7d-Utilization": "0.3"}))
	r.writeMu.Lock()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- r.CloseContext(ctx) }()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("shutdown returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("cancelled shutdown blocked by writer")
	}
	r.writeMu.Unlock()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if len(readPersistedQuotaHistory(t, r.path).Accounts["a"].Samples) != 1 {
		t.Fatal("accepted observation lost")
	}
}
