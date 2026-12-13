package management

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestGetQuotaHistoryResponseShape(t *testing.T) {
	gin.SetMode(gin.TestMode)
	manager := coreauth.NewManager(nil, nil, nil)
	recorder := coreauth.NewQuotaHistoryRecorder("")
	manager.SetQuotaHistoryRecorder(recorder)

	now := time.Now().Truncate(time.Second)
	for _, auth := range []*coreauth.Auth{
		{ID: "claude-a.json", FileName: "claude-a.json", Provider: "claude", Metadata: map[string]any{"email": "a@example.com"}},
		{ID: "codex-b.json", FileName: "codex-b.json", Provider: "codex", Disabled: true, Status: coreauth.StatusDisabled},
		{ID: "gemini-c.json", FileName: "gemini-c.json", Provider: "gemini"},
	} {
		if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
			t.Fatalf("Register(%s) error = %v", auth.ID, errRegister)
		}
	}
	claudeSignals := func(utilization string) map[string]string {
		return map[string]string{
			"Anthropic-Ratelimit-Unified-7d-Utilization": utilization,
			"Anthropic-Ratelimit-Unified-7d-Reset":       strconv.FormatInt(now.Add(72*time.Hour).Unix(), 10),
		}
	}
	claude := &coreauth.Auth{ID: "claude-a.json", FileName: "claude-a.json", Provider: "claude", Metadata: map[string]any{"email": "a@example.com"}}
	for _, point := range []struct {
		age         time.Duration
		utilization string
	}{{3 * time.Hour, "0.10"}, {2 * time.Hour, "0.20"}, {time.Hour, "0.30"}} {
		claude.Quota = coreauth.QuotaState{ObservedAt: now.Add(-point.age), Signals: claudeSignals(point.utilization)}
		recorder.Observe(claude)
	}
	recorder.Observe(&coreauth.Auth{
		ID: "codex-gone.json", FileName: "codex-gone.json", Provider: "codex", Label: "gone@example.com", Metadata: map[string]any{"email": "gone@example.com"},
		Quota: coreauth.QuotaState{ObservedAt: now.Add(-time.Hour), Signals: map[string]string{
			"X-Codex-Primary-Used-Percent":   "5",
			"X-Codex-Primary-Window-Minutes": "10080",
		}},
	})

	recorder.Drain()

	h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, manager)
	since := now.Add(-90 * time.Minute).Unix()
	rec := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(rec)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/v8/management/quota/history?since="+strconv.FormatInt(since, 10), nil)
	h.GetQuotaHistory(ctx)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}

	var payload struct {
		GeneratedAt int64 `json:"generated_at"`
		Accounts    []struct {
			AuthID        string          `json:"auth_id"`
			Provider      string          `json:"provider"`
			Label         string          `json:"label"`
			FileName      string          `json:"file_name"`
			Disabled      bool            `json:"disabled"`
			WindowMinutes int64           `json:"window_minutes"`
			Samples       json.RawMessage `json:"samples"`
		} `json:"accounts"`
	}
	if errUnmarshal := json.Unmarshal(rec.Body.Bytes(), &payload); errUnmarshal != nil {
		t.Fatalf("unmarshal: %v body=%s", errUnmarshal, rec.Body.String())
	}
	if payload.GeneratedAt < now.Unix() {
		t.Fatalf("generated_at=%d, want >= %d", payload.GeneratedAt, now.Unix())
	}
	if len(payload.Accounts) != 3 {
		t.Fatalf("accounts=%s", rec.Body.String())
	}
	claudeAccount, codexAccount, goneAccount := payload.Accounts[0], payload.Accounts[1], payload.Accounts[2]
	if claudeAccount.AuthID != "claude-a.json" || claudeAccount.Provider != "claude" || claudeAccount.Label != "a@example.com" ||
		claudeAccount.FileName != "claude-a.json" || claudeAccount.Disabled || claudeAccount.WindowMinutes != 10080 {
		t.Fatalf("claude account=%+v", claudeAccount)
	}
	var claudeSamples []coreauth.QuotaHistorySample
	if errUnmarshal := json.Unmarshal(claudeAccount.Samples, &claudeSamples); errUnmarshal != nil {
		t.Fatal(errUnmarshal)
	}
	// Of the 3h and 2h samples before since, only the newest (2h) is kept.
	if len(claudeSamples) != 2 || claudeSamples[0].T != now.Add(-2*time.Hour).Unix() || claudeSamples[0].RemainingPercent != 80 ||
		claudeSamples[1].RemainingPercent != 70 || claudeSamples[1].ResetAt != now.Add(72*time.Hour).Unix() {
		t.Fatalf("claude samples=%+v", claudeSamples)
	}

	if codexAccount.AuthID != "codex-b.json" || !codexAccount.Disabled || string(codexAccount.Samples) != "[]" || codexAccount.Label != "codex-b.json" {
		t.Fatalf("codex account=%+v samples=%s", codexAccount, codexAccount.Samples)
	}
	if goneAccount.AuthID != "codex-gone.json" || !goneAccount.Disabled || goneAccount.Label != "gone@example.com" ||
		goneAccount.WindowMinutes != 10080 || goneAccount.FileName != "codex-gone.json" {
		t.Fatalf("historical account=%+v", goneAccount)
	}
}

func TestGetQuotaHistoryRejectsInvalidSince(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, coreauth.NewManager(nil, nil, nil))
	rec := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(rec)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/v8/management/quota/history?since=yesterday", nil)
	h.GetQuotaHistory(ctx)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestGetQuotaHistoryRejectsReusedCredentialID(t *testing.T) {
	manager := coreauth.NewManager(nil, nil, nil)
	recorder := coreauth.NewQuotaHistoryRecorder("")
	manager.SetQuotaHistoryRecorder(recorder)
	prior := &coreauth.Auth{ID: "same.json", Provider: "claude", Metadata: map[string]any{"email": "first@example.org"},
		Quota: coreauth.QuotaState{ObservedAt: time.Now(), Signals: map[string]string{"Anthropic-Ratelimit-Unified-7d-Utilization": "0.5"}}}
	recorder.Observe(prior)
	recorder.Drain()
	if _, err := manager.Register(t.Context(), &coreauth.Auth{ID: prior.ID, Provider: prior.Provider, Metadata: map[string]any{"email": "replacement@example.org"}}); err != nil {
		t.Fatal(err)
	}
	h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, manager)
	rec := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(rec)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/v8/management/quota/history", nil)
	h.GetQuotaHistory(ctx)
	var result quotaHistoryResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Accounts) != 1 || result.Accounts[0].Label != "replacement@example.org" || len(result.Accounts[0].Samples) != 0 {
		t.Fatal("replacement received prior account data")
	}
}

func TestQuotaHistoryClaudeSyntheticUUIDAfterRestart(t *testing.T) {
	path := coreauth.QuotaHistoryPathForConfig(filepath.Join(t.TempDir(), "config.yaml"))
	now := time.Now().Truncate(time.Second)
	makeAuth := func(grant, used string, at time.Time) *coreauth.Auth {
		a := &coreauth.Auth{ID: "claude.json", FileName: "claude.json", Provider: "claude",
			Metadata: map[string]any{"access_token": grant, "is_setup_token": true},
			Quota:    coreauth.QuotaState{ObservedAt: at, Signals: map[string]string{"Anthropic-Ratelimit-Unified-7d-Utilization": used}}}
		a.Metadata["account_uuid"] = helps.StableClaudeCLIAccountUUID(helps.ClaudeCLIAuthIdentitySeed(a))
		return a
	}
	first := makeAuth("synthetic-old", "0.4", now.Add(-time.Minute))
	second := makeAuth("synthetic-new", "0.1", now)
	if first.Metadata["account_uuid"] != second.Metadata["account_uuid"] {
		t.Fatal("fixture must share the generated ID")
	}
	record := func(a *coreauth.Auth) {
		r := coreauth.NewQuotaHistoryRecorder(path)
		if err := r.Load(); err != nil {
			t.Fatal(err)
		}
		r.Observe(a)
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	}
	read := func(a *coreauth.Auth) []coreauth.QuotaHistorySample {
		r := coreauth.NewQuotaHistoryRecorder(path)
		if err := r.Load(); err != nil {
			t.Fatal(err)
		}
		m := coreauth.NewManager(nil, nil, nil)
		m.SetQuotaHistoryRecorder(r)
		if _, err := m.Register(t.Context(), a); err != nil {
			t.Fatal(err)
		}
		h := NewHandlerWithoutConfigFilePath(&config.Config{AuthDir: t.TempDir()}, m)
		rec := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(rec)
		ctx.Request = httptest.NewRequest(http.MethodGet, "/v8/management/quota/history", nil)
		h.GetQuotaHistory(ctx)
		var result quotaHistoryResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if rec.Code != 200 || len(result.Accounts) != 1 {
			t.Fatal("missing current credential")
		}
		return result.Accounts[0].Samples
	}
	record(first)
	if got := read(first); len(got) != 1 || got[0].RemainingPercent != 60 {
		t.Fatal("original sample missing")
	}
	if got := read(second); len(got) != 0 {
		t.Error("replacement inherited prior grant")
	}
	record(second)
	if got := read(second); len(got) != 1 || got[0].RemainingPercent != 90 {
		t.Error("mixed grant history after restart")
	}
	if got := read(first); len(got) != 0 {
		t.Error("old grant inherited new readings")
	}
}
