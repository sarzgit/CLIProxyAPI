package api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/api/middleware"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	sdkAuth "github.com/router-for-me/CLIProxyAPI/v8/sdk/auth"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	sdklogging "github.com/router-for-me/CLIProxyAPI/v8/sdk/logging"
)

func TestErrorLogPayloadsStartupAndReload(t *testing.T) {
	cfg := &config.Config{ErrorLogsOmitPayloads: true}
	server, check := newErrorLogTestServer(t, cfg)
	check(true)
	for _, omit := range []bool{false, true} {
		next := *cfg
		next.ErrorLogsOmitPayloads = omit
		if !server.UpdateClientsContext(t.Context(), &next) {
			t.Fatal("reload failed")
		}
		check(omit)
	}
}

func TestCancelledReloadPreservesErrorLogPrivacy(t *testing.T) {
	for _, tc := range []struct {
		name       string
		full, omit bool
	}{
		{"disable omission", false, false},
		{"enable full logging", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{ErrorLogsOmitPayloads: true}
			server, check := newErrorLogTestServer(t, cfg)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			server.SetWebsocketAuthChangeHandler(func(bool, bool) { cancel() })
			next := *cfg
			next.WebsocketAuth = !cfg.WebsocketAuth
			next.RequestLog = tc.full
			next.ErrorLogsOmitPayloads = tc.omit
			if server.UpdateClientsContext(ctx, &next) || ctx.Err() == nil {
				t.Fatal("expected cancellation during reload")
			}
			check(true)
			if !server.UpdateClientsContext(t.Context(), cfg) {
				t.Fatal("could not reapply original settings")
			}
			check(true)
		})
	}
}

func newErrorLogTestServer(t *testing.T, cfg *config.Config) (*Server, func(bool)) {
	t.Helper()
	root := t.TempDir()
	t.Setenv("WRITABLE_PATH", root)
	server := newTestServerWithConfig(t, cfg)
	const marker = "synthetic-input-405"
	server.engine.POST("/v1/test-omit", func(c *gin.Context) {
		middleware.CaptureAuthenticatedRequestBody(c)
		body, err := io.ReadAll(c.Request.Body)
		if err != nil || string(body) != marker {
			t.Error("handler did not receive the original body")
		}
		c.String(http.StatusBadGateway, "synthetic diagnostic")
	})
	return server, func(omit bool) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/test-omit", strings.NewReader(marker))
		req.Header.Set("Content-Type", "text/plain")
		rec := httptest.NewRecorder()
		server.engine.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("unexpected status %d", rec.Code)
		}
		paths, err := filepath.Glob(filepath.Join(root, "logs", "error-*.log"))
		if err != nil || len(paths) != 1 {
			t.Fatalf("expected one error log, got %d (%v)", len(paths), err)
		}
		data, err := os.ReadFile(paths[0])
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), marker) == omit || !strings.Contains(string(data), "synthetic diagnostic") {
			t.Errorf("unexpected request or response logging (omit=%v, payload present=%v)", omit, strings.Contains(string(data), marker))
		}
		if err := os.Remove(paths[0]); err != nil {
			t.Fatal(err)
		}
	}
}

type cancelOnListStore struct {
	coreauth.Store
	cancel context.CancelFunc
}

func (s cancelOnListStore) List(ctx context.Context) ([]*coreauth.Auth, error) {
	s.cancel()
	return nil, ctx.Err()
}

func TestLateCancelledReloadKeepsErrorLogLimit(t *testing.T) {
	cfg := &config.Config{ErrorLogsMaxFiles: 2, ErrorLogsOmitPayloads: true}
	server, _ := newErrorLogTestServer(t, cfg)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	original := sdkAuth.GetTokenStore()
	t.Cleanup(func() { sdkAuth.RegisterTokenStore(original) })
	sdkAuth.RegisterTokenStore(cancelOnListStore{Store: original, cancel: cancel})
	next := *cfg
	next.ErrorLogsMaxFiles = 0
	next.ErrorLogsOmitPayloads = false
	if server.UpdateClientsContext(ctx, &next) || ctx.Err() == nil {
		t.Fatal("expected cancellation during auth file count")
	}
	sdkAuth.RegisterTokenStore(original)

	check := func(want int) {
		t.Helper()
		for range 3 {
			req := httptest.NewRequest(http.MethodPost, "/v1/test-omit", strings.NewReader("synthetic-input-405"))
			rec := httptest.NewRecorder()
			server.engine.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadGateway {
				t.Fatalf("unexpected status %d", rec.Code)
			}
		}
		paths, err := filepath.Glob(filepath.Join(os.Getenv("WRITABLE_PATH"), "logs", "error-*.log"))
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) != want {
			t.Errorf("expected %d retained error logs, got %d", want, len(paths))
		}
		for _, path := range paths {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(data), "synthetic-input-405") || !strings.Contains(string(data), "synthetic diagnostic") {
				t.Error("incorrect payload policy")
			}
		}
	}
	check(2)
	if !server.UpdateClientsContext(t.Context(), cfg) {
		t.Fatal("could not restore original settings")
	}
	check(2)
	reduced := *cfg
	reduced.ErrorLogsMaxFiles = 1
	if !server.UpdateClientsContext(t.Context(), &reduced) {
		t.Fatal("could not lower retention limit")
	}
	check(1)
}

// Factory defaults differ deliberately from the file. A reload may update
// only fields that changed since the last completed logging configuration.
func TestErrorLogReloadPreservesSDKOverrides(t *testing.T) {
	for _, full := range []bool{false, true} {
		t.Run(map[bool]string{false: "error-only", true: "full"}[full], func(t *testing.T) {
			root := t.TempDir()
			t.Setenv("WRITABLE_PATH", root)
			cfg := &config.Config{ErrorLogsMaxFiles: 10}
			cfg.RequestLog = full
			logger := sdklogging.NewFileRequestLoggerWithOptions(false, root, root, 0)
			logger.SetErrorLogsOmitPayloads(true)
			server := newTestServerWithConfig(t, cfg, WithRequestLoggerFactory(func(*config.Config, string) sdklogging.RequestLogger { return logger }))
			server.engine.POST("/v1/test-override", func(c *gin.Context) {
				middleware.CaptureAuthenticatedRequestBody(c)
				if _, err := io.ReadAll(c.Request.Body); err != nil {
					t.Error(err)
				}
				c.String(http.StatusBadGateway, "synthetic diagnostic")
			})
			next := *cfg
			next.RequestRetry++
			if !server.UpdateClientsContext(t.Context(), &next) {
				t.Fatal("unrelated reload failed")
			}
			if logger.IsEnabled() {
				t.Error("reload enabled full logging against factory choice")
			}
			check := func(requests, want int) {
				t.Helper()
				for range requests {
					req := httptest.NewRequest(http.MethodPost, "/v1/test-override", strings.NewReader("synthetic-private-input"))
					rec := httptest.NewRecorder()
					server.engine.ServeHTTP(rec, req)
					if rec.Code != http.StatusBadGateway {
						t.Fatalf("unexpected status %d", rec.Code)
					}
				}
				paths, err := filepath.Glob(filepath.Join(root, "error-*.log"))
				if err != nil || len(paths) != want {
					t.Fatalf("expected %d logs, got %d (%v)", want, len(paths), err)
				}
				for _, p := range paths {
					data, err := os.ReadFile(p)
					if err != nil {
						t.Fatal(err)
					}
					if strings.Contains(string(data), "synthetic-private-input") || !strings.Contains(string(data), "[omitted") {
						t.Error("reload lost factory omission setting")
						return
					}
				}
			}
			check(11, 11)
			next.ErrorLogsMaxFiles = 2
			if !server.UpdateClientsContext(t.Context(), &next) {
				t.Fatal("retention change failed")
			}
			check(1, 2)
		})
	}
}

func TestErrorLogRetryAfterCancelledReload(t *testing.T) {
	cfg := &config.Config{}
	server, check := newErrorLogTestServer(t, cfg)
	check(false)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	original := sdkAuth.GetTokenStore()
	t.Cleanup(func() { sdkAuth.RegisterTokenStore(original) })
	sdkAuth.RegisterTokenStore(cancelOnListStore{Store: original, cancel: cancel})
	next := *cfg
	next.ErrorLogsOmitPayloads = true
	if server.UpdateClientsContext(ctx, &next) || ctx.Err() == nil {
		t.Fatal("expected late cancellation")
	}
	sdkAuth.RegisterTokenStore(original)
	check(false)
	if !server.UpdateClientsContext(t.Context(), &next) {
		t.Fatal("retry failed")
	}
	check(true)
}
