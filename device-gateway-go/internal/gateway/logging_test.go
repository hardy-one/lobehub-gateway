package gateway

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// syncBuffer is a mutex-protected buffer safe for concurrent slog writes
// from server goroutines and reads from the test goroutine.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func withCapturedLogs(t *testing.T) (*syncBuffer, *slog.Logger) {
	t.Helper()
	buf := &syncBuffer{}
	return buf, slog.New(slog.NewJSONHandler(buf, nil))
}

// waitForLog polls until all substrings appear in the captured logs, since
// the middleware logs after the response is written and the client may
// observe the response first.
func waitForLog(t *testing.T, logs *syncBuffer, wants ...string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		out := logs.String()
		all := true
		for _, want := range wants {
			if !strings.Contains(out, want) {
				all = false
				break
			}
		}
		if all {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	out := logs.String()
	for _, want := range wants {
		if !strings.Contains(out, want) {
			t.Errorf("log output missing %q\noutput:\n%s", want, out)
		}
	}
}

func testDeviceServer(log *slog.Logger) *httptest.Server {
	srv := NewServer(Config{ServiceToken: "service-token", RequestLogging: true}, log)
	return httptest.NewServer(srv.Routes())
}

func TestRequestLoggingSuccess(t *testing.T) {
	logs, logger := withCapturedLogs(t)

	ts := testDeviceServer(logger)
	defer ts.Close()

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/health", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Real-IP", "198.51.100.23")
	req.Header.Set("User-Agent", "test-client/1.0")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.Header.Get("X-Request-Id") == "" {
		t.Error("expected X-Request-Id response header")
	}
	waitForLog(t, logs,
		`"msg":"request"`,
		`"method":"GET"`,
		`"path":"/health"`,
		`"remote":"198.51.100.23"`,
		`"user_agent":"test-client/1.0"`,
		`"status":200`,
		`"success":true`,
		`"upgraded":false`,
	)
}

func TestRequestLoggingFailure(t *testing.T) {
	logs, logger := withCapturedLogs(t)

	ts := testDeviceServer(logger)
	defer ts.Close()

	req, err := http.NewRequest(http.MethodPost, ts.URL+"/api/device/status", strings.NewReader(`{"userId":"u1"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}
	waitForLog(t, logs,
		`"level":"WARN"`,
		`"msg":"request failed"`,
		`"path":"/api/device/status"`,
		`"status":401`,
		`"success":false`,
	)
}

func TestRequestLoggingRedactsSecrets(t *testing.T) {
	logs, logger := withCapturedLogs(t)

	ts := testDeviceServer(logger)
	defer ts.Close()

	req, err := http.NewRequest(
		http.MethodPost,
		ts.URL+"/api/device/status?apiKey=query-secret&tokenType=jwt",
		strings.NewReader(`{"userId":"u1","token":"body-secret"}`),
	)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer wrong-service-token")
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", resp.StatusCode)
	}
	waitForLog(t, logs,
		`"msg":"request failed"`,
		`"path":"/api/device/status"`,
		`"query":"apiKey=REDACTED&tokenType=jwt"`,
		`"status":401`,
	)
	out := logs.String()
	for _, secret := range []string{"query-secret", "body-secret", "wrong-service-token", "Bearer", "Authorization"} {
		if strings.Contains(out, secret) {
			t.Fatalf("request log leaked %q:\n%s", secret, out)
		}
	}
}

func TestDeviceDispatchFailureLogsOfflineWithoutSecrets(t *testing.T) {
	logs, logger := withCapturedLogs(t)
	srv := NewServer(Config{ServiceToken: "service-token"}, logger)
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	res := postJSON(t, ts.URL+"/api/device/rpc?token=query-secret", "service-token",
		`{"userId":"u1","deviceId":"missing-device","operationId":"op-offline","method":"initWorkspace","params":{"secret":"param-secret"}}`)
	assertStatus(t, res, http.StatusServiceUnavailable)
	_ = res.Body.Close()

	waitForLog(t, logs,
		`"level":"WARN"`,
		`"msg":"device dispatch failed"`,
		`"path":"/api/device/rpc"`,
		`"status":503`,
		`"error":"DEVICE_OFFLINE"`,
		`"deviceId":"missing-device"`,
		`"operationId":"op-offline"`,
	)
	out := logs.String()
	for _, secret := range []string{"query-secret", "param-secret", "service-token", "Bearer", "Authorization"} {
		if strings.Contains(out, secret) {
			t.Fatalf("dispatch log leaked %q:\n%s", secret, out)
		}
	}
}

func TestDeviceDispatchTimeoutLogsRPCWithoutSecrets(t *testing.T) {
	logs, logger := withCapturedLogs(t)
	srv := NewServer(Config{ServiceToken: "service-token"}, logger)
	srv.authTimeout = time.Second
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	ws := dialTestWS(t, ts.URL, "/ws?userId=u1&deviceId=d1&connectionId=cli-1&channel=cli")
	defer ws.close()
	ws.sendJSON(t, map[string]any{"type": "auth", "token": "service-token"})
	assertWSJSON(t, ws, map[string]any{"type": "auth_success"})

	res := postJSON(t, ts.URL+"/api/device/rpc", "service-token",
		`{"userId":"u1","deviceId":"d1","operationId":"op-rpc-timeout","method":"initWorkspace","params":{"secret":"param-secret"},"timeout":1}`)
	assertStatus(t, res, http.StatusGatewayTimeout)
	_ = res.Body.Close()

	request := ws.readJSON(t)
	if request["type"] != "rpc_request" {
		t.Fatalf("expected rpc_request, got %#v", request)
	}
	waitForLog(t, logs,
		`"msg":"device dispatch failed"`,
		`"path":"/api/device/rpc"`,
		`"status":504`,
		`"error":"TIMEOUT"`,
		`"deviceId":"d1"`,
		`"operationId":"op-rpc-timeout"`,
		`"timeoutMs":1`,
	)
	out := logs.String()
	for _, secret := range []string{"param-secret", "service-token", "Bearer", "Authorization"} {
		if strings.Contains(out, secret) {
			t.Fatalf("dispatch log leaked %q:\n%s", secret, out)
		}
	}
}

func TestRequestLoggingDisabledByDefault(t *testing.T) {
	logs, logger := withCapturedLogs(t)

	srv := NewServer(Config{ServiceToken: "service-token"}, logger)
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.Header.Get("X-Request-Id") == "" {
		t.Error("expected X-Request-Id response header even when logging disabled")
	}

	// The logging middleware is opt-in; no request log should be emitted when
	// RequestLogging is false.
	time.Sleep(50 * time.Millisecond)
	if out := logs.String(); strings.Contains(out, `"msg":"request"`) {
		t.Fatalf("request log emitted while logging disabled\noutput:\n%s", out)
	}
}
