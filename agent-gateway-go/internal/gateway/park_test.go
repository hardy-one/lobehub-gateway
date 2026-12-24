package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func newParkTestServer() *Server {
	srv := NewServer(Config{ServiceToken: "service-token", LobeAPIBaseURL: "http://127.0.0.1:1"}, nil)
	srv.cleanupDelay = time.Hour
	srv.heartbeatTimeout = time.Hour
	return srv
}

func parkHTTP(t *testing.T, srv *Server, method string, token string, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "/api/operations/park", strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	return rec
}

func parkPost(t *testing.T, srv *Server, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return parkHTTP(t, srv, http.MethodPost, "service-token", string(payload))
}

func initParkOperation(t *testing.T, srv *Server, operationID string) *operation {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/operations/init", strings.NewReader(
		`{"operationId":"`+operationID+`","userId":"user-1"}`))
	req.Header.Set("Authorization", "Bearer service-token")
	initRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(initRec, req)
	if initRec.Code != http.StatusOK {
		t.Fatalf("init failed: %d %s", initRec.Code, initRec.Body.String())
	}
	return srv.getOperation(operationID)
}

func pushParkEvent(t *testing.T, srv *Server, operationID string, eventType string, stepIndex *int) {
	t.Helper()
	event := map[string]any{
		"data":        map[string]any{"content": "event"},
		"operationId": operationID,
		"timestamp":   time.Now().UnixMilli(),
		"type":        eventType,
	}
	if stepIndex != nil {
		event["stepIndex"] = *stepIndex
	}
	payload, err := json.Marshal(map[string]any{
		"operationId": operationID,
		"event":       event,
	})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/operations/push-event", strings.NewReader(string(payload)))
	req.Header.Set("Authorization", "Bearer service-token")
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("push-event failed: %d %s", rec.Code, rec.Body.String())
	}
}

func parkUntilMillis(d time.Duration) int64 {
	return time.Now().Add(d).UnixMilli()
}

func hasErrorStatusChange(op *operation) bool {
	op.mu.RLock()
	defer op.mu.RUnlock()
	for _, buffered := range op.eventBuffer {
		var message struct {
			Status string `json:"status"`
			Type   string `json:"type"`
		}
		if json.Unmarshal(buffered.Data, &message) == nil &&
			message.Type == "status_change" && message.Status == string(StatusError) {
			return true
		}
	}
	return false
}

func assertRunning(t *testing.T, op *operation, at string) {
	t.Helper()
	_, status := op.statusSnapshot()
	if status != StatusRunning {
		t.Fatalf("at %s expected running, got %s", at, status)
	}
	if hasErrorStatusChange(op) {
		t.Fatalf("at %s unexpected status_change(error)", at)
	}
}

func assertWatchdogError(t *testing.T, op *operation, at string) {
	t.Helper()
	if _, status := op.statusSnapshot(); status != StatusError {
		t.Fatalf("at %s expected error watchdog status, got %s", at, status)
	}
	if !hasErrorStatusChange(op) {
		t.Fatalf("at %s expected status_change(error)", at)
	}
}

func stopParkWatchdog(op *operation) {
	op.mu.Lock()
	op.stopWatchdogLocked()
	op.mu.Unlock()
}

func TestParkAuthAndValidation(t *testing.T) {
	srv := newParkTestServer()

	validBody := `{"operationId":"op-park-auth","parkedUntil":2000000000000}`
	if rec := parkHTTP(t, srv, http.MethodPost, "", validBody); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}
	if rec := parkHTTP(t, srv, http.MethodPost, "wrong-token", validBody); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong token, got %d", rec.Code)
	}
	if rec := parkHTTP(t, srv, http.MethodGet, "service-token", ""); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for GET park, got %d", rec.Code)
	}
	if rec := parkHTTP(t, srv, http.MethodPost, "service-token", `{`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for malformed JSON, got %d", rec.Code)
	}
	if rec := parkHTTP(t, srv, http.MethodPost, "service-token", `{"operationId":"op","parkedUntil":"soon"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for malformed parkedUntil, got %d", rec.Code)
	}
	if rec := parkHTTP(t, srv, http.MethodPost, "service-token", `{"operationId":"op"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing parkedUntil, got %d", rec.Code)
	}
	if rec := parkHTTP(t, srv, http.MethodPost, "service-token", `{"parkedUntil":2000000000000}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing operationId, got %d", rec.Code)
	}
	if rec := parkHTTP(t, srv, http.MethodPost, "service-token", `{"operationId":"op","parkedUntil":1e30}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for overflowing parkedUntil, got %d", rec.Code)
	}
}

func TestParkExtendsWatchdogPastDefaultWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newParkTestServer()
		op := initParkOperation(t, srv, "op-park-extends")
		defer stopParkWatchdog(op)

		rec := parkPost(t, srv, map[string]any{
			"operationId": "op-park-extends",
			"parkedUntil": parkUntilMillis(2 * time.Hour),
			"reason":      "async_shell",
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d %s", rec.Code, rec.Body.String())
		}
		var payload map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil || payload["success"] != true {
			t.Fatalf("expected success JSON, got %q", rec.Body.String())
		}

		time.Sleep(45 * time.Minute)
		synctest.Wait()
		assertRunning(t, op, "45m after park")
	})
}

func TestParkStepIndexBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newParkTestServer()
		op := initParkOperation(t, srv, "op-park-step")
		defer stopParkWatchdog(op)

		parkStep := 4
		rec := parkPost(t, srv, map[string]any{
			"operationId": "op-park-step",
			"parkedUntil": parkUntilMillis(2 * time.Hour),
			"reason":      "async_shell",
			"stepIndex":   parkStep,
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d %s", rec.Code, rec.Body.String())
		}

		sameStep := 4
		pushParkEvent(t, srv, "op-park-step", "step_complete", &sameStep)
		pushParkEvent(t, srv, "op-park-step", "tools_calling", &sameStep)

		time.Sleep(45 * time.Minute)
		synctest.Wait()
		assertRunning(t, op, "45m after same-step park events")

		laterStep := 5
		pushParkEvent(t, srv, "op-park-step", "stream_chunk", &laterStep)

		time.Sleep(29 * time.Minute)
		synctest.Wait()
		assertRunning(t, op, "29m after resume event")

		time.Sleep(2 * time.Minute)
		synctest.Wait()
		assertWatchdogError(t, op, "31m after resume event")
	})
}

func TestParkWithoutStepIndexClearsOnFirstEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newParkTestServer()
		op := initParkOperation(t, srv, "op-park-any")
		defer stopParkWatchdog(op)

		rec := parkPost(t, srv, map[string]any{
			"operationId": "op-park-any",
			"parkedUntil": parkUntilMillis(2 * time.Hour),
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d %s", rec.Code, rec.Body.String())
		}

		time.Sleep(31 * time.Minute)
		synctest.Wait()
		assertRunning(t, op, "31m after park")

		stepZero := 0
		pushParkEvent(t, srv, "op-park-any", "stream_chunk", &stepZero)

		time.Sleep(29 * time.Minute)
		synctest.Wait()
		assertRunning(t, op, "29m after first real event")

		time.Sleep(2 * time.Minute)
		synctest.Wait()
		assertWatchdogError(t, op, "31m after first real event")
	})
}

func TestParkWithZeroStepIndex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newParkTestServer()
		op := initParkOperation(t, srv, "op-park-zero")
		defer stopParkWatchdog(op)

		rec := parkPost(t, srv, map[string]any{
			"operationId": "op-park-zero",
			"parkedUntil": parkUntilMillis(2 * time.Hour),
			"stepIndex":   0,
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d %s", rec.Code, rec.Body.String())
		}

		stepZero := 0
		pushParkEvent(t, srv, "op-park-zero", "step_complete", &stepZero)

		time.Sleep(31 * time.Minute)
		synctest.Wait()
		assertRunning(t, op, "31m after same zero-step event")

		stepOne := 1
		pushParkEvent(t, srv, "op-park-zero", "stream_chunk", &stepOne)

		time.Sleep(29 * time.Minute)
		synctest.Wait()
		assertRunning(t, op, "29m after step-1 resume")

		time.Sleep(2 * time.Minute)
		synctest.Wait()
		assertWatchdogError(t, op, "31m after step-1 resume")
	})
}

func TestParkExpiresAtParkedUntil(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := newParkTestServer()
		op := initParkOperation(t, srv, "op-park-expire")
		defer stopParkWatchdog(op)

		const parkedWindow = 2 * time.Hour
		rec := parkPost(t, srv, map[string]any{
			"operationId": "op-park-expire",
			"parkedUntil": parkUntilMillis(parkedWindow),
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d %s", rec.Code, rec.Body.String())
		}

		time.Sleep(parkedWindow - time.Minute)
		synctest.Wait()
		assertRunning(t, op, "1m before parkedUntil")

		time.Sleep(2 * time.Minute)
		synctest.Wait()
		assertWatchdogError(t, op, "1m after parkedUntil")
	})
}

func TestParkTerminalOperationIsNotReactivated(t *testing.T) {
	srv := newParkTestServer()
	req := httptest.NewRequest(http.MethodPost, "/api/operations/init", strings.NewReader(
		`{"operationId":"op-park-terminal","userId":"user-1"}`))
	req.Header.Set("Authorization", "Bearer service-token")
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("init failed: %d", rec.Code)
	}
	statusReq := httptest.NewRequest(http.MethodPost, "/api/operations/update-status", strings.NewReader(
		`{"operationId":"op-park-terminal","status":"completed"}`))
	statusReq.Header.Set("Authorization", "Bearer service-token")
	statusRec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(statusRec, statusReq)
	if statusRec.Code != http.StatusOK {
		t.Fatalf("update-status failed: %d", statusRec.Code)
	}

	op := srv.getOperation("op-park-terminal")
	rec = parkPost(t, srv, map[string]any{
		"operationId": "op-park-terminal",
		"parkedUntil": parkUntilMillis(time.Hour),
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for terminal operation, got %d %s", rec.Code, rec.Body.String())
	}
	op.mu.Lock()
	watchdog := op.watchdog
	status := op.record.Status
	op.mu.Unlock()
	if watchdog != nil {
		t.Fatal("park must not rearm watchdog for a terminal operation")
	}
	if status != StatusCompleted {
		t.Fatalf("expected completed status untouched, got %s", status)
	}
}
