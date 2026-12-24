package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

// Isolated verification tests for T-890: replay cursor/resume, gap detection,
// ahead cursor + restart recovery, and terminal replay without a buffered
// terminal event. They pin the gateway protocol behaviour against the LobeHub
// 77f6ff6 client expectations without touching production or widening buffers.

type isolatedMessage struct {
	ID        string
	Type      string
	EventType string
	Gap       bool
	Status    string
	HasGap    bool
	Raw       map[string]any
}

func decodeIsolatedMessage(raw map[string]any) isolatedMessage {
	message := isolatedMessage{Raw: raw}
	if value, ok := raw["type"].(string); ok {
		message.Type = value
	}
	if value, ok := raw["id"].(string); ok {
		message.ID = value
	}
	if event, ok := raw["event"].(map[string]any); ok {
		if value, ok := event["type"].(string); ok {
			message.EventType = value
		}
	}
	if value, ok := raw["gap"].(bool); ok {
		message.Gap = value
		message.HasGap = true
	}
	if value, ok := raw["status"].(string); ok {
		message.Status = value
	}
	return message
}

func isolatedV1ResumeMessages(t *testing.T, ts *httptest.Server, operationID string, lastEventID string) []isolatedMessage {
	t.Helper()
	ws := dialWebSocket(t, ts.URL, "/ws?operationId="+operationID)
	defer ws.close()
	ws.writeJSON(t, map[string]any{"type": "auth", "token": "service-token"})
	messages := []isolatedMessage{decodeIsolatedMessage(ws.readJSON(t))}
	ws.writeJSON(t, map[string]any{"lastEventId": lastEventID, "type": "resume", "wantStatus": true})
	for {
		message := decodeIsolatedMessage(ws.readJSON(t))
		messages = append(messages, message)
		if message.Type == "resume_complete" || message.Type == "session_complete" {
			break
		}
	}
	return messages
}

func isolatedV2SubscribeMessages(t *testing.T, ts *httptest.Server, signJWT func(string, time.Time, time.Time) string, operationID string, lastEventID string) []isolatedMessage {
	t.Helper()
	ws := dialV2(t, ts.URL, signJWT, "user-1")
	defer ws.close()
	messages := []isolatedMessage{}
	ready := decodeIsolatedMessage(ws.readJSON(t))
	if ready.Type != "ready" {
		t.Fatalf("expected ready, got %+v", ready.Raw)
	}
	subscribe := map[string]any{"operationId": operationID, "type": "subscribe"}
	if lastEventID != "" {
		subscribe["lastEventId"] = lastEventID
	}
	ws.writeJSON(t, subscribe)
	for {
		message := decodeIsolatedMessage(ws.readJSON(t))
		messages = append(messages, message)
		if message.Type == "resume_complete" {
			break
		}
	}
	return messages
}

func isolatedSummary(messages []isolatedMessage) []map[string]any {
	summary := make([]map[string]any, 0, len(messages))
	for _, message := range messages {
		entry := map[string]any{"type": message.Type}
		if message.ID != "" {
			entry["id"] = message.ID
		}
		if message.EventType != "" {
			entry["eventType"] = message.EventType
		}
		if message.HasGap {
			entry["gap"] = message.Gap
		}
		if message.Status != "" {
			entry["status"] = message.Status
		}
		summary = append(summary, entry)
	}
	return summary
}

func rawJSON(t *testing.T, value any) string {
	t.Helper()
	payload, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
}

// Scenario 1: normal disconnect/resume replays exactly N+1..M in order, without
// duplicates, reports gap=false and continues with live events.
func TestIsolatedReplayNormalResumeV1(t *testing.T) {
	_, ts := testServer()
	defer ts.Close()
	const opID = "isolated-normal-v1"
	postJSON(t, ts.URL+"/api/operations/init", map[string]any{"operationId": opID, "userId": "user-1"}, http.StatusOK)
	for _, content := range []string{"one", "two", "three"} {
		postJSON(t, ts.URL+"/api/operations/push-event", eventBody(opID, content, "stream_chunk"), http.StatusOK)
	}

	ws := dialWebSocket(t, ts.URL, "/ws?operationId="+opID)
	defer ws.close()
	ws.writeJSON(t, map[string]any{"type": "auth", "token": "service-token"})
	_ = ws.readJSON(t) // auth_success
	ws.writeJSON(t, map[string]any{"lastEventId": "1", "type": "resume", "wantStatus": true})
	replayed := []isolatedMessage{}
	for {
		message := decodeIsolatedMessage(ws.readJSON(t))
		replayed = append(replayed, message)
		if message.Type == "resume_complete" {
			break
		}
	}
	if len(replayed) != 3 || replayed[0].Type != "agent_event" || replayed[0].ID != "2" ||
		replayed[1].Type != "agent_event" || replayed[1].ID != "3" ||
		replayed[2].Type != "resume_complete" || replayed[2].HasGap == false || replayed[2].Gap != false || replayed[2].Status != "running" {
		t.Fatalf("normal v1 resume mismatch: messages=%s", rawJSON(t, isolatedSummary(replayed)))
	}
	ws.close()

	postJSON(t, ts.URL+"/api/operations/push-event", eventBody(opID, "four", "stream_chunk"), http.StatusOK)
	second := dialWebSocket(t, ts.URL, "/ws?operationId="+opID)
	defer second.close()
	second.writeJSON(t, map[string]any{"type": "auth", "token": "service-token"})
	_ = second.readJSON(t)
	second.writeJSON(t, map[string]any{"lastEventId": "3", "type": "resume", "wantStatus": true})
	messages := []isolatedMessage{}
	for {
		message := decodeIsolatedMessage(second.readJSON(t))
		messages = append(messages, message)
		if message.Type == "resume_complete" {
			break
		}
	}
	if len(messages) != 2 || messages[0].Type != "agent_event" || messages[0].ID != "4" ||
		messages[1].Type != "resume_complete" || messages[1].Gap != false {
		t.Fatalf("normal v1 second resume mismatch: messages=%s", rawJSON(t, isolatedSummary(messages)))
	}
	postJSON(t, ts.URL+"/api/operations/push-event", eventBody(opID, "five", "stream_chunk"), http.StatusOK)
	live := decodeIsolatedMessage(second.readJSON(t))
	if live.Type != "agent_event" || live.ID != "5" {
		t.Fatalf("expected live event id 5 after resume_complete: %+v", live.Raw)
	}
	t.Logf("v1 normal resume replay=%s live=%s", rawJSON(t, isolatedSummary(messages)), rawJSON(t, live.Raw))
}

func TestIsolatedReplayNormalResumeV2(t *testing.T) {
	_, ts, signJWT := newV2TestServer(t)
	defer ts.Close()
	const opID = "isolated-normal-v2"
	postJSON(t, ts.URL+"/api/operations/init", map[string]any{"operationId": opID, "userId": "user-1"}, http.StatusOK)
	for _, content := range []string{"one", "two", "three"} {
		postJSON(t, ts.URL+"/api/operations/push-event", eventBody(opID, content, "stream_chunk"), http.StatusOK)
	}

	messages := isolatedV2SubscribeMessages(t, ts, signJWT, opID, "1")
	if len(messages) != 3 || messages[0].Type != "agent_event" || messages[0].ID != "2" ||
		messages[1].Type != "agent_event" || messages[1].ID != "3" ||
		messages[2].Type != "resume_complete" || messages[2].HasGap == false || messages[2].Gap != false || messages[2].Status != "running" {
		t.Fatalf("normal v2 resume mismatch: messages=%s", rawJSON(t, isolatedSummary(messages)))
	}

	ws := dialV2(t, ts.URL, signJWT, "user-1")
	defer ws.close()
	_ = ws.readJSON(t)
	ws.writeJSON(t, map[string]any{"lastEventId": "3", "operationId": opID, "type": "subscribe"})
	complete := decodeIsolatedMessage(ws.readJSON(t))
	if complete.Type != "resume_complete" || complete.Gap != false || complete.Status != "running" {
		t.Fatalf("v2 resume from current cursor mismatch: %+v", complete.Raw)
	}
	postJSON(t, ts.URL+"/api/operations/push-event", eventBody(opID, "four", "stream_chunk"), http.StatusOK)
	live := decodeIsolatedMessage(ws.readJSON(t))
	if live.Type != "agent_event" || live.ID != "4" {
		t.Fatalf("expected live event id 4 after v2 subscribe: %+v", live.Raw)
	}
	t.Logf("v2 normal resume replay=%s current=%s live=%s", rawJSON(t, isolatedSummary(messages)), rawJSON(t, complete.Raw), rawJSON(t, live.Raw))
}

// pushIsolatedEvents seeds contiguous events directly on the operation.
func pushIsolatedEvents(srv *Server, operationID string, count int) *operation {
	op := srv.getOrCreateOperation(operationID)
	op.init(operationID, "user-1", nil)
	for i := 0; i < count; i++ {
		op.pushEvent(agentStreamEvent{OperationID: operationID, Type: "stream_chunk"})
	}
	return op
}

// Scenario 2: history trimmed ahead of the client cursor must report gap=true
// and must not pass the partial replay off as complete.
func TestIsolatedReplayGapOnTrimmedHistory(t *testing.T) {
	t.Run("v1", func(t *testing.T) {
		srv, ts := testServer()
		defer ts.Close()
		const opID = "isolated-gap-v1"
		op := pushIsolatedEvents(srv, opID, eventBufferMax+1)
		t.Cleanup(op.cleanup)

		ws := dialWebSocket(t, ts.URL, "/ws?operationId="+opID)
		defer ws.close()
		ws.writeJSON(t, map[string]any{"type": "auth", "token": "service-token"})
		_ = ws.readJSON(t)
		ws.writeJSON(t, map[string]any{"lastEventId": "1", "type": "resume", "wantStatus": true})
		replayedIDs := []string{}
		var complete isolatedMessage
		for {
			message := decodeIsolatedMessage(ws.readJSON(t))
			if message.Type == "resume_complete" {
				complete = message
				break
			}
			replayedIDs = append(replayedIDs, message.ID)
		}
		if complete.Gap != true || complete.Status != "running" {
			t.Fatalf("expected gap=true status=running, got %+v", complete.Raw)
		}
		if len(replayedIDs) != eventBufferTrim || replayedIDs[0] != "502" || replayedIDs[len(replayedIDs)-1] != "1001" {
			t.Fatalf("expected contiguous trimmed suffix 502..1001 (%d events), first=%v last=%v", eventBufferTrim, replayedIDs[0], replayedIDs[len(replayedIDs)-1])
		}
		t.Logf("v1 gap resume_complete=%s replayed=%d ids=%s..%s", rawJSON(t, complete.Raw), len(replayedIDs), replayedIDs[0], replayedIDs[len(replayedIDs)-1])
	})

	t.Run("v2", func(t *testing.T) {
		_, ts, signJWT := newV2TestServer(t)
		defer ts.Close()
		const opID = "isolated-gap-v2"
		postJSON(t, ts.URL+"/api/operations/init", map[string]any{"operationId": opID, "userId": "user-1"}, http.StatusOK)
		postJSON(t, ts.URL+"/api/operations/push-events", map[string]any{
			"operationId": opID,
			"events":      isolatedBulkEvents(opID, eventBufferMax+1),
		}, http.StatusOK)

		messages := isolatedV2SubscribeMessages(t, ts, signJWT, opID, "1")
		if len(messages) != eventBufferTrim+1 {
			t.Fatalf("expected %d replayed events + resume_complete, got %d", eventBufferTrim, len(messages))
		}
		last := messages[len(messages)-1]
		if last.Type != "resume_complete" || last.Gap != true || last.Status != "running" {
			t.Fatalf("expected v2 gap=true status=running, got %+v", last.Raw)
		}
		if messages[0].ID != "502" || messages[eventBufferTrim-1].ID != "1001" {
			t.Fatalf("unexpected v2 replay range first=%s last=%s", messages[0].ID, messages[eventBufferTrim-1].ID)
		}
		t.Logf("v2 gap resume_complete=%s replayed=%d ids=%s..%s", rawJSON(t, last.Raw), eventBufferTrim, messages[0].ID, messages[eventBufferTrim-1].ID)
	})

	t.Run("v1 terminal with gap", func(t *testing.T) {
		srv, ts := testServer()
		defer ts.Close()
		const opID = "isolated-gap-terminal-v1"
		op := pushIsolatedEvents(srv, opID, eventBufferMax+1)
		op.updateStatus(StatusCompleted, "done")
		t.Cleanup(op.cleanup)

		ws := dialWebSocket(t, ts.URL, "/ws?operationId="+opID)
		defer ws.close()
		ws.writeJSON(t, map[string]any{"type": "auth", "token": "service-token"})
		_ = ws.readJSON(t)
		ws.writeJSON(t, map[string]any{"lastEventId": "1", "type": "resume", "wantStatus": true})
		seen := []isolatedMessage{}
		for {
			message := decodeIsolatedMessage(ws.readJSON(t))
			seen = append(seen, message)
			if message.Type == "resume_complete" {
				break
			}
		}
		var complete *isolatedMessage
		hasSessionComplete := false
		for i := range seen {
			if seen[i].Type == "resume_complete" {
				complete = &seen[i]
			}
			if seen[i].Type == "session_complete" {
				hasSessionComplete = true
			}
		}
		if !hasSessionComplete || complete == nil || complete.Gap != true || complete.Status != string(StatusCompleted) {
			t.Fatalf("terminal gapped replay mismatch: messages=%s", rawJSON(t, isolatedSummary(seen)))
		}
		t.Logf("v1 terminal gap: session_complete=%v resume_complete=%s", hasSessionComplete, rawJSON(t, complete.Raw))
	})
}

func isolatedBulkEvents(operationID string, count int) []map[string]any {
	events := make([]map[string]any, 0, count)
	for i := 0; i < count; i++ {
		events = append(events, map[string]any{
			"data":        map[string]any{"content": i},
			"operationId": operationID,
			"stepIndex":   0,
			"timestamp":   time.Now().UnixMilli(),
			"type":        "stream_chunk",
		})
	}
	return events
}

// Scenario 3a: a cursor ahead of the server counter gets gap=true, and the next
// live event is still delivered.
func TestIsolatedReplayAheadCursor(t *testing.T) {
	t.Run("v1", func(t *testing.T) {
		_, ts := testServer()
		defer ts.Close()
		const opID = "isolated-ahead-v1"
		postJSON(t, ts.URL+"/api/operations/init", map[string]any{"operationId": opID, "userId": "user-1"}, http.StatusOK)
		postJSON(t, ts.URL+"/api/operations/push-event", eventBody(opID, "one", "stream_chunk"), http.StatusOK)

		ws := dialWebSocket(t, ts.URL, "/ws?operationId="+opID)
		defer ws.close()
		ws.writeJSON(t, map[string]any{"type": "auth", "token": "service-token"})
		_ = ws.readJSON(t)
		ws.writeJSON(t, map[string]any{"lastEventId": "99", "type": "resume", "wantStatus": true})
		complete := decodeIsolatedMessage(ws.readJSON(t))
		if complete.Type != "resume_complete" || complete.Gap != true || complete.Status != "running" {
			t.Fatalf("v1 ahead resume mismatch: %+v", complete.Raw)
		}
		postJSON(t, ts.URL+"/api/operations/push-event", eventBody(opID, "two", "stream_chunk"), http.StatusOK)
		live := decodeIsolatedMessage(ws.readJSON(t))
		if live.Type != "agent_event" || live.ID != "2" {
			t.Fatalf("expected live event 2 after ahead resume, got %+v", live.Raw)
		}
		t.Logf("v1 ahead resume_complete=%s live=%s", rawJSON(t, complete.Raw), rawJSON(t, live.Raw))
	})

	t.Run("v2", func(t *testing.T) {
		_, ts, signJWT := newV2TestServer(t)
		defer ts.Close()
		const opID = "isolated-ahead-v2"
		postJSON(t, ts.URL+"/api/operations/init", map[string]any{"operationId": opID, "userId": "user-1"}, http.StatusOK)
		postJSON(t, ts.URL+"/api/operations/push-event", eventBody(opID, "one", "stream_chunk"), http.StatusOK)

		ws := dialV2(t, ts.URL, signJWT, "user-1")
		defer ws.close()
		_ = ws.readJSON(t)
		ws.writeJSON(t, map[string]any{"lastEventId": "99", "operationId": opID, "type": "subscribe"})
		complete := decodeIsolatedMessage(ws.readJSON(t))
		if complete.Type != "resume_complete" || complete.Gap != true || complete.Status != "running" {
			t.Fatalf("v2 ahead resume mismatch: %+v", complete.Raw)
		}
		postJSON(t, ts.URL+"/api/operations/push-event", eventBody(opID, "two", "stream_chunk"), http.StatusOK)
		live := decodeIsolatedMessage(ws.readJSON(t))
		if live.Type != "agent_event" || live.ID != "2" {
			t.Fatalf("expected live event 2 after ahead resume, got %+v", live.Raw)
		}
		t.Logf("v2 ahead resume_complete=%s live=%s", rawJSON(t, complete.Raw), rawJSON(t, live.Raw))
	})
}

func isolatedStateServer(t *testing.T, dbPath string, jwks string) (*Server, *httptest.Server, func()) {
	t.Helper()
	srv := NewServer(Config{
		JWKSPublicKey:  jwks,
		LobeAPIBaseURL: "http://127.0.0.1:1",
		ServiceToken:   "service-token",
		StateDBPath:    dbPath,
	}, nil)
	srv.authTimeout = 2 * time.Second
	srv.heartbeatTimeout = 2 * time.Second
	srv.cleanupDelay = 5 * time.Second
	httpSrv := httptest.NewServer(srv.Routes())
	closed := false
	closeFn := func() {
		if closed {
			return
		}
		closed = true
		httpSrv.Close()
		if err := srv.Close(); err != nil {
			t.Fatalf("server close failed: %v", err)
		}
	}
	return srv, httpSrv, closeFn
}

// Scenario 3b: restart from GATEWAY_STATE_DB restores terminal status and the
// event counter, and the durable state cannot replay events that lived only in
// memory, so a stale cursor must be told gap=true.
func TestIsolatedReplayRestartRecovery(t *testing.T) {
	t.Run("v1 terminal restart", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "replay-terminal.db")
		_, first, closeFirst := isolatedStateServer(t, dbPath, "")
		const opID = "isolated-restart-terminal"
		postJSON(t, first.URL+"/api/operations/init", map[string]any{"operationId": opID, "userId": "user-1"}, http.StatusOK)
		postJSON(t, first.URL+"/api/operations/push-event", eventBody(opID, "one", "stream_chunk"), http.StatusOK)
		postJSON(t, first.URL+"/api/operations/push-event", eventBody(opID, "two", "stream_chunk"), http.StatusOK)
		postJSON(t, first.URL+"/api/operations/update-status", map[string]any{"operationId": opID, "status": "completed", "summary": "done"}, http.StatusOK)
		closeFirst()

		_, second, closeSecond := isolatedStateServer(t, dbPath, "")
		defer closeSecond()
		if status := statusOf(t, second.URL, opID); status != "completed" {
			t.Fatalf("restored HTTP status = %q, want completed", status)
		}
		// Counter was persisted as 3 (two events + terminal session_complete),
		// but the event buffer itself did not survive the process.
		stale := isolatedV1ResumeMessages(t, second, opID, "2")
		if len(stale) != 2 || stale[1].Type != "resume_complete" || stale[1].Gap != true || stale[1].Status != "completed" {
			t.Fatalf("stale cursor after restart must replay nothing and report gap=true completed: %s", rawJSON(t, isolatedSummary(stale)))
		}
		exact := isolatedV1ResumeMessages(t, second, opID, "3")
		if len(exact) != 2 || exact[1].Type != "resume_complete" || exact[1].Gap != false || exact[1].Status != "completed" {
			t.Fatalf("cursor at restored counter must report gap=false completed: %s", rawJSON(t, isolatedSummary(exact)))
		}
		ahead := isolatedV1ResumeMessages(t, second, opID, "47")
		if len(ahead) != 2 || ahead[1].Type != "resume_complete" || ahead[1].Gap != true || ahead[1].Status != "completed" {
			t.Fatalf("ahead cursor after restart must report gap=true completed: %s", rawJSON(t, isolatedSummary(ahead)))
		}
		t.Logf("v1 restart stale=%s exact=%s ahead=%s", rawJSON(t, isolatedSummary(stale)), rawJSON(t, isolatedSummary(exact)), rawJSON(t, isolatedSummary(ahead)))
	})

	t.Run("v1 unfinished restart becomes interrupted", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "replay-running.db")
		_, first, closeFirst := isolatedStateServer(t, dbPath, "")
		const opID = "isolated-restart-running"
		postJSON(t, first.URL+"/api/operations/init", map[string]any{"operationId": opID, "userId": "user-1"}, http.StatusOK)
		postJSON(t, first.URL+"/api/operations/push-event", eventBody(opID, "one", "stream_chunk"), http.StatusOK)
		postJSON(t, first.URL+"/api/operations/push-event", eventBody(opID, "two", "stream_chunk"), http.StatusOK)
		closeFirst()

		_, second, closeSecond := isolatedStateServer(t, dbPath, "")
		defer closeSecond()
		if status := statusOf(t, second.URL, opID); status != "interrupted" {
			t.Fatalf("restored HTTP status = %q, want interrupted", status)
		}
		stale := isolatedV1ResumeMessages(t, second, opID, "1")
		if len(stale) != 2 || stale[1].Type != "resume_complete" || stale[1].Gap != true || stale[1].Status != "interrupted" {
			t.Fatalf("unfinished restart stale cursor mismatch: %s", rawJSON(t, isolatedSummary(stale)))
		}
		exact := isolatedV1ResumeMessages(t, second, opID, "2")
		if len(exact) != 2 || exact[1].Type != "resume_complete" || exact[1].Gap != false || exact[1].Status != "interrupted" {
			t.Fatalf("unfinished restart exact cursor mismatch: %s", rawJSON(t, isolatedSummary(exact)))
		}
		t.Logf("v1 running restart stale=%s exact=%s", rawJSON(t, isolatedSummary(stale)), rawJSON(t, isolatedSummary(exact)))
	})

	t.Run("v2 terminal restart", func(t *testing.T) {
		jwks, signJWT := testJWTSigner(t)
		dbPath := filepath.Join(t.TempDir(), "replay-terminal-v2.db")
		_, first, closeFirst := isolatedStateServer(t, dbPath, jwks)
		const opID = "isolated-restart-terminal-v2"
		postJSON(t, first.URL+"/api/operations/init", map[string]any{"operationId": opID, "userId": "user-1"}, http.StatusOK)
		postJSON(t, first.URL+"/api/operations/push-event", eventBody(opID, "one", "stream_chunk"), http.StatusOK)
		postJSON(t, first.URL+"/api/operations/push-event", eventBody(opID, "two", "stream_chunk"), http.StatusOK)
		postJSON(t, first.URL+"/api/operations/update-status", map[string]any{"operationId": opID, "status": "completed", "summary": "done"}, http.StatusOK)
		closeFirst()

		_, second, closeSecond := isolatedStateServer(t, dbPath, jwks)
		defer closeSecond()
		stale := isolatedV2SubscribeMessages(t, second, signJWT, opID, "2")
		last := stale[len(stale)-1]
		if last.Type != "resume_complete" || last.Gap != true || last.Status != "completed" {
			t.Fatalf("v2 stale cursor after restart mismatch: %s", rawJSON(t, isolatedSummary(stale)))
		}
		exact := isolatedV2SubscribeMessages(t, second, signJWT, opID, "3")
		lastExact := exact[len(exact)-1]
		if lastExact.Type != "resume_complete" || lastExact.Gap != false || lastExact.Status != "completed" {
			t.Fatalf("v2 exact cursor after restart mismatch: %s", rawJSON(t, isolatedSummary(exact)))
		}
		t.Logf("v2 restart stale=%s exact=%s", rawJSON(t, isolatedSummary(stale)), rawJSON(t, isolatedSummary(exact)))
	})
}

// Scenario 4: terminal status remains deliverable even when the terminal
// event is gone from the event buffer (memory cleanup or an empty replay).
func TestIsolatedReplayTerminalWithoutBufferedEvent(t *testing.T) {
	clearBuffer := func(op *operation) {
		op.mu.Lock()
		op.eventBuffer = nil
		op.eventBufferBytes = 0
		op.mu.Unlock()
	}

	t.Run("v1 terminal empty buffer", func(t *testing.T) {
		srv, ts := testServer()
		defer ts.Close()
		const opID = "isolated-terminal-empty-v1"
		op := srv.getOrCreateOperation(opID)
		op.init(opID, "user-1", nil)
		op.updateStatus(StatusCompleted, "done")
		clearBuffer(op)
		t.Cleanup(op.cleanup)

		stale := isolatedV1ResumeMessages(t, ts, opID, "0")
		if len(stale) != 2 || stale[1].Type != "resume_complete" || stale[1].Gap != true || stale[1].Status != "completed" {
			t.Fatalf("terminal empty-buffer resume mismatch: %s", rawJSON(t, isolatedSummary(stale)))
		}
		exact := isolatedV1ResumeMessages(t, ts, opID, "1")
		if len(exact) != 2 || exact[1].Type != "resume_complete" || exact[1].Gap != false || exact[1].Status != "completed" {
			t.Fatalf("terminal empty-buffer exact cursor mismatch: %s", rawJSON(t, isolatedSummary(exact)))
		}
		t.Logf("v1 terminal empty-buffer stale=%s exact=%s", rawJSON(t, isolatedSummary(stale)), rawJSON(t, isolatedSummary(exact)))
	})

	t.Run("v1 terminal passive connect without resume", func(t *testing.T) {
		ws, srv := terminalReplaySocket(t, 5*time.Second, time.Second)
		defer ws.close()
		// Force the terminal event out of the buffer while the status stays terminal.
		op := srv.getOperation("terminal-replay")
		clearBuffer(op)
		ws.writeJSON(t, map[string]any{"type": "auth", "token": "service-token"})
		if auth := decodeIsolatedMessage(ws.readJSON(t)); auth.Type != "auth_success" {
			t.Fatalf("expected auth_success, got %+v", auth.Raw)
		}
		complete := decodeIsolatedMessage(ws.readJSON(t))
		if complete.Type != "resume_complete" || complete.Status != "completed" || complete.Gap != true {
			t.Fatalf("passive terminal connect with empty buffer mismatch: %+v", complete.Raw)
		}
		t.Logf("v1 passive terminal empty-buffer=%s", rawJSON(t, complete.Raw))
	})

	t.Run("v2 terminal empty buffer", func(t *testing.T) {
		srv, ts, signJWT := newV2TestServer(t)
		defer ts.Close()
		const opID = "isolated-terminal-empty-v2"
		postJSON(t, ts.URL+"/api/operations/init", map[string]any{"operationId": opID, "userId": "user-1"}, http.StatusOK)
		postJSON(t, ts.URL+"/api/operations/update-status", map[string]any{"operationId": opID, "status": "completed", "summary": "done"}, http.StatusOK)
		buffered := isolatedV2SubscribeMessages(t, ts, signJWT, opID, "0")
		lastBuffered := buffered[len(buffered)-1]
		if len(buffered) != 2 || buffered[0].Type != "session_complete" || lastBuffered.Type != "resume_complete" || lastBuffered.Status != "completed" || lastBuffered.Gap != false {
			t.Fatalf("v2 terminal replay with buffered terminal event mismatch: %s", rawJSON(t, isolatedSummary(buffered)))
		}
		op := srv.getOperation(opID)
		clearBuffer(op)
		stale := isolatedV2SubscribeMessages(t, ts, signJWT, opID, "0")
		last := stale[len(stale)-1]
		if len(stale) != 1 || last.Type != "resume_complete" || last.Status != "completed" || last.Gap != true {
			t.Fatalf("v2 terminal empty-buffer resume mismatch: %s", rawJSON(t, isolatedSummary(stale)))
		}
		exact := isolatedV2SubscribeMessages(t, ts, signJWT, opID, "1")
		lastExact := exact[len(exact)-1]
		if len(exact) != 1 || lastExact.Type != "resume_complete" || lastExact.Status != "completed" || lastExact.Gap != false {
			t.Fatalf("v2 terminal empty-buffer exact cursor mismatch: %s", rawJSON(t, isolatedSummary(exact)))
		}
		t.Logf("v2 terminal buffered=%s empty-stale=%s empty-exact=%s", rawJSON(t, isolatedSummary(buffered)), rawJSON(t, isolatedSummary(stale)), rawJSON(t, isolatedSummary(exact)))
	})

	t.Run("v1 cleanup restores terminal status", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "replay-cleanup.db")
		srv, ts, closeServer := isolatedStateServer(t, dbPath, "")
		defer closeServer()
		const opID = "isolated-terminal-cleaned"
		postJSON(t, ts.URL+"/api/operations/init", map[string]any{"operationId": opID, "userId": "user-1"}, http.StatusOK)
		postJSON(t, ts.URL+"/api/operations/update-status", map[string]any{"operationId": opID, "status": "completed", "summary": "done"}, http.StatusOK)
		// Let the async event-counter flush land before cleanup, as it does in
		// production (cleanup runs 2h after the terminal event, the flush 200ms).
		srv.stateStore.flush()
		op := srv.getOperation(opID)
		if op == nil {
			t.Fatal("expected in-memory operation before cleanup")
		}
		op.cleanup()
		if srv.getOperation(opID) != nil {
			t.Fatal("expected in-memory operation removed after cleanup")
		}
		messages := isolatedV1ResumeMessages(t, ts, opID, "0")
		if len(messages) != 2 || messages[1].Type != "resume_complete" || messages[1].Status != "completed" || messages[1].Gap != true {
			t.Fatalf("resumed after cleanup mismatch: %s", rawJSON(t, isolatedSummary(messages)))
		}
		if status := statusOf(t, ts.URL, opID); status != "completed" {
			t.Fatalf("terminal status after cleanup = %q, want completed", status)
		}
		t.Logf("v1 cleanup-restored terminal=%s", rawJSON(t, isolatedSummary(messages)))
	})
}

// A terminal status is persisted synchronously, before the async counter
// flush. The persisted counter must already include the terminal event that
// produced that status; otherwise a crash before the flush restores a counter
// one behind and a cursor at the last pre-terminal event is told gap=false
// even though the terminal control event is gone from the in-memory buffer.
func TestIsolatedTerminalPersistenceIncludesTerminalEvent(t *testing.T) {
	restoreFromStore := func(t *testing.T, store *operationStateStore, operationID string) *operation {
		t.Helper()
		srv := NewServer(Config{ServiceToken: "service-token"}, nil)
		srv.stateStore = store
		return srv.getOrCreateOperation(operationID)
	}

	t.Run("update-status", func(t *testing.T) {
		store := testStateStore(t)
		srv := NewServer(Config{ServiceToken: "service-token"}, nil)
		srv.stateStore = store
		const opID = "isolated-persist-status"
		op := srv.getOrCreateOperation(opID)
		op.init(opID, "user-1", nil)
		op.pushEvent(agentStreamEvent{OperationID: opID, Type: "stream_chunk"})
		op.pushEvent(agentStreamEvent{OperationID: opID, Type: "stream_chunk"})
		op.updateStatus(StatusCompleted, "done")
		// No flush: simulate a crash right after update-status returned.

		restored := restoreFromStore(t, store, opID)
		if restored.eventCounter != 3 {
			t.Fatalf("restored counter = %d, want 3 (including terminal event)", restored.eventCounter)
		}
		events, gap, status := restored.collectReplay("2")
		if len(events) != 0 || !gap || status != StatusCompleted {
			t.Fatalf("expected gap=true completed for cursor at pre-terminal event, got events=%d gap=%t status=%s", len(events), gap, status)
		}
		t.Logf("update-status restored counter=%d gap=%t status=%s", restored.eventCounter, gap, status)
	})

	t.Run("agent-runtime-end", func(t *testing.T) {
		store := testStateStore(t)
		srv := NewServer(Config{ServiceToken: "service-token"}, nil)
		srv.stateStore = store
		const opID = "isolated-persist-runtime-end"
		op := srv.getOrCreateOperation(opID)
		op.init(opID, "user-1", nil)
		op.pushEvent(agentStreamEvent{OperationID: opID, Type: "stream_chunk"})
		op.pushEvent(agentStreamEvent{OperationID: opID, Type: "stream_chunk"})
		op.pushEvent(agentStreamEvent{OperationID: opID, Type: "agent_runtime_end"})
		// No flush: simulate a crash right after agent_runtime_end returned.

		restored := restoreFromStore(t, store, opID)
		// event ids: 1 stream_chunk, 2 stream_chunk, 3 agent_runtime_end, 4 session_complete
		if restored.eventCounter != 4 {
			t.Fatalf("restored counter = %d, want 4 (including session_complete)", restored.eventCounter)
		}
		events, gap, status := restored.collectReplay("3")
		if len(events) != 0 || !gap || status != StatusCompleted {
			t.Fatalf("expected gap=true completed for cursor at agent_runtime_end, got events=%d gap=%t status=%s", len(events), gap, status)
		}
		t.Logf("agent-runtime-end restored counter=%d gap=%t status=%s", restored.eventCounter, gap, status)
	})
}
