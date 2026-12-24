package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"
)

func postUsersNotifyRaw(t *testing.T, baseURL string, token string, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, baseURL+"/api/users/notify", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func readUsersNotifyResponse(t *testing.T, resp *http.Response) map[string]any {
	t.Helper()
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200, got %d: %s", resp.StatusCode, data)
	}
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return body
}

func TestUsersNotifyDeliversUserChangedToRecipientConnections(t *testing.T) {
	_, ts, signJWT := newV2TestServer(t)
	defer ts.Close()

	wsA1 := dialV2(t, ts.URL, signJWT, "user-a")
	defer wsA1.close()
	wsA2 := dialV2(t, ts.URL, signJWT, "user-a")
	defer wsA2.close()
	wsB := dialV2(t, ts.URL, signJWT, "user-b")
	defer wsB.close()
	for _, ws := range []*testWS{wsA1, wsA2, wsB} {
		if ready := ws.readJSON(t); ready["type"] != "ready" {
			t.Fatalf("unexpected ready message: %+v", ready)
		}
	}

	for _, topic := range []string{"briefs", "notifications"} {
		resp := postUsersNotifyRaw(t, ts.URL, "service-token", []byte(`{"topic":"`+topic+`","userIds":["user-a"]}`))
		if body := readUsersNotifyResponse(t, resp); body["success"] != true {
			t.Fatalf("expected success response for %s, got %+v", topic, body)
		}
		for i, ws := range []*testWS{wsA1, wsA2} {
			message := ws.readJSON(t)
			if message["type"] != "user_changed" || message["topic"] != topic {
				t.Fatalf("connection A%d did not receive user_changed %s: %+v", i+1, topic, message)
			}
		}
		wsExpectNoMessage(t, wsB, 100*time.Millisecond)
	}
}

func TestUsersNotifyEmptyRecipientsSucceedsWithoutDelivery(t *testing.T) {
	_, ts, signJWT := newV2TestServer(t)
	defer ts.Close()

	ws := dialV2(t, ts.URL, signJWT, "user-a")
	defer ws.close()
	if ready := ws.readJSON(t); ready["type"] != "ready" {
		t.Fatalf("unexpected ready message: %+v", ready)
	}

	resp := postUsersNotifyRaw(t, ts.URL, "service-token", []byte(`{"topic":"briefs","userIds":[]}`))
	if body := readUsersNotifyResponse(t, resp); body["success"] != true {
		t.Fatalf("expected success response, got %+v", body)
	}
	wsExpectNoMessage(t, ws, 100*time.Millisecond)
}

func TestUsersNotifyRejectsMissingOrInvalidAuth(t *testing.T) {
	_, ts, _ := newV2TestServer(t)
	defer ts.Close()

	for _, test := range []struct {
		name  string
		token string
	}{
		{name: "missing token"},
		{name: "wrong token", token: "wrong-token"},
	} {
		t.Run(test.name, func(t *testing.T) {
			resp := postUsersNotifyRaw(t, ts.URL, test.token, []byte(`{"topic":"briefs","userIds":["user-a"]}`))
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("expected 401, got %d", resp.StatusCode)
			}
		})
	}
}

func TestUsersNotifyValidatesRequestBody(t *testing.T) {
	_, ts, _ := newV2TestServer(t)
	defer ts.Close()

	for _, test := range []struct {
		name string
		body string
	}{
		{name: "malformed json", body: `{"topic":`},
		{name: "missing topic", body: `{"userIds":["user-a"]}`},
		{name: "empty topic", body: `{"topic":"","userIds":["user-a"]}`},
		{name: "non-string topic", body: `{"topic":1,"userIds":["user-a"]}`},
		{name: "missing userIds", body: `{"topic":"briefs"}`},
		{name: "null userIds", body: `{"topic":"briefs","userIds":null}`},
		{name: "non-array userIds", body: `{"topic":"briefs","userIds":"user-a"}`},
		{name: "non-string userId", body: `{"topic":"briefs","userIds":["user-a",1]}`},
		{name: "null userId", body: `{"topic":"briefs","userIds":["user-a",null]}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			resp := postUsersNotifyRaw(t, ts.URL, "service-token", []byte(test.body))
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d", resp.StatusCode)
			}
		})
	}
}
