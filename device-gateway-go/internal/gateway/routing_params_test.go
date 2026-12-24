package gateway

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type routedClient struct {
	msgs chan map[string]any
	name string
	ws   *testWS
}

func newRoutingTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := NewServer(Config{ServiceToken: "service-token"}, nil)
	srv.authTimeout = time.Second
	httpSrv := httptest.NewServer(srv.Routes())
	t.Cleanup(httpSrv.Close)
	return httpSrv
}

func connectRoutingClients(t *testing.T, serverURL, userID, deviceID string, channels ...string) []*routedClient {
	t.Helper()
	clients := make([]*routedClient, 0, len(channels))
	for _, channel := range channels {
		connID := channel + "-1"
		ws := dialTestWS(t, serverURL, fmt.Sprintf(
			"/ws?userId=%s&deviceId=%s&connectionId=%s&channel=%s",
			userID, deviceID, connID, channel,
		))
		ws.sendJSON(t, map[string]any{"type": "auth", "token": "service-token"})
		assertWSJSON(t, ws, map[string]any{"type": "auth_success"})
		client := &routedClient{
			msgs: make(chan map[string]any, 16),
			name: channel,
			ws:   ws,
		}
		go client.readLoop()
		clients = append(clients, client)
	}
	t.Cleanup(func() {
		for _, client := range clients {
			client.ws.close()
		}
	})
	return clients
}

func (c *routedClient) readLoop() {
	for {
		opcode, payload, err := readRoutingFrame(c.ws)
		if err != nil {
			return
		}
		if opcode != wsTextMessage {
			continue
		}
		var msg map[string]any
		if json.Unmarshal(payload, &msg) == nil {
			c.msgs <- msg
		}
	}
}

func readRoutingFrame(ws *testWS) (byte, []byte, error) {
	_ = ws.conn.SetReadDeadline(time.Time{})
	header := make([]byte, 2)
	if _, err := io.ReadFull(ws.br, header); err != nil {
		return 0, nil, err
	}
	opcode := header[0] & 0x0f
	length := uint64(header[1] & 0x7f)
	if length == 126 {
		buf := make([]byte, 2)
		if _, err := io.ReadFull(ws.br, buf); err != nil {
			return 0, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(buf))
	} else if length == 127 {
		buf := make([]byte, 8)
		if _, err := io.ReadFull(ws.br, buf); err != nil {
			return 0, nil, err
		}
		length = binary.BigEndian.Uint64(buf)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(ws.br, payload); err != nil {
		return 0, nil, err
	}
	return opcode, payload, nil
}

type routedHTTPResult struct {
	body   map[string]any
	status int
	text   string
}

func startRoutingPOST(url, body string) <-chan routedHTTPResult {
	resultCh := make(chan routedHTTPResult, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
		if err != nil {
			resultCh <- routedHTTPResult{text: err.Error()}
			return
		}
		req.Header.Set("Authorization", "Bearer service-token")
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			resultCh <- routedHTTPResult{text: err.Error()}
			return
		}
		defer res.Body.Close()
		raw, _ := io.ReadAll(res.Body)
		var parsed map[string]any
		_ = json.Unmarshal(raw, &parsed)
		resultCh <- routedHTTPResult{body: parsed, status: res.StatusCode, text: string(raw)}
	}()
	return resultCh
}

func respondRoutingRequest(t *testing.T, client *routedClient, request map[string]any) {
	t.Helper()
	requestID, _ := request["requestId"].(string)
	switch request["type"] {
	case "tool_call_request":
		client.ws.sendJSON(t, map[string]any{
			"requestId": requestID,
			"result":    map[string]any{"content": "from " + client.name, "success": true},
			"type":      "tool_call_response",
		})
	case "rpc_request":
		client.ws.sendJSON(t, map[string]any{
			"requestId": requestID,
			"result":    map[string]any{"data": map[string]any{"handledBy": client.name}, "success": true},
			"type":      "rpc_response",
		})
	case "system_info_request":
		client.ws.sendJSON(t, map[string]any{
			"requestId": requestID,
			"result":    map[string]any{"success": true, "systemInfo": map[string]any{"handledBy": client.name}},
			"type":      "system_info_response",
		})
	case "message_api_request":
		client.ws.sendJSON(t, map[string]any{
			"requestId": requestID,
			"result":    map[string]any{"content": client.name, "success": true},
			"type":      "message_api_response",
		})
	case "agent_run_request":
		client.ws.sendJSON(t, map[string]any{
			"operationId": request["operationId"],
			"status":      "accepted",
			"type":        "agent_run_ack",
		})
	}
}

func runRoutingRequest(
	t *testing.T,
	clients []*routedClient,
	resultCh <-chan routedHTTPResult,
	wait time.Duration,
) (*routedClient, map[string]any, routedHTTPResult) {
	t.Helper()
	deadline := time.Now().Add(wait)
	var got *routedClient
	var request map[string]any
	for got == nil && time.Now().Before(deadline) {
		select {
		case res := <-resultCh:
			return nil, nil, res
		default:
		}
		for _, client := range clients {
			select {
			case msg := <-client.msgs:
				got = client
				request = msg
			default:
			}
			if got != nil {
				break
			}
		}
		if got == nil {
			time.Sleep(5 * time.Millisecond)
		}
	}
	if got != nil {
		respondRoutingRequest(t, got, request)
	}
	select {
	case res := <-resultCh:
		return got, request, res
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the gateway HTTP response")
		return nil, nil, routedHTTPResult{}
	}
}

func expectNoRoutingDelivery(t *testing.T, client *routedClient, wait time.Duration) {
	t.Helper()
	select {
	case msg := <-client.msgs:
		t.Fatalf("%s unexpectedly received %#v", client.name, msg)
	case <-time.After(wait):
	}
}

func TestDeviceRoutingNoFilterDefaultsToCLI(t *testing.T) {
	serverURL := newRoutingTestServer(t).URL
	clients := connectRoutingClients(t, serverURL, "u1", "d1", "desktop", "cli")
	desktop, cli := clients[0], clients[1]

	toolResult := startRoutingPOST(serverURL+"/api/device/tool-call", `{
		"userId":"u1","deviceId":"d1","timeout":5000,
		"toolCall":{"identifier":"builtin","apiName":"echo","arguments":"{}"}
	}`)
	got, _, res := runRoutingRequest(t, clients, toolResult, time.Second)
	if got != cli {
		t.Fatalf("unfiltered tool call should prefer cli, got %v", got)
	}
	if res.status != http.StatusOK || res.body["content"] != "from cli" {
		t.Fatalf("unexpected unfiltered tool call response: %d %#v", res.status, res.body)
	}
	expectNoRoutingDelivery(t, desktop, 100*time.Millisecond)

	rpcResult := startRoutingPOST(serverURL+"/api/device/rpc", `{
		"userId":"u1","deviceId":"d1","method":"initWorkspace","timeout":500
	}`)
	got, _, res = runRoutingRequest(t, clients, rpcResult, time.Second)
	if got != cli {
		t.Fatalf("unfiltered RPC should prefer cli, got %v", got)
	}
	if res.status != http.StatusOK {
		t.Fatalf("unexpected unfiltered RPC response: %d %#v", res.status, res.body)
	}
	expectNoRoutingDelivery(t, desktop, 100*time.Millisecond)
}

func TestDeviceRoutingClientKindsFilter(t *testing.T) {
	serverURL := newRoutingTestServer(t).URL

	t.Run("tool call routes to desktop only", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/tool-call", `{
			"userId":"u1","deviceId":"d1","clientKinds":["desktop"],"timeout":5000,
			"toolCall":{"identifier":"lobe-browser","apiName":"navigate","arguments":"{}"}
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "desktop" {
			t.Fatalf("clientKinds=[desktop] tool call should reach desktop, got %v", got)
		}
		if res.status != http.StatusOK || res.body["content"] != "from desktop" {
			t.Fatalf("unexpected tool call response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[0], 100*time.Millisecond)
	})

	t.Run("rpc routes to desktop only", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","clientKinds":["desktop"],"method":"getAppUpdateState","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "desktop" {
			t.Fatalf("clientKinds=[desktop] RPC should reach desktop, got %v", got)
		}
		if res.status != http.StatusOK {
			t.Fatalf("unexpected RPC response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[0], 100*time.Millisecond)
	})

	t.Run("rpc routes to cli only", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "desktop", "cli")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","clientKinds":["cli"],"method":"initWorkspace","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "cli" {
			t.Fatalf("clientKinds=[cli] RPC should reach cli, got %v", got)
		}
		if res.status != http.StatusOK {
			t.Fatalf("unexpected RPC response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[0], 100*time.Millisecond)
	})

	t.Run("desktop-dev satisfies desktop client kind", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop-dev")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","clientKinds":["desktop"],"method":"getAppUpdateState","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "desktop-dev" {
			t.Fatalf("desktop-dev should satisfy clientKinds=[desktop], got %v", got)
		}
		if res.status != http.StatusOK {
			t.Fatalf("unexpected RPC response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[0], 100*time.Millisecond)
	})

	t.Run("system info routes to desktop only", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/system-info", `{
			"userId":"u1","deviceId":"d1","clientKinds":["desktop"],"timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "desktop" {
			t.Fatalf("clientKinds=[desktop] system-info should reach desktop, got %v", got)
		}
		if res.status != http.StatusOK {
			t.Fatalf("unexpected system-info response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[0], 100*time.Millisecond)
	})

	t.Run("message api routes to desktop only", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/message-api", `{
			"userId":"u1","deviceId":"d1","clientKinds":["desktop"],"timeout":500,
			"api":{"platform":"imessage","apiName":"sendText","payload":{"message":"hi"}}
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "desktop" {
			t.Fatalf("clientKinds=[desktop] message-api should reach desktop, got %v", got)
		}
		if res.status != http.StatusOK || res.body["content"] != "desktop" {
			t.Fatalf("unexpected message-api response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[0], 100*time.Millisecond)
	})

	t.Run("agent run routes to desktop only", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/agent/run", `{
			"userId":"u1","deviceId":"d1","operationId":"op-route-1","agentType":"codex",
			"clientKinds":["desktop"],"jwt":"jwt-1","prompt":"run","topicId":"topic-1","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "desktop" {
			t.Fatalf("clientKinds=[desktop] agent run should reach desktop, got %v", got)
		}
		if res.status != http.StatusOK || res.body["success"] != true {
			t.Fatalf("unexpected agent run response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[0], 100*time.Millisecond)
	})
}

func TestDeviceRoutingChannelPreference(t *testing.T) {
	serverURL := newRoutingTestServer(t).URL

	t.Run("channel desktop prefers desktop", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","channel":"desktop","method":"getAppUpdateState","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "desktop" {
			t.Fatalf("channel=desktop RPC should prefer desktop, got %v", got)
		}
		if res.status != http.StatusOK {
			t.Fatalf("unexpected RPC response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[0], 100*time.Millisecond)
	})

	t.Run("channel cli prefers cli", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "desktop", "cli")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","channel":"cli","method":"initWorkspace","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "cli" {
			t.Fatalf("channel=cli RPC should prefer cli, got %v", got)
		}
		if res.status != http.StatusOK {
			t.Fatalf("unexpected RPC response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[0], 100*time.Millisecond)
	})

	t.Run("unknown channel falls back to dispatch priority", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","channel":"phone","method":"initWorkspace","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "cli" {
			t.Fatalf("unknown channel should fall back to normal priority (cli), got %v", got)
		}
		if res.status != http.StatusOK {
			t.Fatalf("unexpected RPC response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[1], 100*time.Millisecond)
	})

	t.Run("clientKinds wins over conflicting channel", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","channel":"cli","clientKinds":["desktop"],
			"method":"getAppUpdateState","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "desktop" {
			t.Fatalf("clientKinds should win over a conflicting channel hint, got %v", got)
		}
		if res.status != http.StatusOK {
			t.Fatalf("unexpected RPC response: %d %#v", res.status, res.body)
		}
		expectNoRoutingDelivery(t, clients[0], 100*time.Millisecond)
	})

	t.Run("missing preferred channel falls back when only desktop is online", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","channel":"cli","method":"initWorkspace","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got == nil || got.name != "desktop" {
			t.Fatalf("missing preferred channel should fall back to the live desktop, got %v", got)
		}
		if res.status != http.StatusOK {
			t.Fatalf("unexpected RPC response: %d %#v", res.status, res.body)
		}
	})
}

func TestDeviceRoutingNoCapableConnection(t *testing.T) {
	serverURL := newRoutingTestServer(t).URL

	assertNoCapable := func(t *testing.T, got *routedClient, res routedHTTPResult) {
		t.Helper()
		if got != nil {
			t.Fatalf("no-capable request must not be delivered, got %s %#v", got.name, res)
		}
		if res.status != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 NO_CAPABLE_CONNECTION, got %d %s", res.status, res.text)
		}
		if res.body["error"] != "NO_CAPABLE_CONNECTION" || res.body["success"] != false {
			t.Fatalf("unexpected no-capable body: %#v", res.body)
		}
		kinds, ok := res.body["clientKinds"].([]any)
		if !ok || len(kinds) != 1 || kinds[0] != "mobile" {
			t.Fatalf("expected requested clientKinds in body, got %#v", res.body["clientKinds"])
		}
		channels, ok := res.body["channels"].([]any)
		if !ok || len(channels) != 2 || channels[0] != "cli" || channels[1] != "desktop" {
			t.Fatalf("expected connected channels in body, got %#v", res.body["channels"])
		}
	}

	t.Run("rpc with nonexistent clientKind", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","clientKinds":["mobile"],"method":"initWorkspace","timeout":200
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		assertNoCapable(t, got, res)
		expectNoRoutingDelivery(t, clients[0], 50*time.Millisecond)
		expectNoRoutingDelivery(t, clients[1], 50*time.Millisecond)
	})

	t.Run("tool call with nonexistent clientKind", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/tool-call", `{
			"userId":"u1","deviceId":"d1","clientKinds":["mobile"],"timeout":5000,
			"toolCall":{"identifier":"builtin","apiName":"echo","arguments":"{}"}
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		assertNoCapable(t, got, res)
		expectNoRoutingDelivery(t, clients[0], 50*time.Millisecond)
		expectNoRoutingDelivery(t, clients[1], 50*time.Millisecond)
	})

	t.Run("system info with nonexistent clientKind", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/system-info", `{
			"userId":"u1","deviceId":"d1","clientKinds":["mobile"],"timeout":200
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		assertNoCapable(t, got, res)
		expectNoRoutingDelivery(t, clients[0], 50*time.Millisecond)
		expectNoRoutingDelivery(t, clients[1], 50*time.Millisecond)
	})

	t.Run("agent run with nonexistent clientKind", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/agent/run", `{
			"userId":"u1","deviceId":"d1","operationId":"op-no-cap","agentType":"codex",
			"clientKinds":["mobile"],"jwt":"jwt-1","prompt":"run","topicId":"topic-1","timeout":200
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		assertNoCapable(t, got, res)
		expectNoRoutingDelivery(t, clients[0], 50*time.Millisecond)
		expectNoRoutingDelivery(t, clients[1], 50*time.Millisecond)
	})

	t.Run("unknown device remains DEVICE_NOT_FOUND", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "desktop")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"missing","clientKinds":["desktop"],"method":"initWorkspace","timeout":200
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got != nil {
			t.Fatalf("unknown device request must not be delivered, got %s", got.name)
		}
		if res.status != http.StatusServiceUnavailable || res.body["error"] != "DEVICE_NOT_FOUND" {
			t.Fatalf("expected DEVICE_NOT_FOUND, got %d %s", res.status, res.text)
		}
	})
}

func TestDeviceRoutingClientKindsParseFailure(t *testing.T) {
	serverURL := newRoutingTestServer(t).URL

	t.Run("non-array clientKinds is rejected", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli")
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","clientKinds":"desktop","method":"initWorkspace","timeout":200
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got != nil {
			t.Fatalf("malformed clientKinds must not be delivered, got %s", got.name)
		}
		if res.status != http.StatusBadRequest {
			t.Fatalf("expected 400 for malformed clientKinds, got %d %s", res.status, res.text)
		}
	})

	t.Run("missing or empty clientKinds does not filter", func(t *testing.T) {
		for _, field := range []string{"", `,"clientKinds":[]`, `,"clientKinds":null`} {
			clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli")
			resCh := startRoutingPOST(serverURL+"/api/device/rpc", fmt.Sprintf(`{
				"userId":"u1","deviceId":"d1"%s,"method":"initWorkspace","timeout":500
			}`, field))
			got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
			if got == nil || got.name != "cli" || res.status != http.StatusOK {
				t.Fatalf("clientKinds=%q should not filter: got=%v status=%d", field, got, res.status)
			}
		}
	})
}

func TestDeviceRoutingWorkspaceIDDoesNotFilterPersonalPool(t *testing.T) {
	serverURL := newRoutingTestServer(t).URL
	cli := connectRoutingClients(t, serverURL, "u1", "d1", "cli")
	desktop := connectRoutingClients(t, serverURL, "u1", "d2", "desktop")

	statusCh := startRoutingPOST(serverURL+"/api/device/status", `{
		"userId":"u1","workspaceId":"w1"
	}`)
	status := <-statusCh
	if status.status != http.StatusOK || status.body["deviceCount"] != float64(2) {
		t.Fatalf("workspaceId must not split the personal pool: %d %#v", status.status, status.body)
	}

	missingUserCh := startRoutingPOST(serverURL+"/api/device/status", `{"workspaceId":"w1"}`)
	missingUser := <-missingUserCh
	if missingUser.status != http.StatusBadRequest || missingUser.text != "Missing userId" {
		t.Fatalf("workspaceId must not replace userId: %d %q", missingUser.status, missingUser.text)
	}

	for _, workspaceID := range []string{"w1", "w2"} {
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", fmt.Sprintf(`{
			"userId":"u1","deviceId":"d1","workspaceId":%q,"method":"initWorkspace","timeout":500
		}`, workspaceID))
		got, _, res := runRoutingRequest(t, append(cli, desktop...), resCh, time.Second)
		if got == nil || got.name != "cli" || res.status != http.StatusOK {
			t.Fatalf("workspaceId=%s should not redirect a personal device: got=%v status=%d", workspaceID, got, res.status)
		}
		expectNoRoutingDelivery(t, desktop[0], 50*time.Millisecond)
	}

	ws := dialTestWS(t, serverURL, "/ws?userId=u1&workspaceId=w1&deviceId=d3&connectionId=d3-cli&channel=cli")
	defer ws.close()
	ws.sendJSON(t, map[string]any{"type": "auth", "token": "service-token"})
	assertWSJSON(t, ws, map[string]any{"type": "auth_success"})

	statusCh = startRoutingPOST(serverURL+"/api/device/status", `{
		"userId":"u1","workspaceId":"w1"
	}`)
	status = <-statusCh
	if status.status != http.StatusOK || status.body["deviceCount"] != float64(3) {
		t.Fatalf("workspaceId WS query must still register in the personal user hub: %d %#v", status.status, status.body)
	}
}

func TestDeviceRoutingUnknownChannelFallback(t *testing.T) {
	serverURL := newRoutingTestServer(t).URL

	t.Run("matched known channel beats unknown-channel fallback", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "", "desktop")
		unknown, desktop := clients[0], clients[1]
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","clientKinds":["desktop"],"method":"getAppUpdateState","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got != desktop || res.status != http.StatusOK {
			t.Fatalf("matched desktop should win over unknown channel: got=%v status=%d %s", got, res.status, res.text)
		}
		expectNoRoutingDelivery(t, unknown, 50*time.Millisecond)
	})

	t.Run("empty channel is fallback when no known channel matches", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "")
		cli, unknown := clients[0], clients[1]
		resCh := startRoutingPOST(serverURL+"/api/device/rpc", `{
			"userId":"u1","deviceId":"d1","clientKinds":["desktop"],"method":"getAppUpdateState","timeout":500
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got != unknown || res.status != http.StatusOK {
			t.Fatalf("empty channel should be used as fallback: got=%v status=%d %s", got, res.status, res.text)
		}
		expectNoRoutingDelivery(t, cli, 50*time.Millisecond)
	})

	t.Run("non-standard channel is fallback on tool call", func(t *testing.T) {
		clients := connectRoutingClients(t, serverURL, "u1", "d1", "cli", "phone")
		cli, phone := clients[0], clients[1]
		resCh := startRoutingPOST(serverURL+"/api/device/tool-call", `{
			"userId":"u1","deviceId":"d1","clientKinds":["desktop"],"timeout":5000,
			"toolCall":{"identifier":"builtin","apiName":"echo","arguments":"{}"}
		}`)
		got, _, res := runRoutingRequest(t, clients, resCh, time.Second)
		if got != phone || res.status != http.StatusOK || res.body["content"] != "from phone" {
			t.Fatalf("non-standard channel should be used as fallback: got=%v status=%d %s", got, res.status, res.text)
		}
		expectNoRoutingDelivery(t, cli, 50*time.Millisecond)
	})
}
