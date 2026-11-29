package agentclient_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/agentclient"
	"github.com/MinaryHub/KOrchestra/internal/api"
	"github.com/MinaryHub/KOrchestra/internal/mcp"
	"github.com/MinaryHub/KOrchestra/internal/store"
	"github.com/MinaryHub/KOrchestra/internal/syncbus"
)

// TestHelperStdioMCPProcess acts as a real local stdio MCP server subprocess (like kreate-mcp / Kite --mcp)
// when invoked with KAGENT_MOCK_MCP=1 during go test.
func TestHelperStdioMCPProcess(t *testing.T) {
	if os.Getenv("KAGENT_MOCK_MCP") != "1" {
		return
	}
	patchLogPath := os.Getenv("KAGENT_PATCH_LOG")
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	enc := json.NewEncoder(os.Stdout)

	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var req struct {
			JSONRPC string          `json:"jsonrpc"`
			ID      any             `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}

		// Record live twin_patch notifications pushed from KAgent!
		if req.Method == "notifications/twin_patch" {
			if patchLogPath != "" {
				f, err := os.OpenFile(patchLogPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
				if err == nil {
					_, _ = f.Write(append(req.Params, '\n'))
					_ = f.Close()
				}
			}
			continue
		}
		if req.ID == nil {
			continue // notification
		}

		switch req.Method {
		case "initialize":
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"protocolVersion": "2025-03-26",
					"serverInfo":      map[string]any{"name": "mock-kreate-mcp", "version": "1.0.0"},
					"capabilities":    map[string]any{"tools": map[string]any{}},
				},
			})
		case "tools/list":
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{
							"name":        "get_scene",
							"description": "Inspect open Kreate 3D scene",
							"inputSchema": map[string]any{"type": "object", "properties": map[string]any{}},
						},
						{
							"name":        "extrude_rib",
							"description": "Add reinforcement rib thickness in mm",
							"inputSchema": map[string]any{
								"type":       "object",
								"properties": map[string]any{"thickness_mm": map[string]any{"type": "number"}},
							},
						},
					},
				},
			})
		case "tools/call":
			var p struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			}
			_ = json.Unmarshal(req.Params, &p)
			_ = enc.Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"isError": false,
					"content": []map[string]any{{
						"type": "text",
						"text": fmt.Sprintf("kreate executed %s with %v", p.Name, p.Arguments),
					}},
				},
			})
		}
	}
	os.Exit(0)
}

func postMCP(t *testing.T, baseURL, dept, method string, params any) mcp.RPCResponse {
	t.Helper()
	raw, _ := json.Marshal(params)
	body, _ := json.Marshal(mcp.RPCRequest{JSONRPC: "2.0", ID: 1, Method: method, Params: raw})
	resp, err := http.Post(baseURL+"/mcp/"+dept, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /mcp/%s: %v", dept, err)
	}
	defer resp.Body.Close()
	var out mcp.RPCResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return out
}

func TestKAgentStdioAndHTTPFederationE2E(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Start KOrchestra Live Hub (BangDB + SyncBus + Agent Broker + Virtual MCP Hub)
	st, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	_ = st.SeedDefaultOrg(ctx)
	prj, err := st.CreateProject(ctx, "PRJ-KAGENT-01", "KAgent 연동 셀", "", nil)
	if err != nil {
		t.Fatalf("create project: %v", err)
	}
	bus := syncbus.New()
	apiSrv := api.NewServer(st, bus, api.Options{})
	hubSrv := httptest.NewServer(apiSrv)
	defer hubSrv.Close()

	// 2. Start a mock local HTTP MCP app (simulating PanelCraft AI / RobotEmulator Streamable HTTP /mcp with Bearer JWT)
	httpAppSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-jwt-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
			Params struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.ID == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case "tools/list":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"tools": []map[string]any{{"name": "jog_joint", "description": "Jog robot joint"}},
				},
			})
		case "tools/call":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"isError": false,
					"content": []map[string]any{{"type": "text", "text": "robot jogged: " + req.Params.Name}},
				},
			})
		}
	}))
	defer httpAppSrv.Close()

	// 3. Start KAgent on a DESIGN workstation bridging BOTH a real stdio subprocess (kreate) and HTTP app (robot-emulator)
	patchLog := filepath.Join(t.TempDir(), "twin_patches.jsonl")
	agent, err := agentclient.New(agentclient.Config{
		HubURL:            hubSrv.URL,
		AgentID:           "kagent-design-ws01",
		DeptCode:          "DESIGN",
		ProjectID:         prj.ID,
		HeartbeatInterval: 2 * time.Second,
		Apps: []agentclient.AppConfig{
			{
				Name:      "kreate",
				Transport: "stdio",
				Command:   os.Args[0],
				Args:      []string{"-test.run=TestHelperStdioMCPProcess"},
				Env:       []string{"KAGENT_MOCK_MCP=1", "KAGENT_PATCH_LOG=" + patchLog},
			},
			{
				Name:      "robot-emulator",
				Transport: "http",
				URL:       httpAppSrv.URL,
				AuthToken: "test-jwt-token",
			},
		},
	})
	if err != nil {
		t.Fatalf("new agent: %v", err)
	}

	agentDone := make(chan struct{})
	go func() {
		defer close(agentDone)
		_ = agent.Run(ctx)
	}()
	defer func() {
		cancel()
		<-agentDone
	}()

	// Wait until KAgent is registered AND its SSE command stream is connected
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		apps := apiSrv.Broker.ListAppsForDept("DESIGN")
		if len(apps) == 2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if got := len(apiSrv.Broker.ListAppsForDept("DESIGN")); got != 2 {
		t.Fatalf("expected 2 bridged DESIGN apps, got %d", got)
	}

	// Verify BangDB USING memory agent_presence recorded the workstation!
	memAgents, err := st.ListAgents(ctx)
	if err != nil || len(memAgents) != 1 || memAgents[0].AgentID != "kagent-design-ws01" {
		t.Fatalf("expected BangDB memory presence for kagent-design-ws01, got %+v err=%v", memAgents, err)
	}

	// 4. Verify /mcp/design dynamically exposes app.kreate.extrude_rib & app.robot-emulator.jog_joint
	listResp := postMCP(t, hubSrv.URL, "design", "tools/list", map[string]any{})
	listBytes, _ := json.Marshal(listResp.Result)
	for _, want := range []string{"app.kreate.get_scene", "app.kreate.extrude_rib", "app.robot-emulator.jog_joint"} {
		if !strings.Contains(string(listBytes), want) {
			t.Fatalf("/mcp/design tools/list missing federated tool %s: %s", want, string(listBytes))
		}
	}

	// 5. Verify RBAC isolation: /mcp/elec MUST NOT see or invoke DESIGN's app.kreate.extrude_rib!
	elecList := postMCP(t, hubSrv.URL, "elec", "tools/list", map[string]any{})
	elecBytes, _ := json.Marshal(elecList.Result)
	if strings.Contains(string(elecBytes), "app.kreate") {
		t.Fatalf("RBAC breach: /mcp/elec should not see DESIGN bridged tools: %s", string(elecBytes))
	}
	forbid := postMCP(t, hubSrv.URL, "elec", "tools/call", map[string]any{
		"name":      "app.kreate.extrude_rib",
		"arguments": map[string]any{"thickness_mm": 6},
	})
	if forbid.Error == nil || forbid.Error.Code != -32003 {
		t.Fatalf("expected RBAC error -32003 for elec->app.kreate, got %+v", forbid)
	}

	// 6. Execute stdio bridged tool via /mcp/design -> Hub SSE -> KAgent -> stdio subprocess -> result uplink!
	callResp := postMCP(t, hubSrv.URL, "design", "tools/call", map[string]any{
		"name":      "app.kreate.extrude_rib",
		"arguments": map[string]any{"project_id": prj.ID, "thickness_mm": 8},
	})
	if callResp.Error != nil {
		t.Fatalf("bridged stdio call failed: %+v", callResp.Error)
	}
	callJSON, _ := json.Marshal(callResp.Result)
	if !strings.Contains(string(callJSON), "kreate executed extrude_rib") || !strings.Contains(string(callJSON), "thickness_mm:8") {
		t.Fatalf("unexpected stdio bridged result: %s", string(callJSON))
	}

	// 7. Execute HTTP bridged tool via /mcp/design -> KAgent -> local HTTP MCP server!
	httpCall := postMCP(t, hubSrv.URL, "design", "tools/call", map[string]any{
		"name":      "app.robot-emulator.jog_joint",
		"arguments": map[string]any{"project_id": prj.ID, "j1": 45},
	})
	httpJSON, _ := json.Marshal(httpCall.Result)
	if !strings.Contains(string(httpJSON), "robot jogged: jog_joint") {
		t.Fatalf("unexpected http bridged result: %s", string(httpJSON))
	}

	// 8. Verify live Zero-Copy patch notification: Electrical patches layer:elec -> KAgent pushes notifications/twin_patch into local kreate stdio process!
	_ = postMCP(t, hubSrv.URL, "design", "tools/call", map[string]any{
		"name":      "twin.patch_layer",
		"arguments": map[string]any{"project_id": prj.ID, "entity_uid": "ent:cyl_01", "kind": "cylinder", "patch": map[string]any{"stroke_mm": 50}},
	})
	_ = postMCP(t, hubSrv.URL, "elec", "tools/call", map[string]any{
		"name":      "twin.patch_layer",
		"arguments": map[string]any{"project_id": prj.ID, "entity_uid": "ent:cyl_01", "patch": map[string]any{"valve": "SOL_Y07"}},
	})

	notifyDeadline := time.Now().Add(3 * time.Second)
	var logged string
	for time.Now().Before(notifyDeadline) {
		if b, err := os.ReadFile(patchLog); err == nil && strings.Contains(string(b), "SOL_Y07") {
			logged = string(b)
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !strings.Contains(logged, "SOL_Y07") {
		t.Fatalf("expected local stdio kreate process to receive live electrical twin_patch notification, got: %q", logged)
	}

	// 9. Verify bridged MCP call was audited in BangDB job_events_ts!
	events, err := st.QueryRecentJobEvents(ctx, prj.ID, 20)
	if err != nil {
		t.Fatalf("audit query: %v", err)
	}
	foundAudit := false
	for _, ev := range events {
		if ev.EventType == "mcp:app.kreate.extrude_rib" && ev.OK {
			foundAudit = true
		}
	}
	if !foundAudit {
		t.Fatalf("expected BangDB audit log for mcp:app.kreate.extrude_rib, got %+v", events)
	}
}
