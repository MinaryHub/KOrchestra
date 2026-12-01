package syncrules_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/agentclient"
	"github.com/MinaryHub/KOrchestra/internal/api"
	"github.com/MinaryHub/KOrchestra/internal/mcp"
	"github.com/MinaryHub/KOrchestra/internal/store"
	"github.com/MinaryHub/KOrchestra/internal/syncbus"
	"github.com/MinaryHub/KOrchestra/internal/syncrules"
)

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
		t.Fatalf("decode rpc: %v", err)
	}
	return out
}

// TestAutoSyncMechToPanelCraftAndKynex verifies the complete event-driven Auto-Sync loop:
// DESIGN adds/moves/orphans a conveyor -> KOrchestra automatically drives BOTH PanelCraft AI (layer:elec + BOM/IO)
// and KYNEX (place_equipment/move_equipment/remove_equipment + layer:sim + KPI timeseries + Collision->ECO).
func TestAutoSyncMechToPanelCraftAndKynex(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer st.Close()
	_ = st.SeedDefaultOrg(ctx)
	prj, err := st.CreateProject(ctx, "PRJ-AUTO-01", "자동 연동 셀", "", map[string]any{
		"panelcraft_project_id": "PRJ-BAT01",
	})
	if err != nil {
		t.Fatalf("create project: %v", err)
	}

	bus := syncbus.New()
	apiSrv := api.NewServer(st, bus, api.Options{})
	apiSrv.Sync.Start(ctx)
	hubSrv := httptest.NewServer(apiSrv)
	defer hubSrv.Close()

	// Mock PanelCraft AI Streamable HTTP MCP server matching real MinaryHub/panelcraft-ai v0.8.0 payloads
	var pcMu sync.Mutex
	var pcAddedTags []string
	pcSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
				"result": map[string]any{"tools": []map[string]any{
					{"name": "list_projects"}, {"name": "add_load_unit"},
					{"name": "get_bom_and_io_schedule"}, {"name": "run_engineering_verification"},
				}},
			})
		case "tools/call":
			var sc map[string]any
			switch req.Params.Name {
			case "add_load_unit":
				pcMu.Lock()
				pcAddedTags = append(pcAddedTags, req.Params.Arguments["tag"].(string))
				pcMu.Unlock()
				sc = map[string]any{"added_unit": req.Params.Arguments}
			case "get_bom_and_io_schedule":
				sc = map[string]any{
					"project_id":    "PRJ-BAT01",
					"bom_total_krw": 18500000,
					"plc_channels": []map[string]any{
						{"load_tag": "CONV_01", "address": "Y0010", "signal_name": "CONV_01_RUN"},
						{"load_tag": "CONV_01", "address": "X0010", "signal_name": "CONV_01_FAULT"},
					},
				}
			case "run_engineering_verification":
				sc = map[string]any{"project_id": "PRJ-BAT01", "errors": 0, "warnings": 1}
			}
			txt, _ := json.Marshal(sc)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{
					"structuredContent": sc,
					"content":           []map[string]any{{"type": "text", "text": string(txt)}},
				},
			})
		}
	}))
	defer pcSrv.Close()

	// Mock KYNEX Streamable HTTP MCP server matching real MinaryHub/Kynex PR #11 (apps/kynex/src/mcp.rs)
	var kxMu sync.Mutex
	var kxOps []string
	var kxCollisions int
	kxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
				"result": map[string]any{"tools": []map[string]any{
					{"name": "place_equipment"}, {"name": "move_equipment"},
					{"name": "remove_equipment"}, {"name": "get_state"},
				}},
			})
		case "tools/call":
			kxMu.Lock()
			kxOps = append(kxOps, req.Params.Name)
			cols := kxCollisions
			kxMu.Unlock()
			var payload map[string]any
			switch req.Params.Name {
			case "place_equipment", "move_equipment", "remove_equipment":
				payload = map[string]any{"ok": true, "args": req.Params.Arguments}
			case "get_state":
				payload = map[string]any{
					"kpi":             map[string]any{"per_hour": 132.5, "bottleneck": "ST_WELD"},
					"collision_count": cols,
				}
			}
			txt, _ := json.Marshal(payload)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"content": []map[string]any{{"type": "text", "text": string(txt)}}},
			})
		}
	}))
	defer kxSrv.Close()

	// Start ELEC KAgent (PanelCraft AI) + SIM KAgent (KYNEX)
	elecAgent, err := agentclient.New(agentclient.Config{
		HubURL: hubSrv.URL, AgentID: "kagent-elec-1", DeptCode: "ELEC", ProjectID: prj.ID,
		Apps: []agentclient.AppConfig{{Name: "panelcraft", Transport: "http", URL: pcSrv.URL}},
	})
	if err != nil {
		t.Fatal(err)
	}
	simAgent, err := agentclient.New(agentclient.Config{
		HubURL: hubSrv.URL, AgentID: "kagent-sim-1", DeptCode: "SIM", ProjectID: prj.ID,
		Apps: []agentclient.AppConfig{{Name: "kynex", Transport: "http", URL: kxSrv.URL}},
	})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = elecAgent.Run(ctx) }()
	go func() { defer wg.Done(); _ = simAgent.Run(ctx) }()
	defer func() { cancel(); wg.Wait() }()

	// Wait until both KAgents are online and SSE-connected
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(apiSrv.Broker.ListAppsForDept("ELEC")) == 1 && len(apiSrv.Broker.ListAppsForDept("SIM")) == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 1. DESIGN places a conveyor via /mcp/design -> Auto-Sync MUST populate BOTH layer:elec and layer:sim automatically!
	postMCP(t, hubSrv.URL, "design", "tools/call", map[string]any{
		"name": "twin.patch_layer",
		"arguments": map[string]any{
			"project_id": prj.ID, "entity_uid": "ent:conv_01", "kind": "conveyor", "display_name": "메인 이송 컨베이어",
			"patch": map[string]any{"position_mm": []float64{2000, 1000, 0}, "power_kw": 2.2},
		},
	})

	// Wait for background Auto-Sync to populate layer:elec and layer:sim
	deadline = time.Now().Add(5 * time.Second)
	var composed *store.TwinEntity
	for time.Now().Before(deadline) {
		ent, err := st.GetComposedEntity(ctx, "ent:conv_01")
		if err == nil && ent.Layers["elec"].Rev > 0 && ent.Layers["sim"].Rev > 0 {
			composed = ent
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if composed == nil {
		t.Fatalf("timed out waiting for Auto-Sync to populate layer:elec & layer:sim; outcomes=%+v", apiSrv.Sync.RecentOutcomes(10))
	}
	if !strings.Contains(string(composed.Layers["elec"].Data), `"load_tag":"CONV_01"`) ||
		!strings.Contains(string(composed.Layers["elec"].Data), `"Y0010"`) {
		t.Fatalf("unexpected auto-synced layer:elec: %s", string(composed.Layers["elec"].Data))
	}
	if !strings.Contains(string(composed.Layers["sim"].Data), `"uph":132.5`) {
		t.Fatalf("unexpected auto-synced layer:sim: %s", string(composed.Layers["sim"].Data))
	}

	// 2. DESIGN moves conveyor and KYNEX detects 2 collisions -> Auto-Sync calls move_equipment + auto-opens ECO!
	kxMu.Lock()
	kxCollisions = 2
	kxMu.Unlock()
	postMCP(t, hubSrv.URL, "design", "tools/call", map[string]any{
		"name": "twin.patch_layer",
		"arguments": map[string]any{
			"project_id": prj.ID, "entity_uid": "ent:conv_01",
			"patch": map[string]any{"position_mm": []float64{3500, 1000, 0}},
		},
	})

	deadline = time.Now().Add(5 * time.Second)
	var crs []store.ChangeRequest
	for time.Now().Before(deadline) {
		crs, _ = st.ListChangeRequests(ctx, prj.ID)
		if len(crs) > 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if len(crs) == 0 || crs[0].Kind != "ECO" || crs[0].FromDeptCode != "SIM" || crs[0].ToDeptCode != "DESIGN" {
		t.Fatalf("expected auto-filed SIM->DESIGN collision ECO, got %+v", crs)
	}

	// 3. DESIGN orphans conveyor -> Auto-Sync calls KYNEX remove_equipment!
	postMCP(t, hubSrv.URL, "design", "tools/call", map[string]any{
		"name":      "twin.orphan_entity",
		"arguments": map[string]any{"project_id": prj.ID, "entity_uid": "ent:conv_01", "reason": "layout swap"},
	})
	deadline = time.Now().Add(5 * time.Second)
	removed := false
	for time.Now().Before(deadline) {
		kxMu.Lock()
		for _, op := range kxOps {
			if op == "remove_equipment" {
				removed = true
			}
		}
		kxMu.Unlock()
		if removed {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !removed {
		t.Fatalf("expected KYNEX remove_equipment on orphan, ops=%v", kxOps)
	}
}

// TestLiveRealPanelCraftAIMCP runs an actual end-to-end integration against the REAL cloned
// MinaryHub/panelcraft-ai v0.8.0 Python MCP server (python3 -m backend.mcp_server) if present beside KOrchestra.
func TestLiveRealPanelCraftAIMCP(t *testing.T) {
	pcDir := filepath.Clean(filepath.Join("..", "..", "..", "panelcraft-ai"))
	if _, err := os.Stat(filepath.Join(pcDir, "backend", "mcp_server.py")); err != nil {
		t.Skipf("real panelcraft-ai checkout not found at %s (skipping live test)", pcDir)
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_ = st.SeedDefaultOrg(ctx)
	prj, err := st.CreateProject(ctx, "PRJ-LIVE-PC", "실제 PanelCraft AI 실연동 셀", "", map[string]any{
		"panelcraft_project_id": "PRJ-BAT01",
	})
	if err != nil {
		t.Fatal(err)
	}

	bus := syncbus.New()
	cfg := syncrules.DefaultConfig()
	cfg.AutoNCR = false
	apiSrv := api.NewServer(st, bus, api.Options{AutoSync: &cfg})
	apiSrv.Sync.Start(ctx)
	hubSrv := httptest.NewServer(apiSrv)
	defer hubSrv.Close()

	// Isolate PanelCraft AI's SQLite DB inside t.TempDir() so we never dirty the repo checkout!
	tmpDB := filepath.Join(t.TempDir(), "panelcraft_test.db")
	elecAgent, err := agentclient.New(agentclient.Config{
		HubURL: hubSrv.URL, AgentID: "kagent-real-panelcraft", DeptCode: "ELEC", ProjectID: prj.ID,
		Apps: []agentclient.AppConfig{{
			Name:      "panelcraft",
			Transport: "stdio",
			Command:   "python3",
			Args:      []string{"-m", "backend.mcp_server"},
			Cwd:       pcDir,
			Env:       []string{"PANELCRAFT_DB_PATH=" + tmpDB},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() { defer close(done); _ = elecAgent.Run(ctx) }()
	defer func() { cancel(); <-done }()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if len(apiSrv.Broker.ListAppsForDept("ELEC")) == 1 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	apps := apiSrv.Broker.ListAppsForDept("ELEC")
	if len(apps) != 1 || len(apps[0].Tools) < 10 {
		t.Fatalf("expected real PanelCraft AI MCP with >=10 tools, got %+v", apps)
	}

	// DESIGN adds a mechanical stopper cylinder -> Auto-Sync drives REAL PanelCraft AI Python engine!
	postMCP(t, hubSrv.URL, "design", "tools/call", map[string]any{
		"name": "twin.patch_layer",
		"arguments": map[string]any{
			"project_id": prj.ID, "entity_uid": "ent:cyl_live_01", "kind": "cylinder", "display_name": "실연동 스토퍼 실린더",
			"patch": map[string]any{"stroke_mm": 80, "position_mm": []float64{2500, 1500, 0}},
		},
	})

	deadline = time.Now().Add(10 * time.Second)
	var composed *store.TwinEntity
	for time.Now().Before(deadline) {
		ent, err := st.GetComposedEntity(ctx, "ent:cyl_live_01")
		if err == nil && ent.Layers["elec"].Rev > 0 {
			composed = ent
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if composed == nil {
		t.Fatalf("real PanelCraft AI Auto-Sync did not populate layer:elec; outcomes=%+v", apiSrv.Sync.RecentOutcomes(10))
	}

	elecJSON := string(composed.Layers["elec"].Data)
	t.Logf("REAL PanelCraft AI auto-synced layer:elec => %s", elecJSON)
	for _, want := range []string{
		`"panelcraft_project_id":"PRJ-BAT01"`,
		`"load_tag":"CYL_LIVE_01"`,
		`"load_type":"solenoid_group"`,
		`"bom_total_krw"`,
		`"plc_address"`,
		`"terminal_tag"`,
		`"wire_number"`,
	} {
		if !strings.Contains(elecJSON, want) {
			t.Fatalf("missing %s in real PanelCraft AI layer:elec: %s", want, elecJSON)
		}
	}
}
