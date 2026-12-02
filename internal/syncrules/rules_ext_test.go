package syncrules_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/agentclient"
	"github.com/MinaryHub/KOrchestra/internal/api"
	"github.com/MinaryHub/KOrchestra/internal/store"
	"github.com/MinaryHub/KOrchestra/internal/syncbus"
)

// TestFullChainAutoSyncKStructElecCtrlAndKiteWriter verifies:
// 1. DESIGN layer:mech -> CAE (KStruct MCP) -> layer:cae + auto blocker NCR on low SF
// 2. ELEC layer:elec -> PROG (layer:ctrl auto-scaffold + vPLC sync_io_tags)
// 3. POST /api/projects/{id}/sync-docs -> DOCS (Kite-Writer MCP insert_content + insert_table) -> layer:doc
// 4. BangDB AES-256-XTS encryption + online Backup + KScope /signals
func TestFullChainAutoSyncKStructElecCtrlAndKiteWriter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1. Verify AES-256-XTS encrypted BangDB + Online Backup!
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	dbFile := filepath.Join(t.TempDir(), "encrypted.db")
	st, err := store.OpenWithOptions(ctx, dbFile, store.OpenOptions{EncryptionKey: key})
	if err != nil {
		t.Fatalf("open encrypted bangdb: %v", err)
	}
	defer st.Close()
	_ = st.SeedDefaultOrg(ctx)
	prj, err := st.CreateProject(ctx, "PRJ-V2-01", "풀체인 자동연동 셀", "", map[string]any{"min_safety_factor": 2.0})
	if err != nil {
		t.Fatal(err)
	}

	bus := syncbus.New()
	apiSrv := api.NewServer(st, bus, api.Options{})
	apiSrv.Sync.Start(ctx)
	hubSrv := httptest.NewServer(apiSrv)
	defer hubSrv.Close()

	// Mock KStruct MCP (returns SF=1.5 < 2.0 to trigger auto blocker NCR!)
	ksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.ID == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if req.Method == "tools/list" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"tools": []map[string]any{{"name": "solve_project"}}},
			})
			return
		}
		payload := map[string]any{"safety_factor": 1.5, "max_von_mises_mpa": 156.7, "max_disp_mm": 0.42, "verdict": "fail"}
		txt, _ := json.Marshal(payload)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0", "id": req.ID,
			"result": map[string]any{"content": []map[string]any{{"type": "text", "text": string(txt)}}},
		})
	}))
	defer ksSrv.Close()

	// Mock Kite-Writer MCP (captures insert_content + insert_table calls!)
	var kwMu sync.Mutex
	var kwCalls []string
	kwSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.ID == nil {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if req.Method == "tools/list" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": req.ID,
				"result": map[string]any{"tools": []map[string]any{{"name": "insert_content"}, {"name": "insert_table"}}},
			})
			return
		}
		kwMu.Lock()
		kwCalls = append(kwCalls, req.Params.Name)
		kwMu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0", "id": req.ID,
			"result": map[string]any{"content": []map[string]any{{"type": "text", "text": `{"ok":true}`}}},
		})
	}))
	defer kwSrv.Close()

	caeAgent, _ := agentclient.New(agentclient.Config{
		HubURL: hubSrv.URL, AgentID: "kagent-cae", DeptCode: "CAE", ProjectID: prj.ID,
		Apps: []agentclient.AppConfig{{Name: "kstruct", Transport: "http", URL: ksSrv.URL}},
	})
	docsAgent, _ := agentclient.New(agentclient.Config{
		HubURL: hubSrv.URL, AgentID: "kagent-docs", DeptCode: "DOCS", ProjectID: prj.ID,
		Apps: []agentclient.AppConfig{{Name: "kite-writer", Transport: "http", URL: kwSrv.URL}},
	})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = caeAgent.Run(ctx) }()
	go func() { defer wg.Done(); _ = docsAgent.Run(ctx) }()
	defer func() { cancel(); wg.Wait() }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if len(apiSrv.Broker.ListAppsForDept("CAE")) == 1 && len(apiSrv.Broker.ListAppsForDept("DOCS")) == 1 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	// 2. DESIGN adds bracket -> Auto-Sync triggers KStruct -> populates layer:cae + opens blocker NCR!
	postMCP(t, hubSrv.URL, "design", "tools/call", map[string]any{
		"name": "twin.patch_layer",
		"arguments": map[string]any{
			"project_id": prj.ID, "entity_uid": "ent:brk_01", "kind": "bracket", "display_name": "L 브래킷",
			"patch": map[string]any{"material": "s235"},
		},
	})
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ent, err := st.GetComposedEntity(ctx, "ent:brk_01")
		if err == nil && ent.Layers["cae"].Rev > 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	ent, _ := st.GetComposedEntity(ctx, "ent:brk_01")
	if !strings.Contains(string(ent.Layers["cae"].Data), `"safety_factor":1.5`) {
		t.Fatalf("expected KStruct layer:cae with SF 1.5, got %+v", ent.Layers["cae"])
	}
	crs, _ := st.ListChangeRequests(ctx, prj.ID)
	if len(crs) == 0 || crs[0].Severity != "blocker" || crs[0].FromDeptCode != "CAE" {
		t.Fatalf("expected auto CAE blocker NCR, got %+v", crs)
	}

	// 3. ELEC writes PLC channels -> Auto-Sync elec_to_ctrl auto-scaffolds layer:ctrl!
	postMCP(t, hubSrv.URL, "elec", "tools/call", map[string]any{
		"name": "twin.patch_layer",
		"arguments": map[string]any{
			"project_id": prj.ID, "entity_uid": "ent:brk_01",
			"patch": map[string]any{"load_tag": "BRK_01", "plc_addresses": []string{"DO:Y010"}, "terminals": []string{"-X2:010"}},
		},
	})
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		e2, err := st.GetComposedEntity(ctx, "ent:brk_01")
		if err == nil && e2.Layers["ctrl"].Rev > 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	ent, _ = st.GetComposedEntity(ctx, "ent:brk_01")
	if !strings.Contains(string(ent.Layers["ctrl"].Data), `"plc_symbol":"BRK_01_CMD"`) {
		t.Fatalf("expected auto-scaffolded layer:ctrl, got %+v", ent.Layers["ctrl"])
	}

	// 4. Trigger Kite-Writer live document sync via POST /api/projects/1/sync-docs!
	syncResp, err := http.Post(hubSrv.URL+"/api/projects/1/sync-docs", "application/json", nil)
	if err != nil || syncResp.StatusCode != http.StatusOK {
		t.Fatalf("sync-docs failed: %v %v", syncResp, err)
	}
	syncResp.Body.Close()
	kwMu.Lock()
	calls := strings.Join(kwCalls, ",")
	kwMu.Unlock()
	if calls != "insert_content,insert_table" {
		t.Fatalf("expected Kite-Writer insert_content,insert_table calls, got %q", calls)
	}

	// 5. Verify KScope /signals endpoint & BangDB online backup!
	_ = st.RecordPLCSignal(ctx, 1_700_000_001_000, prj.ID, "s1", "BRK_01_CMD", 0)
	_ = st.RecordPLCSignal(ctx, 1_700_000_002_000, prj.ID, "s1", "BRK_01_CMD", 1)
	sigResp, err := http.Get(hubSrv.URL + "/api/projects/1/signals?tag=BRK_01_CMD")
	if err != nil || sigResp.StatusCode != http.StatusOK {
		t.Fatalf("/signals failed: %v %v", sigResp, err)
	}
	var pts []store.PLCSignalPoint
	_ = json.NewDecoder(sigResp.Body).Decode(&pts)
	sigResp.Body.Close()
	if len(pts) != 2 || pts[0].Val != 0 || pts[1].Val != 1 {
		t.Fatalf("unexpected KScope signals: %+v", pts)
	}

	bakPath := filepath.Join(t.TempDir(), "online_backup.db")
	if err := st.Backup(ctx, bakPath); err != nil {
		t.Fatalf("online backup failed: %v", err)
	}
}
