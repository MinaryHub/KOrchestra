package api_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/api"
	"github.com/MinaryHub/KOrchestra/internal/mcp"
	"github.com/MinaryHub/KOrchestra/internal/store"
	"github.com/MinaryHub/KOrchestra/internal/syncbus"
)

func postMCP(t *testing.T, baseURL, dept, method string, params any) mcp.RPCResponse {
	t.Helper()
	rawParams, _ := json.Marshal(params)
	body, _ := json.Marshal(mcp.RPCRequest{
		JSONRPC: "2.0",
		ID:      1,
		Method:  method,
		Params:  rawParams,
	})
	resp, err := http.Post(baseURL+"/mcp/"+dept, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /mcp/%s: %v", dept, err)
	}
	defer resp.Body.Close()
	var out mcp.RPCResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode rpc resp: %v", err)
	}
	return out
}

func callMCPTool(t *testing.T, baseURL, dept, tool string, args map[string]any) map[string]any {
	t.Helper()
	resp := postMCP(t, baseURL, dept, "tools/call", map[string]any{
		"name":      tool,
		"arguments": args,
	})
	if resp.Error != nil {
		t.Fatalf("mcp %s/%s rpc error: %+v", dept, tool, resp.Error)
	}
	m, ok := resp.Result.(map[string]any)
	if !ok {
		t.Fatalf("unexpected mcp result: %#v", resp.Result)
	}
	return m
}

// TestSeamlessMultiDepartmentMCPLoop verifies the full zero-copy engineering flow over HTTP + SSE + Virtual MCP:
// Design (Kreate) -> Electrical (KElec) -> CAE (KStruct NCR & Gate Block) -> Programming (FactoryBuilder/vPLC)
// -> Simulation (KYNEX KPI) -> Docs (Kite-Writer live context) -> PM Gate Approval -> Audit Log + Delta Catch-up.
func TestSeamlessMultiDepartmentMCPLoop(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer st.Close()
	if err := st.SeedDefaultOrg(ctx); err != nil {
		t.Fatalf("seed: %v", err)
	}
	prj, err := st.CreateProject(ctx, "PRJ-E2E-01", "스마트 셀 E2E", "", map[string]any{"min_sf": 2.0, "target_uph": 120})
	if err != nil {
		t.Fatalf("create project: %v", err)
	}

	bus := syncbus.New()
	ts := httptest.NewServer(api.NewServer(st, bus, api.Options{}))
	defer ts.Close()

	// Verify BangDB Manager-compatible HTTP endpoint is mounted at /bangdb/v1/health
	hResp, err := http.Get(ts.URL + "/bangdb/v1/health")
	if err != nil || hResp.StatusCode != http.StatusOK {
		t.Fatalf("bangdb httpapi health failed: resp=%v err=%v", hResp, err)
	}
	hResp.Body.Close()

	// Start a live SSE subscriber representing Electrical & Simulation departments listening live!
	sseCtx, sseCancel := context.WithCancel(ctx)
	defer sseCancel()
	sseReq, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/api/projects/1/events", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("open SSE: %v", err)
	}
	defer sseResp.Body.Close()

	sseEvents := make(chan store.TwinPatchEvent, 32)
	go func() {
		sc := bufio.NewScanner(sseResp.Body)
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "data: ") {
				var ev store.TwinPatchEvent
				if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev) == nil {
					sseEvents <- ev
				}
			}
		}
	}()

	// Wait briefly until subscriber is registered
	deadline := time.Now().Add(2 * time.Second)
	for bus.SubscriberCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	// 1. DESIGN (Kreate MCP): Create PLC panel + Stopper Cylinder #1
	res := callMCPTool(t, ts.URL, "design", "twin.patch_layer", map[string]any{
		"project_id": prj.ID, "entity_uid": "ent:plc_01", "kind": "panel", "display_name": "제어반 vPLC",
		"patch": map[string]any{"pos": []int{0, 0, 0}},
	})
	if res["isError"].(bool) {
		t.Fatalf("design plc_01 failed: %v", res)
	}
	res = callMCPTool(t, ts.URL, "design", "twin.patch_layer", map[string]any{
		"project_id": prj.ID, "entity_uid": "ent:cyl_01", "kind": "cylinder", "display_name": "스토퍼 실린더 #1",
		"patch": map[string]any{"stroke_mm": 50, "pos": []int{100, 200, 0}},
	})
	if res["isError"].(bool) {
		t.Fatalf("design cyl_01 failed: %v", res)
	}

	// Verify SSE subscriber received both patches live!
	for i := 0; i < 2; i++ {
		select {
		case ev := <-sseEvents:
			if ev.Layer != "mech" {
				t.Fatalf("expected mech SSE event, got %+v", ev)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for live SSE patch #%d", i+1)
		}
	}

	// 2. RBAC check: Electrical tries to call PM-only approve_gate -> rejected at MCP Hub!
	forbid := postMCP(t, ts.URL, "elec", "tools/call", map[string]any{
		"name":      "workflow.approve_gate",
		"arguments": map[string]any{"project_id": prj.ID, "gate_no": 1},
	})
	if forbid.Error == nil || forbid.Error.Code != -32003 {
		t.Fatalf("expected MCP RBAC error -32003, got %+v", forbid)
	}

	// 3. ELEC (KElec MCP): Queries unwired devices -> sees ent:cyl_01 -> wires it + links to PLC
	unwiredRes := callMCPTool(t, ts.URL, "elec", "twin.query_unwired", map[string]any{"project_id": prj.ID})
	if !strings.Contains(unwiredRes["content"].([]any)[0].(map[string]any)["text"].(string), "ent:cyl_01") {
		t.Fatalf("expected ent:cyl_01 in unwired list: %+v", unwiredRes)
	}
	callMCPTool(t, ts.URL, "elec", "twin.patch_layer", map[string]any{
		"project_id": prj.ID, "entity_uid": "ent:cyl_01",
		"patch": map[string]any{"valve": "SOL_Y01", "sensors": []string{"LS_X01", "LS_X02"}, "terminal": "TB1-12"},
	})
	callMCPTool(t, ts.URL, "elec", "twin.link_relation", map[string]any{
		"project_id": prj.ID, "src_uid": "ent:cyl_01", "rel_type": "wired_to", "dst_uid": "ent:plc_01",
		"meta": map[string]any{"cable": "CVV-4C"},
	})

	// 4. DESIGN modifies stroke 50->80mm (NO FILE COPY); CAE runs KStruct -> SF=1.4 -> opens blocker NCR
	callMCPTool(t, ts.URL, "design", "twin.patch_layer", map[string]any{
		"project_id": prj.ID, "entity_uid": "ent:cyl_01",
		"patch": map[string]any{"stroke_mm": 80},
	})
	callMCPTool(t, ts.URL, "cae", "twin.patch_layer", map[string]any{
		"project_id": prj.ID, "entity_uid": "ent:cyl_01",
		"patch": map[string]any{"safety_factor": 1.4, "verdict": "fail"},
	})
	ncrRes := callMCPTool(t, ts.URL, "cae", "workflow.open_ncr", map[string]any{
		"project_id": prj.ID, "kind": "NCR", "severity": "blocker", "to_dept": "DESIGN",
		"target_entity": "ent:cyl_01", "title": "실린더 마운트 안전율 1.4 미달",
	})
	ncrID := int64(ncrRes["data"].(map[string]any)["id"].(float64))

	// PM tries approving Gate 1 -> blocked by BangDB trigger!
	blockedGate := callMCPTool(t, ts.URL, "pm", "workflow.approve_gate", map[string]any{"project_id": prj.ID, "gate_no": 1})
	if !blockedGate["isError"].(bool) {
		t.Fatalf("expected Gate 1 to be blocked by open blocker NCR")
	}

	// Design reinforces -> CAE re-verifies SF=2.4 & closes NCR -> PM approves Gate 1!
	callMCPTool(t, ts.URL, "design", "twin.patch_layer", map[string]any{
		"project_id": prj.ID, "entity_uid": "ent:cyl_01", "patch": map[string]any{"rib_mm": 6},
	})
	callMCPTool(t, ts.URL, "cae", "twin.patch_layer", map[string]any{
		"project_id": prj.ID, "entity_uid": "ent:cyl_01", "patch": map[string]any{"safety_factor": 2.4, "verdict": "pass"},
	})
	callMCPTool(t, ts.URL, "cae", "workflow.update_ncr", map[string]any{"cr_id": ncrID, "status": "verified"})
	approvedGate := callMCPTool(t, ts.URL, "pm", "workflow.approve_gate", map[string]any{"project_id": prj.ID, "gate_no": 1})
	if approvedGate["isError"].(bool) {
		t.Fatalf("expected Gate 1 approval to succeed after NCR verified: %+v", approvedGate)
	}

	// 5. PROG (FactoryBuilder/vPLC MCP) binds PLC logic directly from elec layer -> records PLC signal
	callMCPTool(t, ts.URL, "prog", "twin.patch_layer", map[string]any{
		"project_id": prj.ID, "entity_uid": "ent:cyl_01",
		"patch": map[string]any{"plc_symbol": "CYL01_FWD", "modbus_coil": 10, "fsm_state": "ST_CLAMP"},
	})
	callMCPTool(t, ts.URL, "prog", "sim.record_plc_signal", map[string]any{
		"project_id": prj.ID, "session_id": "fat-01", "tag_name": "CYL01_FWD", "val": 1.0,
	})

	// 6. SIM (KYNEX MCP) runs virtual commissioning using composed entity, records KPI & creates seq checkpoint
	callMCPTool(t, ts.URL, "sim", "twin.patch_layer", map[string]any{
		"project_id": prj.ID, "entity_uid": "ent:cyl_01",
		"patch": map[string]any{"uph": 128, "collisions": 0, "vplc_bound": true},
	})
	callMCPTool(t, ts.URL, "sim", "sim.record_kpi", map[string]any{
		"project_id": prj.ID, "session_id": "fat-01", "metric": "uph", "val": 128,
	})
	cpRes := callMCPTool(t, ts.URL, "sim", "workflow.create_checkpoint", map[string]any{
		"project_id": prj.ID, "name": "FAT-PASS-v1", "note": "100사이클 무충돌 통과",
	})
	if cpRes["isError"].(bool) {
		t.Fatalf("checkpoint failed: %+v", cpRes)
	}

	// 7. DOCS (Kite-Writer MCP) collects live zero-copy context and writes layer:doc binding
	liveCtx := callMCPTool(t, ts.URL, "docs", "docs.collect_live_context", map[string]any{"project_id": prj.ID})
	ctxJSON := liveCtx["content"].([]any)[0].(map[string]any)["text"].(string)
	for _, mustHave := range []string{`"stroke_mm":80`, `"valve":"SOL_Y01"`, `"safety_factor":2.4`, `"plc_symbol":"CYL01_FWD"`, `"uph":128`} {
		if !strings.Contains(ctxJSON, mustHave) {
			t.Fatalf("live Kite-Writer context missing %s:\n%s", mustHave, ctxJSON)
		}
	}
	callMCPTool(t, ts.URL, "docs", "twin.patch_layer", map[string]any{
		"project_id": prj.ID, "entity_uid": "ent:cyl_01",
		"patch": map[string]any{"doc_ref": "FAT-2026-001", "synced": true},
	})

	// 8. Offline client reconnecting with last_seq=2 recovers all subsequent deltas via /api/projects/1/delta
	dResp, err := http.Get(ts.URL + "/api/projects/1/delta?last_seq=2")
	if err != nil {
		t.Fatalf("delta fetch: %v", err)
	}
	defer dResp.Body.Close()
	var deltas []store.TwinPatchEvent
	if err := json.NewDecoder(dResp.Body).Decode(&deltas); err != nil {
		t.Fatalf("decode deltas: %v", err)
	}
	if len(deltas) < 7 {
		t.Fatalf("expected >=7 delta patches after seq=2, got %d", len(deltas))
	}

	// 9. Verify every MCP call was automatically audited in BangDB job_events_ts!
	auditEvents, err := st.QueryRecentJobEvents(ctx, prj.ID, 50)
	if err != nil || len(auditEvents) < 12 {
		t.Fatalf("expected >=12 audited MCP job events in BangDB timeseries, got %d err=%v", len(auditEvents), err)
	}
}
