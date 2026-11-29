package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/MinaryHub/KOrchestra/internal/store"
)

func openTestStore(t *testing.T) (*store.Store, *store.Project) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, ":memory:")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if err := st.SeedDefaultOrg(ctx); err != nil {
		t.Fatalf("seed org: %v", err)
	}
	prj, err := st.CreateProject(ctx, "PRJ-TEST-01", "테스트 자동화 셀", "https://github.com/MinaryHub/test", map[string]any{
		"min_safety_factor": 2.0,
		"target_uph":        120,
	})
	if err != nil {
		t.Fatalf("create project: %v", err)
	}
	return st, prj
}

func TestZeroCopyLayerIsolationAndRBAC(t *testing.T) {
	ctx := context.Background()
	st, prj := openTestStore(t)

	// 1. Design creates cylinder entity in layer:mech
	ev1, err := st.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID:   prj.ID,
		EntityUID:   "ent:cyl_01",
		Kind:        "cylinder",
		DisplayName: "스토퍼 실린더 #1",
		DeptCode:    "DESIGN",
		Layer:       "mech",
		Patch:       map[string]any{"stroke_mm": 50, "material": "SUS304"},
	})
	if err != nil {
		t.Fatalf("design patch mech: %v", err)
	}
	if ev1.Seq != 1 || ev1.Op != "upsert" {
		t.Fatalf("unexpected ev1: %+v", ev1)
	}

	// 2. Design CANNOT write Electrical layer (RBAC)
	_, err = st.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: prj.ID,
		EntityUID: "ent:cyl_01",
		DeptCode:  "DESIGN",
		Layer:     "elec",
		Patch:     map[string]any{"valve": "SOL_Y99"},
	})
	if !errors.Is(err, store.ErrForbiddenLayer) {
		t.Fatalf("expected ErrForbiddenLayer, got %v", err)
	}

	// 3. Electrical immediately detects unwired cylinder (zero file copy!)
	unwired, err := st.QueryUnwiredDevices(ctx, prj.ID)
	if err != nil {
		t.Fatalf("query unwired: %v", err)
	}
	if len(unwired) != 1 || unwired[0].UID != "ent:cyl_01" {
		t.Fatalf("expected ent:cyl_01 unwired, got %+v", unwired)
	}

	// 4. Electrical overlays layer:elec on the SAME entity
	_, err = st.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: prj.ID,
		EntityUID: "ent:cyl_01",
		DeptCode:  "ELEC",
		Layer:     "elec",
		Patch:     map[string]any{"valve": "SOL_Y01", "terminal": "TB1-12"},
	})
	if err != nil {
		t.Fatalf("elec patch: %v", err)
	}

	// 5. Design modifies stroke 50 -> 80mm: electrical layer must stay completely intact!
	_, err = st.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: prj.ID,
		EntityUID: "ent:cyl_01",
		DeptCode:  "DESIGN",
		Layer:     "mech",
		Patch:     map[string]any{"stroke_mm": 80},
	})
	if err != nil {
		t.Fatalf("design update stroke: %v", err)
	}

	composed, err := st.GetComposedEntity(ctx, "ent:cyl_01")
	if err != nil {
		t.Fatalf("get composed: %v", err)
	}
	if composed.Layers["mech"].Rev != 2 || !strings.Contains(string(composed.Layers["mech"].Data), `"stroke_mm":80`) || !strings.Contains(string(composed.Layers["mech"].Data), `"material":"SUS304"`) {
		t.Fatalf("mech layer merge failed: %+v %s", composed.Layers["mech"], string(composed.Layers["mech"].Data))
	}
	if composed.Layers["elec"].Rev != 1 || !strings.Contains(string(composed.Layers["elec"].Data), `"valve":"SOL_Y01"`) {
		t.Fatalf("elec layer should remain intact: %+v", composed.Layers["elec"])
	}

	// 6. Electrical unwired list is now empty; Control sees it as unbound!
	unwired, _ = st.QueryUnwiredDevices(ctx, prj.ID)
	if len(unwired) != 0 {
		t.Fatalf("expected 0 unwired, got %d", len(unwired))
	}
	unbound, err := st.QueryUnboundControlDevices(ctx, prj.ID)
	if err != nil || len(unbound) != 1 || unbound[0].UID != "ent:cyl_01" {
		t.Fatalf("expected ent:cyl_01 unbound for control, got %+v err=%v", unbound, err)
	}
}

func TestSoftOrphanAndRebindPreservesElectricalAndControl(t *testing.T) {
	ctx := context.Background()
	st, prj := openTestStore(t)

	_, _ = st.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: prj.ID, EntityUID: "ent:plc_01", Kind: "panel", DisplayName: "메인 PLC",
		DeptCode: "DESIGN", Layer: "mech", Patch: map[string]any{"pos": []int{0, 0, 0}},
	})
	_, _ = st.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: prj.ID, EntityUID: "ent:cyl_old", Kind: "cylinder", DisplayName: "구형 실린더",
		DeptCode: "DESIGN", Layer: "mech", Patch: map[string]any{"stroke_mm": 50},
	})
	_, _ = st.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: prj.ID, EntityUID: "ent:cyl_old",
		DeptCode: "ELEC", Layer: "elec", Patch: map[string]any{"valve": "SOL_Y05", "terminal": "TB2-01"},
	})
	_, _ = st.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: prj.ID, EntityUID: "ent:cyl_old",
		DeptCode: "PROG", Layer: "ctrl", Patch: map[string]any{"plc_symbol": "CYL_OLD_CMD", "modbus_coil": 25},
	})
	if _, err := st.LinkRelation(ctx, prj.ID, "ELEC", "elec", "ent:cyl_old", "wired_to", "ent:plc_01", map[string]any{"cable": "CVV-4C"}); err != nil {
		t.Fatalf("link relation: %v", err)
	}

	// Design soft-deletes old cylinder -> becomes orphaned, elec/ctrl survive!
	if _, err := st.OrphanEntity(ctx, prj.ID, "DESIGN", "ent:cyl_old", "replaced by high-thrust model"); err != nil {
		t.Fatalf("orphan: %v", err)
	}
	oldEnt, err := st.GetComposedEntity(ctx, "ent:cyl_old")
	if err != nil || oldEnt.Status != "orphaned" || oldEnt.Layers["elec"].Data == nil || oldEnt.Layers["ctrl"].Data == nil {
		t.Fatalf("orphaned entity lost layers: %+v err=%v", oldEnt, err)
	}

	// Design adds replacement cylinder; Electrical rebinds elec+ctrl+relations to new entity.
	_, _ = st.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: prj.ID, EntityUID: "ent:cyl_new", Kind: "cylinder", DisplayName: "신형 고추력 실린더",
		DeptCode: "DESIGN", Layer: "mech", Patch: map[string]any{"stroke_mm": 100},
	})
	if _, err := st.RebindEntity(ctx, prj.ID, "ELEC", "ent:cyl_old", "ent:cyl_new", []string{"elec", "ctrl"}); err != nil {
		t.Fatalf("rebind: %v", err)
	}

	newEnt, err := st.GetComposedEntity(ctx, "ent:cyl_new")
	if err != nil {
		t.Fatalf("get new ent: %v", err)
	}
	if !strings.Contains(string(newEnt.Layers["elec"].Data), `"valve":"SOL_Y05"`) {
		t.Fatalf("elec layer did not transfer: %s", string(newEnt.Layers["elec"].Data))
	}
	if !strings.Contains(string(newEnt.Layers["ctrl"].Data), `"modbus_coil":25`) {
		t.Fatalf("ctrl layer did not transfer: %s", string(newEnt.Layers["ctrl"].Data))
	}
	if len(newEnt.Relations) != 1 || newEnt.Relations[0].DstUID != "ent:plc_01" {
		t.Fatalf("relation did not transfer: %+v", newEnt.Relations)
	}

	// BangDB graph_walk from ent:plc_01 finds ent:cyl_new!
	hits, err := st.QueryImpactGraph(ctx, "ent:plc_01", 3, "both")
	if err != nil {
		t.Fatalf("graph_walk: %v", err)
	}
	found := false
	for _, h := range hits {
		if h.UID == "ent:cyl_new" && h.Depth == 1 {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected graph_walk to find ent:cyl_new at depth 1, got %+v", hits)
	}
}

func TestBangDBClosureTriggersMemoryAndTimeseries(t *testing.T) {
	ctx := context.Background()
	st, prj := openTestStore(t)

	// 1. Artifact DAG closure + cycle rejection + auto stale trigger
	cadID, err := st.RegisterArtifact(ctx, prj.ID, "DESIGN", "kreate", "cad_assembly", "cad/cell.kreate")
	if err != nil {
		t.Fatalf("reg cad: %v", err)
	}
	feaID, err := st.RegisterArtifact(ctx, prj.ID, "CAE", "kstruct", "fea_study", "fea/bracket.kst")
	if err != nil {
		t.Fatalf("reg fea: %v", err)
	}
	docID, err := st.RegisterArtifact(ctx, prj.ID, "DOCS", "kite-writer", "doc_report", "docs/report.hwpx")
	if err != nil {
		t.Fatalf("reg doc: %v", err)
	}
	if err := st.AddArtifactDep(ctx, feaID, cadID); err != nil {
		t.Fatalf("dep fea->cad: %v", err)
	}
	if err := st.AddArtifactDep(ctx, docID, feaID); err != nil {
		t.Fatalf("dep doc->fea: %v", err)
	}
	// Cycle (cad -> doc -> fea -> cad) must be rejected by BangDB CREATE CLOSURE!
	if err := st.AddArtifactDep(ctx, cadID, docID); err == nil {
		t.Fatalf("expected BangDB closure to reject dependency cycle")
	}

	// Publishing new CAD release must auto-mark FEA and DOC as is_stale=1 via trg_release_mark_stale!
	if err := st.PublishArtifactRelease(ctx, cadID, 1, "CAD-v1.0", "sha256:aaa", "DESIGN", nil); err != nil {
		t.Fatalf("publish cad: %v", err)
	}
	downstream, err := st.QueryDownstreamArtifacts(ctx, cadID)
	if err != nil || len(downstream) != 2 {
		t.Fatalf("expected 2 downstream artifacts, got %+v err=%v", downstream, err)
	}
	for _, d := range downstream {
		if !d.IsStale {
			t.Fatalf("expected downstream %s to be marked stale by trigger", d.LogicalKey)
		}
	}

	// 2. Stage-Gate blocked by stale artifacts AND open blocker NCR via trg_gate_block_open_ncr!
	if err := st.ApproveGate(ctx, prj.ID, 1, "PM", nil); err == nil || !strings.Contains(err.Error(), "stale") {
		t.Fatalf("expected gate blocked by stale artifacts, got %v", err)
	}
	// Clear stale by publishing FEA and DOC
	_ = st.PublishArtifactRelease(ctx, feaID, 1, "FEA-v1.0", "sha256:bbb", "CAE", map[string]any{"sf": 2.4})
	_ = st.PublishArtifactRelease(ctx, docID, 1, "DOC-v1.0", "sha256:ccc", "DOCS", nil)

	// Open a blocker NCR from CAE -> DESIGN; check dept_tree closure under "ENG" head sees it!
	ncr, err := st.OpenChangeRequest(ctx, prj.ID, "NCR", "blocker", "CAE", "DESIGN", "", "안전율 1.4 미달", map[string]any{"sf": 1.4})
	if err != nil {
		t.Fatalf("open ncr: %v", err)
	}
	engCRs, err := st.ListDeptTreeOpenChangeRequests(ctx, prj.ID, "ENG")
	if err != nil || len(engCRs) != 1 || engCRs[0].ID != ncr.ID {
		t.Fatalf("expected ENG dept_tree closure to surface DESIGN NCR, got %+v err=%v", engCRs, err)
	}
	// Gate must now be blocked by blocker NCR!
	if err := st.ApproveGate(ctx, prj.ID, 1, "PM", nil); err == nil || !strings.Contains(err.Error(), "blocker") {
		t.Fatalf("expected gate blocked by blocker NCR, got %v", err)
	}
	// Verify NCR -> Gate approval now succeeds!
	if err := st.UpdateChangeRequestStatus(ctx, ncr.ID, "verified"); err != nil {
		t.Fatalf("verify ncr: %v", err)
	}
	if err := st.ApproveGate(ctx, prj.ID, 1, "PM", map[string]any{"note": "Gate 1 통과"}); err != nil {
		t.Fatalf("expected gate approval to succeed, got %v", err)
	}

	// 3. USING memory: KAgent heartbeat
	if err := st.HeartbeatAgent(ctx, "kagent-design-pc1", 2, "WORKSTATION-01", "online", []string{"kreate:0.9", "kstruct:1.2"}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
	agents, err := st.ListAgents(ctx)
	if err != nil || len(agents) != 1 || agents[0].Hostname != "WORKSTATION-01" {
		t.Fatalf("unexpected agents: %+v err=%v", agents, err)
	}

	// 4. USING timeseries + time_bucket aggregation
	baseTS := int64(1_700_000_000_000)
	_ = st.RecordSimKPI(ctx, baseTS+10_000, prj.ID, "sess-1", "uph", 120)
	_ = st.RecordSimKPI(ctx, baseTS+20_000, prj.ID, "sess-1", "uph", 130)
	_ = st.RecordSimKPI(ctx, baseTS+70_000, prj.ID, "sess-1", "uph", 140)
	buckets, err := st.QueryKPIBuckets(ctx, prj.ID, "uph", 60_000)
	if err != nil || len(buckets) != 2 {
		t.Fatalf("expected 2 time_buckets, got %+v err=%v", buckets, err)
	}
	if buckets[0].AvgVal != 125 || buckets[0].Samples != 2 || buckets[1].AvgVal != 140 {
		t.Fatalf("unexpected bucket aggregates: %+v", buckets)
	}
}
