package syncrules

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/store"
)

// runMechToKStruct triggers connected KStruct MCP (solve_project) on mechanical changes,
// records layer:cae, and automatically files a blocker NCR if safety_factor < min_safety_factor.
func (e *Engine) runMechToKStruct(ctx context.Context, cfg Config, ev store.TwinPatchEvent) *RuleOutcome {
	start := time.Now()
	out := &RuleOutcome{
		Rule:       "mech_to_kstruct",
		ProjectID:  ev.ProjectID,
		EntityUID:  ev.EntityUID,
		TriggerSeq: ev.Seq,
	}

	if !e.hasApp("CAE", cfg.KStructApp) {
		out.Skipped = true
		out.Summary = "KStruct agent offline"
		return out
	}

	ent, err := e.store.GetComposedEntity(ctx, ev.EntityUID)
	if err != nil || ent.Status != "active" {
		out.Skipped = true
		return out
	}

	var mech map[string]any
	if l, ok := ent.Layers["mech"]; ok {
		_ = json.Unmarshal(l.Data, &mech)
	}
	solveArgs := map[string]any{
		"entity_uid": ent.UID,
		"mesh":       "coarse",
	}
	if p, ok := mech["kst_path"].(string); ok && p != "" {
		solveArgs["project_path"] = p
	} else {
		solveArgs["sample"] = "bracket"
	}
	if mat, ok := mech["material"].(string); ok && mat != "" {
		solveArgs["material_id"] = strings.ToLower(mat)
	}

	res, err := e.callRemoteTool(ctx, "CAE", cfg.KStructApp, "solve_project", solveArgs)
	if err != nil {
		out.Error = err.Error()
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}

	sf, _ := findMetricFloat(res, "safety_factor")
	peakVM, _ := findMetricFloat(res, "max_von_mises_mpa", "peak_vm_mpa")
	maxDisp, _ := findMetricFloat(res, "max_disp_mm")
	verdict := findString(res, "verdict")
	if verdict == "" {
		if sf >= 2.0 {
			verdict = "pass"
		} else {
			verdict = "fail"
		}
	}

	caeEv, err := e.store.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: ev.ProjectID,
		EntityUID: ent.UID,
		DeptCode:  "CAE",
		Layer:     "cae",
		Patch: map[string]any{
			"safety_factor":     sf,
			"max_von_mises_mpa": peakVM,
			"max_disp_mm":       maxDisp,
			"verdict":           verdict,
			"synced_by":         "autosync:mech_to_kstruct",
		},
	})
	if err != nil {
		out.Error = err.Error()
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}
	e.bus.Publish(*caeEv)

	minSF := 2.0
	if prj, err := e.store.GetProject(ctx, ev.ProjectID); err == nil && len(prj.Requirements) > 0 {
		var reqs map[string]any
		if json.Unmarshal(prj.Requirements, &reqs) == nil {
			if f, ok := findMetricFloat(reqs, "min_safety_factor", "min_sf"); ok && f > 0 {
				minSF = f
			}
		}
	}

	if cfg.AutoNCR && sf > 0 && sf < minSF {
		_, _ = e.store.OpenChangeRequest(ctx, ev.ProjectID, "NCR", "blocker", "CAE", "DESIGN", ent.UID,
			fmt.Sprintf("KStruct 안전율 %.2f 기준(%.2f) 미달 (%s)", sf, minSF, ent.DisplayName),
			map[string]any{"safety_factor": sf, "min_safety_factor": minSF, "max_von_mises_mpa": peakVM})
	}

	out.OK = true
	out.Summary = fmt.Sprintf("KStruct(%s) 해석 완료 · SF %.2f · %.1f MPa (%s)", ent.UID, sf, peakVM, verdict)
	out.DurationMS = time.Since(start).Milliseconds()
	return out
}

// runElecToControl automatically scaffolds layer:ctrl from PanelCraft AI's allocated PLC channels
// (and pushes to connected vPLC/FactoryBuilder MCP if online), eliminating manual I/O Excel copying.
func (e *Engine) runElecToControl(ctx context.Context, cfg Config, ev store.TwinPatchEvent) *RuleOutcome {
	start := time.Now()
	out := &RuleOutcome{
		Rule:       "elec_to_ctrl",
		ProjectID:  ev.ProjectID,
		EntityUID:  ev.EntityUID,
		TriggerSeq: ev.Seq,
	}

	ent, err := e.store.GetComposedEntity(ctx, ev.EntityUID)
	if err != nil || ent.Status != "active" {
		out.Skipped = true
		return out
	}
	elecLayer, ok := ent.Layers["elec"]
	if !ok {
		out.Skipped = true
		return out
	}

	// Preserve manual control engineering edits (only auto-update if layer:ctrl is absent or auto_generated).
	if ctrlLayer, exists := ent.Layers["ctrl"]; exists {
		var cm map[string]any
		if json.Unmarshal(ctrlLayer.Data, &cm) == nil {
			if auto, _ := cm["auto_generated"].(bool); !auto {
				out.Skipped = true
				out.Summary = "manual layer:ctrl preserved"
				return out
			}
		}
	}

	var em map[string]any
	if err := json.Unmarshal(elecLayer.Data, &em); err != nil {
		out.Skipped = true
		return out
	}
	loadTag, _ := em["load_tag"].(string)
	if loadTag == "" {
		loadTag = sanitizeTag(ent.UID)
	}

	// Only auto-scaffold when PanelCraft AI (or elec) provided PLC addresses or channels.
	plcAddrs, _ := em["plc_addresses"].([]any)
	plcChs, _ := em["plc_channels"].([]any)
	if len(plcAddrs) == 0 && len(plcChs) == 0 {
		out.Skipped = true
		out.Summary = "no PLC channels in layer:elec yet"
		return out
	}

	ctrlPatch := map[string]any{
		"plc_symbol":     loadTag + "_CMD",
		"plc_addresses":  plcAddrs,
		"terminals":      em["terminals"],
		"wire_numbers":   em["wire_numbers"],
		"protocol":       "modbus_tcp",
		"fsm_state":      "ST_" + loadTag,
		"auto_generated": true,
		"synced_by":      "autosync:elec_to_ctrl",
	}

	// If a PROG KAgent hosting vPLC / FactoryBuilder is online, forward I/O tag sync tool too.
	if e.hasApp("PROG", cfg.ControlApp) {
		if _, err := e.callRemoteTool(ctx, "PROG", cfg.ControlApp, "sync_io_tags", map[string]any{
			"project_id":    ev.ProjectID,
			"entity_uid":    ent.UID,
			"plc_symbol":    ctrlPatch["plc_symbol"],
			"plc_addresses": plcAddrs,
			"plc_channels":  plcChs,
		}); err == nil {
			ctrlPatch["vplc_synced"] = true
		}
	}

	ctrlEv, err := e.store.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: ev.ProjectID,
		EntityUID: ent.UID,
		DeptCode:  "PROG",
		Layer:     "ctrl",
		Patch:     ctrlPatch,
	})
	if err != nil {
		out.Error = err.Error()
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}
	e.bus.Publish(*ctrlEv)

	out.OK = true
	out.Summary = fmt.Sprintf("전장 I/O(%d채널) → 제어 %s 자동 바인딩 완료", maxInt(len(plcAddrs), len(plcChs)), ctrlPatch["plc_symbol"])
	out.DurationMS = time.Since(start).Milliseconds()
	return out
}

// SyncDocsToKiteWriter pushes the live zero-copy project report (summary Markdown + BOM/I/O/SF/UPH table)
// into a connected Kite-Writer MCP instance via insert_content + insert_table, and updates layer:doc.
func (e *Engine) SyncDocsToKiteWriter(ctx context.Context, projectID int64) RuleOutcome {
	start := time.Now()
	cfg := e.Config()
	out := RuleOutcome{
		Rule:      "all_to_kitewriter",
		ProjectID: projectID,
		EntityUID: "project",
	}

	prj, err := e.store.GetProject(ctx, projectID)
	if err != nil {
		out.Error = err.Error()
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}
	entities, err := e.store.ListComposedEntities(ctx, projectID, false)
	if err != nil {
		out.Error = err.Error()
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}

	// Build Markdown executive summary + structured engineering table rows for Kite-Writer.
	md := fmt.Sprintf("## %s (%s) — KOrchestra 라이브 엔지니어링 요약 (seq %d)\n\n- 등록 설비/부품: %d건\n- 현재 Stage-Gate: Gate %d\n",
		prj.Name, prj.Code, prj.LatestSeq, len(entities), prj.CurrentGate)

	rows := [][]string{
		{"Entity UID", "설비명", "기구(mech)", "해석(SF)", "전장(PLC 주소/단자)", "제어(심볼)", "시뮬(UPH)"},
	}
	for _, ent := range entities {
		mechStr := "-"
		if l, ok := ent.Layers["mech"]; ok {
			var m map[string]any
			if json.Unmarshal(l.Data, &m) == nil {
				mechStr = fmt.Sprintf("%s (stroke:%v)", ent.Kind, m["stroke_mm"])
			}
		}
		caeStr := "-"
		if l, ok := ent.Layers["cae"]; ok {
			var m map[string]any
			if json.Unmarshal(l.Data, &m) == nil {
				caeStr = fmt.Sprintf("SF=%v (%v)", m["safety_factor"], m["verdict"])
			}
		}
		elecStr := "미배선"
		if l, ok := ent.Layers["elec"]; ok {
			var m map[string]any
			if json.Unmarshal(l.Data, &m) == nil {
				elecStr = fmt.Sprintf("%v / %v", m["plc_addresses"], m["terminals"])
			}
		}
		ctrlStr := "-"
		if l, ok := ent.Layers["ctrl"]; ok {
			var m map[string]any
			if json.Unmarshal(l.Data, &m) == nil {
				ctrlStr = fmt.Sprintf("%v", m["plc_symbol"])
			}
		}
		simStr := "-"
		if l, ok := ent.Layers["sim"]; ok {
			var m map[string]any
			if json.Unmarshal(l.Data, &m) == nil {
				simStr = fmt.Sprintf("UPH=%v (충돌:%v)", m["uph"], m["collisions"])
			}
		}
		rows = append(rows, []string{ent.UID, ent.DisplayName, mechStr, caeStr, elecStr, ctrlStr, simStr})
	}

	kiteConnected := e.hasApp("DOCS", cfg.KiteWriterApp)
	if kiteConnected {
		if _, err := e.callRemoteTool(ctx, "DOCS", cfg.KiteWriterApp, "insert_content", map[string]any{
			"markdown": md,
		}); err != nil {
			out.Error = err.Error()
			out.DurationMS = time.Since(start).Milliseconds()
			e.recordOutcome(ctx, out, "DOCS")
			return out
		}
		if _, err := e.callRemoteTool(ctx, "DOCS", cfg.KiteWriterApp, "insert_table", map[string]any{
			"rows":   rows,
			"header": true,
		}); err != nil {
			out.Error = err.Error()
			out.DurationMS = time.Since(start).Milliseconds()
			e.recordOutcome(ctx, out, "DOCS")
			return out
		}
	}

	// Mark synced_seq in layer:doc across active entities.
	synced := 0
	for _, ent := range entities {
		if ent.Status != "active" {
			continue
		}
		docEv, err := e.store.PatchLayer(ctx, store.PatchLayerRequest{
			ProjectID: projectID,
			EntityUID: ent.UID,
			DeptCode:  "DOCS",
			Layer:     "doc",
			Patch: map[string]any{
				"doc_tool":        "kite-writer",
				"kite_pushed":     kiteConnected,
				"synced_seq":      prj.LatestSeq,
				"entities_synced": len(entities),
			},
		})
		if err == nil && docEv != nil {
			e.bus.Publish(*docEv)
			synced++
		}
	}

	out.OK = true
	if kiteConnected {
		out.Summary = fmt.Sprintf("Kite-Writer 실시간 삽입 완료 (%d개 설비 표 · seq %d)", synced, prj.LatestSeq)
	} else {
		out.Summary = fmt.Sprintf("문서 레이어 메타 동기화 완료 (%d개 설비 · Kite-Writer 오프라인)", synced)
	}
	out.DurationMS = time.Since(start).Milliseconds()
	e.recordOutcome(ctx, out, "DOCS")
	return out
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
