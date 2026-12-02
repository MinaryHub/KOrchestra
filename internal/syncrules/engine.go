package syncrules

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/agentbridge"
	"github.com/MinaryHub/KOrchestra/internal/store"
	"github.com/MinaryHub/KOrchestra/internal/syncbus"
)

// Config controls the declarative Auto-Sync Orchestration Engine.
type Config struct {
	Enabled             bool   `json:"enabled"`
	PanelCraftApp       string `json:"panelcraft_app"`
	PanelCraftProjectID string `json:"panelcraft_project_id,omitempty"`
	KynexApp            string `json:"kynex_app"`
	KStructApp          string `json:"kstruct_app"`
	ControlApp          string `json:"control_app"`
	KiteWriterApp       string `json:"kite_writer_app"`
	AutoNCR             bool   `json:"auto_ncr"`
}

// DefaultConfig returns sensible defaults matching MinaryHub apps.
func DefaultConfig() Config {
	return Config{
		Enabled:       true,
		PanelCraftApp: "panelcraft",
		KynexApp:      "kynex",
		KStructApp:    "kstruct",
		ControlApp:    "vplc",
		KiteWriterApp: "kite-writer",
		AutoNCR:       true,
	}
}

// RuleOutcome records one auto-sync rule execution for UI visibility and auditing.
type RuleOutcome struct {
	TS         int64  `json:"ts"`
	Rule       string `json:"rule"`
	ProjectID  int64  `json:"project_id"`
	EntityUID  string `json:"entity_uid"`
	TriggerSeq int64  `json:"trigger_seq"`
	OK         bool   `json:"ok"`
	Skipped    bool   `json:"skipped,omitempty"`
	Summary    string `json:"summary"`
	Error      string `json:"error,omitempty"`
	DurationMS int64  `json:"duration_ms"`
}

// Engine listens to live Zero-Copy Twin patches on SyncBus and automatically
// orchestrates connected external MCP apps (PanelCraft AI, KStruct, KYNEX, vPLC, Kite-Writer) via KAgent.
type Engine struct {
	store  *store.Store
	bus    *syncbus.Bus
	broker *agentbridge.Broker

	mu       sync.RWMutex
	cfg      Config
	outcomes []RuleOutcome
}

// New creates an Auto-Sync Orchestration Engine.
func New(st *store.Store, bus *syncbus.Bus, broker *agentbridge.Broker, cfg Config) *Engine {
	if cfg.PanelCraftApp == "" {
		cfg.PanelCraftApp = "panelcraft"
	}
	if cfg.KynexApp == "" {
		cfg.KynexApp = "kynex"
	}
	if cfg.KStructApp == "" {
		cfg.KStructApp = "kstruct"
	}
	if cfg.ControlApp == "" {
		cfg.ControlApp = "vplc"
	}
	if cfg.KiteWriterApp == "" {
		cfg.KiteWriterApp = "kite-writer"
	}
	return &Engine{
		store:  st,
		bus:    bus,
		broker: broker,
		cfg:    cfg,
	}
}

// Config returns a copy of the active configuration.
func (e *Engine) Config() Config {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.cfg
}

// UpdateConfig updates runtime auto-sync configuration.
func (e *Engine) UpdateConfig(cfg Config) {
	e.mu.Lock()
	if cfg.PanelCraftApp == "" {
		cfg.PanelCraftApp = e.cfg.PanelCraftApp
	}
	if cfg.KynexApp == "" {
		cfg.KynexApp = e.cfg.KynexApp
	}
	if cfg.KStructApp == "" {
		cfg.KStructApp = e.cfg.KStructApp
	}
	if cfg.ControlApp == "" {
		cfg.ControlApp = e.cfg.ControlApp
	}
	if cfg.KiteWriterApp == "" {
		cfg.KiteWriterApp = e.cfg.KiteWriterApp
	}
	e.cfg = cfg
	e.mu.Unlock()
}

// RecentOutcomes returns the newest N auto-sync outcomes.
func (e *Engine) RecentOutcomes(limit int) []RuleOutcome {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if limit <= 0 || limit > len(e.outcomes) {
		limit = len(e.outcomes)
	}
	out := make([]RuleOutcome, 0, limit)
	for i := len(e.outcomes) - 1; i >= len(e.outcomes)-limit; i-- {
		out = append(out, e.outcomes[i])
	}
	return out
}

func (e *Engine) recordOutcome(ctx context.Context, o RuleOutcome, deptCode string) {
	o.TS = time.Now().UnixMilli()
	e.mu.Lock()
	e.outcomes = append(e.outcomes, o)
	if len(e.outcomes) > 200 {
		e.outcomes = e.outcomes[len(e.outcomes)-200:]
	}
	e.mu.Unlock()

	if o.Skipped {
		return
	}
	deptID := int64(0)
	actorID := int64(0)
	if d, err := e.store.GetDepartmentByCode(ctx, deptCode); err == nil {
		deptID = d.ID
	}
	if m, err := e.store.GetDefaultMemberForDept(ctx, deptCode); err == nil {
		actorID = m.ID
	}
	_ = e.store.RecordJobEvent(ctx, o.ProjectID, deptID, actorID, "autosync:"+o.Rule, o.OK, o.DurationMS, map[string]any{
		"entity_uid":  o.EntityUID,
		"trigger_seq": o.TriggerSeq,
		"summary":     o.Summary,
		"error":       o.Error,
	})
}

// Start subscribes to SyncBus and processes live patches in the background until ctx is canceled.
func (e *Engine) Start(ctx context.Context) {
	ch, cancel := e.bus.Subscribe(0, 128)
	go func() {
		defer cancel()
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-ch:
				if !ok {
					return
				}
				if !e.Config().Enabled {
					continue
				}
				// React to mechanical (DESIGN) and electrical (ELEC) layers only -> guaranteed DAG, no cycles!
				if ev.Layer != "mech" && ev.Layer != "elec" {
					continue
				}
				go func(event store.TwinPatchEvent) {
					runCtx, stop := context.WithTimeout(ctx, 25*time.Second)
					defer stop()
					_ = e.ProcessEvent(runCtx, event)
				}(ev)
			}
		}
	}()
}

// ProcessEvent runs all matching auto-sync rules for a single TwinPatchEvent synchronously.
func (e *Engine) ProcessEvent(ctx context.Context, ev store.TwinPatchEvent) []RuleOutcome {
	cfg := e.Config()
	if !cfg.Enabled {
		return nil
	}

	var results []RuleOutcome

	if ev.Layer == "mech" {
		// Rule 1: DESIGN (layer:mech) -> ELEC (PanelCraft AI MCP) -> layer:elec (+ ERC -> NCR)
		if ev.Op == "upsert" || ev.Op == "patch" {
			if out := e.runMechToPanelCraft(ctx, cfg, ev); out != nil {
				e.recordOutcome(ctx, *out, "ELEC")
				results = append(results, *out)
			}
			// Rule 2: DESIGN (layer:mech) -> CAE (KStruct MCP) -> layer:cae (+ SF < min -> blocker NCR)
			if out := e.runMechToKStruct(ctx, cfg, ev); out != nil {
				e.recordOutcome(ctx, *out, "CAE")
				results = append(results, *out)
			}
		}

		// Rule 3: DESIGN (layer:mech) -> SIM (KYNEX MCP) -> layer:sim (+ KPI timeseries & Collision -> ECO)
		if ev.Op == "upsert" || ev.Op == "patch" || ev.Op == "orphan" {
			if out := e.runMechToKynex(ctx, cfg, ev); out != nil {
				e.recordOutcome(ctx, *out, "SIM")
				results = append(results, *out)
			}
		}
	}

	if ev.Layer == "elec" && (ev.Op == "upsert" || ev.Op == "patch") {
		// Rule 4: ELEC (layer:elec with PLC channels) -> PROG (layer:ctrl auto-scaffold + optional vPLC/FB sync)
		if out := e.runElecToControl(ctx, cfg, ev); out != nil {
			e.recordOutcome(ctx, *out, "PROG")
			results = append(results, *out)
		}
	}

	return results
}

// ReconcileProject scans all active mechanical entities in projectID and syncs them to connected apps.
func (e *Engine) ReconcileProject(ctx context.Context, projectID int64) []RuleOutcome {
	entities, err := e.store.ListComposedEntities(ctx, projectID, false)
	if err != nil {
		return nil
	}
	var all []RuleOutcome
	for _, ent := range entities {
		mech, ok := ent.Layers["mech"]
		if !ok || ent.Status != "active" {
			continue
		}
		ev := store.TwinPatchEvent{
			TS:        time.Now().UnixMilli(),
			Seq:       ent.UpdatedSeq,
			ProjectID: projectID,
			EntityUID: ent.UID,
			Layer:     "mech",
			Op:        "upsert",
			PatchJSON: mech.Data,
		}
		all = append(all, e.ProcessEvent(ctx, ev)...)
	}
	return all
}

func (e *Engine) hasApp(deptCode, appName string) bool {
	if e.broker == nil {
		return false
	}
	for _, app := range e.broker.ListAppsForDept(deptCode) {
		if app.Name == appName {
			return true
		}
	}
	return false
}

func (e *Engine) callRemoteTool(ctx context.Context, deptCode, appName, toolName string, args map[string]any) (map[string]any, error) {
	res, err := e.broker.Dispatch(ctx, deptCode, appName, "tools/call", map[string]any{
		"name":      toolName,
		"arguments": args,
	})
	if err != nil {
		return nil, err
	}
	if !res.OK {
		return nil, fmt.Errorf("%s.%s failed: %s", appName, toolName, res.Error)
	}
	return extractMCPPayload(res.Result)
}

// extractMCPPayload parses either MCP structuredContent (PanelCraft AI v0.8.0) or content[0].text JSON (KYNEX / standard MCP).
func extractMCPPayload(raw json.RawMessage) (map[string]any, error) {
	var envelope struct {
		IsError           bool            `json:"isError"`
		StructuredContent json.RawMessage `json:"structuredContent"`
		Content           []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, err
	}
	if envelope.IsError {
		msg := "remote MCP tool error"
		if len(envelope.Content) > 0 && envelope.Content[0].Text != "" {
			msg = envelope.Content[0].Text
		}
		return nil, fmt.Errorf("%s", msg)
	}
	if len(envelope.StructuredContent) > 0 && string(envelope.StructuredContent) != "null" {
		var m map[string]any
		if err := json.Unmarshal(envelope.StructuredContent, &m); err == nil {
			return m, nil
		}
	}
	if len(envelope.Content) > 0 {
		var m map[string]any
		if err := json.Unmarshal([]byte(envelope.Content[0].Text), &m); err == nil {
			return m, nil
		}
		return map[string]any{"text": envelope.Content[0].Text}, nil
	}
	return map[string]any{}, nil
}

func mapKindToPanelCraftLoadType(kind string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "cylinder", "valve":
		return "solenoid_group", true
	case "sensor":
		return "sensor_group", true
	case "conveyor", "motor":
		return "motor_inv", true
	case "robot":
		return "servo", true
	case "heater":
		return "heater", true
	case "safety", "estop":
		return "safety_circuit", true
	default:
		return "", false
	}
}

func sanitizeTag(uid string) string {
	s := strings.TrimPrefix(uid, "ent:")
	s = strings.ToUpper(strings.ReplaceAll(s, ":", "_"))
	s = strings.ReplaceAll(s, "-", "_")
	return s
}

func estimateCableLengthM(mech map[string]any) float64 {
	if v, ok := asFloat(mech["cable_est_m"]); ok && v > 0 {
		return math.Round(v*10) / 10
	}
	if pos, ok := mech["position_mm"].([]any); ok && len(pos) >= 2 {
		x, _ := asFloat(pos[0])
		y, _ := asFloat(pos[1])
		z := 0.0
		if len(pos) >= 3 {
			z, _ = asFloat(pos[2])
		}
		// Manhattan duct-routing estimate from panel origin + 2m vertical riser.
		m := (math.Abs(x)+math.Abs(y)+math.Abs(z))/1000.0 + 2.0
		if m < 2.0 {
			m = 2.0
		}
		return math.Round(m*10) / 10
	}
	return 10.0
}

func (e *Engine) resolvePanelCraftProjectID(ctx context.Context, cfg Config, projectID int64) (string, error) {
	if cfg.PanelCraftProjectID != "" {
		return cfg.PanelCraftProjectID, nil
	}
	if prj, err := e.store.GetProject(ctx, projectID); err == nil && len(prj.Requirements) > 0 {
		var reqs map[string]any
		if json.Unmarshal(prj.Requirements, &reqs) == nil {
			if id, ok := reqs["panelcraft_project_id"].(string); ok && id != "" {
				return id, nil
			}
		}
	}
	// Auto-discover the first project from PanelCraft AI's list_projects tool.
	payload, err := e.callRemoteTool(ctx, "ELEC", cfg.PanelCraftApp, "list_projects", map[string]any{})
	if err != nil {
		return "", err
	}
	if list, ok := payload["projects"].([]any); ok && len(list) > 0 {
		if first, ok := list[0].(map[string]any); ok {
			if id, ok := first["id"].(string); ok && id != "" {
				return id, nil
			}
		}
	}
	return "", fmt.Errorf("no PanelCraft AI project found")
}

func (e *Engine) runMechToPanelCraft(ctx context.Context, cfg Config, ev store.TwinPatchEvent) *RuleOutcome {
	start := time.Now()
	out := &RuleOutcome{
		Rule:       "mech_to_panelcraft",
		ProjectID:  ev.ProjectID,
		EntityUID:  ev.EntityUID,
		TriggerSeq: ev.Seq,
	}

	if !e.hasApp("ELEC", cfg.PanelCraftApp) {
		out.Skipped = true
		out.Summary = "PanelCraft AI agent offline"
		return out
	}

	ent, err := e.store.GetComposedEntity(ctx, ev.EntityUID)
	if err != nil || ent.Status != "active" {
		out.Skipped = true
		out.Summary = "entity inactive or missing"
		return out
	}
	loadType, supported := mapKindToPanelCraftLoadType(ent.Kind)
	if !supported {
		out.Skipped = true
		out.Summary = "non-electrical kind: " + ent.Kind
		return out
	}

	var mech map[string]any
	if l, ok := ent.Layers["mech"]; ok {
		_ = json.Unmarshal(l.Data, &mech)
	}
	if mech == nil {
		mech = map[string]any{}
	}

	pcProjectID, err := e.resolvePanelCraftProjectID(ctx, cfg, ev.ProjectID)
	if err != nil {
		out.Error = err.Error()
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}

	tag := sanitizeTag(ent.UID)
	cableM := estimateCableLengthM(mech)

	// Add load unit to PanelCraft AI only if this entity doesn't already have a PanelCraft elec layer.
	alreadySynced := false
	if existingElec, ok := ent.Layers["elec"]; ok {
		var em map[string]any
		if json.Unmarshal(existingElec.Data, &em) == nil {
			if em["load_tag"] == tag && em["panelcraft_project_id"] == pcProjectID {
				alreadySynced = true
			}
		}
	}

	if !alreadySynced {
		addArgs := map[string]any{
			"project_id":     pcProjectID,
			"tag":            tag,
			"name":           ent.DisplayName,
			"load_type":      loadType,
			"cable_length_m": cableM,
		}
		if kw, ok := asFloat(mech["power_kw"]); ok && kw > 0 {
			addArgs["power_kw"] = kw
		}
		if _, err := e.callRemoteTool(ctx, "ELEC", cfg.PanelCraftApp, "add_load_unit", addArgs); err != nil {
			out.Error = err.Error()
			out.DurationMS = time.Since(start).Milliseconds()
			return out
		}
	}

	// Pull synchronized BOM & PLC I/O channel schedule from PanelCraft AI.
	bomIO, err := e.callRemoteTool(ctx, "ELEC", cfg.PanelCraftApp, "get_bom_and_io_schedule", map[string]any{
		"project_id": pcProjectID,
	})
	if err != nil {
		out.Error = err.Error()
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}

	// Filter PLC channels assigned to this load unit (PanelCraft AI uses unit_tag; also accept load_tag/tag/signal_name).
	matchedChannels := make([]any, 0)
	plcAddresses := make([]string, 0)
	terminals := make([]string, 0)
	wireNumbers := make([]string, 0)
	if chs, ok := bomIO["plc_channels"].([]any); ok {
		for _, item := range chs {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			s := strings.ToUpper(fmt.Sprintf("%v %v %v %v", m["unit_tag"], m["load_tag"], m["tag"], m["signal_name"]))
			if strings.Contains(s, tag) {
				matchedChannels = append(matchedChannels, m)
				if addr, ok := m["plc_address"].(string); ok && addr != "" {
					plcAddresses = append(plcAddresses, fmt.Sprintf("%v:%s", m["io_type"], addr))
				} else if addr, ok := m["address"].(string); ok && addr != "" {
					plcAddresses = append(plcAddresses, addr)
				}
				if term, ok := m["terminal_tag"].(string); ok && term != "" {
					terminals = append(terminals, term)
				}
				if wn, ok := m["wire_number"].(string); ok && wn != "" {
					wireNumbers = append(wireNumbers, wn)
				}
			}
		}
	}

	// Run deterministic IEC 60909/60890 + ERC/DRC verification in PanelCraft AI.
	ercErrors := 0
	ercWarnings := 0
	if ver, err := e.callRemoteTool(ctx, "ELEC", cfg.PanelCraftApp, "run_engineering_verification", map[string]any{
		"project_id": pcProjectID,
	}); err == nil {
		if n, ok := asFloat(ver["errors"]); ok {
			ercErrors = int(n)
		}
		if n, ok := asFloat(ver["warnings"]); ok {
			ercWarnings = int(n)
		}
	}

	elecPatch := map[string]any{
		"panelcraft_project_id": pcProjectID,
		"load_tag":              tag,
		"load_type":             loadType,
		"cable_length_m":        cableM,
		"bom_total_krw":         bomIO["bom_total_krw"],
		"plc_addresses":         plcAddresses,
		"terminals":             terminals,
		"wire_numbers":          wireNumbers,
		"plc_channels":          matchedChannels,
		"erc_errors":            ercErrors,
		"erc_warnings":          ercWarnings,
		"synced_by":             "autosync:mech_to_panelcraft",
	}

	elecEv, err := e.store.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: ev.ProjectID,
		EntityUID: ent.UID,
		DeptCode:  "ELEC",
		Layer:     "elec",
		Patch:     elecPatch,
	})
	if err != nil {
		out.Error = err.Error()
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}
	e.bus.Publish(*elecEv)

	if cfg.AutoNCR && ercErrors > 0 {
		_, _ = e.store.OpenChangeRequest(ctx, ev.ProjectID, "NCR", "major", "ELEC", "DESIGN", ent.UID,
			fmt.Sprintf("PanelCraft AI ERC 검증 오류 %d건 (%s)", ercErrors, tag),
			map[string]any{"panelcraft_project_id": pcProjectID, "erc_errors": ercErrors, "erc_warnings": ercWarnings})
	}

	out.OK = true
	out.Summary = fmt.Sprintf("PanelCraft(%s) %s 동기화 완료 · 채널 %d개 · ERC 오류 %d건", pcProjectID, tag, len(matchedChannels), ercErrors)
	out.DurationMS = time.Since(start).Milliseconds()
	return out
}

func mapKindToKynexTemplate(kind string) string {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "conveyor":
		return "conveyor"
	case "robot":
		return "ur5e"
	case "cylinder", "valve", "motor":
		return "station"
	case "panel":
		return "cabinet"
	default:
		return "station"
	}
}

func (e *Engine) runMechToKynex(ctx context.Context, cfg Config, ev store.TwinPatchEvent) *RuleOutcome {
	start := time.Now()
	out := &RuleOutcome{
		Rule:       "mech_to_kynex",
		ProjectID:  ev.ProjectID,
		EntityUID:  ev.EntityUID,
		TriggerSeq: ev.Seq,
	}

	if !e.hasApp("SIM", cfg.KynexApp) {
		out.Skipped = true
		out.Summary = "KYNEX agent offline"
		return out
	}

	if ev.Op == "orphan" {
		if _, err := e.callRemoteTool(ctx, "SIM", cfg.KynexApp, "remove_equipment", map[string]any{
			"item": ev.EntityUID,
		}); err != nil {
			out.Error = err.Error()
			out.DurationMS = time.Since(start).Milliseconds()
			return out
		}
		out.OK = true
		out.Summary = fmt.Sprintf("KYNEX 씬에서 고아 설비 %s 제거 완료", ev.EntityUID)
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}

	ent, err := e.store.GetComposedEntity(ctx, ev.EntityUID)
	if err != nil {
		out.Skipped = true
		return out
	}
	var mech map[string]any
	if l, ok := ent.Layers["mech"]; ok {
		_ = json.Unmarshal(l.Data, &mech)
	}
	xM, yM, zM, yawDeg := extractPoseMetres(mech)

	if ev.Op == "upsert" {
		tmpl := mapKindToKynexTemplate(ent.Kind)
		if t, ok := mech["kynex_template"].(string); ok && t != "" {
			tmpl = t
		}
		if _, err := e.callRemoteTool(ctx, "SIM", cfg.KynexApp, "place_equipment", map[string]any{
			"template": tmpl,
			"name":     ent.UID,
			"x":        xM,
			"y":        yM,
			"z":        zM,
			"yaw_deg":  yawDeg,
		}); err != nil {
			out.Error = err.Error()
			out.DurationMS = time.Since(start).Milliseconds()
			return out
		}
	} else {
		if _, err := e.callRemoteTool(ctx, "SIM", cfg.KynexApp, "move_equipment", map[string]any{
			"item":    ent.UID,
			"x":       xM,
			"y":       yM,
			"z":       zM,
			"yaw_deg": yawDeg,
		}); err != nil {
			out.Error = err.Error()
			out.DurationMS = time.Since(start).Milliseconds()
			return out
		}
	}

	// Read live KYNEX KPIs and collision state back into layer:sim and BangDB sim_kpi_ts.
	state, err := e.callRemoteTool(ctx, "SIM", cfg.KynexApp, "get_state", map[string]any{})
	if err != nil {
		out.Error = err.Error()
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}

	uph, _ := findMetricFloat(state, "per_hour", "uph")
	collisions, _ := findMetricFloat(state, "collision_count", "collisions")
	bottleneck := findString(state, "bottleneck")

	simEv, err := e.store.PatchLayer(ctx, store.PatchLayerRequest{
		ProjectID: ev.ProjectID,
		EntityUID: ent.UID,
		DeptCode:  "SIM",
		Layer:     "sim",
		Patch: map[string]any{
			"kynex_pose_m": []float64{xM, yM, zM},
			"yaw_deg":      yawDeg,
			"uph":          uph,
			"collisions":   int(collisions),
			"bottleneck":   bottleneck,
			"synced_by":    "autosync:mech_to_kynex",
		},
	})
	if err != nil {
		out.Error = err.Error()
		out.DurationMS = time.Since(start).Milliseconds()
		return out
	}
	e.bus.Publish(*simEv)

	if uph > 0 {
		_ = e.store.RecordSimKPI(ctx, 0, ev.ProjectID, "kynex-live", "uph", uph)
	}
	_ = e.store.RecordSimKPI(ctx, 0, ev.ProjectID, "kynex-live", "collision_count", collisions)

	if cfg.AutoNCR && collisions > 0 {
		_, _ = e.store.OpenChangeRequest(ctx, ev.ProjectID, "ECO", "major", "SIM", "DESIGN", ent.UID,
			fmt.Sprintf("KYNEX 실시간 충돌 %d건 감지 (%s)", int(collisions), ent.DisplayName),
			map[string]any{"collisions": int(collisions), "pose_m": []float64{xM, yM, zM}})
	}

	out.OK = true
	out.Summary = fmt.Sprintf("KYNEX %s(%s) 반영 완료 · UPH %.1f · 충돌 %d건", ev.Op, ent.UID, uph, int(collisions))
	out.DurationMS = time.Since(start).Milliseconds()
	return out
}

func extractPoseMetres(mech map[string]any) (xM, yM, zM, yawDeg float64) {
	if mech == nil {
		return 0, 0, 0, 0
	}
	if pos, ok := mech["position_mm"].([]any); ok {
		if len(pos) >= 1 {
			x, _ := asFloat(pos[0])
			xM = math.Round(x) / 1000.0
		}
		if len(pos) >= 2 {
			y, _ := asFloat(pos[1])
			yM = math.Round(y) / 1000.0
		}
		if len(pos) >= 3 {
			z, _ := asFloat(pos[2])
			zM = math.Round(z) / 1000.0
		}
	}
	if rot, ok := mech["rotation_deg"].([]any); ok && len(rot) >= 3 {
		yawDeg, _ = asFloat(rot[2])
	}
	return
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func findMetricFloat(m map[string]any, keys ...string) (float64, bool) {
	for _, k := range keys {
		if f, ok := asFloat(m[k]); ok {
			return f, true
		}
	}
	for _, v := range m {
		if sub, ok := v.(map[string]any); ok {
			if f, ok := findMetricFloat(sub, keys...); ok {
				return f, true
			}
		}
	}
	return 0, false
}

func findString(m map[string]any, key string) string {
	if s, ok := m[key].(string); ok {
		return s
	}
	for _, v := range m {
		if sub, ok := v.(map[string]any); ok {
			if s := findString(sub, key); s != "" {
				return s
			}
		}
	}
	return ""
}
