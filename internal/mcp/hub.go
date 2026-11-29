package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/agentbridge"
	"github.com/MinaryHub/KOrchestra/internal/store"
	"github.com/MinaryHub/KOrchestra/internal/syncbus"
)

// Hub serves department-scoped Virtual MCP endpoints over JSON-RPC 2.0 HTTP
// (e.g. POST /mcp/design, /mcp/elec, /mcp/prog, /mcp/sim, /mcp/cae, /mcp/docs, /mcp/pm).
type Hub struct {
	store  *store.Store
	bus    *syncbus.Bus
	broker *agentbridge.Broker
}

// NewHub creates a Virtual MCP Hub wired to BangDB Store and Live SyncBus.
func NewHub(st *store.Store, bus *syncbus.Bus) *Hub {
	return &Hub{store: st, bus: bus}
}

// SetBroker attaches a KAgent broker so local workstation MCP apps are federated into department scopes.
func (h *Hub) SetBroker(b *agentbridge.Broker) {
	h.broker = b
}

// RPCRequest is a standard JSON-RPC 2.0 request envelope.
type RPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// RPCResponse is a standard JSON-RPC 2.0 response envelope.
type RPCResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      any       `json:"id,omitempty"`
	Result  any       `json:"result,omitempty"`
	Error   *RPCError `json:"error,omitempty"`
}

type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// ToolDef describes an MCP tool exposed in a department's Virtual MCP scope.
type ToolDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

type callToolParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

// ServeDeptHTTP handles POST /mcp/{dept} where {dept} is design, cae, elec, prog, sim, docs, or pm.
func (h *Hub) ServeDeptHTTP(deptCode string) http.HandlerFunc {
	deptCode = strings.ToUpper(strings.TrimSpace(deptCode))
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req RPCRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeRPC(w, RPCResponse{JSONRPC: "2.0", Error: &RPCError{Code: -32700, Message: "parse error: " + err.Error()}})
			return
		}
		resp := h.HandleRPC(r.Context(), deptCode, req)
		writeRPC(w, resp)
	}
}

// HandleRPC processes a single MCP JSON-RPC request inside the given department's RBAC scope.
func (h *Hub) HandleRPC(ctx context.Context, deptCode string, req RPCRequest) RPCResponse {
	deptCode = strings.ToUpper(strings.TrimSpace(deptCode))
	dept, err := h.store.GetDepartmentByCode(ctx, deptCode)
	if err != nil {
		return RPCResponse{JSONRPC: "2.0", ID: req.ID, Error: &RPCError{Code: -32602, Message: fmt.Sprintf("unknown department scope %q", deptCode)}}
	}

	switch req.Method {
	case "initialize":
		return RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2025-03-26",
				"serverInfo": map[string]any{
					"name":       "korchestra-mcp-" + strings.ToLower(dept.Code),
					"version":    "0.1.0",
					"department": dept.Name,
					"ownedLayer": dept.OwnedLayer,
				},
				"capabilities": map[string]any{
					"tools": map[string]any{"listChanged": true},
				},
			},
		}

	case "tools/list":
		return RPCResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": h.toolsForDept(dept)},
		}

	case "tools/call":
		var params callToolParams
		if err := json.Unmarshal(req.Params, &params); err != nil {
			return RPCResponse{JSONRPC: "2.0", ID: req.ID, Error: &RPCError{Code: -32602, Message: "invalid params: " + err.Error()}}
		}
		return h.callTool(ctx, dept, req.ID, params)

	default:
		return RPCResponse{JSONRPC: "2.0", ID: req.ID, Error: &RPCError{Code: -32601, Message: "method not found: " + req.Method}}
	}
}

func (h *Hub) toolsForDept(dept *store.Department) []ToolDef {
	tools := staticToolsForDept(dept)
	if h.broker == nil {
		return tools
	}
	for _, app := range h.broker.ListAppsForDept(dept.Code) {
		for _, t := range app.Tools {
			schema := t.InputSchema
			if schema == nil {
				schema = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			desc := t.Description
			if desc == "" {
				desc = fmt.Sprintf("Bridged local %s MCP tool via KAgent", app.Name)
			}
			tools = append(tools, ToolDef{
				Name:        fmt.Sprintf("app.%s.%s", app.Name, t.Name),
				Description: fmt.Sprintf("[%s via KAgent] %s", app.Name, desc),
				InputSchema: schema,
			})
		}
	}
	return tools
}

func staticToolsForDept(dept *store.Department) []ToolDef {
	// Read-only tools available to every department (Zero-Copy live visibility).
	tools := []ToolDef{
		{
			Name:        "twin.list_entities",
			Description: "List all live digital twin entities with composed multi-department layers (zero-copy).",
			InputSchema: objSchema(map[string]any{"project_id": intProp()}, "project_id"),
		},
		{
			Name:        "twin.get_entity",
			Description: "Inspect one shared entity across mech/cae/elec/ctrl/sim/doc layers and relations.",
			InputSchema: objSchema(map[string]any{"entity_uid": strProp()}, "entity_uid"),
		},
		{
			Name:        "twin.impact_graph",
			Description: "Trace connected equipment across mechanical, electrical, and control relations via BangDB graph_walk.",
			InputSchema: objSchema(map[string]any{"entity_uid": strProp(), "max_depth": intProp(), "direction": strProp()}, "entity_uid"),
		},
		{
			Name:        "twin.delta_since",
			Description: "Fetch incremental patch events since last_seq (zero-copy catch-up).",
			InputSchema: objSchema(map[string]any{"project_id": intProp(), "last_seq": intProp()}, "project_id", "last_seq"),
		},
		{
			Name:        "workflow.open_ncr",
			Description: "Open an ECO/NCR/IO_CHANGE ticket to another department.",
			InputSchema: objSchema(map[string]any{
				"project_id": intProp(), "kind": strProp(), "severity": strProp(),
				"to_dept": strProp(), "target_entity": strProp(), "title": strProp(), "payload": anyObjProp(),
			}, "project_id", "kind", "severity", "to_dept", "title"),
		},
		{
			Name:        "workflow.update_ncr",
			Description: "Update an ECO/NCR ticket status (in_review, resolved, verified, closed).",
			InputSchema: objSchema(map[string]any{"cr_id": intProp(), "status": strProp()}, "cr_id", "status"),
		},
	}

	// Write tool strictly bound to the department's own overlay layer.
	if dept.OwnedLayer != "" {
		tools = append(tools,
			ToolDef{
				Name:        "twin.patch_layer",
				Description: fmt.Sprintf("Write/merge %s department's '%s' overlay layer on a shared entity and broadcast live.", dept.Code, dept.OwnedLayer),
				InputSchema: objSchema(map[string]any{
					"project_id": intProp(), "entity_uid": strProp(), "kind": strProp(),
					"display_name": strProp(), "layer": strProp(), "patch": anyObjProp(),
				}, "project_id", "entity_uid", "patch"),
			},
			ToolDef{
				Name:        "twin.link_relation",
				Description: fmt.Sprintf("Link two shared entities inside '%s' layer (e.g. mounted_on, wired_to, driven_by).", dept.OwnedLayer),
				InputSchema: objSchema(map[string]any{
					"project_id": intProp(), "src_uid": strProp(), "rel_type": strProp(), "dst_uid": strProp(), "meta": anyObjProp(),
				}, "project_id", "src_uid", "rel_type", "dst_uid"),
			},
		)
	}

	switch dept.Code {
	case "DESIGN":
		tools = append(tools, ToolDef{
			Name:        "twin.orphan_entity",
			Description: "Soft-delete a mechanical entity as 'orphaned' so electrical/control layers remain safe for Re-bind.",
			InputSchema: objSchema(map[string]any{"project_id": intProp(), "entity_uid": strProp(), "reason": strProp()}, "project_id", "entity_uid"),
		})
	case "ELEC":
		tools = append(tools,
			ToolDef{
				Name:        "twin.query_unwired",
				Description: "Detect active mechanical actuators/sensors that do not yet have electrical wiring.",
				InputSchema: objSchema(map[string]any{"project_id": intProp()}, "project_id"),
			},
			ToolDef{
				Name:        "twin.rebind_entity",
				Description: "Transfer electrical/control layers and relations from an orphaned entity to a replacement entity.",
				InputSchema: objSchema(map[string]any{"project_id": intProp(), "from_uid": strProp(), "to_uid": strProp()}, "project_id", "from_uid", "to_uid"),
			},
		)
	case "PROG":
		tools = append(tools,
			ToolDef{
				Name:        "twin.query_unbound_ctrl",
				Description: "Detect electrically wired devices that do not yet have PLC/FSM control bindings.",
				InputSchema: objSchema(map[string]any{"project_id": intProp()}, "project_id"),
			},
			ToolDef{
				Name:        "sim.record_plc_signal",
				Description: "Record virtual commissioning PLC I/O signal sample into BangDB timeseries.",
				InputSchema: objSchema(map[string]any{"project_id": intProp(), "session_id": strProp(), "tag_name": strProp(), "val": numProp()}, "project_id", "session_id", "tag_name", "val"),
			},
		)
	case "SIM":
		tools = append(tools,
			ToolDef{
				Name:        "sim.record_kpi",
				Description: "Record live simulation KPI (uph, cycle_time_ms, collision_count) into BangDB timeseries.",
				InputSchema: objSchema(map[string]any{"project_id": intProp(), "session_id": strProp(), "metric": strProp(), "val": numProp()}, "project_id", "session_id", "metric", "val"),
			},
			ToolDef{
				Name:        "workflow.create_checkpoint",
				Description: "Create an immutable seq checkpoint for FAT simulation without copying files.",
				InputSchema: objSchema(map[string]any{"project_id": intProp(), "name": strProp(), "note": strProp()}, "project_id", "name"),
			},
		)
	case "DOCS":
		tools = append(tools, ToolDef{
			Name:        "docs.collect_live_context",
			Description: "Collect always-fresh composed entities, BOM/I/O, NCRs, and gates for Kite-Writer binding.",
			InputSchema: objSchema(map[string]any{"project_id": intProp()}, "project_id"),
		})
	case "PM":
		tools = append(tools,
			ToolDef{
				Name:        "workflow.approve_gate",
				Description: "Approve a Stage-Gate (enforced by BangDB triggers against open blocker NCRs and stale artifacts).",
				InputSchema: objSchema(map[string]any{"project_id": intProp(), "gate_no": intProp(), "summary": anyObjProp()}, "project_id", "gate_no"),
			},
			ToolDef{
				Name:        "workflow.create_checkpoint",
				Description: "Tag the current project seq as a formal milestone checkpoint.",
				InputSchema: objSchema(map[string]any{"project_id": intProp(), "name": strProp(), "note": strProp()}, "project_id", "name"),
			},
			ToolDef{
				Name:        "docs.collect_live_context",
				Description: "Collect full live project context across all departments.",
				InputSchema: objSchema(map[string]any{"project_id": intProp()}, "project_id"),
			},
		)
	}
	return tools
}

func (h *Hub) isToolAllowed(dept *store.Department, name string) bool {
	for _, t := range h.toolsForDept(dept) {
		if t.Name == name {
			return true
		}
	}
	return false
}

func (h *Hub) callTool(ctx context.Context, dept *store.Department, reqID any, params callToolParams) RPCResponse {
	start := time.Now()
	args := params.Arguments
	if args == nil {
		args = map[string]any{}
	}
	projectID := asInt64(args["project_id"])
	actorID := int64(0)
	if m, err := h.store.GetDefaultMemberForDept(ctx, dept.Code); err == nil {
		actorID = m.ID
	}

	audit := func(ok bool, errMsg string) {
		detail := map[string]any{"tool": params.Name, "dept": dept.Code}
		if errMsg != "" {
			detail["error"] = errMsg
		}
		_ = h.store.RecordJobEvent(ctx, projectID, dept.ID, actorID, "mcp:"+params.Name, ok, time.Since(start).Milliseconds(), detail)
	}

	if !h.isToolAllowed(dept, params.Name) {
		msg := fmt.Sprintf("tool %q is not permitted in department scope %s", params.Name, dept.Code)
		audit(false, msg)
		return RPCResponse{JSONRPC: "2.0", ID: reqID, Error: &RPCError{Code: -32003, Message: msg}}
	}

	// Route bridged local workstation MCP tools: app.<appName>.<remoteTool>
	if strings.HasPrefix(params.Name, "app.") && h.broker != nil {
		rest := strings.TrimPrefix(params.Name, "app.")
		parts := strings.SplitN(rest, ".", 2)
		if len(parts) == 2 {
			appName, remoteTool := parts[0], parts[1]
			cmdRes, err := h.broker.Dispatch(ctx, dept.Code, appName, "tools/call", map[string]any{
				"name":      remoteTool,
				"arguments": args,
			})
			if err != nil {
				audit(false, err.Error())
				return RPCResponse{
					JSONRPC: "2.0",
					ID:      reqID,
					Result: map[string]any{
						"isError": true,
						"content": []map[string]any{{"type": "text", "text": err.Error()}},
					},
				}
			}
			if !cmdRes.OK {
				audit(false, cmdRes.Error)
				return RPCResponse{
					JSONRPC: "2.0",
					ID:      reqID,
					Result: map[string]any{
						"isError": true,
						"content": []map[string]any{{"type": "text", "text": cmdRes.Error}},
					},
				}
			}
			audit(true, "")
			var decoded any
			_ = json.Unmarshal(cmdRes.Result, &decoded)
			return RPCResponse{
				JSONRPC: "2.0",
				ID:      reqID,
				Result:  decoded,
			}
		}
	}

	var result any
	var err error

	switch params.Name {
	case "twin.list_entities":
		result, err = h.store.ListComposedEntities(ctx, projectID, false)

	case "twin.get_entity":
		result, err = h.store.GetComposedEntity(ctx, asString(args["entity_uid"]))

	case "twin.impact_graph":
		result, err = h.store.QueryImpactGraph(ctx, asString(args["entity_uid"]), int(asInt64(args["max_depth"])), asString(args["direction"]))

	case "twin.delta_since":
		result, err = h.store.DeltaSince(ctx, projectID, asInt64(args["last_seq"]))

	case "twin.patch_layer":
		layer := asString(args["layer"])
		if layer == "" {
			layer = dept.OwnedLayer
		}
		patchMap, _ := args["patch"].(map[string]any)
		var ev *store.TwinPatchEvent
		ev, err = h.store.PatchLayer(ctx, store.PatchLayerRequest{
			ProjectID:   projectID,
			EntityUID:   asString(args["entity_uid"]),
			Kind:        asString(args["kind"]),
			DisplayName: asString(args["display_name"]),
			DeptCode:    dept.Code,
			Layer:       layer,
			ActorID:     actorID,
			Patch:       patchMap,
		})
		if err == nil && ev != nil {
			h.bus.Publish(*ev)
			result = ev
		}

	case "twin.link_relation":
		metaMap, _ := args["meta"].(map[string]any)
		var ev *store.TwinPatchEvent
		ev, err = h.store.LinkRelation(ctx, projectID, dept.Code, dept.OwnedLayer,
			asString(args["src_uid"]), asString(args["rel_type"]), asString(args["dst_uid"]), metaMap)
		if err == nil && ev != nil {
			h.bus.Publish(*ev)
			result = ev
		}

	case "twin.orphan_entity":
		var ev *store.TwinPatchEvent
		ev, err = h.store.OrphanEntity(ctx, projectID, dept.Code, asString(args["entity_uid"]), asString(args["reason"]))
		if err == nil && ev != nil {
			h.bus.Publish(*ev)
			result = ev
		}

	case "twin.rebind_entity":
		var ev *store.TwinPatchEvent
		ev, err = h.store.RebindEntity(ctx, projectID, dept.Code, asString(args["from_uid"]), asString(args["to_uid"]), []string{"elec", "ctrl", "sim", "doc"})
		if err == nil && ev != nil {
			h.bus.Publish(*ev)
			result = ev
		}

	case "twin.query_unwired":
		result, err = h.store.QueryUnwiredDevices(ctx, projectID)

	case "twin.query_unbound_ctrl":
		result, err = h.store.QueryUnboundControlDevices(ctx, projectID)

	case "workflow.open_ncr":
		payload, _ := args["payload"].(map[string]any)
		result, err = h.store.OpenChangeRequest(ctx, projectID,
			asString(args["kind"]), asString(args["severity"]),
			dept.Code, strings.ToUpper(asString(args["to_dept"])),
			asString(args["target_entity"]), asString(args["title"]), payload)

	case "workflow.update_ncr":
		err = h.store.UpdateChangeRequestStatus(ctx, asInt64(args["cr_id"]), asString(args["status"]))
		if err == nil {
			result = map[string]any{"ok": true}
		}

	case "workflow.approve_gate":
		summary, _ := args["summary"].(map[string]any)
		err = h.store.ApproveGate(ctx, projectID, int(asInt64(args["gate_no"])), dept.Code, summary)
		if err == nil {
			result = map[string]any{"ok": true, "gate_no": int(asInt64(args["gate_no"])), "status": "approved"}
		}

	case "workflow.create_checkpoint":
		result, err = h.store.CreateCheckpoint(ctx, projectID, asString(args["name"]), asString(args["note"]), actorID)

	case "sim.record_kpi":
		err = h.store.RecordSimKPI(ctx, asInt64(args["ts"]), projectID, asString(args["session_id"]), asString(args["metric"]), asFloat64(args["val"]))
		if err == nil {
			result = map[string]any{"ok": true}
		}

	case "sim.record_plc_signal":
		err = h.store.RecordPLCSignal(ctx, asInt64(args["ts"]), projectID, asString(args["session_id"]), asString(args["tag_name"]), asFloat64(args["val"]))
		if err == nil {
			result = map[string]any{"ok": true}
		}

	case "docs.collect_live_context":
		result, err = h.store.BuildLiveReportContext(ctx, projectID)

	default:
		err = fmt.Errorf("unhandled tool: %s", params.Name)
	}

	if err != nil {
		audit(false, err.Error())
		return RPCResponse{
			JSONRPC: "2.0",
			ID:      reqID,
			Result: map[string]any{
				"isError": true,
				"content": []map[string]any{{"type": "text", "text": err.Error()}},
			},
		}
	}

	audit(true, "")
	b, _ := json.Marshal(result)
	return RPCResponse{
		JSONRPC: "2.0",
		ID:      reqID,
		Result: map[string]any{
			"isError": false,
			"content": []map[string]any{{"type": "text", "text": string(b)}},
			"data":    result,
		},
	}
}

func writeRPC(w http.ResponseWriter, resp RPCResponse) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func objSchema(props map[string]any, required ...string) map[string]any {
	return map[string]any{
		"type":       "object",
		"properties": props,
		"required":   required,
	}
}
func strProp() map[string]any    { return map[string]any{"type": "string"} }
func intProp() map[string]any    { return map[string]any{"type": "integer"} }
func numProp() map[string]any    { return map[string]any{"type": "number"} }
func anyObjProp() map[string]any { return map[string]any{"type": "object"} }

func asString(v any) string {
	s, _ := v.(string)
	return s
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	default:
		return 0
	}
}

func asFloat64(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case int64:
		return float64(n)
	case int:
		return float64(n)
	default:
		return 0
	}
}
