package agentbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrAppOffline = errors.New("no online KAgent hosts the requested app in this department")
	ErrCmdTimeout = errors.New("timed out waiting for KAgent command result")
)

// ToolSchema mirrors an MCP tool definition discovered from a local app by KAgent.
type ToolSchema struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	InputSchema map[string]any `json:"inputSchema,omitempty"`
}

// DiscoveredApp describes one local MCP app bridged by a KAgent workstation.
type DiscoveredApp struct {
	Name      string       `json:"name"`      // e.g. "kreate", "kite-writer", "kstruct"
	Transport string       `json:"transport"` // "stdio" | "http"
	Tools     []ToolSchema `json:"tools"`
}

// AgentRegistration is the live state reported by a KAgent heartbeat.
type AgentRegistration struct {
	AgentID    string          `json:"agent_id"`
	DeptCode   string          `json:"dept_code"`
	MemberID   int64           `json:"member_id"`
	Hostname   string          `json:"hostname"`
	Status     string          `json:"status"`
	Apps       []DiscoveredApp `json:"apps"`
	LastSeenTS int64           `json:"last_seen_ts"`
	Connected  bool            `json:"connected"`
}

// Command is dispatched from KOrchestra Hub down to a KAgent over SSE.
type Command struct {
	CmdID     string          `json:"cmd_id"`
	AppName   string          `json:"app_name"`
	Method    string          `json:"method"`
	Params    json.RawMessage `json:"params,omitempty"`
	CreatedTS int64           `json:"created_ts"`
}

// CommandResult is posted back by KAgent after executing the local MCP call.
type CommandResult struct {
	CmdID      string          `json:"cmd_id"`
	AgentID    string          `json:"agent_id"`
	OK         bool            `json:"ok"`
	Result     json.RawMessage `json:"result,omitempty"`
	Error      string          `json:"error,omitempty"`
	DurationMS int64           `json:"duration_ms"`
}

// Broker coordinates live KAgent connections, discovered local MCP app tools,
// and synchronous request/response dispatch over SSE downlinks.
type Broker struct {
	mu      sync.RWMutex
	agents  map[string]*agentSlot
	pending map[string]chan CommandResult
	cmdSeq  atomic.Uint64
}

type agentSlot struct {
	reg   AgentRegistration
	cmdCh chan Command
}

// NewBroker creates an empty KAgent broker.
func NewBroker() *Broker {
	return &Broker{
		agents:  make(map[string]*agentSlot),
		pending: make(map[string]chan CommandResult),
	}
}

// RegisterHeartbeat updates an agent's discovered apps and metadata.
func (b *Broker) RegisterHeartbeat(reg AgentRegistration) {
	reg.DeptCode = strings.ToUpper(strings.TrimSpace(reg.DeptCode))
	reg.LastSeenTS = time.Now().UnixMilli()

	b.mu.Lock()
	defer b.mu.Unlock()
	slot, ok := b.agents[reg.AgentID]
	if !ok {
		slot = &agentSlot{}
		b.agents[reg.AgentID] = slot
	}
	reg.Connected = slot.cmdCh != nil
	slot.reg = reg
}

// ConnectStream attaches an SSE command downlink channel for an agent.
func (b *Broker) ConnectStream(agentID string) (<-chan Command, func()) {
	ch := make(chan Command, 32)
	b.mu.Lock()
	slot, ok := b.agents[agentID]
	if !ok {
		slot = &agentSlot{reg: AgentRegistration{AgentID: agentID}}
		b.agents[agentID] = slot
	}
	if slot.cmdCh != nil {
		close(slot.cmdCh)
	}
	slot.cmdCh = ch
	slot.reg.Connected = true
	b.mu.Unlock()

	cancel := func() {
		b.mu.Lock()
		if cur, exists := b.agents[agentID]; exists && cur.cmdCh == ch {
			cur.cmdCh = nil
			cur.reg.Connected = false
			close(ch)
		}
		b.mu.Unlock()
	}
	return ch, cancel
}

// Complete delivers a KAgent's execution result to the waiting Dispatch caller.
func (b *Broker) Complete(res CommandResult) bool {
	b.mu.Lock()
	waitCh, ok := b.pending[res.CmdID]
	if ok {
		delete(b.pending, res.CmdID)
	}
	b.mu.Unlock()
	if !ok {
		return false
	}
	waitCh <- res
	return true
}

// ListAgents returns snapshots of all registered agents.
func (b *Broker) ListAgents() []AgentRegistration {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]AgentRegistration, 0, len(b.agents))
	for _, slot := range b.agents {
		cp := slot.reg
		cp.Connected = slot.cmdCh != nil
		out = append(out, cp)
	}
	return out
}

// ListAppsForDept returns all bridged apps hosted by connected KAgents in deptCode
// (or all departments if deptCode == "PM").
func (b *Broker) ListAppsForDept(deptCode string) []DiscoveredApp {
	deptCode = strings.ToUpper(strings.TrimSpace(deptCode))
	b.mu.RLock()
	defer b.mu.RUnlock()

	seen := make(map[string]bool)
	var out []DiscoveredApp
	for _, slot := range b.agents {
		if slot.cmdCh == nil {
			continue
		}
		if deptCode != "PM" && slot.reg.DeptCode != deptCode {
			continue
		}
		for _, app := range slot.reg.Apps {
			if seen[app.Name] {
				continue
			}
			seen[app.Name] = true
			out = append(out, app)
		}
	}
	return out
}

// Dispatch routes an MCP method call (e.g. tools/call) to a connected KAgent hosting appName
// inside deptCode's RBAC scope, and blocks until the result arrives or ctx expires.
func (b *Broker) Dispatch(ctx context.Context, deptCode, appName, method string, params any) (CommandResult, error) {
	deptCode = strings.ToUpper(strings.TrimSpace(deptCode))
	rawParams, err := json.Marshal(params)
	if err != nil {
		return CommandResult{}, err
	}

	cmdID := fmt.Sprintf("cmd-%d", b.cmdSeq.Add(1))
	cmd := Command{
		CmdID:     cmdID,
		AppName:   appName,
		Method:    method,
		Params:    rawParams,
		CreatedTS: time.Now().UnixMilli(),
	}

	waitCh := make(chan CommandResult, 1)

	b.mu.Lock()
	var target *agentSlot
	for _, slot := range b.agents {
		if slot.cmdCh == nil {
			continue
		}
		if deptCode != "PM" && slot.reg.DeptCode != deptCode {
			continue
		}
		for _, app := range slot.reg.Apps {
			if app.Name == appName {
				target = slot
				break
			}
		}
		if target != nil {
			break
		}
	}
	if target == nil {
		b.mu.Unlock()
		return CommandResult{}, fmt.Errorf("%w: dept=%s app=%s", ErrAppOffline, deptCode, appName)
	}
	b.pending[cmdID] = waitCh
	select {
	case target.cmdCh <- cmd:
	default:
		delete(b.pending, cmdID)
		b.mu.Unlock()
		return CommandResult{}, fmt.Errorf("agent %s command queue full", target.reg.AgentID)
	}
	b.mu.Unlock()

	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}

	select {
	case res := <-waitCh:
		return res, nil
	case <-ctx.Done():
		b.mu.Lock()
		delete(b.pending, cmdID)
		b.mu.Unlock()
		return CommandResult{}, fmt.Errorf("%w: %v", ErrCmdTimeout, ctx.Err())
	}
}
