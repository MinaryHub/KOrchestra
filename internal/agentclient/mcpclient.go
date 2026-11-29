package agentclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/agentbridge"
)

// AppConfig defines one local MCP application managed by KAgent.
type AppConfig struct {
	Name      string   `json:"name"`                 // e.g. "kreate", "panelcraft", "kite-writer", "kstruct"
	Transport string   `json:"transport"`            // "stdio" or "http"
	Command   string   `json:"command,omitempty"`    // executable for stdio transport
	Args      []string `json:"args,omitempty"`       // arguments for stdio transport
	Cwd       string   `json:"cwd,omitempty"`        // working directory for stdio transport (e.g. panelcraft-ai root)
	Env       []string `json:"env,omitempty"`        // optional extra KEY=VAL env vars
	URL       string   `json:"url,omitempty"`        // endpoint URL for http transport (e.g. http://127.0.0.1:8000/mcp)
	AuthToken string   `json:"auth_token,omitempty"` // optional Bearer JWT for HTTP MCP endpoints (e.g. PanelCraft AI)
}

type jsonRPCReq struct {
	JSONRPC string `json:"jsonrpc"`
	ID      int64  `json:"id,omitempty"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type jsonRPCResp struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

// LocalClient communicates with a single local MCP app (stdio subprocess or HTTP endpoint).
type LocalClient interface {
	Config() AppConfig
	Call(ctx context.Context, method string, params any) (json.RawMessage, error)
	Notify(ctx context.Context, method string, params any) error
	ListTools(ctx context.Context) ([]agentbridge.ToolSchema, error)
	Close() error
}

// StdioClient manages a local newline-delimited JSON-RPC 2.0 MCP subprocess (e.g. kreate-mcp, Kite --mcp, PanelCraft stdio).
type StdioClient struct {
	cfg AppConfig

	mu      sync.Mutex
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	scanner *bufio.Scanner
	inited  bool
	nextID  atomic.Int64
}

// NewStdioClient creates a lazy-starting stdio MCP client.
func NewStdioClient(cfg AppConfig) *StdioClient {
	return &StdioClient{cfg: cfg}
}

func (c *StdioClient) Config() AppConfig { return c.cfg }

func (c *StdioClient) ensureStartedLocked(ctx context.Context) error {
	if c.cmd != nil && c.inited {
		return nil
	}
	c.stopLocked()

	cmd := exec.Command(c.cfg.Command, c.cfg.Args...)
	if c.cfg.Cwd != "" {
		cmd.Dir = c.cfg.Cwd
	}
	if len(c.cfg.Env) > 0 {
		cmd.Env = append(cmd.Environ(), c.cfg.Env...)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return fmt.Errorf("stdin pipe (%s): %w", c.cfg.Name, err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("stdout pipe (%s): %w", c.cfg.Name, err)
	}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start %s (%s): %w", c.cfg.Name, c.cfg.Command, err)
	}

	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
	c.cmd = cmd
	c.stdin = stdin
	c.scanner = sc

	// Perform standard MCP initialize handshake.
	_, err = c.rawCallLocked(ctx, "initialize", map[string]any{
		"protocolVersion": "2025-03-26",
		"clientInfo":      map[string]any{"name": "korchestra-kagent", "version": "0.1.0"},
		"capabilities":    map[string]any{},
	})
	if err != nil {
		c.stopLocked()
		return fmt.Errorf("mcp initialize (%s): %w", c.cfg.Name, err)
	}
	_ = c.rawNotifyLocked("notifications/initialized", map[string]any{})
	c.inited = true
	return nil
}

func (c *StdioClient) stopLocked() {
	if c.stdin != nil {
		_ = c.stdin.Close()
		c.stdin = nil
	}
	if c.cmd != nil && c.cmd.Process != nil {
		_ = c.cmd.Process.Kill()
		_ = c.cmd.Wait()
	}
	c.cmd = nil
	c.scanner = nil
	c.inited = false
}

func (c *StdioClient) rawNotifyLocked(method string, params any) error {
	line, err := json.Marshal(jsonRPCReq{JSONRPC: "2.0", Method: method, Params: params})
	if err != nil {
		return err
	}
	_, err = c.stdin.Write(append(line, '\n'))
	return err
}

func (c *StdioClient) rawCallLocked(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := c.nextID.Add(1)
	line, err := json.Marshal(jsonRPCReq{JSONRPC: "2.0", ID: id, Method: method, Params: params})
	if err != nil {
		return nil, err
	}
	if _, err := c.stdin.Write(append(line, '\n')); err != nil {
		return nil, fmt.Errorf("write stdin: %w", err)
	}

	type readRes struct {
		resp jsonRPCResp
		err  error
	}
	done := make(chan readRes, 1)
	go func() {
		for c.scanner.Scan() {
			txt := bytes.TrimSpace(c.scanner.Bytes())
			if len(txt) == 0 {
				continue
			}
			var r jsonRPCResp
			if err := json.Unmarshal(txt, &r); err != nil {
				continue
			}
			if r.ID == id {
				done <- readRes{resp: r}
				return
			}
		}
		if err := c.scanner.Err(); err != nil {
			done <- readRes{err: err}
			return
		}
		done <- readRes{err: io.EOF}
	}()

	select {
	case <-ctx.Done():
		c.stopLocked()
		return nil, ctx.Err()
	case r := <-done:
		if r.err != nil {
			c.stopLocked()
			return nil, r.err
		}
		if r.resp.Error != nil {
			return nil, fmt.Errorf("mcp error %d: %s", r.resp.Error.Code, r.resp.Error.Message)
		}
		return r.resp.Result, nil
	}
}

// Call executes a JSON-RPC request against the stdio subprocess, auto-starting it if needed.
func (c *StdioClient) Call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ensureStartedLocked(ctx); err != nil {
		return nil, err
	}
	return c.rawCallLocked(ctx, method, params)
}

// Notify sends a one-way JSON-RPC notification (e.g. notifications/twin_patch) to the local app.
func (c *StdioClient) Notify(ctx context.Context, method string, params any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.ensureStartedLocked(ctx); err != nil {
		return err
	}
	return c.rawNotifyLocked(method, params)
}

// ListTools discovers tools exported by the local stdio MCP server.
func (c *StdioClient) ListTools(ctx context.Context) ([]agentbridge.ToolSchema, error) {
	raw, err := c.Call(ctx, "tools/list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var payload struct {
		Tools []agentbridge.ToolSchema `json:"tools"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	return payload.Tools, nil
}

// Close terminates the underlying subprocess cleanly.
func (c *StdioClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopLocked()
	return nil
}

// HTTPClient communicates with a local Streamable HTTP MCP endpoint (e.g. RobotEmulator /mcp).
type HTTPClient struct {
	cfg    AppConfig
	client *http.Client
	nextID atomic.Int64
}

// NewHTTPClient creates an HTTP JSON-RPC 2.0 MCP client.
func NewHTTPClient(cfg AppConfig) *HTTPClient {
	return &HTTPClient{
		cfg:    cfg,
		client: &http.Client{Timeout: 30 * time.Second},
	}
}

func (c *HTTPClient) Config() AppConfig { return c.cfg }

func (c *HTTPClient) Call(ctx context.Context, method string, params any) (json.RawMessage, error) {
	id := c.nextID.Add(1)
	body, err := json.Marshal(jsonRPCReq{JSONRPC: "2.0", ID: id, Method: method, Params: params})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.AuthToken)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("http %d: %s", resp.StatusCode, string(b))
	}
	var r jsonRPCResp
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return nil, err
	}
	if r.Error != nil {
		return nil, fmt.Errorf("mcp error %d: %s", r.Error.Code, r.Error.Message)
	}
	return r.Result, nil
}

func (c *HTTPClient) Notify(ctx context.Context, method string, params any) error {
	body, err := json.Marshal(jsonRPCReq{JSONRPC: "2.0", Method: method, Params: params})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.cfg.AuthToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.AuthToken)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

func (c *HTTPClient) ListTools(ctx context.Context) ([]agentbridge.ToolSchema, error) {
	raw, err := c.Call(ctx, "tools/list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var payload struct {
		Tools []agentbridge.ToolSchema `json:"tools"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	return payload.Tools, nil
}

func (c *HTTPClient) Close() error { return nil }
