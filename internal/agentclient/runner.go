package agentclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/agentbridge"
	"github.com/MinaryHub/KOrchestra/internal/store"
)

// Config configures a KAgent daemon running on a department workstation.
type Config struct {
	HubURL            string        `json:"hub_url"`
	HubToken          string        `json:"hub_token,omitempty"` // optional Bearer token for authenticated KOrchestra Hubs
	AgentID           string        `json:"agent_id"`
	DeptCode          string        `json:"dept_code"`
	ProjectID         int64         `json:"project_id"`
	Hostname          string        `json:"hostname,omitempty"`
	HeartbeatInterval time.Duration `json:"-"`
	Apps              []AppConfig   `json:"apps"`
}

// Agent bridges local workstation MCP apps with KOrchestra Live Hub:
// 1) Discovers local app MCP tools and sends heartbeats to BangDB agent_presence
// 2) Listens for Hub commands over SSE and executes them on local stdio/HTTP MCP apps
// 3) Subscribes to live Zero-Copy Twin patches and pushes notifications/twin_patch into local apps.
type Agent struct {
	cfg     Config
	clients map[string]LocalClient
	http    *http.Client

	mu       sync.Mutex
	appsSnap []agentbridge.DiscoveredApp
	lastSeq  int64
}

func (a *Agent) attachAuth(req *http.Request) {
	if a.cfg.HubToken != "" {
		req.Header.Set("Authorization", "Bearer "+a.cfg.HubToken)
	}
}

// New creates a KAgent with configured local MCP clients.
func New(cfg Config) (*Agent, error) {
	if cfg.HubURL == "" || cfg.AgentID == "" || cfg.DeptCode == "" {
		return nil, fmt.Errorf("hub_url, agent_id, and dept_code are required")
	}
	cfg.HubURL = strings.TrimRight(cfg.HubURL, "/")
	cfg.DeptCode = strings.ToUpper(strings.TrimSpace(cfg.DeptCode))
	if cfg.Hostname == "" {
		h, _ := os.Hostname()
		if h == "" {
			h = "workstation"
		}
		cfg.Hostname = h
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 5 * time.Second
	}

	clients := make(map[string]LocalClient, len(cfg.Apps))
	for _, app := range cfg.Apps {
		switch strings.ToLower(app.Transport) {
		case "stdio", "":
			app.Transport = "stdio"
			clients[app.Name] = NewStdioClient(app)
		case "http":
			clients[app.Name] = NewHTTPClient(app)
		default:
			return nil, fmt.Errorf("unsupported transport %q for app %s", app.Transport, app.Name)
		}
	}

	return &Agent{
		cfg:     cfg,
		clients: clients,
		http:    &http.Client{Timeout: 30 * time.Second},
	}, nil
}

// DiscoverTools probes all configured local MCP apps and caches their tool lists.
func (a *Agent) DiscoverTools(ctx context.Context) []agentbridge.DiscoveredApp {
	discovered := make([]agentbridge.DiscoveredApp, 0, len(a.cfg.Apps))
	for _, appCfg := range a.cfg.Apps {
		cl := a.clients[appCfg.Name]
		probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		tools, err := cl.ListTools(probeCtx)
		cancel()
		if err != nil {
			log.Printf("[kagent %s] discover %s failed: %v", a.cfg.AgentID, appCfg.Name, err)
			continue
		}
		discovered = append(discovered, agentbridge.DiscoveredApp{
			Name:      appCfg.Name,
			Transport: appCfg.Transport,
			Tools:     tools,
		})
	}
	a.mu.Lock()
	a.appsSnap = discovered
	a.mu.Unlock()
	return discovered
}

// SendHeartbeat reports presence and discovered app tools to KOrchestra Hub.
func (a *Agent) SendHeartbeat(ctx context.Context) error {
	a.mu.Lock()
	apps := append([]agentbridge.DiscoveredApp(nil), a.appsSnap...)
	a.mu.Unlock()

	body, err := json.Marshal(agentbridge.AgentRegistration{
		AgentID:  a.cfg.AgentID,
		DeptCode: a.cfg.DeptCode,
		Hostname: a.cfg.Hostname,
		Status:   "online",
		Apps:     apps,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.cfg.HubURL+"/api/agents/heartbeat", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	a.attachAuth(req)
	resp, err := a.http.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode >= 400 {
		return fmt.Errorf("heartbeat http %d", resp.StatusCode)
	}
	return nil
}

// Run starts discovery, heartbeat loop, SSE command downlink, and live Twin patch subscription.
// It blocks until ctx is canceled, then shuts down all local subprocesses cleanly.
func (a *Agent) Run(ctx context.Context) error {
	defer a.Close()

	a.DiscoverTools(ctx)
	if err := a.SendHeartbeat(ctx); err != nil {
		log.Printf("[kagent %s] initial heartbeat warning: %v", a.cfg.AgentID, err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		a.runHeartbeatLoop(ctx)
	}()
	go func() {
		defer wg.Done()
		a.runCommandLoop(ctx)
	}()

	if a.cfg.ProjectID > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a.runTwinSyncLoop(ctx)
		}()
	}

	<-ctx.Done()
	wg.Wait()
	return nil
}

func (a *Agent) runHeartbeatLoop(ctx context.Context) {
	t := time.NewTicker(a.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = a.SendHeartbeat(ctx)
		}
	}
}

func (a *Agent) runCommandLoop(ctx context.Context) {
	streamClient := &http.Client{} // no overall timeout for SSE
	url := fmt.Sprintf("%s/api/agents/%s/commands", a.cfg.HubURL, a.cfg.AgentID)

	for {
		if ctx.Err() != nil {
			return
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return
		}
		a.attachAuth(req)
		resp, err := streamClient.Do(req)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
				continue
			}
		}

		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for sc.Scan() {
			line := sc.Text()
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			var cmd agentbridge.Command
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &cmd); err != nil {
				continue
			}
			go a.executeCommand(ctx, cmd)
		}
		resp.Body.Close()

		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (a *Agent) executeCommand(ctx context.Context, cmd agentbridge.Command) {
	start := time.Now()
	cl, ok := a.clients[cmd.AppName]
	res := agentbridge.CommandResult{
		CmdID:   cmd.CmdID,
		AgentID: a.cfg.AgentID,
	}
	if !ok {
		res.Error = fmt.Sprintf("app %q not registered on agent %s", cmd.AppName, a.cfg.AgentID)
	} else {
		var params any
		if len(cmd.Params) > 0 {
			_ = json.Unmarshal(cmd.Params, &params)
		}
		execCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
		raw, err := cl.Call(execCtx, cmd.Method, params)
		cancel()
		if err != nil {
			res.Error = err.Error()
		} else {
			res.OK = true
			res.Result = raw
		}
	}
	res.DurationMS = time.Since(start).Milliseconds()

	body, _ := json.Marshal(res)
	postURL := fmt.Sprintf("%s/api/agents/%s/results", a.cfg.HubURL, a.cfg.AgentID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, postURL, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	a.attachAuth(req)
	if resp, err := a.http.Do(req); err == nil {
		resp.Body.Close()
	}
}

func (a *Agent) runTwinSyncLoop(ctx context.Context) {
	streamClient := &http.Client{}
	for {
		if ctx.Err() != nil {
			return
		}
		a.mu.Lock()
		since := a.lastSeq
		a.mu.Unlock()

		url := fmt.Sprintf("%s/api/projects/%d/events?last_seq=%d", a.cfg.HubURL, a.cfg.ProjectID, since)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return
		}
		a.attachAuth(req)
		resp, err := streamClient.Do(req)
		if err != nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
				continue
			}
		}

		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for sc.Scan() {
			line := sc.Text()
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			var ev store.TwinPatchEvent
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
				continue
			}
			a.mu.Lock()
			if ev.Seq > a.lastSeq {
				a.lastSeq = ev.Seq
			}
			a.mu.Unlock()

			// Forward live Zero-Copy patch notification into every bridged local app!
			for _, cl := range a.clients {
				nCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				_ = cl.Notify(nCtx, "notifications/twin_patch", ev)
				cancel()
			}
		}
		resp.Body.Close()

		select {
		case <-ctx.Done():
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// Close shuts down all bridged local MCP subprocesses.
func (a *Agent) Close() {
	for _, cl := range a.clients {
		_ = cl.Close()
	}
}
