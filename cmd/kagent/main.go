package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/MinaryHub/KOrchestra/internal/agentclient"
)

var version = "dev"

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

func main() {
	showVer := flag.Bool("version", false, "Print kagent version and exit")
	configPath := flag.String("config", "", "Path to kagent.json configuration file")
	hubURL := flag.String("hub", "http://127.0.0.1:8070", "KOrchestra Live Hub URL")
	hubToken := flag.String("token", "", "Optional Bearer token for authenticated KOrchestra Hub")
	agentID := flag.String("id", "", "Unique agent ID (defaults to kagent-<dept>-<host>)")
	deptCode := flag.String("dept", "DESIGN", "Department code (DESIGN|CAE|ELEC|PROG|SIM|DOCS|PM)")
	projectID := flag.Int64("project", 1, "Project ID to subscribe for live Zero-Copy patches (0 to disable)")
	heartbeat := flag.Duration("heartbeat", 5*time.Second, "Heartbeat interval")

	var stdioApps, httpApps multiFlag
	flag.Var(&stdioApps, "stdio", "Local stdio MCP app in format name=cmd arg1 arg2 (repeatable)")
	flag.Var(&httpApps, "http", "Local HTTP MCP app in format name=http://host:port/mcp (repeatable)")
	flag.Parse()

	if *showVer {
		fmt.Printf("kagent %s\n", version)
		return
	}

	var cfg agentclient.Config
	if *configPath != "" {
		b, err := os.ReadFile(*configPath)
		if err != nil {
			log.Fatalf("read config: %v", err)
		}
		if err := json.Unmarshal(b, &cfg); err != nil {
			log.Fatalf("parse config: %v", err)
		}
	}

	if cfg.HubURL == "" {
		cfg.HubURL = *hubURL
	}
	if cfg.HubToken == "" {
		cfg.HubToken = *hubToken
	}
	if cfg.DeptCode == "" {
		cfg.DeptCode = strings.ToUpper(*deptCode)
	}
	if cfg.ProjectID == 0 {
		cfg.ProjectID = *projectID
	}
	if cfg.AgentID == "" {
		if *agentID != "" {
			cfg.AgentID = *agentID
		} else {
			h, _ := os.Hostname()
			cfg.AgentID = fmt.Sprintf("kagent-%s-%s", strings.ToLower(cfg.DeptCode), h)
		}
	}
	cfg.HeartbeatInterval = *heartbeat

	for _, spec := range stdioApps {
		name, cmdline, ok := strings.Cut(spec, "=")
		if !ok || name == "" || cmdline == "" {
			log.Fatalf("invalid -stdio spec %q (expected name=cmd [args...])", spec)
		}
		fields := strings.Fields(cmdline)
		cfg.Apps = append(cfg.Apps, agentclient.AppConfig{
			Name:      strings.TrimSpace(name),
			Transport: "stdio",
			Command:   fields[0],
			Args:      fields[1:],
		})
	}
	for _, spec := range httpApps {
		name, url, ok := strings.Cut(spec, "=")
		if !ok || name == "" || url == "" {
			log.Fatalf("invalid -http spec %q (expected name=http://...)", spec)
		}
		cfg.Apps = append(cfg.Apps, agentclient.AppConfig{
			Name:      strings.TrimSpace(name),
			Transport: "http",
			URL:       strings.TrimSpace(url),
		})
	}

	agent, err := agentclient.New(cfg)
	if err != nil {
		log.Fatalf("init kagent: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("KAgent starting: id=%s dept=%s hub=%s project=%d apps=%d",
		cfg.AgentID, cfg.DeptCode, cfg.HubURL, cfg.ProjectID, len(cfg.Apps))
	if err := agent.Run(ctx); err != nil {
		log.Fatalf("kagent exit: %v", err)
	}
}
