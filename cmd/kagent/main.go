package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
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
	// Subcommand: kagent init [-dept DESIGN] [-hub http://...] [-out kagent.json]
	if len(os.Args) > 1 && os.Args[1] == "init" {
		runInitWizard(os.Args[2:])
		return
	}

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

	log.Printf("KAgent %s starting: id=%s dept=%s hub=%s project=%d apps=%d",
		version, cfg.AgentID, cfg.DeptCode, cfg.HubURL, cfg.ProjectID, len(cfg.Apps))
	if err := agent.Run(ctx); err != nil {
		log.Fatalf("kagent exit: %v", err)
	}
}

// runInitWizard scans PATH and sibling workspace folders for installed MinaryHub MCP apps
// and writes a ready-to-run kagent.json configuration file.
func runInitWizard(args []string) {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	hubURL := fs.String("hub", "http://127.0.0.1:8070", "KOrchestra Live Hub URL")
	hubToken := fs.String("token", "", "Optional Bearer token for the department")
	deptCode := fs.String("dept", "DESIGN", "Department code (DESIGN|CAE|ELEC|PROG|SIM|DOCS|PM)")
	projectID := fs.Int64("project", 1, "Target project ID")
	outPath := fs.String("out", "kagent.json", "Output configuration file path")
	scanDir := fs.String("scan-dir", "..", "Parent directory to scan for sibling repos (panelcraft-ai, KStruct, etc.)")
	_ = fs.Parse(args)

	dept := strings.ToUpper(strings.TrimSpace(*deptCode))
	host, _ := os.Hostname()
	if host == "" {
		host = "ws01"
	}

	var detected []agentclient.AppConfig
	addIfFound := func(name string, binaries []string, cmdArgs []string) {
		for _, bin := range binaries {
			if p, err := exec.LookPath(bin); err == nil {
				detected = append(detected, agentclient.AppConfig{
					Name: name, Transport: "stdio", Command: p, Args: cmdArgs,
				})
				return
			}
		}
	}

	// Scan PATH executables
	addIfFound("kreate", []string{"kreate-mcp", "kreate-mcp.exe"}, nil)
	addIfFound("kynex", []string{"kynex", "kynex.exe"}, []string{"mcp"})
	addIfFound("kstruct", []string{"kstruct", "kstruct.exe"}, []string{"--mcp"})
	addIfFound("kite-writer", []string{"Kite", "Kite.exe", "kite-writer"}, []string{"--mcp"})

	// Scan sibling directory for Python-based MinaryHub apps (panelcraft-ai, KStruct)
	absScan, _ := filepath.Abs(*scanDir)
	if _, err := os.Stat(filepath.Join(absScan, "panelcraft-ai", "backend", "mcp_server.py")); err == nil {
		if py, err := exec.LookPath("python3"); err == nil {
			detected = append(detected, agentclient.AppConfig{
				Name:      "panelcraft",
				Transport: "stdio",
				Command:   py,
				Args:      []string{"-m", "backend.mcp_server"},
				Cwd:       filepath.Join(absScan, "panelcraft-ai"),
			})
		}
	}
	if _, err := os.Stat(filepath.Join(absScan, "KStruct", "src", "kstruct", "mcp_server.py")); err == nil {
		hasKStruct := false
		for _, d := range detected {
			if d.Name == "kstruct" {
				hasKStruct = true
			}
		}
		if !hasKStruct {
			if py, err := exec.LookPath("python3"); err == nil {
				detected = append(detected, agentclient.AppConfig{
					Name:      "kstruct",
					Transport: "stdio",
					Command:   py,
					Args:      []string{"-m", "kstruct.mcp_server"},
					Cwd:       filepath.Join(absScan, "KStruct", "src"),
				})
			}
		}
	}

	cfg := agentclient.Config{
		HubURL:    *hubURL,
		HubToken:  *hubToken,
		AgentID:   fmt.Sprintf("kagent-%s-%s", strings.ToLower(dept), host),
		DeptCode:  dept,
		ProjectID: *projectID,
		Apps:      detected,
	}

	b, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		log.Fatalf("marshal config: %v", err)
	}
	if err := os.WriteFile(*outPath, append(b, '\n'), 0o600); err != nil {
		log.Fatalf("write %s: %v", *outPath, err)
	}
	fmt.Printf("Generated %s (dept=%s, detected %d local MCP apps)\n", *outPath, dept, len(detected))
	for _, a := range detected {
		fmt.Printf("  - %-12s [%s] %s %s\n", a.Name, a.Transport, a.Command, strings.Join(a.Args, " "))
	}
}
